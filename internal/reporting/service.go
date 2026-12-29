package reporting

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
)

var (
	eventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "reporting_events_processed_total",
			Help: "Total number of events processed",
		},
		[]string{"event_type", "status"},
	)

	eventsProcessedErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "reporting_events_processed_errors_total",
			Help: "Total number of events processing errors",
		},
		[]string{"event_type", "error_type"},
	)

	aggregationsUpdated = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "reporting_aggregations_updated_total",
			Help: "Total number of aggregations updated",
		},
		[]string{"aggregation_type"},
	)
)

// Service handles business logic for reporting
type Service struct {
	repo   *Repository
	logger *zap.Logger
}

// NewService creates a new reporting service
func NewService(repo *Repository, logger *zap.Logger) *Service {
	return &Service{
		repo:   repo,
		logger: logger,
	}
}

var currencyCode = regexp.MustCompile("^[A-Z]{3}$")

// Only Orders can confirm a sale. A refund can also compensate a payment
// that never confirmed an order, so payment events must not adjust totals.
func (s *Service) HandleEvent(ctx context.Context, event *kafka.Event) error {
	var status string
	switch event.EventType {
	case "order.created":
		status = "pending"
	case "order.confirmed", "order.partially_refunded", "order.refunded":
		status = "confirmed"
	case "order.failed":
		status = "failed"
	case "order.cancelled":
		status = "cancelled"
	default:
		eventsProcessed.WithLabelValues("other", "unhandled").Inc()
		return nil
	}

	var data orderEvent
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}
	if event.EventID == "" || event.OccurredAt.IsZero() || data.OrderID == uuid.Nil || data.OrderID.String() != event.AggregateID {
		return fmt.Errorf("invalid order event metadata")
	}
	data.Currency = strings.ToUpper(data.Currency)
	if data.Currency != "" && !currencyCode.MatchString(data.Currency) || data.TotalCents != nil && *data.TotalCents < 0 {
		return fmt.Errorf("invalid order amount or currency")
	}
	pair, err := scope.OrderEventPair(event.Topic, event.SchemaVersion, event.AggregateID, event.Data, s.repo.pairs)
	if err != nil {
		return err
	}
	if pair.Valid() {
		id, err := uuid.Parse(event.EventID)
		if err != nil || id == uuid.Nil || id.String() != event.EventID || data.Currency == "" || data.TotalCents == nil || *data.TotalCents == 0 {
			return fmt.Errorf("invalid scoped order snapshot")
		}
	} else if data.Currency == "" {
		data.Currency = "USD" // legacy order events
	}

	if !data.validRefund(pair.Valid(), event.EventType) {
		return fmt.Errorf("invalid order refund snapshot")
	}
	changed, salesChanged, err := s.repo.applyOrderEvent(scope.WithContext(ctx, pair), event, status, data)
	if err != nil {
		s.logger.Error("failed to apply order event", zap.Error(err), zap.String("event_id", event.EventID))
		eventsProcessedErrors.WithLabelValues(event.EventType, "process").Inc()
		return err
	}
	if !changed {
		eventsProcessed.WithLabelValues(event.EventType, "skipped").Inc()
		return nil
	}
	aggregationsUpdated.WithLabelValues("orders_by_status").Inc()
	if salesChanged {
		aggregationsUpdated.WithLabelValues("daily_sales").Inc()
	}
	eventsProcessed.WithLabelValues(event.EventType, "success").Inc()
	return nil
}

// GetSalesReport returns sales report for a date range
func (s *Service) GetSalesReport(ctx context.Context, from, to time.Time, currency string) (*SalesReportResponse, error) {
	dailySales, err := s.repo.GetDailySales(ctx, from, to, currency)
	if err != nil {
		return nil, err
	}

	var totalAmount int64
	var totalOrders int
	for _, ds := range dailySales {
		totalAmount += ds.AmountCents
		totalOrders += ds.OrderCount
	}

	return &SalesReportResponse{
		Currency:    currency,
		From:        from,
		To:          to,
		DailySales:  dailySales,
		TotalAmount: totalAmount,
		TotalOrders: totalOrders,
	}, nil
}

// GetOrdersByStatus returns orders aggregated by status
func (s *Service) GetOrdersByStatus(ctx context.Context, currency string) (*OrdersByStatusResponse, error) {
	orders, err := s.repo.GetOrdersByStatus(ctx, currency)
	if err != nil {
		return nil, err
	}

	return &OrdersByStatusResponse{
		Currency:       currency,
		OrdersByStatus: orders,
	}, nil
}

// Older order events can omit the entire financial snapshot. A refund must
// always identify a scoped payment and the date of the original sale.
func (d orderEvent) validRefund(scoped bool, kind string) bool {
	if d.PaymentVersion < 0 || d.PaymentVersion > 0 && (!scoped || d.PaymentID == uuid.Nil) {
		return false
	}
	if d.RefundedAmountMinor == 0 {
		return kind != "order.partially_refunded" && kind != "order.refunded"
	}
	if d.RefundedAmountMinor < 0 || d.PaymentVersion == 0 || d.TotalCents == nil || d.RefundedAmountMinor > *d.TotalCents {
		return false
	}
	if kind == "order.cancelled" {
		return d.RefundedAmountMinor == *d.TotalCents
	}
	if d.ConfirmedAt.IsZero() {
		return false
	}
	switch kind {
	case "order.confirmed": // A missed capture can be recovered from a later refund.
		return true
	case "order.partially_refunded":
		return d.RefundedAmountMinor < *d.TotalCents
	case "order.refunded":
		return d.RefundedAmountMinor == *d.TotalCents
	default:
		return false
	}
}
