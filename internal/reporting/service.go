package reporting

import (
	"context"
	"encoding/json"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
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

// HandleEvent processes a Kafka event and updates aggregations
func (s *Service) HandleEvent(ctx context.Context, event *kafka.Event) error {
	// Check idempotency
	processed, err := s.repo.IsEventProcessed(ctx, event.EventID)
	if err != nil {
		s.logger.Error("failed to check event processed status",
			zap.Error(err),
			zap.String("event_id", event.EventID),
		)
		eventsProcessedErrors.WithLabelValues(event.EventType, "check_processed").Inc()
		return err
	}

	if processed {
		s.logger.Debug("event already processed, skipping",
			zap.String("event_id", event.EventID),
			zap.String("event_type", event.EventType),
		)
		eventsProcessed.WithLabelValues(event.EventType, "skipped").Inc()
		return nil
	}

	// Process event based on type
	var processErr error
	switch event.EventType {
	case "order.created":
		processErr = s.handleOrderCreated(ctx, event)
	case "order.confirmed":
		processErr = s.handleOrderConfirmed(ctx, event)
	case "order.cancelled":
		processErr = s.handleOrderCancelled(ctx, event)
	case "order.failed":
		processErr = s.handleOrderFailed(ctx, event)
	case "payment.captured":
		processErr = s.handlePaymentCaptured(ctx, event)
	case "payment.refunded":
		processErr = s.handlePaymentRefunded(ctx, event)
	default:
		s.logger.Debug("unhandled event type, skipping",
			zap.String("event_type", event.EventType),
			zap.String("event_id", event.EventID),
		)
		eventsProcessed.WithLabelValues(event.EventType, "unhandled").Inc()
		return nil
	}

	if processErr != nil {
		s.logger.Error("failed to process event",
			zap.Error(processErr),
			zap.String("event_type", event.EventType),
			zap.String("event_id", event.EventID),
		)
		eventsProcessedErrors.WithLabelValues(event.EventType, "process").Inc()
		return processErr
	}

	// Mark event as processed
	occurredAt := event.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}
	if err := s.repo.MarkEventProcessed(ctx, event.EventID, event.EventType, event.AggregateID, occurredAt); err != nil {
		s.logger.Error("failed to mark event as processed",
			zap.Error(err),
			zap.String("event_id", event.EventID),
		)
		// Don't return error - event was processed successfully
	}

	eventsProcessed.WithLabelValues(event.EventType, "success").Inc()
	return nil
}

func (s *Service) handleOrderCreated(ctx context.Context, event *kafka.Event) error {
	var data OrderCreatedEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}

	// Update orders_by_status: increment pending count
	if err := s.repo.UpdateOrderStatus(ctx, "pending", int64(data.TotalCents), true); err != nil {
		return err
	}
	aggregationsUpdated.WithLabelValues("orders_by_status").Inc()

	s.logger.Info("order.created processed",
		zap.String("order_id", data.OrderID.String()),
		zap.Int("total_cents", data.TotalCents),
	)

	return nil
}

func (s *Service) handleOrderConfirmed(ctx context.Context, event *kafka.Event) error {
	var data OrderConfirmedEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}

	occurredAt := data.ConfirmedAt
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}

	// Decrement pending, increment confirmed
	if err := s.repo.UpdateOrderStatus(ctx, "pending", int64(data.TotalCents), false); err != nil {
		return err
	}
	if err := s.repo.UpdateOrderStatus(ctx, "confirmed", int64(data.TotalCents), true); err != nil {
		return err
	}

	// Update daily sales
	if err := s.repo.IncrementDailySales(ctx, occurredAt, int64(data.TotalCents)); err != nil {
		return err
	}

	aggregationsUpdated.WithLabelValues("daily_sales").Inc()
	aggregationsUpdated.WithLabelValues("orders_by_status").Inc()

	s.logger.Info("order.confirmed processed",
		zap.String("order_id", data.OrderID.String()),
		zap.Int("total_cents", data.TotalCents),
	)

	return nil
}

func (s *Service) handleOrderCancelled(ctx context.Context, event *kafka.Event) error {
	var data OrderCancelledEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}

	// Determine if order was confirmed before cancellation
	// For simplicity, we'll check if it's in confirmed status and decrement it
	// In a more sophisticated implementation, we'd track order history

	// For now, we'll decrement from pending (most likely state for cancellation)
	// If order was confirmed, we need to know the total amount - we'll assume it's in the data or fetch it
	// For now, we'll just update status counts without amount adjustment

	occurredAt := data.CancelledAt
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}

	// Decrement pending count (assuming cancellation happens before confirmation)
	// Note: This is simplified - in production you'd need to track order state
	if err := s.repo.UpdateOrderStatus(ctx, "pending", 0, false); err != nil {
		return err
	}
	if err := s.repo.UpdateOrderStatus(ctx, "cancelled", 0, true); err != nil {
		return err
	}

	aggregationsUpdated.WithLabelValues("orders_by_status").Inc()

	s.logger.Info("order.cancelled processed",
		zap.String("order_id", data.OrderID.String()),
	)

	return nil
}

func (s *Service) handleOrderFailed(ctx context.Context, event *kafka.Event) error {
	var data OrderFailedEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}

	// Decrement pending, increment failed
	if err := s.repo.UpdateOrderStatus(ctx, "pending", 0, false); err != nil {
		return err
	}
	if err := s.repo.UpdateOrderStatus(ctx, "failed", 0, true); err != nil {
		return err
	}

	aggregationsUpdated.WithLabelValues("orders_by_status").Inc()

	s.logger.Info("order.failed processed",
		zap.String("order_id", data.OrderID.String()),
		zap.String("reason", data.Reason),
	)

	return nil
}

func (s *Service) handlePaymentCaptured(ctx context.Context, event *kafka.Event) error {
	var data PaymentCapturedEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}

	// Payment captured is typically already handled by order.confirmed
	// But we can use it as additional confirmation if needed
	s.logger.Debug("payment.captured processed",
		zap.String("payment_id", data.PaymentID.String()),
		zap.String("order_id", data.OrderID.String()),
	)

	return nil
}

func (s *Service) handlePaymentRefunded(ctx context.Context, event *kafka.Event) error {
	var data PaymentRefundedEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}

	occurredAt := data.RefundedAt
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}

	// Decrement daily sales for refunded amount
	if err := s.repo.DecrementDailySales(ctx, occurredAt, int64(data.AmountCents)); err != nil {
		return err
	}

	aggregationsUpdated.WithLabelValues("daily_sales").Inc()

	s.logger.Info("payment.refunded processed",
		zap.String("payment_id", data.PaymentID.String()),
		zap.String("order_id", data.OrderID.String()),
		zap.Int("amount_cents", data.AmountCents),
	)

	return nil
}

// GetSalesReport returns sales report for a date range
func (s *Service) GetSalesReport(ctx context.Context, from, to time.Time) (*SalesReportResponse, error) {
	dailySales, err := s.repo.GetDailySales(ctx, from, to)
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
		From:        from,
		To:          to,
		DailySales:  dailySales,
		TotalAmount: totalAmount,
		TotalOrders: totalOrders,
	}, nil
}

// GetOrdersByStatus returns orders aggregated by status
func (s *Service) GetOrdersByStatus(ctx context.Context) (*OrdersByStatusResponse, error) {
	orders, err := s.repo.GetOrdersByStatus(ctx)
	if err != nil {
		return nil, err
	}

	return &OrdersByStatusResponse{
		OrdersByStatus: orders,
	}, nil
}
