package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
)

type Service struct {
	repo      *Repository
	logger    *zap.Logger
	metrics   *Metrics
	publisher EventPublisher
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, publisher EventPublisher) *Service {
	return &Service{repo: repo, logger: logger, metrics: metrics, publisher: publisher}
}

func (s *Service) AdjustStock(ctx context.Context, req *AdjustStockRequest, idempotencyKey, traceID string) (*AdjustStockResponse, error) {
	start := time.Now()
	defer func() { s.metrics.RecordAdjustStockDuration(time.Since(start)) }()

	response, err := s.repo.AdjustStock(ctx, req, idempotencyKey, traceID)
	if err != nil {
		s.metrics.RecordAdjustStockError()
		return nil, err
	}
	s.metrics.RecordAdjustStock()
	return response, nil
}

// CreateReservation is the manual HTTP path. The caller cannot choose the source.
func (s *Service) CreateReservation(ctx context.Context, req *CreateReservationRequest, idempotencyKey, traceID string) ([]*ReservationResponse, error) {
	return s.reserve(ctx, manualReservation, req, idempotencyKey, traceID)
}

func (s *Service) reserve(ctx context.Context, source reservationSource, req *CreateReservationRequest, idempotencyKey, traceID string) ([]*ReservationResponse, error) {
	start := time.Now()
	defer func() { s.metrics.RecordReservationDuration(time.Since(start)) }()

	reservations, err := s.repo.reserveStock(ctx, source, req, idempotencyKey, traceID)
	if err != nil {
		s.metrics.RecordReservationError()
		return nil, err
	}
	s.metrics.RecordReservation()
	return reservations, nil
}

func (s *Service) ReleaseReservation(ctx context.Context, id uuid.UUID, traceID string) error {
	start := time.Now()
	defer func() { s.metrics.RecordReleaseReservationDuration(time.Since(start)) }()

	if err := s.repo.ReleaseReservation(ctx, id, traceID); err != nil {
		s.metrics.RecordReleaseReservationError()
		return err
	}
	s.metrics.RecordReleaseReservation()
	return nil
}

// Only the Orders topic can drive automatic reservations or release them.
// Validate the same scope and order identity for cancellations as for creation.
func (s *Service) HandleOrderEvent(ctx context.Context, event *kafka.Event) error {
	switch event.EventType {
	case "order.created", "order.cancelled", "order.failed", "order.confirmed":
	default:
		return nil
	}
	p, err := scope.OrderEventPair(event.Topic, event.SchemaVersion, event.AggregateID, event.Data, s.repo.pairs)
	if err != nil {
		return err
	}
	if selected := scope.FromContext(ctx); selected.Valid() && selected != p {
		return errScope
	}
	var data OrderCreatedEventData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}
	trace := event.TraceID
	if trace == "" {
		trace = event.EventID
	}
	ctx = scope.WithContext(ctx, p)
	if event.EventType == "order.created" {
		return s.HandleOrderCreated(ctx, &data, trace)
	}
	return s.HandleOrderTerminal(ctx, data.OrderID, event.EventType, trace)
}

func (s *Service) HandleOrderTerminal(ctx context.Context, orderID uuid.UUID, sourceEvent, traceID string) error {
	if orderID == uuid.Nil {
		return ErrInvalidQuantity
	}
	switch sourceEvent {
	case "order.confirmed":
		if !scope.FromContext(ctx).Valid() {
			return nil // Legacy deployments do not track the sale separately.
		}
		return s.repo.commitOrder(ctx, orderID, traceID)
	case "order.cancelled", "order.failed":
		return s.repo.ReleaseReservationsByOrderID(ctx, orderID, sourceEvent, traceID)
	default:
		return ErrInvalidQuantity
	}
}

func (s *Service) HandleOrderCreated(ctx context.Context, eventData *OrderCreatedEventData, traceID string) error {
	if (eventData.ApplicationID == uuid.Nil) != (eventData.ShopID == uuid.Nil) {
		return errors.New("incomplete order scope")
	}
	if p := scope.FromContext(ctx); p.Valid() && p != eventData.Pair {
		return errScope
	}
	ctx = scope.WithContext(ctx, eventData.Pair)
	req := &CreateReservationRequest{OrderID: eventData.OrderID, Items: eventData.Items}
	_, err := s.reserve(ctx, ordersReservation, req, "", traceID)
	if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrOrderReleased) {
		// A durable rejection or a cancellation was already recorded. Only
		// infrastructure/contract errors should make Kafka retry this event.
		return nil
	}
	return err
}
