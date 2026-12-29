package inventory

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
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

func (s *Service) HandleOrderTerminal(ctx context.Context, orderID uuid.UUID, sourceEvent, traceID string) error {
	return s.repo.ReleaseReservationsByOrderID(ctx, orderID, sourceEvent, traceID)
}

func (s *Service) HandleOrderCreated(ctx context.Context, eventData *OrderCreatedEventData, traceID string) error {
	if (eventData.ApplicationID == uuid.Nil) != (eventData.ShopID == uuid.Nil) {
		return errors.New("incomplete order scope")
	}
	req := &CreateReservationRequest{pair: eventData.Pair, OrderID: eventData.OrderID, Items: eventData.Items}
	_, err := s.reserve(ctx, ordersReservation, req, "", traceID)
	if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrOrderReleased) {
		// A durable rejection or a cancellation was already recorded. Only
		// infrastructure/contract errors should make Kafka retry this event.
		return nil
	}
	return err
}
