package inventory

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"shop-platform/internal/common/kafka"
	"go.uber.org/zap"
)

type Service struct {
	repo          *Repository
	logger        *zap.Logger
	metrics       *Metrics
	kafkaProducer *kafka.Producer
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, kafkaProducer *kafka.Producer) *Service {
	return &Service{
		repo:          repo,
		logger:        logger,
		metrics:       metrics,
		kafkaProducer: kafkaProducer,
	}
}

// AdjustStock adjusts stock quantity for a product
func (s *Service) AdjustStock(ctx context.Context, req *AdjustStockRequest, idempotencyKey string, traceID string) (*AdjustStockResponse, error) {
	start := time.Now()
	defer func() {
		s.metrics.RecordAdjustStockDuration(time.Since(start))
	}()

	stock, err := s.repo.AdjustStock(ctx, req.ProductID, req.Delta)
	if err != nil {
		s.metrics.RecordAdjustStockError()
		return nil, err
	}

	s.metrics.RecordAdjustStock()

	// Publish event
	eventData := map[string]interface{}{
		"product_id": stock.ProductID.String(),
		"delta":      req.Delta,
		"qty":        stock.Qty,
	}

	dataBytes, _ := json.Marshal(eventData)
	if err := s.kafkaProducer.Publish(
		ctx,
		"inventory.events",
		stock.ProductID.String(),
		"stock.adjusted",
		json.RawMessage(dataBytes),
		traceID,
	); err != nil {
		s.logger.Error("failed to publish stock.adjusted event", zap.Error(err))
		// Don't fail the request if event publishing fails
	}

	return &AdjustStockResponse{
		ProductID: stock.ProductID,
		Qty:       stock.Qty,
	}, nil
}

// CreateReservation creates a reservation for an order
func (s *Service) CreateReservation(ctx context.Context, req *CreateReservationRequest, idempotencyKey string, traceID string) ([]*ReservationResponse, error) {
	start := time.Now()
	defer func() {
		s.metrics.RecordReservationDuration(time.Since(start))
	}()

	// Validate items
	if len(req.Items) == 0 {
		s.metrics.RecordReservationError()
		return nil, ErrInvalidQuantity
	}

	for _, item := range req.Items {
		if item.Qty <= 0 {
			s.metrics.RecordReservationError()
			return nil, ErrInvalidQuantity
		}
	}

	// Reserve stock atomically for all items
	reservations, err := s.repo.ReserveStockForOrder(ctx, req.OrderID, req.Items)
	if err != nil {
		s.metrics.RecordReservationError()
		if err == ErrInsufficientStock {
			// Publish insufficient stock event
			eventData := map[string]interface{}{
				"order_id": req.OrderID.String(),
				"items":    req.Items,
			}

			dataBytes, _ := json.Marshal(eventData)
			if pubErr := s.kafkaProducer.Publish(
				ctx,
				"inventory.events",
				req.OrderID.String(),
				"stock.insufficient",
				json.RawMessage(dataBytes),
				traceID,
			); pubErr != nil {
				s.logger.Error("failed to publish stock.insufficient event", zap.Error(pubErr))
			}

			return nil, err
		}
		return nil, err
	}

	s.metrics.RecordReservation()

	// Publish events for each reservation
	responses := make([]*ReservationResponse, len(reservations))
	for i, reservation := range reservations {
		responses[i] = &ReservationResponse{
			ID:        reservation.ID,
			OrderID:   reservation.OrderID,
			ProductID: reservation.ProductID,
			Qty:       reservation.Qty,
			Status:    string(reservation.Status),
			CreatedAt: reservation.CreatedAt,
			UpdatedAt: reservation.UpdatedAt,
		}

		// Publish stock.reserved event
		eventData := map[string]interface{}{
			"reservation_id": reservation.ID.String(),
			"order_id":       reservation.OrderID.String(),
			"product_id":     reservation.ProductID.String(),
			"qty":            reservation.Qty,
		}

		dataBytes, _ := json.Marshal(eventData)
		if pubErr := s.kafkaProducer.Publish(
			ctx,
			"inventory.events",
			reservation.OrderID.String(),
			"stock.reserved",
			json.RawMessage(dataBytes),
			traceID,
		); pubErr != nil {
			s.logger.Error("failed to publish stock.reserved event", zap.Error(pubErr))
		}
	}

	return responses, nil
}

// ReleaseReservation releases a reservation
func (s *Service) ReleaseReservation(ctx context.Context, id uuid.UUID, traceID string) error {
	start := time.Now()
	defer func() {
		s.metrics.RecordReleaseReservationDuration(time.Since(start))
	}()

	reservation, err := s.repo.GetReservation(ctx, id)
	if err != nil {
		s.metrics.RecordReleaseReservationError()
		return err
	}

	if reservation.Status != ReservationStatusReserved {
		// Already released or committed, nothing to do
		return nil
	}

	if err := s.repo.ReleaseReservation(ctx, id); err != nil {
		s.metrics.RecordReleaseReservationError()
		return err
	}

	s.metrics.RecordReleaseReservation()

	// Publish event
	eventData := map[string]interface{}{
		"reservation_id": reservation.ID.String(),
		"order_id":       reservation.OrderID.String(),
		"product_id":     reservation.ProductID.String(),
		"qty":            reservation.Qty,
	}

	dataBytes, _ := json.Marshal(eventData)
	if err := s.kafkaProducer.Publish(
		ctx,
		"inventory.events",
		reservation.OrderID.String(),
		"stock.released",
		json.RawMessage(dataBytes),
		traceID,
	); err != nil {
		s.logger.Error("failed to publish stock.released event", zap.Error(err))
	}

	return nil
}

// HandleOrderCreated handles order.created event from Kafka
func (s *Service) HandleOrderCreated(ctx context.Context, eventData *OrderCreatedEventData, traceID string) error {
	s.logger.Info("handling order.created event",
		zap.String("order_id", eventData.OrderID.String()),
		zap.String("trace_id", traceID),
	)

	// Convert items to reservation items
	items := make([]ReservationItemRequest, len(eventData.Items))
	for i, item := range eventData.Items {
		items[i] = ReservationItemRequest{
			ProductID: item.ProductID,
			Qty:       item.Qty,
		}
	}

	req := &CreateReservationRequest{
		OrderID: eventData.OrderID,
		Items:   items,
	}

	_, err := s.CreateReservation(ctx, req, "", traceID)
	if err != nil {
		if err == ErrInsufficientStock {
			s.logger.Warn("insufficient stock for order",
				zap.String("order_id", eventData.OrderID.String()),
			)
			// Event already published by CreateReservation
		} else {
			s.logger.Error("failed to create reservation for order",
				zap.String("order_id", eventData.OrderID.String()),
				zap.Error(err),
			)
		}
		return err
	}

	s.logger.Info("reservation created for order",
		zap.String("order_id", eventData.OrderID.String()),
	)

	return nil
}

