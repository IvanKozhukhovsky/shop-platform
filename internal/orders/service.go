package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"shop-platform/internal/common/kafka"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

func isNonRetryableDownstreamStatus(code int) bool {
	// Treat most 4xx as non-retryable to avoid poisoning Kafka partitions.
	// Keep 408/429 retryable.
	return code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests
}

// PaymentClient interface for calling payments service
type PaymentClient interface {
	AuthorizePayment(ctx context.Context, orderID uuid.UUID, amountCents int) (paymentID uuid.UUID, err error)
	CapturePayment(ctx context.Context, paymentID uuid.UUID, amountCents int) error
	RefundPayment(ctx context.Context, paymentID uuid.UUID, amountCents int) error
	VoidPayment(ctx context.Context, paymentID uuid.UUID) error
}

// CatalogClient interface for calling catalog service
type CatalogClient interface {
	GetProductPrice(ctx context.Context, productID uuid.UUID) (int, error)
}

// Service handles business logic for orders
type Service struct {
	repo          *Repository
	logger        *zap.Logger
	metrics       *Metrics
	paymentClient PaymentClient
	catalogClient CatalogClient
}

// NewService creates a new orders service
func NewService(
	repo *Repository,
	logger *zap.Logger,
	metrics *Metrics,
	paymentClient PaymentClient,
	catalogClient CatalogClient,
) *Service {
	return &Service{
		repo:          repo,
		logger:        logger,
		metrics:       metrics,
		paymentClient: paymentClient,
		catalogClient: catalogClient,
	}
}

// CreateOrder creates a new order
func (s *Service) CreateOrder(ctx context.Context, userID uuid.UUID, req *CreateOrderRequest) (*Order, error) {
	orderID := uuid.New()
	totalCents := 0
	items := make([]OrderItem, len(req.Items))

	// Calculate total and fetch prices
	for i, itemReq := range req.Items {
		priceCents, err := s.catalogClient.GetProductPrice(ctx, itemReq.ProductID)
		if err != nil {
			return nil, fmt.Errorf("failed to get product price: %w", err)
		}

		items[i] = OrderItem{
			OrderID:    orderID,
			ProductID:  itemReq.ProductID,
			Qty:        itemReq.Qty,
			PriceCents: priceCents,
		}
		totalCents += priceCents * itemReq.Qty
	}

	now := time.Now()
	order := &Order{
		ID:         orderID,
		UserID:     userID,
		Status:     OrderStatusPending,
		TotalCents: totalCents,
		Items:      items,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	// Prepare event data
	eventData := map[string]interface{}{
		"order_id":    orderID.String(),
		"user_id":     userID.String(),
		"total_cents": totalCents,
		"items":       req.Items,
	}

	// Create order with outbox event in transaction
	if err := s.repo.CreateOrderWithOutbox(ctx, order, "order.created", eventData); err != nil {
		return nil, fmt.Errorf("failed to create order: %w", err)
	}

	s.metrics.RecordOrderCreated()
	s.logger.Info("order created",
		zap.String("order_id", orderID.String()),
		zap.String("user_id", userID.String()),
		zap.Int("total_cents", totalCents),
	)

	return order, nil
}

// GetOrder retrieves an order by ID
func (s *Service) GetOrder(ctx context.Context, orderID uuid.UUID) (*Order, error) {
	order, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		return nil, err
	}
	return order, nil
}

// CancelOrder cancels an order
func (s *Service) CancelOrder(ctx context.Context, orderID uuid.UUID) error {
	order, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		return err
	}

	if order.LatestPaymentID != uuid.Nil {
		switch order.Status {
		case OrderStatusConfirmed:
			if err := s.paymentClient.RefundPayment(ctx, order.LatestPaymentID, order.TotalCents); err != nil {
				s.logger.Error("failed to refund payment",
					zap.String("order_id", orderID.String()),
					zap.String("payment_id", order.LatestPaymentID.String()),
					zap.Error(err),
				)
			}
		case OrderStatusPending:
			// Authorized hold but not yet captured — void instead of refund
			if err := s.paymentClient.VoidPayment(ctx, order.LatestPaymentID); err != nil {
				s.logger.Error("failed to void authorized payment",
					zap.String("order_id", orderID.String()),
					zap.String("payment_id", order.LatestPaymentID.String()),
					zap.Error(err),
				)
			}
		}
	}

	// Update status and publish event
	cancelPayload := map[string]interface{}{
		"order_id": orderID.String(),
		"reason":   "user_cancelled",
	}

	if err := s.repo.UpdateOrderStatusWithOutbox(ctx, orderID, OrderStatusCancelled, "order.cancelled", cancelPayload); err != nil {
		return fmt.Errorf("failed to cancel order: %w", err)
	}

	s.metrics.RecordOrderCancelled()
	s.logger.Info("order cancelled", zap.String("order_id", orderID.String()))

	return nil
}

// HandleInventoryReserved handles inventory.reserved event
func (s *Service) HandleInventoryReserved(ctx context.Context, event *kafka.Event) error {
	var eventData map[string]interface{}
	if err := json.Unmarshal(event.Data, &eventData); err != nil {
		return fmt.Errorf("failed to unmarshal event data: %w", err)
	}

	orderIDStr, ok := eventData["order_id"].(string)
	if !ok {
		return fmt.Errorf("order_id not found in event data")
	}

	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		return fmt.Errorf("invalid order_id: %w", err)
	}

	order, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		return fmt.Errorf("failed to get order: %w", err)
	}

	if order.Status != OrderStatusPending {
		s.logger.Warn("order is not in pending status",
			zap.String("order_id", orderID.String()),
			zap.String("status", string(order.Status)),
		)
		return nil
	}

	// Authorize payment; store payment_id for capture/refund
	paymentID, err := s.paymentClient.AuthorizePayment(ctx, orderID, order.TotalCents)
	if err != nil {
		s.logger.Error("failed to authorize payment",
			zap.String("order_id", orderID.String()),
			zap.Error(err),
		)
		payload := map[string]interface{}{
			"order_id": orderID.String(),
			"reason":   "payment_authorization_failed",
		}
		if updateErr := s.repo.UpdateOrderStatusWithOutbox(ctx, orderID, OrderStatusFailed, "order.failed", payload); updateErr != nil {
			return fmt.Errorf("failed to update order status: %w", updateErr)
		}
		s.metrics.RecordOrderFailed()
		// If payments returned a non-retryable 4xx (e.g. 402), don't poison the Kafka partition.
		var httpErr *HTTPStatusError
		if errors.As(err, &httpErr) && isNonRetryableDownstreamStatus(httpErr.StatusCode) {
			s.logger.Warn("authorize payment returned non-retryable response; order marked failed",
				zap.String("order_id", orderID.String()),
				zap.Int("status_code", httpErr.StatusCode),
				zap.ByteString("response_body", httpErr.Body),
			)
			return nil
		}
		return err
	}

	if err := s.repo.SetOrderPaymentID(ctx, orderID, paymentID); err != nil {
		s.logger.Error("failed to save payment_id for order",
			zap.String("order_id", orderID.String()),
			zap.String("payment_id", paymentID.String()),
			zap.Error(err),
		)
		return fmt.Errorf("failed to save payment_id: %w", err)
	}

	s.logger.Info("payment authorized",
		zap.String("order_id", orderID.String()),
		zap.String("payment_id", paymentID.String()),
	)

	return nil
}

// HandleInventoryInsufficient handles inventory.insufficient event
func (s *Service) HandleInventoryInsufficient(ctx context.Context, event *kafka.Event) error {
	var eventData map[string]interface{}
	if err := json.Unmarshal(event.Data, &eventData); err != nil {
		return fmt.Errorf("failed to unmarshal event data: %w", err)
	}

	orderIDStr, ok := eventData["order_id"].(string)
	if !ok {
		return fmt.Errorf("order_id not found in event data")
	}

	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		return fmt.Errorf("invalid order_id: %w", err)
	}

	// Mark order as failed
	payload := map[string]interface{}{
		"order_id": orderID.String(),
		"reason":   "insufficient_stock",
	}

	if err := s.repo.UpdateOrderStatusWithOutbox(ctx, orderID, OrderStatusFailed, "order.failed", payload); err != nil {
		return fmt.Errorf("failed to update order status: %w", err)
	}

	s.metrics.RecordOrderFailed()
	s.logger.Info("order failed due to insufficient stock",
		zap.String("order_id", orderID.String()),
	)

	return nil
}

// HandlePaymentAuthorized handles payment.authorized event
func (s *Service) HandlePaymentAuthorized(ctx context.Context, event *kafka.Event) error {
	var eventData map[string]interface{}
	if err := json.Unmarshal(event.Data, &eventData); err != nil {
		return fmt.Errorf("failed to unmarshal event data: %w", err)
	}

	orderIDStr, ok := eventData["order_id"].(string)
	if !ok {
		return fmt.Errorf("order_id not found in event data")
	}

	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		return fmt.Errorf("invalid order_id: %w", err)
	}

	order, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		return fmt.Errorf("failed to get order: %w", err)
	}

	// Capture payment by payment_id
	if order.LatestPaymentID == uuid.Nil {
		return fmt.Errorf("order has no payment_id for capture")
	}
	if err := s.paymentClient.CapturePayment(ctx, order.LatestPaymentID, order.TotalCents); err != nil {
		// Capture can fail with 4xx (e.g. 402) as a business outcome; payments will emit payment.failed.
		// Do not block the partition: allow processing of subsequent payment.failed/payment.captured events.
		var httpErr *HTTPStatusError
		if errors.As(err, &httpErr) && isNonRetryableDownstreamStatus(httpErr.StatusCode) {
			s.logger.Warn("capture returned non-retryable response; waiting for payment.failed/payment.captured event",
				zap.String("order_id", orderID.String()),
				zap.String("payment_id", order.LatestPaymentID.String()),
				zap.Int("status_code", httpErr.StatusCode),
				zap.ByteString("response_body", httpErr.Body),
			)
			return nil
		}

		s.logger.Error("failed to capture payment",
			zap.String("order_id", orderID.String()),
			zap.String("payment_id", order.LatestPaymentID.String()),
			zap.Error(err),
		)
		return err
	}

	s.logger.Info("payment captured",
		zap.String("order_id", orderID.String()),
		zap.String("payment_id", order.LatestPaymentID.String()),
	)

	return nil
}

// HandlePaymentCaptured handles payment.captured event
func (s *Service) HandlePaymentCaptured(ctx context.Context, event *kafka.Event) error {
	var eventData map[string]interface{}
	if err := json.Unmarshal(event.Data, &eventData); err != nil {
		return fmt.Errorf("failed to unmarshal event data: %w", err)
	}

	orderIDStr, ok := eventData["order_id"].(string)
	if !ok {
		return fmt.Errorf("order_id not found in event data")
	}

	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		return fmt.Errorf("invalid order_id: %w", err)
	}

	// Confirm order
	payload := map[string]interface{}{
		"order_id": orderID.String(),
	}

	if err := s.repo.UpdateOrderStatusWithOutbox(ctx, orderID, OrderStatusConfirmed, "order.confirmed", payload); err != nil {
		return fmt.Errorf("failed to confirm order: %w", err)
	}

	s.metrics.RecordOrderConfirmed()
	s.logger.Info("order confirmed",
		zap.String("order_id", orderID.String()),
	)

	return nil
}

// HandlePaymentFailed handles payment.failed event
func (s *Service) HandlePaymentFailed(ctx context.Context, event *kafka.Event) error {
	var eventData map[string]interface{}
	if err := json.Unmarshal(event.Data, &eventData); err != nil {
		return fmt.Errorf("failed to unmarshal event data: %w", err)
	}

	orderIDStr, ok := eventData["order_id"].(string)
	if !ok {
		return fmt.Errorf("order_id not found in event data")
	}

	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		return fmt.Errorf("invalid order_id: %w", err)
	}

	// Mark order as failed
	payload := map[string]interface{}{
		"order_id": orderID.String(),
		"reason":   "payment_failed",
	}

	if err := s.repo.UpdateOrderStatusWithOutbox(ctx, orderID, OrderStatusFailed, "order.failed", payload); err != nil {
		return fmt.Errorf("failed to update order status: %w", err)
	}

	s.metrics.RecordOrderFailed()
	s.logger.Info("order failed due to payment failure",
		zap.String("order_id", orderID.String()),
	)

	return nil
}

// HandleEvent routes events to appropriate handlers
func (s *Service) HandleEvent(ctx context.Context, event *kafka.Event) error {
	switch event.EventType {
	case "inventory.reserved":
		return s.HandleInventoryReserved(ctx, event)
	case "inventory.insufficient":
		return s.HandleInventoryInsufficient(ctx, event)
	case "payment.authorized":
		return s.HandlePaymentAuthorized(ctx, event)
	case "payment.captured":
		return s.HandlePaymentCaptured(ctx, event)
	case "payment.failed":
		return s.HandlePaymentFailed(ctx, event)
	default:
		s.logger.Debug("unhandled event type",
			zap.String("event_type", event.EventType),
		)
		return nil
	}
}
