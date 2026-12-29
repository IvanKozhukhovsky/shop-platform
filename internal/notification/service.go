package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
)

const (
	maxRetries       = 5
	retryBackoffBase = time.Second
)

type Service struct {
	repo        *Repository
	logger      *zap.Logger
	metrics     *Metrics
	httpClient  *http.Client
	webhookURLs []string // Список URL для отправки webhook'ов
	pairs       []scope.Pair
	recipients  *Recipients
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, webhookURLs []string) *Service {
	return &Service{
		repo:        repo,
		logger:      logger,
		metrics:     metrics,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
		webhookURLs: webhookURLs,
		pairs:       []scope.Pair{{}},
	}
}

func NewScopedService(repo *Repository, logger *zap.Logger, metrics *Metrics, recipients *Recipients) *Service {
	s := NewService(repo, logger, metrics, nil)
	s.pairs = recipients.pairs
	s.recipients = recipients
	// Redirects must never forward a store's payload to another recipient.
	s.httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return s
}

func (s *Service) HandleEvent(ctx context.Context, event *kafka.Event) error {
	switch event.EventType {
	case "order.created", "order.confirmed", "order.failed", "order.cancelled":
	default:
		return nil
	}
	pair, err := scope.OrderEventPair(event.Topic, event.SchemaVersion, event.AggregateID, event.Data, s.pairs)
	if err != nil {
		return err
	}
	orderID, err := uuid.Parse(event.AggregateID)
	if err != nil || event.EventID == "" || event.OccurredAt.IsZero() {
		return errors.New("invalid notification event metadata")
	}
	if s.recipients != nil {
		id, err := uuid.Parse(event.EventID)
		if err != nil || id == uuid.Nil || id.String() != event.EventID {
			return errors.New("invalid notification event identifier")
		}
		if event.EventType != "order.created" {
			s.metrics.RecordNotification(event.EventType)
		}
		return s.repo.enqueueScoped(ctx, pair, event.EventType, id, orderID, event.Data, s.recipients.urls[pair])
	}
	if event.EventType == "order.created" {
		return nil
	}
	var payload map[string]any
	if err := json.Unmarshal(event.Data, &payload); err != nil {
		return err
	}
	s.metrics.RecordNotification(event.EventType)
	return s.repo.enqueue(ctx, event.EventType, event.EventID, orderID, payload, s.webhookURLs)
}

// ProcessOrderEvent acknowledges Kafka only after every recipient is durably queued.
func (s *Service) ProcessOrderEvent(ctx context.Context, eventType, eventID string, aggregateID uuid.UUID, payload map[string]interface{}) error {
	if s.recipients != nil {
		return errors.New("scoped notifications require a broker event")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return s.HandleEvent(ctx, &kafka.Event{SchemaVersion: 1, EventType: eventType, EventID: eventID,
		AggregateID: aggregateID.String(), OccurredAt: time.Now(), Data: data})
}

// logNotification логирует уведомление
func (s *Service) logNotification(delivery *Delivery) {
	var orderData OrderEventData
	// Пытаемся извлечь данные заказа из payload
	if dataBytes, err := json.Marshal(delivery.Payload); err == nil {
		if err := json.Unmarshal(dataBytes, &orderData); err != nil {
			s.logger.Warn("failed to unmarshal order data", zap.Error(err))
		}
	}

	switch delivery.EventType {
	case "order.confirmed":
		orderIDStr := ""
		if orderData.OrderID != (uuid.UUID{}) {
			orderIDStr = orderData.OrderID.String()
		}
		s.logger.Info("Order confirmed notification",
			zap.String("event_id", delivery.EventID),
			zap.String("order_id", orderIDStr),
			zap.Int("total_cents", orderData.TotalCents),
			zap.String("aggregate_id", delivery.AggregateID.String()),
		)
	case "order.failed", "order.cancelled":
		orderIDStr := ""
		if orderData.OrderID != (uuid.UUID{}) {
			orderIDStr = orderData.OrderID.String()
		}
		reason := "unknown"
		if orderData.Reason != nil {
			reason = *orderData.Reason
		}
		s.logger.Info("Order failure or cancellation notification",
			zap.String("event_type", delivery.EventType),
			zap.String("event_id", delivery.EventID),
			zap.String("order_id", orderIDStr),
			zap.String("reason", reason),
			zap.String("aggregate_id", delivery.AggregateID.String()),
		)
	default:
		s.logger.Info("Notification sent",
			zap.String("event_type", delivery.EventType),
			zap.String("event_id", delivery.EventID),
			zap.String("aggregate_id", delivery.AggregateID.String()),
		)
	}
}

// sendWebhook отправляет webhook
func (s *Service) sendWebhook(ctx context.Context, delivery *Delivery) error {
	if delivery.WebhookURL == nil || *delivery.WebhookURL == "" {
		return fmt.Errorf("webhook URL is not set")
	}

	payloadBytes, err := json.Marshal(delivery.Payload)
	if err != nil {
		s.metrics.RecordWebhookError()
		return fmt.Errorf("failed to marshal payload: %w", err)
	}
	// Rows queued before adoption can contain a scoped payload even though the
	// database marked them legacy. Never forward those to the legacy fan-out.
	pair, err := scope.OrderEventPair("orders.events", 1, delivery.AggregateID.String(), payloadBytes, s.pairs)
	if err != nil || pair != delivery.Pair || (s.recipients != nil && !slices.Contains(s.recipients.urls[pair], *delivery.WebhookURL)) {
		return errors.Join(errPermanentWebhook, errors.New("recipient no longer authorized for this order"))
	}

	req, err := http.NewRequestWithContext(ctx, "POST", *delivery.WebhookURL, bytes.NewBuffer(payloadBytes))
	if err != nil {
		s.metrics.RecordWebhookError()
		return errors.New("failed to create webhook request")
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-Type", delivery.EventType)
	req.Header.Set("X-Event-ID", delivery.EventID)
	req.Header.Set("Idempotency-Key", delivery.ID.String())
	req.Header.Set("X-Aggregate-ID", delivery.AggregateID.String())

	s.metrics.RecordWebhookCall()
	resp, err := s.httpClient.Do(req)
	if err != nil {
		s.metrics.RecordWebhookError()
		return errors.New("webhook request failed")
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			s.logger.Warn("failed to close webhook response body", zap.Error(closeErr))
		}
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		s.metrics.RecordWebhookError()
		err := fmt.Errorf("webhook returned non-2xx status: %d", resp.StatusCode)
		if resp.StatusCode >= 300 && resp.StatusCode < 500 &&
			resp.StatusCode != http.StatusRequestTimeout && resp.StatusCode != http.StatusTooManyRequests &&
			resp.StatusCode != http.StatusTooEarly {
			return errors.Join(errPermanentWebhook, err)
		}
		return err
	}

	return nil
}

var errPermanentWebhook = errors.New("webhook rejected request")

// RetryFailedDeliveries also processes newly queued and interrupted attempts.
// Never recreate the other deliveries when retrying a single recipient.
func (s *Service) RetryFailedDeliveries(ctx context.Context) error {
	for range 100 {
		delivery, err := s.repo.claim(ctx, s.pairs...)
		if err != nil || delivery == nil {
			return err
		}
		start := time.Now()
		if err := s.deliver(ctx, delivery); err != nil {
			return err
		}
		s.metrics.RecordDuration(time.Since(start))
	}
	return nil
}

func (s *Service) deliver(ctx context.Context, d *Delivery) error {
	var sendErr error
	if d.RetryCount >= maxRetries {
		// Also drain rows left at the limit by the previous retry worker.
		sendErr = errors.New("max retries exceeded")
		if d.LastError != nil {
			sendErr = errors.New(*d.LastError)
		}
	} else {
		if d.Status == DeliveryStatusFailed {
			d.RetryCount++
			s.metrics.RecordRetry()
		}
		switch d.Type {
		case DeliveryTypeEmail:
			s.logNotification(d)
		case DeliveryTypeWebhook:
			sendErr = s.sendWebhook(ctx, d)
		default:
			return fmt.Errorf("unsupported delivery type %q", d.Type)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	status, delay := nextAttempt(d.RetryCount, sendErr)
	var message *string
	if sendErr != nil {
		msg := sendErr.Error()
		message = &msg
	}
	if err := s.repo.complete(ctx, d, status, message, delay); err != nil {
		return err
	}
	if status == DeliveryStatusSent {
		s.metrics.RecordSent()
	} else {
		s.metrics.RecordFailed()
		s.logger.Warn("notification delivery failed", zap.String("delivery_id", d.ID.String()),
			zap.Int("retry_count", d.RetryCount), zap.Error(sendErr))
		if status == DeliveryStatusDeadLetter {
			s.metrics.RecordDeadLetter()
		}
	}
	return nil
}

func nextAttempt(retries int, err error) (DeliveryStatus, time.Duration) {
	if err == nil {
		return DeliveryStatusSent, 0
	}
	if retries >= maxRetries || errors.Is(err, errPermanentWebhook) {
		return DeliveryStatusDeadLetter, 0
	}
	return DeliveryStatusFailed, retryBackoffBase << max(0, retries)
}

// SendTestWebhook отправляет тестовый webhook (для REST API)
func (s *Service) SendTestWebhook(ctx context.Context, url string, payload map[string]interface{}) (success bool, statusCode int, err error) {
	if s.recipients != nil {
		return false, 0, errors.New("test webhooks disabled for scoped notifications")
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return false, 0, fmt.Errorf("failed to marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(payloadBytes))
	if err != nil {
		return false, 0, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false, 0, fmt.Errorf("failed to send webhook: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			s.logger.Warn("failed to close test webhook response body", zap.Error(closeErr))
		}
	}()

	statusCode = resp.StatusCode
	success = statusCode >= 200 && statusCode < 300

	if success {
		s.metrics.RecordWebhookCall()
	} else {
		s.metrics.RecordWebhookError()
	}

	return success, statusCode, nil
}
