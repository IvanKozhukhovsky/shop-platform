package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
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
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, webhookURLs []string) *Service {
	return &Service{
		repo:        repo,
		logger:      logger,
		metrics:     metrics,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
		webhookURLs: webhookURLs,
	}
}

// ProcessOrderEvent acknowledges Kafka only after every recipient is durably queued.
func (s *Service) ProcessOrderEvent(ctx context.Context, eventType, eventID string, aggregateID uuid.UUID, payload map[string]interface{}) error {
	if eventID == "" || aggregateID == uuid.Nil {
		return errors.New("notification requires event_id and aggregate_id")
	}
	s.metrics.RecordNotification(eventType)
	return s.repo.enqueue(ctx, eventType, eventID, aggregateID, payload, s.webhookURLs)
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

	s.metrics.RecordWebhookCall()

	payloadBytes, err := json.Marshal(delivery.Payload)
	if err != nil {
		s.metrics.RecordWebhookError()
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", *delivery.WebhookURL, bytes.NewBuffer(payloadBytes))
	if err != nil {
		s.metrics.RecordWebhookError()
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-Type", delivery.EventType)
	req.Header.Set("X-Event-ID", delivery.EventID)
	req.Header.Set("Idempotency-Key", delivery.ID.String())
	req.Header.Set("X-Aggregate-ID", delivery.AggregateID.String())

	resp, err := s.httpClient.Do(req)
	if err != nil {
		s.metrics.RecordWebhookError()
		return fmt.Errorf("failed to send webhook: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			s.logger.Warn("failed to close webhook response body", zap.Error(closeErr))
		}
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		s.metrics.RecordWebhookError()
		err := fmt.Errorf("webhook returned non-2xx status: %d", resp.StatusCode)
		if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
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
		delivery, err := s.repo.claim(ctx)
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
