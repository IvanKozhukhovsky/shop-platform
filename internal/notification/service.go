package notification

import (
	"bytes"
	"context"
	"encoding/json"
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

// ProcessOrderEvent обрабатывает событие заказа и создает уведомления
func (s *Service) ProcessOrderEvent(ctx context.Context, eventType, eventID string, aggregateID uuid.UUID, payload map[string]interface{}) error {
	s.metrics.RecordNotification(eventType)
	start := time.Now()

	deliveryID := uuid.New()
	delivery := &Delivery{
		ID:          deliveryID,
		Type:        DeliveryTypeEmail, // По умолчанию email
		EventType:   eventType,
		EventID:     eventID,
		AggregateID: aggregateID,
		Payload:     payload,
		Status:      DeliveryStatusPending,
		RetryCount:  0,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}

	// Сохраняем в БД
	if err := s.repo.CreateDelivery(ctx, delivery); err != nil {
		s.logger.Error("failed to create delivery", zap.Error(err))
		return err
	}

	// Обрабатываем уведомление
	err := s.sendNotification(ctx, delivery)
	s.metrics.RecordDuration(time.Since(start))

	if err != nil {
		s.logger.Error("failed to send notification",
			zap.String("event_type", eventType),
			zap.String("event_id", eventID),
			zap.Error(err),
		)
		s.metrics.RecordFailed()
		return err
	}

	s.metrics.RecordSent()
	return nil
}

// sendNotification отправляет уведомление (логирование + webhook)
func (s *Service) sendNotification(ctx context.Context, delivery *Delivery) error {
	// 1. Логирование (всегда успешно)
	s.logNotification(delivery)

	// 2. Отправка webhook (если указаны URL)
	if len(s.webhookURLs) > 0 {
		for _, url := range s.webhookURLs {
			webhookDelivery := *delivery
			webhookDelivery.Type = DeliveryTypeWebhook
			webhookDelivery.ID = uuid.New() // Новый ID для каждого webhook
			webhookURL := url
			webhookDelivery.WebhookURL = &webhookURL

			if err := s.repo.CreateDelivery(ctx, &webhookDelivery); err != nil {
				s.logger.Warn("failed to create webhook delivery record", zap.Error(err))
				continue
			}

			if err := s.sendWebhook(ctx, &webhookDelivery); err != nil {
				s.logger.Warn("failed to send webhook",
					zap.String("url", url),
					zap.Error(err),
				)
				// Обновляем статус в БД
				errorMsg := err.Error()
				if updErr := s.repo.UpdateDeliveryStatus(ctx, webhookDelivery.ID, DeliveryStatusFailed, &errorMsg); updErr != nil {
					s.logger.Error("failed to update webhook delivery status to failed",
						zap.String("delivery_id", webhookDelivery.ID.String()),
						zap.Error(updErr),
					)
				}
				continue
			}

			// Успешная отправка
			if updErr := s.repo.UpdateDeliveryStatus(ctx, webhookDelivery.ID, DeliveryStatusSent, nil); updErr != nil {
				s.logger.Error("failed to update webhook delivery status to sent",
					zap.String("delivery_id", webhookDelivery.ID.String()),
					zap.Error(updErr),
				)
			}
		}
	}

	// Обновляем статус основного уведомления
	return s.repo.UpdateDeliveryStatus(ctx, delivery.ID, DeliveryStatusSent, nil)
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
	case "order.failed":
		orderIDStr := ""
		if orderData.OrderID != (uuid.UUID{}) {
			orderIDStr = orderData.OrderID.String()
		}
		reason := "unknown"
		if orderData.Reason != nil {
			reason = *orderData.Reason
		}
		s.logger.Info("Order failed notification",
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
		return fmt.Errorf("webhook returned non-2xx status: %d", resp.StatusCode)
	}

	return nil
}

// RetryFailedDeliveries повторяет попытки отправки для failed доставок
func (s *Service) RetryFailedDeliveries(ctx context.Context) error {
	deliveries, err := s.repo.GetPendingDeliveries(ctx, 100)
	if err != nil {
		return err
	}

	for _, delivery := range deliveries {
		if delivery.RetryCount >= maxRetries {
			// Перемещаем в dead-letter queue
			errorMsg := "max retries exceeded"
			if delivery.LastError != nil {
				errorMsg = *delivery.LastError
			}

			if err := s.repo.AddToDeadLetterQueue(ctx, delivery.ID, delivery.Payload, errorMsg, delivery.RetryCount); err != nil {
				s.logger.Error("failed to add to dead letter queue", zap.Error(err))
				continue
			}

			if updErr := s.repo.UpdateDeliveryStatus(ctx, delivery.ID, DeliveryStatusDeadLetter, &errorMsg); updErr != nil {
				s.logger.Error("failed to update delivery status to dead_letter",
					zap.String("delivery_id", delivery.ID.String()),
					zap.Error(updErr),
				)
			}
			s.metrics.RecordDeadLetter()
			continue
		}

		// Экспоненциальная задержка без потенциального переполнения при сдвиге.
		backoff := retryBackoffBase
		for i := 0; i < delivery.RetryCount && i < 10; i++ {
			backoff *= 2
		}
		time.Sleep(backoff)

		s.metrics.RecordRetry()
		if incErr := s.repo.IncrementRetryCount(ctx, delivery.ID, "retrying"); incErr != nil {
			s.logger.Error("failed to increment retry count",
				zap.String("delivery_id", delivery.ID.String()),
				zap.Error(incErr),
			)
		}

		err := s.sendNotification(ctx, delivery)
		if err != nil {
			errorMsg := err.Error()
			if updErr := s.repo.UpdateDeliveryStatus(ctx, delivery.ID, DeliveryStatusFailed, &errorMsg); updErr != nil {
				s.logger.Error("failed to update delivery status to failed",
					zap.String("delivery_id", delivery.ID.String()),
					zap.Error(updErr),
				)
			}
			s.logger.Warn("retry failed",
				zap.String("delivery_id", delivery.ID.String()),
				zap.Int("retry_count", delivery.RetryCount+1),
				zap.Error(err),
			)
		}
	}

	return nil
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
