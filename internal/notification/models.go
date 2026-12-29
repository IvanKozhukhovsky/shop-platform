package notification

import (
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

// DeliveryType тип доставки уведомления
type DeliveryType string

const (
	DeliveryTypeEmail   DeliveryType = "email"
	DeliveryTypeWebhook DeliveryType = "webhook"
)

// DeliveryStatus статус доставки
type DeliveryStatus string

const (
	DeliveryStatusPending    DeliveryStatus = "pending"
	DeliveryStatusSent       DeliveryStatus = "sent"
	DeliveryStatusFailed     DeliveryStatus = "failed"
	DeliveryStatusDeadLetter DeliveryStatus = "dead_letter"
)

// Delivery представляет запись о доставке уведомления
type Delivery struct {
	scope.Pair
	claimID     uuid.UUID
	ID          uuid.UUID              `json:"id"`
	Type        DeliveryType           `json:"type"`
	EventType   string                 `json:"event_type"`
	EventID     string                 `json:"event_id"`
	AggregateID uuid.UUID              `json:"aggregate_id"`
	Payload     map[string]interface{} `json:"payload"`
	Status      DeliveryStatus         `json:"status"`
	RetryCount  int                    `json:"retry_count"`
	LastError   *string                `json:"last_error,omitempty"`
	WebhookURL  *string                `json:"webhook_url,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	SentAt      *time.Time             `json:"sent_at,omitempty"`
}

// DeadLetterQueue запись в dead-letter queue
type DeadLetterQueue struct {
	scope.Pair
	ID              uuid.UUID              `json:"id"`
	DeliveryID      uuid.UUID              `json:"delivery_id"`
	OriginalPayload map[string]interface{} `json:"original_payload"`
	ErrorMessage    string                 `json:"error_message"`
	RetryCount      int                    `json:"retry_count"`
	CreatedAt       time.Time              `json:"created_at"`
}

// OrderEventData структура данных события заказа
type OrderEventData struct {
	OrderID    uuid.UUID            `json:"order_id"`
	UserID     *uuid.UUID           `json:"user_id,omitempty"`
	Items      []OrderItemEventData `json:"items,omitempty"`
	TotalCents int                  `json:"total_cents"`
	Status     string               `json:"status,omitempty"`
	Reason     *string              `json:"reason,omitempty"`
}

// OrderItemEventData элемент заказа в событии
type OrderItemEventData struct {
	ProductID  uuid.UUID `json:"product_id"`
	Qty        int       `json:"qty"`
	PriceCents *int      `json:"price_cents,omitempty"`
}

// WebhookTestRequest запрос на тестирование webhook
type WebhookTestRequest struct {
	URL     string                 `json:"url"`
	Payload map[string]interface{} `json:"payload"`
}

// WebhookTestResponse ответ на тестирование webhook
type WebhookTestResponse struct {
	Success    bool   `json:"success"`
	Message    string `json:"message"`
	StatusCode *int   `json:"status_code,omitempty"`
}

// ErrorResponse стандартный ответ с ошибкой
type ErrorResponse struct {
	Error string `json:"error"`
}
