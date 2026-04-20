package payments

import (
	"time"

	"github.com/google/uuid"
)

// PaymentStatus represents payment status
type PaymentStatus string

const (
	PaymentStatusPending    PaymentStatus = "pending"
	PaymentStatusAuthorized PaymentStatus = "authorized"
	PaymentStatusCaptured   PaymentStatus = "captured"
	PaymentStatusFailed     PaymentStatus = "failed"
	PaymentStatusRefunded   PaymentStatus = "refunded"
	PaymentStatusVoided     PaymentStatus = "voided"
)

// Payment represents a payment record
type Payment struct {
	ID              uuid.UUID
	OrderID         uuid.UUID
	AmountCents     int
	Currency        string
	Status          PaymentStatus
	ProviderName    ProviderName
	TransactionID   string // PSP reference (e.g. Stripe PaymentIntent id)
	PaymentMethod   string // optional, provider-specific token/id from client
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// AuthorizeRequest represents request for payment authorization
type AuthorizeRequest struct {
	OrderID        uuid.UUID `json:"order_id"`
	AmountCents    int       `json:"amount_cents"`
	Currency       string    `json:"currency,omitempty"`
	PaymentMethod  string    `json:"payment_method,omitempty"` // e.g. Stripe pm_... when using Stripe
}

// AuthorizeResponse represents response for payment authorization
type AuthorizeResponse struct {
	PaymentID   uuid.UUID     `json:"payment_id"`
	OrderID     uuid.UUID     `json:"order_id"`
	AmountCents int           `json:"amount_cents"`
	Currency    string        `json:"currency"`
	Status      PaymentStatus `json:"status"`
}

// CaptureRequest represents request for payment capture
type CaptureRequest struct {
	PaymentID uuid.UUID `json:"payment_id"`
}

// CaptureResponse represents response for payment capture
type CaptureResponse struct {
	PaymentID   uuid.UUID     `json:"payment_id"`
	OrderID     uuid.UUID     `json:"order_id"`
	AmountCents int           `json:"amount_cents"`
	Status      PaymentStatus `json:"status"`
}

// RefundRequest represents request for payment refund
type RefundRequest struct {
	PaymentID uuid.UUID `json:"payment_id"`
}

// RefundResponse represents response for payment refund
type RefundResponse struct {
	PaymentID   uuid.UUID     `json:"payment_id"`
	OrderID     uuid.UUID     `json:"order_id"`
	AmountCents int           `json:"amount_cents"`
	Status      PaymentStatus `json:"status"`
}

// VoidRequest releases an authorized-but-not-captured hold (compensation step).
type VoidRequest struct {
	PaymentID uuid.UUID `json:"payment_id"`
}

// VoidResponse represents response for void
type VoidResponse struct {
	PaymentID   uuid.UUID     `json:"payment_id"`
	OrderID     uuid.UUID     `json:"order_id"`
	AmountCents int           `json:"amount_cents"`
	Status      PaymentStatus `json:"status"`
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// IdempotencyRecord represents a record for idempotency key
type IdempotencyRecord struct {
	Key            string
	ResponseStatus int
	ResponseBody   []byte
	CreatedAt      time.Time
	ExpiresAt      time.Time
}

// OutboxRecord represents an outbox record for event publishing
type OutboxRecord struct {
	ID          int64
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
	CreatedAt   time.Time
	ProcessedAt *time.Time
}
