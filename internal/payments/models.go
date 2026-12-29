package payments

import (
	"time"

	"shop-platform/internal/common/scope"

	"github.com/google/uuid"
)

// PaymentStatus represents payment status
type PaymentStatus string

const (
	PaymentStatusRequiresAction PaymentStatus = "requires_action"
	PaymentStatusProcessing     PaymentStatus = "processing"
	PaymentStatusRefundPending  PaymentStatus = "refund_pending"
	PaymentStatusPending        PaymentStatus = "pending"
	PaymentStatusAuthorized     PaymentStatus = "authorized"
	PaymentStatusCaptured       PaymentStatus = "captured"
	PaymentStatusFailed         PaymentStatus = "failed"
	PaymentStatusRefunded       PaymentStatus = "refunded"
	PaymentStatusVoided         PaymentStatus = "voided"
)

// Payment represents a payment record
type Payment struct {
	scope.Pair
	ConnectionID                           uuid.UUID
	AccountID                              string
	ExternalOrderID, MethodID, CaptureMode string
	Version                                int64
	LastOperationID                        uuid.UUID
	ID                                     uuid.UUID
	OrderID                                uuid.UUID
	AmountCents                            int
	Currency                               string
	Status                                 PaymentStatus
	ProviderName                           ProviderName
	TransactionID                          string // PSP reference (e.g. Stripe PaymentIntent id)
	RefundID                               string
	RefundKeyHash                          string
	PaymentMethod                          string // optional, provider-specific token/id from client
	CreatedAt                              time.Time
	UpdatedAt                              time.Time
}

// AuthorizeRequest represents request for payment authorization
type AuthorizeRequest struct {
	PaymentID     uuid.UUID `json:"payment_id,omitempty"`
	OrderID       uuid.UUID `json:"order_id"`
	AmountCents   int       `json:"amount_cents"`
	Currency      string    `json:"currency,omitempty"`
	PaymentMethod string    `json:"payment_method,omitempty"` // e.g. Stripe pm_... when using Stripe
}

// A client secret is returned only to the calling service for an active challenge.
type PaymentResponse struct {
	PaymentID     uuid.UUID     `json:"payment_id"`
	OrderID       uuid.UUID     `json:"order_id"`
	AmountCents   int           `json:"amount_cents"`
	Currency      string        `json:"currency"`
	Status        PaymentStatus `json:"status"`
	ClientSecret  string        `json:"client_secret,omitempty"`
	NextActionURL string        `json:"next_action_url,omitempty"`
}

type AuthorizeResponse = PaymentResponse
type CaptureResponse = PaymentResponse
type RefundResponse = PaymentResponse
type VoidResponse = PaymentResponse

type CaptureRequest struct {
	PaymentID uuid.UUID `json:"payment_id"`
}
type RefundRequest = CaptureRequest
type VoidRequest = CaptureRequest

type ErrorResponse struct {
	Error  string        `json:"error"`
	Status PaymentStatus `json:"status,omitempty"`
}

// OutboxRecord represents an outbox record for event publishing
type OutboxRecord struct {
	scope.Pair
	EventID     uuid.UUID
	ID          int64
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
	CreatedAt   time.Time
	ProcessedAt *time.Time
}
