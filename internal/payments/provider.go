package payments

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
)

// ProviderName identifies a payment service implementation (config + routing).
type ProviderName string

const (
	ProviderMock   ProviderName = "mock"
	ProviderStripe ProviderName = "stripe"
)

// ErrPaymentAuthorizationFailed is returned when the provider declines or fails authorization (maps to HTTP 402).
var ErrPaymentAuthorizationFailed = errors.New("payment authorization failed")

// ErrPaymentCaptureFailed maps to HTTP 402 for capture decline.
var ErrPaymentCaptureFailed = errors.New("payment capture failed")

// ErrPaymentRefundFailed maps to HTTP 402 for refund decline.
var ErrPaymentRefundFailed = errors.New("payment refund failed")

// ErrPaymentMethodRequired is returned when Stripe is configured but the client omitted payment_method.
var ErrPaymentMethodRequired = errors.New("payment_method is required")

// PaymentProvider abstracts authorize/capture/refund/void against a PSP.
type PaymentProvider interface {
	Name() ProviderName
	// ValidateInstrument is local. Discovery and validation must never initiate a payment.
	ValidateInstrument(method, mode, token string) bool

	Authorize(ctx context.Context, in *ProviderAuthorizeInput) (*ProviderResult, error)
	Capture(ctx context.Context, in *ProviderCaptureInput) (*ProviderResult, error)
	Refund(ctx context.Context, in *ProviderRefundInput) (*ProviderResult, error)
	Void(ctx context.Context, in *ProviderVoidInput) (*ProviderResult, error)
}

// OperationID is stable across retries, including recovery after a process crash.
type ProviderInput struct {
	OperationID          uuid.UUID
	InternalPaymentID    uuid.UUID
	OrderID              uuid.UUID
	AmountCents          int
	Currency             string
	MethodID             string
	CaptureMode          string
	PaymentMethod        string
	ProviderPaymentID    string
	legacyMethodForm     bool
	explicitRefundAmount bool
	customer             string // Resolved only by Payments for a saved instrument.
}

type ProviderAuthorizeInput = ProviderInput
type ProviderCaptureInput = ProviderInput
type ProviderRefundInput = ProviderInput
type ProviderVoidInput = ProviderInput

type ProviderResult struct {
	ProviderPaymentID string
	RefundID          string
	Status            PaymentStatus
	Expired           bool
	NextAction        *paymentv2.NextAction
	ClientSecret      string
	NextActionURL     string
}
