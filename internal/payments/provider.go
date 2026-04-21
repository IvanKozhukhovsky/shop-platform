package payments

import (
	"context"
	"errors"

	"github.com/google/uuid"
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

	Authorize(ctx context.Context, in *ProviderAuthorizeInput) (*ProviderAuthorizeResult, error)
	Capture(ctx context.Context, in *ProviderCaptureInput) error
	Refund(ctx context.Context, in *ProviderRefundInput) error
	Void(ctx context.Context, in *ProviderVoidInput) error
}

// ProviderAuthorizeInput is passed to the PSP after the internal payment row exists.
type ProviderAuthorizeInput struct {
	InternalPaymentID uuid.UUID
	OrderID           uuid.UUID
	AmountCents       int
	Currency          string
	// PaymentMethod is provider-specific (e.g. Stripe PaymentMethod id pm_...).
	PaymentMethod string
}

// ProviderAuthorizeResult carries the provider-side reference stored in transaction_id.
type ProviderAuthorizeResult struct {
	ProviderPaymentID string
}

type ProviderCaptureInput struct {
	InternalPaymentID uuid.UUID
	ProviderPaymentID string
	AmountCents       int
	Currency          string
}

type ProviderRefundInput struct {
	InternalPaymentID uuid.UUID
	ProviderPaymentID string
	AmountCents       int
	Currency          string
}

type ProviderVoidInput struct {
	InternalPaymentID uuid.UUID
	ProviderPaymentID string
}
