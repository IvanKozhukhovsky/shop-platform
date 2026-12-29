// Package paymentv2 contains the wire types shared by the HTTP and event clients.
// The next action is deliberately separate from Data: it must never enter Kafka.
package paymentv2

import (
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

type Create struct {
	OwnerID           uuid.UUID `json:"owner_id,omitzero"`
	SavedInstrumentID uuid.UUID `json:"saved_instrument_id,omitzero"`
	ExternalOrderID   string    `json:"external_order_id"`
	PaymentID         uuid.UUID `json:"payment_id"`
	AmountMinor       int       `json:"amount_minor"`
	Currency          string    `json:"currency"`
	MethodID          string    `json:"method_id"`
	CaptureMode       string    `json:"capture_mode"`
	InstrumentToken   string    `json:"instrument_token,omitempty"`
}

type Data struct {
	scope.Pair
	ExternalOrderID     string    `json:"external_order_id"`
	PaymentID           uuid.UUID `json:"payment_id"`
	PaymentVersion      int64     `json:"payment_version"`
	OperationID         uuid.UUID `json:"operation_id"`
	Operation           string    `json:"operation"`
	OperationStatus     string    `json:"operation_status"`
	Status              string    `json:"status"`
	AmountMinor         int       `json:"amount_minor"`
	Currency            string    `json:"currency"`
	MethodID            string    `json:"method_id"`
	CaptureMode         string    `json:"capture_mode"`
	Reason              string    `json:"reason,omitempty"`
	RefundAmountMinor   int       `json:"refund_amount_minor,omitempty"`
	RefundedAmountMinor int       `json:"refunded_amount_minor,omitempty"`
}

type NextAction struct {
	Type         string    `json:"type"`
	ExpiresAt    time.Time `json:"expires_at"`
	ClientSecret string    `json:"client_secret,omitempty"`
	URL          string    `json:"url,omitempty"`
	Payload      string    `json:"payload,omitempty"`
}

type Payment struct {
	Data       Data        `json:"data"`
	NextAction *NextAction `json:"next_action,omitempty"`
}
