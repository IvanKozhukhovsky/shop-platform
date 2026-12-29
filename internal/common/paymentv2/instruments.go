package paymentv2

import (
	"time"

	"github.com/google/uuid"
)

// OwnerID is resolved by the calling service from its authenticated session.
type SetupInstrumentRequest struct {
	OwnerID  uuid.UUID `json:"owner_id"`
	Currency string    `json:"currency"`
	Consent  bool      `json:"consent"`
}

type SetupInstrumentResponse struct {
	SetupID      uuid.UUID `json:"setup_id"`
	ClientSecret string    `json:"client_secret"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type ConfirmInstrumentRequest struct {
	OwnerID uuid.UUID `json:"owner_id"`
	SetupID uuid.UUID `json:"setup_id"`
}

type ListInstrumentsRequest struct {
	OwnerID uuid.UUID `json:"owner_id"`
}

type DetachInstrumentRequest struct {
	OwnerID           uuid.UUID `json:"owner_id"`
	SavedInstrumentID uuid.UUID `json:"saved_instrument_id"`
}

type SavedInstrument struct {
	SavedInstrumentID uuid.UUID `json:"saved_instrument_id"`
	Brand             string    `json:"brand"`
	Last4             string    `json:"last4"`
	ExpMonth          int       `json:"exp_month"`
	ExpYear           int       `json:"exp_year"`
}

type SavedInstruments struct {
	Instruments []SavedInstrument `json:"instruments"`
}
