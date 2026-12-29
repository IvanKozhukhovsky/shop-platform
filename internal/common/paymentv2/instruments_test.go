package paymentv2

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestCreateWithoutSavedInstrumentKeepsRequestFingerprint(t *testing.T) {
	// The operation journal fingerprints the typed JSON, including field
	// order. An upgrade must not change the hash for a one-use token.
	in := Create{
		ExternalOrderID: "existing", PaymentID: uuid.MustParse("00000001-0000-4000-8000-000000000001"),
		AmountMinor: 1250, Currency: "EUR", MethodID: "card", CaptureMode: "manual", InstrumentToken: "pm_test",
	}
	const previous = `{"external_order_id":"existing","payment_id":"00000001-0000-4000-8000-000000000001","amount_minor":1250,"currency":"EUR","method_id":"card","capture_mode":"manual","instrument_token":"pm_test"}`
	body, err := json.Marshal(in)
	if err != nil || string(body) != previous {
		t.Fatal("ordinary create request changed after adding saved instruments")
	}
}
