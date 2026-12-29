package kafka

import "testing"

func TestCheckoutTopicValidation(t *testing.T) {
	event, err := NewEvent("payment.captured", "payment-id", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if !validEnvelope("payments.events", event) || validEnvelope("inventory.events", event) || validEnvelope("orders.events", event) {
		t.Fatal("payment event accepted from an unrelated topic or rejected on its own topic")
	}
	event.SchemaVersion++
	if validEnvelope("payments.events", event) {
		t.Fatal("accepted an unsupported schema version")
	}
}
