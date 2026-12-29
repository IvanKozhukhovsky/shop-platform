package kafka

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func paymentExample(t *testing.T) Event {
	t.Helper()
	b, err := os.ReadFile("../../../docs/contracts/payments/examples/card.json")
	if err != nil {
		t.Fatal(err)
	}
	var steps []struct{ Event Event }
	if err := json.Unmarshal(b, &steps); err != nil {
		t.Fatal(err)
	}
	event := steps[1].Event // payment.captured
	var data bytes.Buffer
	if err := json.Compact(&data, event.Data); err != nil {
		t.Fatal(err)
	}
	event.Data = data.Bytes()
	return event
}

const cardTopic = "payments.events.v2.00000001-0000-4000-8000-000000000001.00000002-0000-4000-8000-000000000001"

func TestLegacyPublication(t *testing.T) {
	t.Setenv("KAFKA_TOPIC", "shop-a.legacy")
	for _, name := range []string{"order.created", "catalog.changed", "inventory.reserved", "payment.authorized"} {
		event, err := NewEvent(name, "legacy-id", nil, "")
		if err != nil || !validPublication("shop-a.legacy", nil, event) {
			t.Fatalf("legacy stream rejected %q: %v", name, err)
		}
		if validPublication(cardTopic, nil, event) {
			t.Fatalf("routed v1 %q onto the scoped stream", name)
		}
	}
	event, err := NewEvent("payment.captured", "legacy-id", nil, "")
	if err != nil || validEnvelope("shop-a.legacy", event) {
		t.Fatal("outgoing topic authorized an unknown source")
	}
	for _, reserved := range []string{"inventory.events", "orders.events", "catalog.events", cardTopic} {
		t.Setenv("KAFKA_TOPIC", reserved)
		if validPublication(reserved, nil, event) {
			t.Fatalf("reserved topic %q allowed an unrelated publisher", reserved)
		}
	}
}

func TestPaymentRecord(t *testing.T) {
	event := paymentExample(t)
	event.Topic = "not part of payload"
	raw, err := event.ToJSON()
	if err != nil || bytes.Contains(raw, []byte(event.Topic)) || !validRecord(cardTopic, event.AggregateID, raw, &event) {
		t.Fatalf("expected the published contract on the pair's own topic: %v", err)
	}
	otherShop := strings.TrimSuffix(cardTopic, "1") + "2"
	otherApp := strings.Replace(cardTopic, "00000001-", "00000009-", 1)
	for _, topic := range []string{"inventory.events", "orders.events", "unknown", paymentsTopic,
		otherApp, otherShop, cardTopic + ".other", cardTopic + ".orders-service.dlq"} {
		// No broker is configured: rejection must occur before transport.
		if err := (&Producer{}).PublishEvent(t.Context(), topic, &event); err == nil {
			t.Errorf("producer permitted %q", topic)
		}
	}
	if validRecord(cardTopic, "another-payment", raw, &event) {
		t.Fatal("accepted a partition key different from the active payment")
	}
	for _, tc := range []struct{ from, to string }{
		{`"schema_version":2`, `"schema_version":1`},
		{`"schema_version":2`, `"schema_version":3`},
		{`"payment.captured"`, `"payment.authorized"`},
		{`"payment.captured"`, `"order.confirmed"`},
		{`"aggregate_id":"00000003`, `"aggregate_id":"00000008`},
		{`"payment_id":"00000003`, `"payment_id":"00000008`},
		{`"data":{`, `"data":{"client_secret":"unsafe",`},
		{`"data":{`, `"topic":"injected","data":{`},
	} {
		t.Run(tc.to, func(t *testing.T) {
			bad := bytes.Replace(raw, []byte(tc.from), []byte(tc.to), 1)
			var received Event
			if err := json.Unmarshal(bad, &received); err != nil || bytes.Equal(raw, bad) {
				t.Fatalf("invalid fixture: %v", err)
			}
			if validRecord(cardTopic, received.AggregateID, bad, &received) {
				t.Error("invalid event reached the consumer")
			}
		})
	}
	legacy, err := NewEvent("payment.captured", event.AggregateID, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if validEnvelope("untrusted", legacy) || validEnvelope(cardTopic, legacy) {
		t.Fatal("legacy payment accepted on an unrelated topic")
	}
}
