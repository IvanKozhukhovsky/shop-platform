package kafka

import (
	"encoding/json"
	"os"
	"strings"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common/scope"
)

const paymentsTopic = "payments.events"

// Bind each event to its broker topic, independently of untrusted headers.
// An inventory publisher must never be able to confirm a payment.
func validEnvelope(topic string, event *Event) bool {
	if event.EventID == "" || event.AggregateID == "" || event.OccurredAt.IsZero() {
		return false
	}
	if event.SchemaVersion == 2 {
		var data struct {
			scope.Pair
			PaymentID string `json:"payment_id"`
		}
		return strings.HasPrefix(event.EventType, "payment.") &&
			json.Unmarshal(event.Data, &data) == nil && data.Valid() &&
			topic == data.Topic(paymentsTopic) && data.PaymentID == event.AggregateID
	}
	if event.SchemaVersion != 1 {
		return false
	}
	switch topic {
	case "orders.events":
		return strings.HasPrefix(event.EventType, "order.")
	case "inventory.events":
		return strings.HasPrefix(event.EventType, "inventory.")
	case paymentsTopic:
		return strings.HasPrefix(event.EventType, "payment.")
	default:
		// Preserve custom catalog topics, but reserve the payment namespace.
		return !strings.HasPrefix(topic, paymentsTopic+".") && !strings.HasPrefix(event.EventType, "payment.")
	}
}

func validRecord(topic, key string, raw []byte, event *Event) bool {
	return validEnvelope(topic, event) && (event.SchemaVersion != 2 ||
		key == event.AggregateID && paymentscontract.ValidEventV2(raw))
}

func validPublication(topic string, raw []byte, event *Event) bool {
	// A legacy deployment may explicitly redirect its outgoing v1 stream.
	// This does not authorize consumers to accept payments on arbitrary topics.
	if event.SchemaVersion == 1 && strings.HasPrefix(event.EventType, "payment.") &&
		topic != "" && topic == os.Getenv("KAFKA_TOPIC") && topic != "orders.events" &&
		topic != "inventory.events" && topic != "catalog.events" && !strings.HasPrefix(topic, paymentsTopic+".") {
		return validEnvelope(paymentsTopic, event)
	}
	return validRecord(topic, event.AggregateID, raw, event)
}
