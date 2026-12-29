// Package paymentscontract embeds the published event schemas for use by
// both ends of the Kafka transport.
package paymentscontract

import (
	"embed"
	"encoding/json"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed payment.schema.json event-v2.schema.json
var files embed.FS

type schemas struct {
	event, data *jsonschema.Schema
}

var compiled = sync.OnceValues(func() (schemas, error) {
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.AssertFormat()
	for _, file := range []string{"payment.schema.json", "event-v2.schema.json"} {
		b, err := files.ReadFile(file)
		if err != nil {
			return schemas{}, err
		}
		var doc any
		if err := json.Unmarshal(b, &doc); err != nil {
			return schemas{}, err
		}
		if err := c.AddResource("https://payments.invalid/"+file, doc); err != nil {
			return schemas{}, err
		}
	}
	event, err := c.Compile("https://payments.invalid/event-v2.schema.json")
	if err != nil {
		return schemas{}, err
	}
	data, err := c.Compile("https://payments.invalid/payment.schema.json")
	return schemas{event, data}, err
})

// ValidEventV2 checks the original bytes before any unknown fields are dropped.
// Validation diagnostics may contain rejected data and must not be logged.
func ValidEventV2(raw []byte) bool {
	schema, err := compiled()
	var event map[string]any
	return err == nil && json.Unmarshal(raw, &event) == nil && schema.event.Validate(event) == nil && validRefund(event["data"])
}

// ValidDataV2 checks the data object shared by HTTP responses and events.
func ValidDataV2(raw []byte) bool {
	schema, err := compiled()
	var data any
	return err == nil && json.Unmarshal(raw, &data) == nil && schema.data.Validate(data) == nil && validRefund(data)
}

// JSON Schema validates the individual money fields. Enforce the relations
// as well, before an HTTP response or broker message can update a shop.
func validRefund(value any) bool {
	data, ok := value.(map[string]any)
	if !ok {
		return false
	}
	part, exists := data["refund_amount_minor"].(float64)
	if !exists {
		return true
	}
	total, ok := data["amount_minor"].(float64)
	if !ok || part > total {
		return false
	}
	paid, exists := data["refunded_amount_minor"].(float64)
	if !exists {
		paid = 0
	}
	if paid > total {
		return false
	}
	if data["operation_status"] == "succeeded" {
		return paid >= part && (data["status"] == "refunded") == (paid == total)
	}
	return part <= total-paid
}
