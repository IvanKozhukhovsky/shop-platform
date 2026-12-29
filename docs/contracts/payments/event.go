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
	var event any
	return err == nil && json.Unmarshal(raw, &event) == nil && schema.event.Validate(event) == nil
}

// ValidDataV2 checks the data object shared by HTTP responses and events.
func ValidDataV2(raw []byte) bool {
	schema, err := compiled()
	var data any
	return err == nil && json.Unmarshal(raw, &data) == nil && schema.data.Validate(data) == nil
}
