package paymentv2

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"

	"github.com/google/uuid"
)

// ValidSelectionJSON checks the presence of top-level fields before typed
// decoding. Explicit nulls, aliases or duplicate keys must not silently switch
// the buyer's selection between a saved reference and a one-use token.
func ValidSelectionJSON(data []byte) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	if start, err := d.Token(); err != nil || start != json.Delim('{') {
		return false
	}
	fields := map[string]bool{}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] {
			return false
		}
		// Preserve legacy spellings of unrelated checkout fields.
		for _, field := range []string{"saved_instrument_id", "instrument_token", "payment_method", "method_id"} {
			if name != field && strings.EqualFold(name, field) {
				return false
			}
		}
		fields[name] = true
		var raw json.RawMessage
		if d.Decode(&raw) != nil {
			return false
		}
		if name == "saved_instrument_id" {
			var id uuid.UUID
			if json.Unmarshal(raw, &id) != nil || id == uuid.Nil || string(raw) != `"`+id.String()+`"` {
				return false
			}
		}
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return false
	}
	return !fields["saved_instrument_id"] || (!fields["instrument_token"] && !fields["payment_method"])
}
