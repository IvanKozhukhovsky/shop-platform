package scope

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"slices"

	"github.com/google/uuid"
)

var errOrderEvent = errors.New("invalid order event source, scope or identity")
var eventField = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// OrderEventPair validates the broker source and immutable order identity on the
// internal Orders stream. Only an isolated legacy deployment accepts an absent
// pair. Explicit null, zero, partial or ambiguous identities are never legacy.
func OrderEventPair(topic string, version int, aggregateID string, raw []byte, pairs []Pair) (Pair, error) {
	return orderPair("orders.events", topic, version, aggregateID, raw, pairs)
}

// InventoryEventPair uses the order identity carried on reservation responses.
func InventoryEventPair(topic string, version int, aggregateID string, raw []byte, pairs []Pair) (Pair, error) {
	return orderPair("inventory.events", topic, version, aggregateID, raw, pairs)
}

func orderPair(source, topic string, version int, aggregateID string, raw []byte, pairs []Pair) (Pair, error) {
	legacy := len(pairs) == 1 && pairs[0] == (Pair{})
	if version != 1 || (topic != source && (!legacy || topic != "")) || !json.Valid(raw) {
		return Pair{}, errOrderEvent
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if start, err := d.Token(); err != nil || start != json.Delim('{') {
		return Pair{}, errOrderEvent
	}
	var p Pair
	var orderID uuid.UUID
	ids := map[string]*uuid.UUID{"order_id": &orderID, "application_id": &p.ApplicationID, "shop_id": &p.ShopID}
	seen := make(map[string]bool)
	for d.More() {
		field, err := d.Token()
		name, ok := field.(string)
		if err != nil || !ok || !eventField.MatchString(name) || seen[name] {
			return Pair{}, errOrderEvent
		}
		seen[name] = true
		target := ids[name]
		if target == nil {
			var skip json.RawMessage
			if d.Decode(&skip) != nil {
				return Pair{}, errOrderEvent
			}
			continue
		}
		var value string
		if d.Decode(&value) != nil || target.UnmarshalText([]byte(value)) != nil ||
			*target == uuid.Nil || target.String() != value {
			return Pair{}, errOrderEvent
		}
	}
	if orderID == uuid.Nil || orderID.String() != aggregateID || (!legacy && !p.Valid()) || !slices.Contains(pairs, p) {
		return Pair{}, errOrderEvent
	}
	return p, nil
}
