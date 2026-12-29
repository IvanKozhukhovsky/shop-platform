package paymentscontract_test

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"maps"
	"testing"
)

// Reference consumer for the ADR examples only. An existing order owns the
// current attempt. Neither v1 nor v2 is allowed to create an order by event.
type scope struct{ application, shop, order string }
type projection struct {
	PaymentID   string `json:"payment_id"`
	Amount      int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
	Status      string `json:"status"`
	Operation   string `json:"operation"`
	OperationID string `json:"operation_id"`
	Method      string `json:"method_id"`
	Mode        string `json:"capture_mode"`
	Version     int64  `json:"payment_version"`
	refresh     bool
}

type legacyConfig struct {
	enabled           bool
	application, shop string
}

// Payment snapshots describe the result, not whether the transition from
// the previous snapshot is safe. Gaps and conflicts require a GET.
func (p projection) allows(next projection) bool {
	if next.Version != p.Version+1 || next.Method != p.Method || next.Mode != p.Mode {
		return false
	}
	same := p.OperationID == next.OperationID
	switch p.Status {
	case "":
		return next.Operation == "create"
	case "requires_action":
		return (same && next.Operation == "create") || (!same && next.Operation == "void")
	case "processing", "refund_pending":
		return same && p.Operation == next.Operation
	case "authorized":
		return !same && (next.Operation == "capture" || next.Operation == "void")
	case "captured":
		return !same && next.Operation == "refund"
	default:
		return false
	}
}

type consumer struct {
	contract
	seen map[string][sha256.Size]byte
}

func newConsumer(t *testing.T) consumer {
	t.Helper()
	return consumer{load(t), make(map[string][sha256.Size]byte)}
}

func (c consumer) consume(topic string, event object, state map[scope]projection, legacy legacyConfig) error {
	old := event["schema_version"] == float64(1)
	switch event["schema_version"] {
	case float64(2):
		if err := c.v2.Validate(event); err != nil {
			return err
		}
	case float64(1):
		if !legacy.enabled || legacy.application == "" || legacy.shop == "" || topic != "payments.events" {
			return errors.New("no v1 mapping for this source")
		}
		if err := c.v1.Validate(event); err != nil {
			return err
		}
	default:
		return errors.New("unsupported schema version")
	}

	var data struct {
		projection
		Application string `json:"application_id"`
		Shop        string `json:"shop_id"`
		Order       string `json:"external_order_id"`
		OldOrder    string `json:"order_id"`
		Cents       int64  `json:"amount_cents"`
	}
	b, err := json.Marshal(event["data"])
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, &data); err != nil {
		return err
	}
	key := scope{data.Application, data.Shop, data.Order}
	if old {
		key = scope{legacy.application, legacy.shop, data.OldOrder}
		data.Amount = data.Cents
	} else if topic != "payments.events.v2."+data.Application+"."+data.Shop {
		return errors.New("unexpected source")
	}
	current, ok := state[key]
	if !ok || event["aggregate_id"] != current.PaymentID || data.PaymentID != current.PaymentID ||
		data.Amount != current.Amount || data.Currency != current.Currency {
		return errors.New("unknown order, attempt or amount")
	}

	// Check the complete message before the revision so a reused event ID
	// cannot authorize a different transition, even at a greater revision.
	id, ok := event["event_id"].(string)
	if !ok {
		return errors.New("missing event id")
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		return err
	}
	fingerprint := sha256.Sum256(encoded)
	if stored, duplicate := c.seen[id]; duplicate {
		if stored != fingerprint {
			return errors.New("conflicting event id")
		}
		return nil
	}
	if old {
		// A v1 message lacks an operation ID and a revision. Request GET v2
		// for the explicitly migrated attempt instead of inventing either.
		current.refresh = true
		state[key] = current
	} else if data.Version > current.Version {
		if !current.allows(data.projection) {
			return errors.New("inconsistent transition, reconcile via GET")
		}
		state[key] = data.projection
	}
	c.seen[id] = fingerprint
	return nil
}

func initialAttempt(t *testing.T, first exchange) (scope, string, projection) {
	t.Helper()
	var ids struct {
		projection
		Application string `json:"application_id"`
		Shop        string `json:"shop_id"`
		Order       string `json:"external_order_id"`
	}
	b, err := json.Marshal(first.Event["data"])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &ids); err != nil {
		t.Fatal(err)
	}
	key := scope{ids.Application, ids.Shop, ids.Order}
	topic := "payments.events.v2." + key.application + "." + key.shop
	return key, topic, projection{PaymentID: ids.PaymentID, Amount: ids.Amount, Currency: ids.Currency, Method: ids.Method, Mode: ids.Mode}
}

func TestDuplicateEventID(t *testing.T) {
	c := newConsumer(t)
	steps := examples(t, "card")
	key, topic, initial := initialAttempt(t, steps[0])
	state := map[scope]projection{key: initial}
	if err := c.consume(topic, steps[0].Event, state, legacyConfig{}); err != nil {
		t.Fatal(err)
	}
	before, seen := maps.Clone(state), maps.Clone(c.seen)
	conflict := maps.Clone(steps[1].Event)
	conflict["event_id"] = steps[0].Event["event_id"]
	validate(t, c.v2, conflict)
	if c.consume(topic, conflict, state, legacyConfig{}) == nil || !maps.Equal(state, before) || !maps.Equal(c.seen, seen) {
		t.Fatal("same event ID with different content changed the projection or inbox")
	}
	if err := c.consume(topic, steps[0].Event, state, legacyConfig{}); err != nil || !maps.Equal(state, before) {
		t.Fatal("exact duplicate must remain a no-op")
	}
	if err := c.consume(topic, steps[1].Event, state, legacyConfig{}); err != nil || state[key].Status != "captured" {
		t.Fatal("legitimate capture was blocked by the conflicting event")
	}
}

func TestDelayedVoidFailure(t *testing.T) {
	for _, status := range []string{"authorized", "captured"} {
		t.Run(status, func(t *testing.T) {
			c := newConsumer(t)
			steps := examples(t, "void-failed")
			key, topic, initial := initialAttempt(t, steps[0])
			state := map[scope]projection{key: initial}
			for _, step := range steps[:2] {
				if err := c.consume(topic, step.Event, state, legacyConfig{}); err != nil {
					t.Fatal(err)
				}
			}
			pending := state[key]
			if steps[1].Code != 202 || pending.Operation != "void" || pending.Status != "processing" {
				t.Fatal("expected an asynchronous cancellation")
			}
			failed := steps[2]
			if failed.Event["event_type"] != "payment.void_failed" {
				t.Fatal("unexpected cancellation event")
			}
			at(t, failed.Event, "data")["status"] = status
			at(t, failed.Response, "data")["status"] = status
			c.check(t, failed, steps[0].Request.Body)
			validate(t, c.response(t, commands, "post", 402), failed.Response)
			mislabeled := maps.Clone(failed.Event)
			mislabeled["event_type"] = "payment.refund_failed"
			if c.v2.Validate(mislabeled) == nil {
				t.Fatal("failed cancellation mistaken for a failed refund")
			}
			wrong := examples(t, "void-failed")[2].Event
			at(t, wrong, "data")["operation_id"] = at(t, steps[0].Event, "data")["operation_id"]
			if c.consume(topic, wrong, state, legacyConfig{}) == nil || state[key] != pending {
				t.Fatal("a different operation resolved the pending cancellation")
			}
			if err := c.consume(topic, failed.Event, state, legacyConfig{}); err != nil ||
				state[key].OperationID != pending.OperationID || state[key].Status != status {
				t.Fatal("delayed cancellation failure lost the actual payment state")
			}
		})
	}
}

func TestApplicationAndShopIsolation(t *testing.T) {
	c := newConsumer(t)
	state := map[scope]projection{}
	scopes := map[string]scope{}
	base := examples(t, "card")[0].Request.Headers["Idempotency-Key"]
	for name, want := range map[string]string{"card": "refunded", "declined": "failed", "challenge": "voided"} {
		steps := examples(t, name)
		first := steps[0].Request
		if first.Body["external_order_id"] != "A-42" || first.Headers["Idempotency-Key"] != base {
			t.Fatal("examples must have identical order numbers and keys")
		}
		key, topic, initial := initialAttempt(t, steps[0])
		scopes[name] = key
		state[key] = initial
		for _, step := range steps {
			if err := c.consume(topic, step.Event, state, legacyConfig{}); err != nil {
				t.Fatal(err)
			}
		}
		final := maps.Clone(state)
		// A delayed or duplicate message must not undo a later operation.
		if err := c.consume(topic, steps[0].Event, state, legacyConfig{}); err != nil {
			t.Fatal(err)
		}
		if err := c.consume("payments.events", steps[0].Event, state, legacyConfig{}); err == nil {
			t.Fatal("wrong source accepted")
		}
		stale := examples(t, name)[0].Event
		at(t, stale, "data")["payment_id"] = "00000003-0000-4000-8000-000000000099"
		stale["aggregate_id"] = at(t, stale, "data")["payment_id"]
		if err := c.consume(topic, stale, state, legacyConfig{}); err == nil {
			t.Fatal("wrong attempt accepted")
		}
		regression := examples(t, name)[0].Event
		at(t, regression, "data")["payment_version"] = float64(len(steps) + 1)
		regression["event_id"] = "00000003-0000-4000-8000-000000000098"
		validate(t, c.v2, regression)
		if err := c.consume(topic, regression, state, legacyConfig{}); err == nil {
			t.Fatal("a newer event reopened a terminal attempt")
		}
		if !maps.Equal(state, final) || state[key].Status != want {
			t.Fatalf("incorrect state for %s", name)
		}
	}
	if len(state) != 3 || scopes["card"].shop != scopes["declined"].shop ||
		scopes["card"].application != scopes["challenge"].application {
		t.Fatal("distinct application/store bindings overwrote one another")
	}
}

func TestVersionPolicy(t *testing.T) {
	c := newConsumer(t)
	var legacy object
	if err := json.Unmarshal(read(t, "examples/legacy-v1.json"), &legacy); err != nil {
		t.Fatal(err)
	}
	config := legacyConfig{true, "00000001-0000-4000-8000-000000000001", "00000002-0000-4000-8000-000000000001"}
	key := scope{config.application, config.shop, "660e8400-e29b-41d4-a716-446655440001"}
	state := map[scope]projection{key: {PaymentID: "990e8400-e29b-41d4-a716-446655440004", Amount: 2500, Currency: "USD", Status: "authorized", Version: 1}}
	before := maps.Clone(state)
	for _, cfg := range []legacyConfig{{}, {enabled: true}, {false, config.application, config.shop}, {true, config.application, "00000002-0000-4000-8000-000000000002"}} {
		if c.consume("payments.events", legacy, state, cfg) == nil || !maps.Equal(state, before) {
			t.Fatal("v1 accepted outside explicit compatibility setting")
		}
	}
	if err := c.consume("payments.events", legacy, state, config); err != nil {
		t.Fatal(err)
	}
	if !state[key].refresh || state[key].Status != "authorized" {
		t.Fatal("v1 must only schedule a v2 lookup")
	}
	// A valid payload with an unknown version must not fall back to v1,
	// including when compatibility mode is enabled.
	v2 := examples(t, "card")[0].Event
	active := scope{config.application, config.shop, "A-42"}
	before[active] = projection{PaymentID: "00000003-0000-4000-8000-000000000001", Amount: 2500, Currency: "USD", Method: "card", Mode: "manual"}
	topic := "payments.events.v2." + config.application + "." + config.shop
	for source, payload := range map[string]object{"payments.events": legacy, topic: v2} {
		future := maps.Clone(payload)
		future["schema_version"] = float64(3)
		for _, cfg := range []legacyConfig{{}, config} {
			state = maps.Clone(before)
			if c.v1.Validate(future) == nil || c.v2.Validate(future) == nil ||
				c.consume(source, future, state, cfg) == nil || !maps.Equal(state, before) {
				t.Fatal("unknown version was accepted or mutated data")
			}
		}
	}
}
