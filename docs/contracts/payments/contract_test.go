package paymentscontract_test

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"gopkg.in/yaml.v3"

	paymentscontract "shop-platform/docs/contracts/payments"
)

const (
	openapi    = "../../openapi/payments-v2.yaml"
	collection = "/api/v2/applications/{application_id}/shops/{shop_id}/payments"
	methods    = collection + "/methods"
	item       = collection + "/{payment_id}"
	commands   = item + "/operations"
)

type object = map[string]any

type exchange struct {
	Request struct {
		Method  string            `json:"method"`
		Path    string            `json:"path"`
		Headers map[string]string `json:"headers"`
		Body    object            `json:"body"`
	} `json:"request"`
	Code     int    `json:"http_status"`
	Response object `json:"response"`
	Event    object `json:"event"`
}

type contract struct {
	api      object
	compiler *jsonschema.Compiler
	v1, v2   *jsonschema.Schema
}

func read(t *testing.T, file string) []byte {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func load(t *testing.T) contract {
	t.Helper()
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.AssertFormat()
	var api object
	if err := yaml.Unmarshal(read(t, openapi), &api); err != nil {
		t.Fatal(err)
	}
	if api["openapi"] != "3.1.0" || api["jsonSchemaDialect"] != "https://json-schema.org/draft/2020-12/schema" {
		t.Fatal("unexpected API dialect")
	}
	// Convert YAML integers into the same representation as JSON samples.
	encoded, err := json.Marshal(api)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &api); err != nil {
		t.Fatal(err)
	}
	if err := c.AddResource(openapi, api); err != nil {
		t.Fatal(err)
	}
	return contract{api, c, c.MustCompile("event-v1.schema.json"), c.MustCompile("event-v2.schema.json")}
}

func examples(t *testing.T, name string) []exchange {
	t.Helper()
	var result []exchange
	if err := json.Unmarshal(read(t, "examples/"+name+".json"), &result); err != nil || len(result) == 0 {
		t.Fatalf("invalid fixture %s: %v", name, err)
	}
	return result
}

func at(t *testing.T, doc object, keys ...string) object {
	t.Helper()
	for _, k := range keys {
		next, ok := doc[k].(object)
		if !ok {
			t.Fatalf("missing object %v", keys)
		}
		doc = next
	}
	return doc
}

func (c contract) schema(t *testing.T, keys ...string) *jsonschema.Schema {
	t.Helper()
	at(t, c.api, keys...)
	path := openapi + "#"
	for _, k := range keys {
		path += "/" + strings.ReplaceAll(k, "/", "~1")
	}
	sch, err := c.compiler.Compile(path)
	if err != nil {
		t.Fatal(err)
	}
	return sch
}

func (c contract) response(t *testing.T, route, method string, code int) *jsonschema.Schema {
	t.Helper()
	keys := []string{"paths", route, method, "responses", strconv.Itoa(code)}
	if ref, ok := at(t, c.api, keys...)["$ref"].(string); ok {
		keys = strings.Split(strings.TrimPrefix(ref, "#/"), "/")
	}
	return c.schema(t, append(keys, "content", "application/json", "schema")...)
}

func validate(t *testing.T, schema *jsonschema.Schema, doc any) {
	t.Helper()
	if err := schema.Validate(doc); err != nil {
		t.Fatal(err)
	}
}

// Check actual OpenAPI request and response schemas, then compare the
// HTTP snapshot with the separately serialized Kafka payload.
func (c contract) check(t *testing.T, x exchange, initial object) {
	t.Helper()
	validate(t, c.v2, x.Event)
	data := at(t, x.Response, "data")
	rawData, err := json.Marshal(data)
	if err != nil || !paymentscontract.ValidDataV2(rawData) || paymentscontract.ValidDataV2([]byte(`{}`)) {
		t.Fatal("embedded v2 data schema disagrees with the published contract")
	}
	if !reflect.DeepEqual(data, x.Event["data"]) || data["payment_id"] != x.Event["aggregate_id"] {
		t.Fatal("HTTP and Kafka disagree")
	}
	route := collection
	method := strings.ToLower(x.Request.Method)
	switch method {
	case "get":
		route = item
		if x.Request.Body != nil || x.Request.Headers["Idempotency-Key"] != "" {
			t.Fatal("unexpected GET body or key")
		}
	case "post":
		if x.Request.Body["operation"] != nil {
			route = commands
		}
		validate(t, c.schema(t, "paths", route, method, "requestBody", "content", "application/json", "schema"), x.Request.Body)
		params, ok := at(t, c.api, "paths", route, method)["parameters"].([]any)
		key := at(t, c.api, "components", "parameters", "Key")
		if !ok || !reflect.DeepEqual(params, []any{object{"$ref": "#/components/parameters/Key"}}) ||
			key["required"] != true || key["name"] != "Idempotency-Key" || key["in"] != "header" {
			t.Fatal("Idempotency-Key must be required on every POST")
		}
		validate(t, c.schema(t, "components", "parameters", "Key", "schema"), x.Request.Headers["Idempotency-Key"])
		if (route == commands && data["operation"] != x.Request.Body["operation"]) ||
			(route == collection && data["operation"] != "create") {
			t.Fatal("response to another operation")
		}
	default:
		t.Fatal("unsupported HTTP method")
	}
	validate(t, c.response(t, route, method, x.Code), x.Response)
	path := route
	for _, k := range []string{"application_id", "shop_id", "payment_id"} {
		path = strings.ReplaceAll(path, "{"+k+"}", fmt.Sprint(data[k]))
	}
	if path != x.Request.Path {
		t.Fatal("response does not belong to the requested resource")
	}
	for _, k := range []string{"payment_id", "external_order_id", "amount_minor", "currency", "method_id", "capture_mode"} {
		if initial[k] != data[k] {
			t.Fatalf("%s changed after creation", k)
		}
	}
}

func TestPaymentExamples(t *testing.T) {
	c := load(t)
	for name, want := range map[string]string{
		"card":        "authorized captured refund_pending refunded",
		"declined":    "failed",
		"challenge":   "requires_action voided",
		"void-failed": "authorized processing captured",
		"qr":          "requires_action captured captured",
		"redirect":    "requires_action processing",
	} {
		t.Run(name, func(t *testing.T) {
			steps := examples(t, name)
			var statuses []string
			prev := object{}
			keys := map[string]bool{}
			for i, x := range steps {
				c.check(t, x, steps[0].Request.Body)
				if x.Request.Method == "POST" {
					key := x.Request.Headers["Idempotency-Key"]
					if keys[key] {
						t.Fatal("same key used for different operations")
					}
					keys[key] = true
				}
				data := at(t, x.Response, "data")
				if data["payment_version"] != float64(i+1) {
					t.Fatal("non-contiguous example")
				}
				if i > 0 {
					if data["application_id"] != prev["application_id"] || data["shop_id"] != prev["shop_id"] {
						t.Fatal("scope changed")
					}
					if (x.Request.Method == "GET") != (prev["operation_id"] == data["operation_id"]) {
						t.Fatal("operation identity changed on poll or reused on new command")
					}
				}
				prev = data
				statuses = append(statuses, fmt.Sprint(data["status"]))
			}
			if strings.Join(statuses, " ") != want {
				t.Fatalf("unexpected sequence %v", statuses)
			}
		})
	}
}

func TestPartialRefundContract(t *testing.T) {
	c := load(t)
	cmd := c.schema(t, "paths", commands, "post", "requestBody", "content", "application/json", "schema")
	validate(t, cmd, object{"operation": "refund", "amount_minor": 1000, "currency": "EUR"})
	validate(t, cmd, object{"operation": "refund"})
	for _, bad := range []object{{"operation": "refund", "amount_minor": 1}, {"operation": "refund", "currency": "USD"}, {"operation": "refund", "amount_minor": 0, "currency": "EUR"}, {"operation": "capture", "amount_minor": 2, "currency": "EUR"}} {
		if cmd.Validate(bad) == nil {
			t.Fatal("invalid amount accepted")
		}
	}
	e := examples(t, "card")[3].Event
	e["event_type"] = "payment.partially_refunded"
	data := at(t, e, "data")
	data["amount_minor"] = 2500
	data["status"] = "captured"
	data["refund_amount_minor"] = 1000
	data["refunded_amount_minor"] = 1000
	validate(t, c.v2, e)
	valid := func() bool { b, err := json.Marshal(e); return err == nil && paymentscontract.ValidEventV2(b) }
	if !valid() {
		t.Fatal("partial refund rejected")
	}
	for _, wrong := range []int{999, 2500, 2501} {
		data["refunded_amount_minor"] = wrong
		if valid() {
			t.Error("inconsistent refund accepted", wrong)
		}
	}
	data["refunded_amount_minor"] = 1000
	e["event_type"] = "payment.captured"
	if valid() {
		t.Fatal("refund accepted as a second capture")
	}
}

func TestOperationBoundaries(t *testing.T) {
	c := load(t)
	if !reflect.DeepEqual(c.api["security"], []any{object{"serviceIdentity": []any{}}}) ||
		at(t, c.api, "components", "securitySchemes", "serviceIdentity")["scheme"] != "bearer" ||
		at(t, c.api, "paths", methods, "post")["x-required-permission"] != "payments.methods" ||
		at(t, c.api, "paths", collection, "post")["x-required-permission"] != "payments.create" ||
		at(t, c.api, "paths", item, "get")["x-required-permission"] != "payments.read" ||
		!reflect.DeepEqual(at(t, c.api, "paths", commands, "post", "x-permissions-by-operation"), object{
			"capture": "payments.capture", "void": "payments.void", "refund": "payments.refund",
		}) {
		t.Fatal("missing application identity or operation permissions")
	}
	for _, route := range []string{collection, item, commands, methods} {
		parameters := []any{object{"$ref": "#/components/parameters/Application"}, object{"$ref": "#/components/parameters/Shop"}}
		if route != collection && route != methods {
			parameters = append(parameters, object{"$ref": "#/components/parameters/Payment"})
		}
		if !reflect.DeepEqual(at(t, c.api, "paths", route)["parameters"], parameters) {
			t.Fatalf("incorrect resource identifiers for %s", route)
		}
	}
	for _, route := range []string{collection, commands} {
		for code, reason := range map[int]string{400: "invalid_request", 409: "key_conflict", 503: "outcome_unknown"} {
			sch := c.response(t, route, "post", code)
			validate(t, sch, object{"code": reason})
			if code != 409 && sch.Validate(object{"code": "key_expired"}) == nil {
				t.Fatal("expired key reported as a different error")
			}
		}
	}
	for _, tc := range []struct {
		route, name string
		step        int
	}{
		{collection, "card", 1}, {collection, "card", 2}, {collection, "qr", 2},
		{commands, "card", 0}, {commands, "challenge", 0}, {commands, "declined", 0},
	} {
		step := examples(t, tc.name)[tc.step]
		if c.response(t, tc.route, "post", step.Code).Validate(step.Response) == nil {
			t.Errorf("%s accepted a response to a different command", tc.route)
		}
	}
}

func TestMethodDiscoveryContract(t *testing.T) {
	c := load(t)
	query := c.schema(t, "paths", methods, "post", "requestBody", "content", "application/json", "schema")
	validate(t, query, object{"amount_minor": 2000, "currency": "SGD"})
	validate(t, query, object{"amount_minor": 2000, "currency": "SGD", "method_id": "card", "instrument_token": "opaque_session"})
	for _, key := range []string{"instrument_token", "connection_id", "account_id", "card_number", "cvc", "capture_mode"} {
		if query.Validate(object{"amount_minor": 2000, "currency": "SGD", key: "value"}) == nil {
			t.Fatalf("accepted unexpected %s", key)
		}
	}
	schema := c.response(t, methods, "post", 200)
	method := object{"method_id": "qr", "capture_mode": "automatic", "instrument_required": false}
	response := object{"application_id": "00000001-0000-4000-8000-000000000001", "shop_id": "00000002-0000-4000-8000-000000000001", "amount_minor": 2000, "currency": "SGD", "methods": []any{method}}
	validate(t, schema, response)
	method["account_id"] = "internal"
	if schema.Validate(response) == nil {
		t.Fatal("internal account exposed")
	}
	response["methods"] = []any{}
	validate(t, schema, response)
}

func TestSavedInstrumentContract(t *testing.T) {
	c := load(t)
	const owner = "00000001-0000-4000-8000-000000000001"
	const id = "00000002-0000-4000-8000-000000000002"
	const instruments = collection + "/instruments/"
	for _, tc := range []struct {
		name, grant string
		body        object
	}{
		{"setup", "setup", object{"owner_id": owner, "currency": "EUR", "consent": true}},
		{"confirm", "setup", object{"owner_id": owner, "setup_id": id}},
		{"list", "read", object{"owner_id": owner}},
		{"detach", "detach", object{"owner_id": owner, "saved_instrument_id": id}},
	} {
		path := instruments + tc.name
		if at(t, c.api, "paths", path, "post")["x-required-permission"] != "payments.instruments."+tc.grant {
			t.Fatal("missing instrument grant")
		}
		request := c.schema(t, "paths", path, "post", "requestBody", "content", "application/json", "schema")
		validate(t, request, tc.body)
		delete(tc.body, "owner_id")
		if request.Validate(tc.body) == nil {
			t.Error("owner omitted")
		}
		tc.body["owner_id"] = owner
		tc.body["consent"] = false
		if request.Validate(tc.body) == nil {
			t.Error("accepted incorrect consent")
		}
	}
	display := object{"saved_instrument_id": id, "brand": "visa", "last4": "4242", "exp_month": 2, "exp_year": 2040}
	validate(t, c.response(t, instruments+"confirm", "post", 200), display)
	list := c.response(t, instruments+"list", "post", 200)
	items := object{"instruments": []any{display}}
	validate(t, list, items)
	display["payment_method"] = "pm_private"
	if list.Validate(items) == nil {
		t.Error("provider token in saved card list")
	}
	for _, route := range []string{methods, collection} {
		request := c.schema(t, "paths", route, "post", "requestBody", "content", "application/json", "schema")
		body := object{"amount_minor": 100, "currency": "EUR", "method_id": "card", "owner_id": owner, "saved_instrument_id": id}
		if route == collection {
			body["external_order_id"] = "example"
			body["payment_id"] = owner
			body["capture_mode"] = "manual"
		}
		validate(t, request, body)
		for _, name := range []string{"saved_instrument_id", "owner_id"} {
			original := body[name]
			delete(body, name)
			if request.Validate(body) == nil {
				t.Error("accepted incomplete selection")
			}
			body[name] = original
		}
		body["instrument_token"] = "pm_private"
		if request.Validate(body) == nil {
			t.Error("accepted two instruments")
		}
	}
}

func TestContractRejectsMalformedPayloads(t *testing.T) {
	c := load(t)
	create := c.schema(t, "paths", collection, "post", "requestBody", "content", "application/json", "schema")
	for k, v := range (object{"amount_minor": 0, "currency": "usd", "payment_id": "unknown", "card_number": "redacted"}) {
		body := examples(t, "card")[0].Request.Body
		body[k] = v
		if create.Validate(body) == nil {
			t.Errorf("accepted invalid %s", k)
		}
	}
	wait := examples(t, "challenge")[0].Response
	delete(wait, "next_action")
	if c.response(t, collection, "post", 202).Validate(wait) == nil {
		t.Error("missing challenge accepted")
	}
	success := examples(t, "card")[0].Response
	if c.response(t, collection, "post", 402).Validate(success) == nil {
		t.Error("successful response classified as decline")
	}
	for k, v := range (object{"instrument_token": "test", "owner_id": "private", "saved_instrument_id": "private", "client_secret": "test", "next_action": object{}, "application_id": nil, "payment_version": 0, "status": "failed", "capture_mode": "automatic"}) {
		event := examples(t, "card")[0].Event
		at(t, event, "data")[k] = v
		if c.v2.Validate(event) == nil {
			t.Errorf("Kafka accepted invalid %s", k)
		}
	}
	event := examples(t, "card")[1].Event
	event["event_type"] = "payment.refunded"
	if c.v2.Validate(event) == nil {
		t.Error("event type and status disagree")
	}
}
