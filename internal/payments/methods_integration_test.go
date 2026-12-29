//go:build integration

package payments

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestPaymentMethodDiscoveryAndAutomaticCapture(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	token, readOnly, other := uuid.NewString(), uuid.NewString(), uuid.NewString()
	grants := fmt.Sprintf(`[
		{"application_id":%q,"shop_id":%q,"tokens":[%q],"permissions":["payments.methods","payments.create","payments.capture","payments.refund"]},
		{"application_id":%q,"shop_id":%q,"tokens":[%q],"permissions":["payments.read"]},
		{"application_id":%q,"shop_id":%q,"tokens":[%q],"permissions":["payments.methods"]}]`,
		a.ApplicationID, a.ShopID, token, a.ApplicationID, a.ShopID, readOnly, b.ApplicationID, b.ShopID, other)
	path := filepath.Join(t.TempDir(), "grants.json")
	if err := os.WriteFile(path, []byte(grants), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	card := capability{Method: "card", Mode: "manual", Minimum: 100, Maximum: 200, Currencies: []string{"EUR"}}
	qr := capability{Method: "qr", Mode: "automatic", Minimum: 150, Maximum: 250, Currencies: []string{"EUR"}}
	m := &manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{
		{connectionInfo: connectionInfo{Pair: a, ID: uuid.New(), Account: "acct_first", Provider: ProviderStripe, Mode: "test", Enabled: true, Capabilities: []capability{card}}},
		{connectionInfo: connectionInfo{Pair: a, ID: uuid.New(), Account: "mock_first", Provider: ProviderMock, Mode: "test", Enabled: true, Capabilities: []capability{qr}}},
		{connectionInfo: connectionInfo{Pair: b, ID: uuid.New(), Account: "mock_second", Provider: ProviderMock, Mode: "test", Enabled: true, Capabilities: []capability{card}}},
	}}
	spy := &observedProvider{MockProvider: MockProvider{AuthorizeSuccessRate: 1, CaptureSuccessRate: 1, RefundSuccessRate: 1}}
	psp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("unexpected Stripe request")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer psp.Close()
	start := func() http.Handler {
		t.Helper()
		if err := m.validate(policy.Pairs()); err != nil {
			t.Fatal(err)
		}
		reg := &ProviderRegistry{revision: m.Revision, connections: map[uuid.UUID]*connection{}}
		for _, cfg := range m.Connections {
			c := &connection{connectionInfo: cfg.connectionInfo, provider: spy}
			if cfg.Provider == ProviderStripe {
				c.provider = NewStripeProvider("test", psp.URL)
			}
			reg.connections[c.ID] = c
		}
		if err := repo.applyConnections(ctx, m, []byte(fmt.Sprint(m.Revision)), reg); err != nil {
			t.Fatal(err)
		}
		router := chi.NewRouter()
		NewHandler(NewService(repo, log, testMetrics(), time.Hour, reg), log, "", "").RegisterScopedRoutes(router, policy)
		return router
	}
	handler := start()
	post := func(pair scope.Pair, auth, path, key, body string, status int) []byte {
		t.Helper()
		r := httptest.NewRequest("POST", pair.Path()+"/payments"+path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+auth)
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("POST %s: %d, want %d", path, w.Code, status)
		}
		if strings.Contains(w.Body.String(), "acct_") || strings.Contains(w.Body.String(), "pm_test") {
			t.Fatal("account or instrument disclosed")
		}
		return w.Body.Bytes()
	}
	check := func(pair scope.Pair, auth string, amount int, currency, extra string, want ...paymentv2.Method) {
		t.Helper()
		body := fmt.Sprintf(`{"amount_minor":%d,"currency":%q%s}`, amount, currency, extra)
		var got paymentv2.Methods
		if json.Unmarshal(post(pair, auth, "/methods", "", body, 200), &got) != nil || got.Pair != pair || got.AmountMinor != amount ||
			got.Currency != currency || got.Methods == nil || !slices.Equal(got.Methods, want) {
			t.Fatalf("unexpected methods: %v, want %v", got.Methods, want)
		}
	}
	manual := paymentv2.Method{MethodID: "card", CaptureMode: "manual", InstrumentRequired: true}
	automatic := paymentv2.Method{MethodID: "qr", CaptureMode: "automatic"}
	check(a, token, 99, "EUR", "")
	check(a, token, 100, "EUR", "", manual)
	check(a, token, 150, "EUR", "", manual, automatic)
	check(a, token, 200, "EUR", `,"method_id":"card","instrument_token":"pm_test_card"`, manual)
	check(a, token, 250, "EUR", `,"method_id":"qr"`, automatic)
	check(a, token, 251, "EUR", "")
	check(a, token, 150, "USD", "")
	check(b, other, 150, "EUR", "", paymentv2.Method{MethodID: "card", CaptureMode: "manual"})
	const list = `{"amount_minor":150,"currency":"EUR"}`
	post(a, readOnly, "/methods", "", list, 403)
	post(b, token, "/methods", "", list, 403)
	post(a, uuid.NewString(), "/methods", "", list, 401)
	for _, extra := range []string{
		`"method_id":"unknown"`, `"method_id":"card"`, `"instrument_token":"pm_test_card"`,
		`"method_id":"card","instrument_token":"4242424242424242"`, `"method_id":"card","instrument_token":"123"`,
		`"method_id":"qr","instrument_token":"pm_test_card"`, `"method_id":"qr","capture_mode":"automatic"`,
		`"method_id":"qr","cvc":"123"`, `"method_id":"qr","pan":"4242424242424242"`,
		`"method_id":"card","method_id":"qr"`, `"Method_ID":"qr"`, `"method_id":null`,
		`"method_id":""`, `"instrument_token":""`, `"method_id":"qr","instrument_token":""`,
	} {
		post(a, token, "/methods", "", `{"amount_minor":150,"currency":"EUR",`+extra+"}", 400)
	}
	id := uuid.New()
	create := fmt.Sprintf(`{"payment_id":%q,"external_order_id":"A-1","amount_minor":150,"currency":"EUR","method_id":"qr","capture_mode":"automatic"}`, id)
	for _, invalid := range []string{
		strings.Replace(create, "automatic", "manual", 1),
		strings.Replace(create, "150,", "100,", 1),
		strings.Replace(create, "EUR", "USD", 1),
		strings.Replace(create, "}", `,"instrument_token":"pm_test_card"}`, 1),
		strings.NewReplacer("qr", "card", "automatic", "manual").Replace(create),
	} {
		post(a, token, "", "one", invalid, 400)
	}
	var n int
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM payments.idempotency_keys)+(SELECT count(*) FROM payments.payments)+(SELECT count(*) FROM payments.outbox)`).Scan(&n); err != nil || n != 0 || spy.calls.Load() != 0 {
		t.Fatalf("preflight or invalid selection initiated a payment: %d, %v", n, err)
	}
	var paid paymentv2.Payment
	if json.Unmarshal(post(a, token, "", "one", create, 200), &paid) != nil || paid.Data.MethodID != "qr" || paid.Data.CaptureMode != "automatic" ||
		paid.Data.Status != "captured" || paid.Data.Operation != "create" || paid.Data.PaymentVersion != 1 || paid.NextAction != nil {
		t.Fatal("automatic payment was not captured at creation")
	}
	m.Revision++
	m.Connections[1].Enabled = false
	next := start()
	post(a, token, "/methods", "", list, 503)
	handler = next
	check(a, token, 150, "EUR", "", manual)
	post(a, token, "/methods", "", `{"amount_minor":150,"currency":"EUR","method_id":"qr"}`, 400)
	post(a, token, "", "new", create, 400)
	var replay paymentv2.Payment
	if json.Unmarshal(post(a, token, "", "one", create, 200), &replay) != nil || replay.Data != paid.Data {
		t.Fatal("disabled method lost the existing operation")
	}
	ops := "/" + id.String() + "/operations"
	post(a, token, ops, "capture", `{"operation":"capture"}`, 409)
	var returned paymentv2.Payment
	if json.Unmarshal(post(a, token, ops, "refund", `{"operation":"refund"}`, 200), &returned) != nil ||
		returned.Data.Status != "refunded" || returned.Data.MethodID != "qr" || returned.Data.CaptureMode != "automatic" || spy.calls.Load() != 2 {
		t.Fatal("unexpected refund or duplicate call")
	}
	events, err := repo.GetPendingOutboxEvents(ctx, 10)
	if err != nil || len(events) != 1 || events[0].EventType != "payment.captured" || !paymentscontract.ValidDataV2(events[0].Payload) {
		t.Fatalf("invalid capture event: %v", err)
	}
}

type qrChallengeProvider struct{ MockProvider }

func (*qrChallengeProvider) Authorize(_ context.Context, in *ProviderInput) (*ProviderResult, error) {
	if in.MethodID != "qr" || in.CaptureMode != "automatic" || in.PaymentMethod != "" {
		return nil, errInvalidRequest
	}
	return &ProviderResult{Status: PaymentStatusRequiresAction, ProviderPaymentID: in.InternalPaymentID.String(),
		NextAction: &paymentv2.NextAction{Type: "qr", Payload: "private_qr", ExpiresAt: time.Now().Add(time.Minute)}}, nil
}

func TestQRChallengeExpiry(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	reg := &ProviderRegistry{defaultName: ProviderMock, providers: map[ProviderName]PaymentProvider{ProviderMock: &qrChallengeProvider{}}}
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id := uuid.New()
	create := func() *operation {
		return &operation{Pair: pair, Key: "challenge", Kind: authorize, PaymentID: id,
			Create: &paymentv2.Create{PaymentID: id, ExternalOrderID: "A-2", AmountMinor: 120, Currency: "EUR", MethodID: "qr", CaptureMode: "automatic"}}
	}
	op := create()
	if err := svc.executeV2(ctx, op); err != nil || op.Code != 202 || op.V2.NextAction == nil || op.V2.NextAction.Payload != "private_qr" {
		t.Fatalf("QR challenge not returned: %v", err)
	}
	events, err := repo.GetPendingOutboxEvents(ctx, 1)
	if err != nil || len(events) != 1 || !paymentscontract.ValidDataV2(events[0].Payload) || strings.Contains(string(events[0].Payload), "private_qr") {
		t.Fatalf("invalid QR event: %v", err)
	}
	if _, err := db.Exec(ctx, `UPDATE payments.idempotency_keys SET response_body=jsonb_set(response_body,'{next_action,expires_at}',to_jsonb(now()-interval '1 minute')) WHERE operation_id=$1`, op.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.snapshot(ctx, pair, id); err == nil || svc.executeV2(ctx, create()) == nil {
		t.Fatal("expired QR disclosed")
	}
}

func TestStripeMethodFormSurvivesUpgrade(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.EmptyPostgres(t, "payments")
	testutil.Migrate(t, db, "payments", 0, 8)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	old, oldKey := uuid.New(), uuid.New()
	if _, err := db.Exec(ctx, `INSERT INTO payments.payments
		(id,order_id,amount_cents,currency,provider_name,payment_method,application_id,shop_id,external_order_id)
		VALUES($1,gen_random_uuid(),150,'EUR','stripe','pm_test_card',$2,$3,'legacy')`, old, pair.ApplicationID, pair.ShopID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO payments.idempotency_keys
		(key,operation,request_hash,operation_id,payment_id,response_status,response_body,application_id,shop_id,retry_at)
		VALUES('old','authorize','old_hash',$1,$2,0,'{}',$3,$4,now())`, oldKey, old, pair.ApplicationID, pair.ShopID); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, db, "payments", 8, 9)
	current := uuid.New()
	op := &operation{Pair: pair, Key: "current", Kind: authorize, PaymentID: current, Hash: "current_hash"}
	op.Create = &paymentv2.Create{PaymentID: op.PaymentID, ExternalOrderID: "new", AmountMinor: 150, Currency: "EUR",
		MethodID: "card", CaptureMode: "manual", InstrumentToken: "pm_test_card"}
	reg := &ProviderRegistry{defaultName: ProviderStripe, providers: map[ProviderName]PaymentProvider{ProviderStripe: NewStripeProvider("test", "https://invalid")}}
	svc := NewService(NewRepository(db, log), log, testMetrics(), time.Hour, reg)
	req := &AuthorizeRequest{OrderID: uuid.New(), AmountCents: 150, Currency: "EUR", PaymentMethod: "pm_test_card"}
	if err := svc.reserve(ctx, op, req, false); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		explicit := r.FormValue("payment_method_types[]")
		implicit := r.FormValue("automatic_payment_methods[enabled]")
		id := r.FormValue("metadata[internal_payment_id]")
		switch id {
		case old.String():
			if explicit != "" || implicit != "true" || r.FormValue("automatic_payment_methods[allow_redirects]") != "never" || r.Header.Get("Idempotency-Key") != oldKey.String() {
				t.Error("changed parameters for a pre-upgrade retry")
			}
		case current.String():
			if explicit != "card" || implicit != "" || r.Header.Get("Idempotency-Key") != op.ID.String() {
				t.Error("lost method restriction during recovery")
			}
		default:
			t.Error("unexpected payment")
		}
		_, _ = fmt.Fprintf(w, `{"id":"pi_%s","status":"requires_capture","amount":150,"amount_capturable":150,"currency":"eur"}`, id)
	}))
	defer server.Close()
	reg.providers[ProviderStripe] = NewStripeProvider("test", server.URL)
	down, err := os.ReadFile("../../infra/sql/payments/009_explicit_method.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, string(down)); err == nil {
		t.Fatal("rollback lost the new request shape")
	}
	if _, err := db.Exec(ctx, `UPDATE payments.idempotency_keys SET retry_at=now() WHERE operation_id=$1`, op.ID); err != nil {
		t.Fatal(err)
	}
	if err := svc.resumeOperations(ctx); err != nil || calls.Load() != 2 {
		t.Fatalf("expected two recovered operations: %v", err)
	}
	for _, id := range []uuid.UUID{old, op.PaymentID} {
		if state, err := svc.repo.snapshot(ctx, pair, id); err != nil || state.Data.Status != "authorized" {
			t.Fatalf("payment did not recover: %v", err)
		}
	}
	if _, err := db.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
}
