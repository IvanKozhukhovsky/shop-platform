//go:build integration

package payments

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	contract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestRefundUpgrade(t *testing.T) {
	ctx := t.Context()
	db := testutil.EmptyPostgres(t, "payments")
	testutil.Migrate(t, db, "payments", 0, 10)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ids := map[int]uuid.UUID{}
	for code, status := range map[int]string{0: "captured", 202: "refund_pending", 200: "refunded", 402: "captured"} {
		id, op := uuid.New(), uuid.New()
		ids[code] = id
		if _, err := db.Exec(ctx, `INSERT INTO payments.payments
			(id,order_id,amount_cents,currency,provider_name,application_id,shop_id,external_order_id,transaction_id,status,last_operation_id,refund_id)
			VALUES($1,gen_random_uuid(),2500,'EUR','stripe',$2,$3,$4,$5,$6,$7,$8)`,
			id, pair.ApplicationID, pair.ShopID, id.String(), "pi_"+id.String(), status, op, "re_"+id.String()); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO payments.idempotency_keys
			(key,operation,request_hash,operation_id,payment_id,response_status,response_body,application_id,shop_id)
			VALUES($1,'refund','legacy',$2,$3,$4,CASE WHEN $4=0 THEN '{}'::jsonb
             ELSE jsonb_build_object('data',jsonb_build_object('payment_id',$3::uuid)) END,$5,$6)`, op.String(), op, id, code, pair.ApplicationID, pair.ShopID); err != nil {
			t.Fatal(err)
		}
	}
	// Adopted v1 rows keep their old flat responses even after settlement.
	// Neither stale 202 should block the next scoped refund or the upgrade.
	if _, err := db.Exec(ctx, `INSERT INTO payments.idempotency_keys
        (key,operation,request_hash,operation_id,payment_id,response_status,response_body,application_id,shop_id)
        SELECT gen_random_uuid()::text,'refund','v1',gen_random_uuid(),$1,202,jsonb_build_object('payment_id',$1::uuid),$2,$3
        FROM generate_series(1,2)`, ids[402], pair.ApplicationID, pair.ShopID); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, db, "payments", 10, 0)
	repo := NewRepository(db, zaptest.NewLogger(t))
	for code, id := range ids {
		v, err := repo.refundSummary(ctx, pair, id)
		if err != nil || v.Amount != 2500 || v.Currency != "EUR" || v.Available+v.Reserved+v.Refunded != 2500 ||
			(code == 402 && v.Available != 2500) || ((code == 0 || code == 202) && v.Reserved != 2500) || (code == 200 && v.Refunded != 2500) {
			t.Fatalf("invalid legacy refund balance for %d: %+v, %v", code, v, err)
		}
	}
}

func TestPartialRefunds(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id := uuid.New()
	var mu sync.Mutex
	var attempts []string
	final := map[string]string{}
	makeRefund := func(ref, status, amount string) string {
		return fmt.Sprintf(`{"id":%q,"amount":%s,"currency":"eur","payment_intent":"pi_part","status":%q}`, ref, amount, status)
	}
	stripe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		mu.Lock()
		defer mu.Unlock()
		var reply string
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/payment_intents":
			reply = `{"id":"pi_part","amount":2500,"currency":"eur","amount_capturable":2500,"status":"requires_capture"}`
		case "POST /v1/payment_intents/pi_part/capture":
			reply = `{"id":"pi_part","amount":2500,"currency":"eur","amount_received":2500,"status":"succeeded"}`
		case "POST /v1/refunds":
			key := r.Header.Get("Idempotency-Key")
			amount := r.FormValue("amount")
			if key == "" || key != r.FormValue("metadata[operation_id]") || r.FormValue("payment_intent") != "pi_part" || r.FormValue("metadata[internal_payment_id]") != id.String() {
				t.Error("incorrect refund identity")
			}
			attempts = append(attempts, key)
			n := len(attempts)
			ref := fmt.Sprintf("re_%d", n)
			if n == 1 {
				// The provider processed this key, but its HTTP reply was lost.
				h := http.NewResponseController(w)
				c, _, err := h.Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				c.Close()
				return
			}
			if n > 5 || amount != []string{"", "", "1000", "200", "1000", "500"}[n] {
				t.Errorf("unexpected refund %d amount %s", n, amount)
			}
			if n == 2 && key != attempts[0] {
				t.Error("new key after lost reply")
			}
			state := "pending"
			if n == 3 {
				state = "failed"
			}
			if n == 5 {
				state = "succeeded"
			}
			reply = makeRefund(ref, state, amount)
			if state == "pending" {
				state = "succeeded"
			}
			final["/v1/refunds/"+ref] = makeRefund(ref, state, amount)
		default:
			reply = final[r.URL.Path]
			if r.Method != "GET" || reply == "" {
				t.Error("unexpected provider request")
				w.WriteHeader(404)
				return
			}
		}
		_, _ = fmt.Fprint(w, reply)
	}))
	defer stripe.Close()
	c := &connection{connectionInfo: connectionInfo{Pair: pair, ID: uuid.New(), Account: "acct_part", Mode: "test", Provider: ProviderStripe, Enabled: true,
		Capabilities: []capability{{Method: "card", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 1, Maximum: 5000}}},
		provider: NewStripeProvider("synthetic", stripe.URL), webhookSecrets: []string{"synthetic-hook"}}
	config := &manifest{Actor: uuid.New(), Revision: 1, Connections: []connectionConfig{{connectionInfo: c.connectionInfo}}}
	reg := &ProviderRegistry{revision: 1, connections: map[uuid.UUID]*connection{c.ID: c}}
	if err := repo.applyConnections(ctx, config, []byte("revision-1"), reg); err != nil {
		t.Fatal(err)
	}
	newService := func() *Service { return NewService(repo, log, testMetrics(), time.Hour, reg) }
	svc := newService()
	token := uuid.NewString()
	path := filepath.Join(t.TempDir(), "grants.json")
	raw := fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.create","payments.read","payments.capture","payments.refund"]}]`, pair.ApplicationID, pair.ShopID, token)
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	grants, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	bind := func() http.Handler {
		router := chi.NewRouter()
		NewHandler(svc, log, "", "").RegisterScopedRoutes(router, grants)
		return router
	}
	router := bind()
	base := pair.Path() + "/payments"
	ops := base + "/" + id.String() + "/operations"
	call := func(path, key, body string) *httptest.ResponseRecorder {
		method := "POST"
		if body == "" {
			method = "GET"
		}
		r := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w
	}
	check := func(path, key, body string, want int) paymentv2.Data {
		t.Helper()
		w := call(path, key, body)
		if w.Code != want {
			t.Fatalf("key %s got %d want %d: %.140s", key, w.Code, want, w.Body.String())
		}
		var pay paymentv2.Payment
		if want == 200 || want == 202 || want == 402 {
			if err := json.Unmarshal(w.Body.Bytes(), &pay); err != nil {
				t.Fatal(err)
			}
			b, err := json.Marshal(pay.Data)
			if err != nil || !contract.ValidDataV2(b) || pay.Data.AmountMinor != 2500 || pay.Data.PaymentID != id {
				t.Fatalf("bad payment projection %+v", pay.Data)
			}
		}
		return pay.Data
	}
	balance := func(total, held, remaining, count int) {
		t.Helper()
		w := call(base+"/"+id.String()+"/refunds", "", "")
		var summary refundSummary
		var refunds []struct {
			ID uuid.UUID `json:"operation_id"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &summary) != nil || json.Unmarshal(summary.Refunds, &refunds) != nil ||
			len(refunds) != count || summary.Pair != pair || summary.PaymentID != id || summary.Currency != "EUR" || summary.Amount != 2500 ||
			summary.Refunded != total || summary.Reserved != held || summary.Available != remaining || strings.Contains(w.Body.String(), "pi_part") {
			t.Fatalf("wrong refund history: %d %s", w.Code, w.Body.String())
		}
	}
	check(base, "create", fmt.Sprintf(`{"payment_id":"%s","external_order_id":"basket","method_id":"card","capture_mode":"manual","currency":"EUR","amount_minor":2500,"instrument_token":"pm_card_visa"}`, id), 200)
	check(ops, "capture", `{"operation":"capture"}`, 200)
	const plain = `{"operation":"refund"}`
	part := func(n int) string { return fmt.Sprintf(`{"operation":"refund","amount_minor":%d,"currency":"EUR"}`, n) }
	check(ops, "not-enabled", part(1000), 400)
	for _, bad := range []string{part(0), part(-1), `{"operation":"refund","amount_minor":1}`, `{"operation":"refund","amount_minor":1,"currency":"USD"}`, `{"operation":"refund","amount_minor":null}`, `{"operation":"capture","amount_minor":1,"currency":"EUR"}`} {
		check(ops, "bad", bad, 400)
	}
	balance(0, 0, 2500, 0)
	// Rotate to a revision which permits partial refunds on this original
	// account, even after it stops accepting new payments.
	c.PartialRefunds, c.Enabled = true, false
	config.Connections[0].connectionInfo = c.connectionInfo
	config.Revision, reg.revision = 2, 2
	if err := repo.applyConnections(ctx, config, []byte("revision-2"), reg); err != nil {
		t.Fatal(err)
	}
	check(ops, "first", part(1000), 503)
	balance(0, 1000, 1500, 1)
	svc = newService()
	router = bind()
	if _, err := db.Exec(ctx, `UPDATE payments.idempotency_keys SET retry_at=now() WHERE response_status=0`); err != nil {
		t.Fatal(err)
	}
	if err := svc.resumeOperations(ctx); err != nil {
		t.Fatal(err)
	}
	pending := check(ops, "first", part(1000), 202)
	if pending.RefundAmountMinor != 1000 || pending.RefundedAmountMinor != 0 {
		t.Fatal("pending counted as paid")
	}
	balance(0, 1000, 1500, 1)
	check(ops, "extra", part(1600), 409)
	check(ops, "first", part(999), 409)
	notify := func(ref, amount, status string, want int) {
		t.Helper()
		payload := fmt.Sprintf(`{"type":"refund.updated","account":"acct_part","livemode":false,"data":{"object":%s}}`, makeRefund(ref, status, amount))
		postConnectionEvent(t, router, "/api/v2/payments/webhooks/stripe/"+c.ID.String(), c.webhookSecrets[0], payload, want)
	}
	notify("re_2", "2500", "succeeded", 503)
	for range 2 {
		notify("re_2", "1000", "succeeded", 204)
	}
	first := check(ops, "first", part(1000), 200)
	if first.Status != "captured" || first.OperationID != pending.OperationID || first.RefundedAmountMinor != 1000 {
		t.Fatal("wrong partial refund")
	}
	balance(1000, 0, 1500, 1)
	report, err := svc.supportReport(ctx, pair, uuid.New(), "", id, uuid.Nil)
	if err != nil || len(report.Cases) != 1 || report.Cases[0].Finding != "matched" || report.Cases[0].RefundAmountMinor != 1000 {
		t.Fatal("partial refund reconciliation", err)
	}
	mu.Lock()
	final["/v1/refunds/re_2"] = makeRefund("re_2", "failed", "1000")
	mu.Unlock()
	report, err = svc.supportReport(ctx, pair, uuid.New(), "", id, uuid.Nil)
	if err != nil || len(report.Cases) != 1 || report.Cases[0].Finding != "mismatch" {
		t.Fatal("remote reversal masked by captured payment status", err)
	}
	mu.Lock()
	final["/v1/refunds/re_2"] = makeRefund("re_2", "succeeded", "1000")
	mu.Unlock()
	balance(1000, 0, 1500, 1)
	check(ops, "too-much", part(1501), 409)
	declined := check(ops, "declined", part(200), 402)
	if declined.RefundedAmountMinor != 1000 || declined.Status != "captured" {
		t.Fatal("decline changed balance")
	}
	balance(1000, 0, 1500, 2)
	codes := make(chan int, 2)
	for _, k := range []string{"race-one", "race-two"} {
		go func() { codes <- call(ops, k, part(1000)).Code }()
	}
	a, b := <-codes, <-codes
	if (a != 202 || b != 409) && (a != 409 || b != 202) {
		t.Fatalf("two claimants: %d %d", a, b)
	}
	notify("re_2", "1000", "failed", 204)
	balance(1000, 1000, 500, 3)
	fixed, err := svc.supportReconcile(ctx, pair, uuid.New(), id)
	if err != nil || fixed.Finding != "reconciled" || fixed.LocalStatus != PaymentStatusCaptured || fixed.RefundedAmountMinor != 2000 {
		t.Fatalf("unexpected reconciliation: %+v %v", fixed, err)
	}
	balance(2000, 0, 500, 3)
	end := check(ops, "rest", plain, 200)
	if end.Status != "refunded" || end.RefundAmountMinor != 500 || end.RefundedAmountMinor != 2500 {
		t.Fatal("wrong remainder")
	}
	if check(ops, "first", part(1000), 200) != first || check(ops, "rest", plain, 200) != end {
		t.Fatal("replay changed an operation")
	}
	check(ops, "duplicate", plain, 409)
	balance(2500, 0, 0, 4)
	// Even when the last operation agrees, the provider may now report a
	// reversal of an older credit. Flag that exact operation for support.
	mu.Lock()
	final["/v1/refunds/re_2"] = makeRefund("re_2", "failed", "1000")
	mu.Unlock()
	notify("re_2", "1000", "failed", 204)
	observed, err := svc.supportReconcile(ctx, pair, uuid.New(), id)
	if err != nil || observed.Finding != "mismatch" || observed.OperationID != first.OperationID || observed.RefundAmountMinor != 1000 || observed.ObservedStatus != "failed" {
		t.Fatalf("older reversal missing: %+v %v", observed, err)
	}
	balance(2500, 0, 0, 4)
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM payments.outbox WHERE event_type='payment.partially_refunded'`).Scan(&n); err != nil || n != 2 {
		t.Fatal("wrong event count", n, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(attempts) != 5 {
		t.Fatal("unexpected provider calls")
	}
}
