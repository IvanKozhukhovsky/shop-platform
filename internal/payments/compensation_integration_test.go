//go:build integration

package payments

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

// An order can have a replacement attempt by the time a previous, terminal
// attempt actually settles. A late payment must never become a new sale.
func TestLateSettlementRecovery(t *testing.T) {
	ctx := t.Context()
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, zap.NewNop())
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	first, order, second := uuid.New(), uuid.New(), uuid.New()
	var posts atomic.Int32
	var mu sync.Mutex
	refunds := map[string]bool{}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Force a fresh socket for the POST. net/http transparently retries
		// idempotent requests after a reused idle connection closes.
		w.Header().Set("Connection", "close")
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/payment_intents/pi_old", "GET /v1/payment_intents/pi_foreign":
			_, _ = fmt.Fprintf(w, `{"id":%q,"status":"succeeded","amount":3500,"amount_received":3500,"currency":"eur","metadata":{"internal_payment_id":%q,"order_id":%q}}`, r.URL.Path[len("/v1/payment_intents/"):], first.String(), order.String())
		case "POST /v1/refunds":
			key := r.Header.Get("Idempotency-Key")
			if key == "" || r.FormValue("payment_intent") != "pi_old" || r.FormValue("metadata[internal_payment_id]") != first.String() {
				t.Error("wrong refund")
			}
			mu.Lock()
			refunds[key] = true
			mu.Unlock()
			if posts.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
			_, _ = w.Write([]byte(`{"id":"re_old","payment_intent":"pi_old","currency":"eur","amount":3500,"status":"pending"}`))
		case "GET /v1/refunds/re_old":
			_, _ = fmt.Fprintf(w, `{"id":"re_old","payment_intent":"pi_old","currency":"eur","amount":3500,"status":"succeeded","metadata":{"internal_payment_id":%q}}`, first.String())
		default:
			t.Errorf("unexpected provider call %s", r.URL.Path)
			w.WriteHeader(400)
		}
	}))
	defer remote.Close()
	c := &connection{connectionInfo: connectionInfo{Pair: pair, ID: uuid.New(), Account: "acct_test", Mode: "test", Provider: ProviderStripe}, provider: NewStripeProvider("dummy", remote.URL)}
	reg := &ProviderRegistry{revision: 1, connections: map[uuid.UUID]*connection{c.ID: c}}
	m := &manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{{connectionInfo: c.connectionInfo}}}
	if err := repo.applyConnections(ctx, m, []byte("first"), reg); err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, zap.NewNop(), testMetrics(), time.Hour, reg)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	add := func(id uuid.UUID, ref, state string) {
		exec(`INSERT INTO payments.payments(id,order_id,external_order_id,amount_cents,currency,provider_name,transaction_id,
   application_id,shop_id,connection_id,account_id,status) VALUES($1,$2,'same',3500,'EUR','stripe',$3,$4,$5,$6,$7,$8)`, id, order, ref, pair.ApplicationID, pair.ShopID, c.ID, c.Account, state)
	}
	add(first, "pi_old", "voided")
	add(second, "pi_active", "authorized")
	exec(`UPDATE payments.payments SET next_check_at=now() WHERE id=$1`, first)
	// Simulate a missing notification. Polling queues compensation without
	// changing either the previous status or the replacement's ownership.
	if err := svc.checkPending(ctx); err != nil {
		t.Fatal(err)
	}
	event := &stripeObject{ID: "pi_old", Status: "succeeded", Amount: 3500, AmountReceived: 3500, Currency: "eur"}
	replay := func() {
		t.Helper()
		if err := svc.applyStripeFor(ctx, c, event, false); err != nil {
			t.Fatal(err)
		}
	}
	replay()
	check := func(id uuid.UUID, expected string) {
		t.Helper()
		var state string
		if err := db.QueryRow(ctx, "SELECT state FROM payments.late_settlements WHERE payment_id=$1", id).Scan(&state); err != nil || state != expected {
			t.Fatalf("compensation %s want %s err %v", state, expected, err)
		}
	}
	check(first, "queued")
	run := func() {
		t.Helper()
		if err := svc.processCompensations(ctx); err != nil {
			t.Fatal(err)
		}
	}
	run()
	check(first, "queued")
	if posts.Load() != 1 {
		t.Fatal("lost response not exercised")
	}
	// A new service instance and eight workers all see the same persisted job.
	svc = NewService(repo, zap.NewNop(), testMetrics(), time.Hour, reg)
	exec("UPDATE payments.late_settlements SET next_check_at=now()")
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := svc.processCompensations(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	check(first, "pending")
	exec("UPDATE payments.late_settlements SET next_check_at=now()")
	run()
	check(first, "refunded")
	replay()
	run()
	report, err := svc.supportReport(ctx, pair, uuid.New(), "stripe", first, uuid.Nil)
	if err != nil || len(report.Cases) != 1 || report.Cases[0].Compensation != "refunded" || report.Cases[0].CompensationID == uuid.Nil {
		t.Fatal("missing scoped refund record", err)
	}
	// A correct amount and currency on a different object are not proof.
	foreign := uuid.New()
	add(foreign, "pi_foreign", "failed")
	event.ID = "pi_foreign"
	replay()
	run()
	check(foreign, "review")
	expired := uuid.New()
	add(expired, "pi_expired", "voided")
	event.ID = "pi_expired"
	replay()
	exec("UPDATE payments.late_settlements SET created_at=now()-interval '24 hours' WHERE payment_id=$1", expired)
	run()
	check(expired, "review")
	var safe bool
	err = db.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM payments.outbox)
  AND EXISTS (SELECT FROM payments.payments WHERE id=$1 AND status='authorized')
  AND EXISTS (SELECT FROM payments.payments WHERE id=$2 AND status='voided')`, second, first).Scan(&safe)
	if err != nil || !safe {
		t.Fatal("late payment changed the sale", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if posts.Load() != 2 || len(refunds) != 1 || !refunds[report.Cases[0].CompensationID.String()] {
		t.Fatal("multiple monetary operations or changed key")
	}
}
