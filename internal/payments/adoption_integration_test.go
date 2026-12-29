//go:build integration

package payments

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestConnectionAdoptionRequiresSettledVerifiedHistory(t *testing.T) {
	ctx := t.Context()
	db := testutil.EmptyPostgres(t, "payments")
	testutil.Migrate(t, db, "payments", 0, 7)
	repo := NewRepository(db, zap.NewNop())
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id, orderID, op := uuid.New(), uuid.New(), uuid.New()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO payments.payments
		(id,order_id,application_id,shop_id,external_order_id,provider_name,amount_cents,currency,status,transaction_id,refund_id,last_operation_id)
		VALUES ($1,$2,$3,$4,'paid','stripe',500,'USD','refunded','pi_old','re_old',$5),
		       (gen_random_uuid(),gen_random_uuid(),$3,$4,'declined','stripe',500,'USD','failed',NULL,NULL,gen_random_uuid())`,
		id, orderID, pair.ApplicationID, pair.ShopID, op)
	exec(`INSERT INTO payments.idempotency_keys
		(application_id,shop_id,key,payment_id,operation_id,operation,response_status,response_body)
		VALUES ($1,$2,'current',$3,$4,'refund',200,'{}'),
		       ($1,$2,'obsolete',$3,gen_random_uuid(),'authorize',202,'{}')`, pair.ApplicationID, pair.ShopID, id, op)
	testutil.Migrate(t, db, "payments", 7, 8)

	var scenario atomic.Value
	var calls atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		key, _, _ := r.BasicAuth()
		if r.Method != http.MethodGet || key != "selected" || db.Stat().AcquiredConns() != 0 {
			t.Error("expected a read on the selected account outside all database transactions")
			w.WriteHeader(400)
			return
		}
		metadata := map[string]string{"internal_payment_id": id.String(), "order_id": orderID.String()}
		obj := map[string]any{"status": "succeeded", "amount": 500, "currency": "usd", "metadata": metadata}
		switch r.URL.Path {
		case "/v1/payment_intents/pi_old":
			obj["id"], obj["amount_received"] = "pi_old", 500
			switch scenario.Load() {
			case "not found":
				w.WriteHeader(404)
				return
			case "wrong payment":
				metadata["internal_payment_id"] = uuid.NewString()
			case "wrong intent":
				obj["id"] = "pi_other"
			case "wrong amount":
				obj["amount_received"] = 400
			case "wrong currency":
				obj["currency"] = "eur"
			case "wrong status":
				obj["status"] = "processing"
			case "row changed":
				if _, err := db.Exec(ctx, `UPDATE payments.payments SET updated_at=now() WHERE id=$1`, id); err != nil {
					t.Error(err)
				}
			case "new command":
				if _, err := db.Exec(ctx, `UPDATE payments.idempotency_keys SET response_status=0 WHERE key='current'`); err != nil {
					t.Error(err)
				}
			}
		case "/v1/refunds/re_old":
			obj["id"], obj["payment_intent"] = "re_old", "pi_old"
			switch scenario.Load() {
			case "wrong refund":
				obj["id"] = "re_other"
			case "wrong parent":
				obj["payment_intent"] = "pi_other"
			case "missing refund proof":
				delete(obj, "metadata")
			case "unfinished refund":
				obj["status"] = "pending"
			}
		default:
			t.Errorf("unexpected Stripe request %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		if err := json.NewEncoder(w).Encode(obj); err != nil {
			t.Error(err)
		}
	}))
	defer remote.Close()
	c := &connection{connectionInfo: connectionInfo{ID: uuid.New(), Pair: pair, Provider: ProviderStripe,
		Account: "acct_verified", Mode: "test"}, provider: NewStripeProvider("selected", remote.URL)}
	reg := &ProviderRegistry{revision: 1, connections: map[uuid.UUID]*connection{c.ID: c}}
	apply := func() error {
		m := &manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{{connectionInfo: c.connectionInfo}}}
		return repo.applyConnections(ctx, m, []byte("hash"), reg)
	}
	reject := func(name string) {
		t.Helper()
		scenario.Store(name)
		if err := apply(); !errors.Is(err, errConnection) {
			t.Fatalf("%s: expected adoption refusal, got %v", name, err)
		}
		var changed bool
		err := db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM payments.payments WHERE connection_id IS NOT NULL)
			OR EXISTS (SELECT FROM payments.connections) OR EXISTS (SELECT FROM payments.connection_revisions)`).Scan(&changed)
		if err != nil || changed {
			t.Fatalf("%s: failed adoption changed local state: %v", name, err)
		}
	}
	reject("no explicit adoption")
	c.Adopt = true
	for _, status := range []string{"pending", "authorized", "processing", "refund_pending", "requires_action"} {
		exec(`UPDATE payments.payments SET status=$1 WHERE id=$2`, status, id)
		reject(status)
	}
	exec(`UPDATE payments.payments SET status='refunded' WHERE id=$1`, id)
	exec(`UPDATE payments.idempotency_keys SET response_status=0 WHERE key='current'`)
	reject("unresolved command")
	exec(`UPDATE payments.idempotency_keys SET response_status=202 WHERE key='current'`)
	reject("active 202")
	exec(`UPDATE payments.idempotency_keys SET response_status=200 WHERE key='current'`)
	if calls.Load() != 0 {
		t.Fatal("queried Stripe before confirming safe local state")
	}
	for _, name := range []string{"not found", "wrong payment", "wrong intent", "wrong amount", "wrong currency",
		"wrong status", "wrong refund", "wrong parent", "missing refund proof", "unfinished refund", "row changed", "new command"} {
		reject(name)
	}
	exec(`UPDATE payments.idempotency_keys SET response_status=200 WHERE key='current'`)
	scenario.Store("ok")
	calls.Store(0)
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	var count int
	err := db.QueryRow(ctx, `SELECT count(*) FROM payments.payments WHERE connection_id=$1 AND account_id=$2`, c.ID, c.Account).Scan(&count)
	if err != nil || count != 2 || calls.Load() != 2 {
		t.Fatalf("adopted %d rows with %d provider reads: %v", count, calls.Load(), err)
	}
	if err := apply(); err != nil || calls.Load() != 2 {
		t.Fatalf("already bound rows rechecked on restart: %v", err)
	}
}
