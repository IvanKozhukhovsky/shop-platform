//go:build integration

package checkout_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/inventory"
	"shop-platform/internal/orders"
	"shop-platform/internal/payments"
	"shop-platform/internal/testutil"
)

// The production gate must run before any schema change. Model the old
// release's terminal snapshot and exercise incomplete snapshots in isolated
// transactions. No test or operator step contacts an external processor.
func TestCheckoutUpgrade(t *testing.T) {
	ctx := t.Context()
	pool := testutil.EmptyPostgres(t, "orders")
	testutil.Migrate(t, pool, "orders", 0, 2)
	testutil.Migrate(t, pool, "payments", 0, 4)
	testutil.Migrate(t, pool, "inventory", 0, 1)
	preflight, err := os.ReadFile("../../infra/preflight/checkout.sql")
	if err != nil {
		t.Fatal(err)
	}

	owner, product, order, payment, reservation := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Settled by the legacy application: one successful charge, two units
	// reserved, both old events already published. Old capture payloads had no currency.
	exec(`INSERT INTO orders.orders(id,user_id,total_cents,status,latest_payment_id)
		VALUES($1,$2,2500,'confirmed',$3)`, order, owner, payment)
	exec(`INSERT INTO orders.order_items(order_id,product_id,qty,price_cents) VALUES($1,$2,2,1250)`, order, product)
	exec(`INSERT INTO inventory.stocks(product_id,qty) VALUES($1,8)`, product)
	exec(`INSERT INTO inventory.reservations(id,order_id,product_id,qty,status)
		VALUES($1,$2,$3,2,'reserved')`, reservation, order, product)
	exec(`INSERT INTO payments.payments(id,order_id,amount_cents,status,transaction_id,provider_name,authorized_at,captured_at)
		VALUES($1,$2,2500,'captured','legacy-reference','mock',now(),now())`, payment, order)
	items := []inventory.ReservationItemRequest{{ProductID: product, Qty: 2}}
	created := inventory.OrderCreatedEventData{OrderID: order, UserID: owner, Items: items, TotalCents: 2500}
	exec(`INSERT INTO orders.outbox(aggregate,event_type,payload,processed_at)
		VALUES('order','order.created',$1,now())`, created)
	captured := map[string]any{"payment_id": payment, "order_id": order, "amount_cents": 2500, "status": "captured"}
	exec(`INSERT INTO payments.outbox(aggregate_id,event_type,payload,processed_at)
		VALUES($1,'payment.captured',$2,now())`, payment, captured)
	authKey, captureKey := "payments.authorize:"+order.String(), "payments.capture:"+payment.String()
	exec(`INSERT INTO payments.idempotency_keys(key,response_status,response_body,expires_at)
		VALUES($1,200,$2,now()+interval '1 day'), ($3,200,$4,now()+interval '1 day')`, authKey,
		map[string]any{"payment_id": payment, "order_id": order, "amount_cents": 2500, "currency": "USD", "status": "authorized"},
		captureKey, captured)

	for _, tc := range []struct{ name, fixture, blocker string }{
		{"missing_payment_link", `UPDATE orders.orders SET status='pending',latest_payment_id=NULL;
			DELETE FROM payments.idempotency_keys`, "orders.pending"},
		{"captured_before_confirmation", `UPDATE orders.orders SET status='pending'`, "orders.pending"},
		{"authorized_hold", `UPDATE orders.orders SET status='pending'; UPDATE payments.payments SET status='authorized',captured_at=NULL`, "payments.unsettled"},
		{"unknown_result", `INSERT INTO payments.payments(order_id,amount_cents,status) VALUES(gen_random_uuid(),2500,'pending')`, "payments.unsettled"},
		{"lost_capture_reply", `UPDATE orders.orders SET latest_payment_id=NULL`, "payments.order_mismatch"},
		{"old_order_message", `UPDATE orders.outbox SET processed_at=NULL`, "orders.outbox"},
		{"old_capture_message", `UPDATE payments.outbox SET processed_at=NULL`, "payments.outbox"},
		{"provider_reference_collision", `INSERT INTO payments.payments(order_id,amount_cents,status,transaction_id)
			VALUES(gen_random_uuid(),2500,'failed','legacy-reference')`, "payments.duplicate_reference"},
		{"duplicate_reservation", `INSERT INTO inventory.reservations(order_id,product_id,qty,status)
			SELECT order_id,product_id,qty,status FROM inventory.reservations`, "inventory.unreconciled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err := tx.Exec(ctx, tc.fixture); err != nil {
				t.Fatal(err)
			}
			before := legacySnapshot(t, tx)
			// Use a savepoint so the blocked snapshot remains observable after
			// PostgreSQL aborts the preflight statement.
			err = pgx.BeginFunc(ctx, tx, func(check pgx.Tx) error {
				_, err := check.Exec(ctx, string(preflight))
				return err
			})
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "P0001" || !strings.Contains(failure.Message, tc.blocker) {
				t.Fatalf("expected preflight blocker %s, got %v", tc.blocker, err)
			}
			if legacySnapshot(t, tx) != before {
				t.Fatal("preflight changed the blocked checkout")
			}
			for _, sensitive := range []string{order.String(), owner.String(), payment.String(), "legacy-reference", "2500"} {
				if strings.Contains(failure.Message, sensitive) {
					t.Fatal("preflight disclosed private data")
				}
			}
		})
	}

	// Only the settled legacy snapshot can advance. The gate itself must also
	// succeed using a read-only connection and without altering application data.
	err = pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, string(preflight))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "orders", 2, 0)
	testutil.Migrate(t, pool, "payments", 4, 0)
	testutil.Migrate(t, pool, "inventory", 1, 0)

	t.Setenv("ENV", "test")
	t.Setenv("PAYMENT_PROVIDER", "mock")
	t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "")
	t.Setenv("PAYMENT_MOCK_CONFIG", `{"authorize_success_rate":1,"capture_success_rate":1}`)
	log := zaptest.NewLogger(t)
	registry, err := payments.NewProviderRegistry()
	if err != nil {
		t.Fatal(err)
	}
	paymentRepo := payments.NewRepository(pool, log)
	paymentService := payments.NewService(paymentRepo, log, paymentMetrics(), 24*time.Hour, registry)
	router := chi.NewRouter()
	token := uuid.NewString()
	payments.NewHandler(paymentService, log, token, "").RegisterRoutes(router)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		router.ServeHTTP(w, r)
	}))
	defer server.Close()
	svc := orders.NewService(orders.NewRepository(pool, log), log, orderMetrics(), orders.NewHTTPPaymentClient(server.URL, token, log), catalog{}, "USD")
	stock := inventory.NewService(inventory.NewRepository(pool, log), log, inventoryMetrics(), nil)
	if err := stock.ReleaseReservation(ctx, reservation, ""); !errors.Is(err, inventory.ErrReservationNotFound) {
		t.Fatalf("manual release of a legacy order reservation returned %v", err)
	}
	var oldCapture kafka.Event
	oldCapture.SchemaVersion = 1
	if err := pool.QueryRow(ctx, `SELECT event_id::text,aggregate_id::text,event_type,payload,created_at
		FROM payments.outbox WHERE event_type='payment.captured'`).Scan(&oldCapture.EventID, &oldCapture.AggregateID, &oldCapture.EventType, &oldCapture.Data, &oldCapture.OccurredAt); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT payload FROM orders.outbox WHERE event_type='order.created'`).Scan(&created); err != nil {
		t.Fatal(err)
	}
	reserved, err := kafka.NewEvent("inventory.reserved", order.String(), map[string]any{"order_id": order, "reservations": items}, "")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := stock.HandleOrderCreated(ctx, &created, ""); err != nil {
			t.Fatal(err)
		}
		if err := svc.HandleEvent(ctx, reserved); err != nil {
			t.Fatal(err)
		}
		if err := svc.HandleEvent(ctx, &oldCapture); err != nil {
			t.Fatal(err)
		}
	}
	if requests.Load() != 0 {
		t.Fatalf("replay started %d payment requests", requests.Load())
	}

	// Legacy keys have no request fingerprint. Reject ambiguous retries.
	for _, op := range []struct {
		kind, key string
		body      any
	}{
		{"authorize", authKey, payments.AuthorizeRequest{OrderID: order, AmountCents: 2500, Currency: "USD"}},
		{"capture", captureKey, payments.CaptureRequest{PaymentID: payment}},
	} {
		body, err := json.Marshal(op.body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/payments/"+op.kind, bytes.NewReader(body))
		req.Header.Set("Idempotency-Key", op.key)
		req.Header.Set("X-Service-Token", token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != http.StatusConflict {
			t.Fatalf("legacy %s replay returned HTTP %d", op.kind, w.Code)
		}
	}
	current, err := svc.GetOrder(ctx, order, owner)
	if err != nil || current.Status != orders.OrderStatusConfirmed || current.LatestPaymentID != payment || current.PaymentStatus != "captured" || current.Currency != "USD" {
		t.Fatalf("incorrect migrated order: %+v, %v", current, err)
	}
	var preserved bool
	err = pool.QueryRow(ctx, `SELECT
		(SELECT count(*)=1 AND bool_and(id=$1 AND status='captured' AND transaction_id='legacy-reference') FROM payments.payments)
		AND (SELECT count(*)=2 AND bool_and(response_status=200 AND request_hash IS NULL AND response_body->>'payment_id'=$1::uuid::text) FROM payments.idempotency_keys)
		AND (SELECT count(*)=1 AND bool_and(processed_at IS NOT NULL AND event_id IS NOT NULL) FROM payments.outbox)
		AND (SELECT count(*)=1 AND bool_and(processed_at IS NOT NULL AND event_id IS NOT NULL) FROM orders.outbox)
		AND (SELECT count(*)=1 AND bool_and(id=$2 AND status='reserved' AND source='orders' AND qty=2) FROM inventory.reservations)
		AND (SELECT qty=8 FROM inventory.stocks WHERE product_id=$3)
		AND NOT EXISTS (SELECT FROM inventory.outbox)`, payment, reservation, product).Scan(&preserved)
	if err != nil || !preserved {
		t.Fatalf("migration or replay changed settled data: %v", err)
	}
}

func legacySnapshot(t *testing.T, tx pgx.Tx) string {
	t.Helper()
	var snapshot string
	err := tx.QueryRow(t.Context(), `SELECT jsonb_build_array(
		(SELECT jsonb_agg(o ORDER BY id) FROM orders.orders o),
		(SELECT jsonb_agg(i ORDER BY order_id, product_id) FROM orders.order_items i),
		(SELECT jsonb_agg(e ORDER BY id) FROM orders.outbox e),
		(SELECT jsonb_agg(p ORDER BY id) FROM payments.payments p),
		(SELECT jsonb_agg(k ORDER BY key) FROM payments.idempotency_keys k),
		(SELECT jsonb_agg(e ORDER BY id) FROM payments.outbox e),
		(SELECT jsonb_agg(r ORDER BY id) FROM inventory.reservations r),
		(SELECT jsonb_agg(s ORDER BY product_id) FROM inventory.stocks s)
	)::text`).Scan(&snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}
