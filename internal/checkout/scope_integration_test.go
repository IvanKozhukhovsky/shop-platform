//go:build integration

package checkout_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/auth"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/gateway"
	"shop-platform/internal/inventory"
	"shop-platform/internal/orders"
	"shop-platform/internal/payments"
	"shop-platform/internal/testutil"
)

// The same buyer uses the same checkout key and basket in two shops. A second
// buyer is admitted to just one shop and must not see the first buyer's orders.
// Exercise the real HTTP boundaries and replay actual outbox records in place
// of the Kafka transport.
func TestScopedCheckout(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	pool := testutil.Postgres(t, "orders", "payments", "inventory")
	t.Setenv("ENV", "test")
	t.Setenv("PAYMENT_PROVIDER", "mock")
	t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "")
	t.Setenv("PAYMENT_MOCK_CONFIG", `{"authorize_success_rate":1,"capture_success_rate":1,"refund_success_rate":1}`)

	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	buyer, other := uuid.New(), uuid.New()
	policy := func(users bool, permissions ...string) *scope.Policy {
		t.Helper()
		var grants []map[string]any
		for _, p := range []scope.Pair{a, b} {
			g := map[string]any{"application_id": p.ApplicationID, "shop_id": p.ShopID,
				"tokens": []string{uuid.NewString()}, "permissions": permissions}
			if users {
				g["users"] = []uuid.UUID{buyer}
				if p == b {
					g["users"] = []uuid.UUID{buyer, other}
				}
			}
			grants = append(grants, g)
		}
		raw, err := json.Marshal(grants)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "scope.json")
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		p, err := scope.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	orderAccess := policy(true, "orders.create", "orders.read", "orders.cancel")
	paymentAccess := policy(false, "payments.create", "payments.read", "payments.capture", "payments.void", "payments.refund")

	registry, err := payments.NewProviderRegistry()
	if err != nil {
		t.Fatal(err)
	}
	paymentSvc := payments.NewService(payments.NewRepository(pool, log), log, paymentMetrics(), 24*time.Hour, registry)
	paymentRoutes := chi.NewRouter()
	payments.NewHandler(paymentSvc, log, "", "").RegisterScopedRoutes(paymentRoutes, paymentAccess)
	var paymentCalls atomic.Int32
	paymentServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paymentCalls.Add(1)
		paymentRoutes.ServeHTTP(w, r)
	}))
	defer paymentServer.Close()

	orderRepo := orders.NewScopedRepository(pool, log, orderAccess.Pairs())
	svc := orders.NewService(orderRepo, log, orderMetrics(), orders.NewScopedPaymentClient(paymentServer.URL, paymentAccess, log), catalog{}, "USD")
	orderRoutes := chi.NewRouter()
	orders.NewHandler(svc, log, orderMetrics()).RegisterScopedRoutes(orderRoutes, orderAccess)
	orderServer := httptest.NewServer(orderRoutes)
	defer orderServer.Close()

	jwtSecret := uuid.NewString()
	jwt := auth.NewJWTService(jwtSecret, "", time.Hour, time.Hour)
	router := chi.NewRouter()
	router.Use(gateway.NewJWTValidator(jwtSecret, log).Middleware())
	gateway.RegisterScopedOrders(router, &gateway.Config{OrdersAccess: orderAccess, Services: gateway.ServiceEndpoints{Orders: orderServer.URL}}, log)

	product := uuid.New()
	stock := inventory.NewService(inventory.NewRepository(pool, log), log, inventoryMetrics(), nil)
	if _, err := stock.AdjustStock(ctx, &inventory.AdjustStockRequest{ProductID: product, Delta: 4}, "", "trace"); err != nil {
		t.Fatal(err)
	}
	request := func(user uuid.UUID, pair scope.Pair, method, suffix string, expected int) orders.OrderResponse {
		t.Helper()
		token, err := jwt.GenerateAccessToken(user, "customer")
		if err != nil {
			t.Fatal(err)
		}
		body := ""
		if method == "POST" && suffix == "" {
			body = `{"currency":"USD","payment_method":"pm_card_visa","items":[{"product_id":"` + product.String() + `","qty":2}]}`
		}
		req := httptest.NewRequestWithContext(ctx, method, pair.Path()+"/orders"+suffix, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", "same-checkout")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Application-ID", a.ApplicationID.String())
		req.Header.Set("X-Shop-ID", a.ShopID.String())
		req.Header.Set("X-User-ID", buyer.String())
		req.Header.Set("X-Service-Token", "forged")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != expected {
			t.Fatalf("%s %s got HTTP %d, want %d", method, suffix, rec.Code, expected)
		}
		var o orders.OrderResponse
		if expected == 200 || expected == 201 {
			if err := json.Unmarshal(rec.Body.Bytes(), &o); err != nil {
				t.Fatal(err)
			}
			if o.ID == uuid.Nil || o.UserID != user || o.ApplicationID != pair.ApplicationID || o.ShopID != pair.ShopID {
				t.Fatal("order identity mismatch")
			}
		}
		return o
	}

	buy := func(pair scope.Pair) orders.OrderResponse {
		t.Helper()
		o := request(buyer, pair, "POST", "", 201)
		if repeated := request(buyer, pair, "POST", "", 201); repeated.ID != o.ID {
			t.Fatal("duplicate checkout")
		}
		var data inventory.OrderCreatedEventData
		if err := pool.QueryRow(ctx, `SELECT payload FROM orders.outbox WHERE event_type='order.created'
			AND application_id=$1 AND shop_id=$2 AND payload->>'order_id'=$3`, pair.ApplicationID, pair.ShopID, o.ID.String()).Scan(&data); err != nil {
			t.Fatal(err)
		}
		if data.Pair != pair {
			t.Fatal("lost inventory scope")
		}
		if err := stock.HandleOrderCreated(ctx, &data, "trace"); err != nil {
			t.Fatal(err)
		}
		var reserved kafka.Event
		if err := pool.QueryRow(ctx, `SELECT payload FROM inventory.outbox WHERE event_type='inventory.reserved' AND aggregate_id=$1`, o.ID).Scan(&reserved); err != nil {
			t.Fatal(err)
		}
		reserved.Topic = "inventory.events"
		for range 2 {
			if err := svc.HandleEvent(ctx, &reserved); err != nil {
				t.Fatal(err)
			}
		}
		paid := request(buyer, pair, "GET", "/"+o.ID.String(), 200)
		if paid.Status != "confirmed" || paid.PaymentStatus != "captured" || paid.TotalCents != 2500 || paid.LatestPaymentID == uuid.Nil {
			t.Fatalf("unexpected settlement %s/%s", paid.Status, paid.PaymentStatus)
		}
		return paid
	}
	first, second := buy(a), buy(b)
	if first.ID == second.ID || first.LatestPaymentID == second.LatestPaymentID || paymentCalls.Load() != 4 {
		t.Fatal("non-isolated or duplicate charge")
	}

	// A real event on a foreign topic or with another shop's context cannot
	// even create an inbox receipt. A matching delivery is recorded once.
	var e kafka.Event
	e.SchemaVersion = 2
	err = pool.QueryRow(ctx, `SELECT event_id::text, aggregate_id::text,event_type,payload,created_at FROM payments.outbox
		WHERE application_id=$1 AND shop_id=$2 AND aggregate_id=$3 AND event_type='payment.captured'`,
		a.ApplicationID, a.ShopID, first.LatestPaymentID).Scan(&e.EventID, &e.AggregateID, &e.EventType, &e.Data, &e.OccurredAt)
	if err != nil {
		t.Fatal(err)
	}
	e.Topic = b.Topic("payments.events")
	if err := svc.HandleEvent(ctx, &e); err != nil {
		t.Fatal(err)
	}
	var d paymentv2.Data
	if err := json.Unmarshal(e.Data, &d); err != nil {
		t.Fatal(err)
	}
	d.Pair = b
	foreign := e
	foreign.Data, err = json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleEvent(ctx, &foreign); err != nil {
		t.Fatal(err)
	}
	inbox := func(expected int) {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM orders.payment_inbox WHERE event_id=$1`, e.EventID).Scan(&n); err != nil || n != expected {
			t.Fatalf("inbox %d want %d, err=%v", n, expected, err)
		}
	}
	inbox(0)
	e.Topic = a.Topic("payments.events")
	for range 2 {
		if err := svc.HandleEvent(ctx, &e); err != nil {
			t.Fatal(err)
		}
	}
	inbox(1)

	ownA, ownB := "/"+first.ID.String(), "/"+second.ID.String()
	for _, op := range []struct{ method, suffix string }{{"GET", ""}, {"POST", "/cancel"}} {
		request(other, a, op.method, ownA+op.suffix, 403)
		request(other, b, op.method, ownB+op.suffix, 404)
		request(buyer, b, op.method, ownA+op.suffix, 404)
	}
	if paymentCalls.Load() != 4 {
		t.Fatal("foreign request reached Payments")
	}
	request(buyer, a, "POST", ownA+"/cancel", 204)
	if got := request(buyer, a, "GET", ownA, 200); got.Status != "cancelled" || got.PaymentStatus != "refunded" {
		t.Fatal("missing refund")
	}
	if got := request(buyer, b, "GET", ownB, 200); got.Status != "confirmed" || got.PaymentStatus != "captured" {
		t.Fatal("other shop changed after refund")
	}
	if paymentCalls.Load() != 5 {
		t.Fatal("unexpected payment operation count")
	}
}
