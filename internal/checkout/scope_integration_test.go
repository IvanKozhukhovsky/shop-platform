//go:build integration

package checkout_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/auth"
	storecatalog "shop-platform/internal/catalog"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/gateway"
	"shop-platform/internal/inventory"
	"shop-platform/internal/orders"
	"shop-platform/internal/payments"
	"shop-platform/internal/qrsim"
	"shop-platform/internal/reporting"
	"shop-platform/internal/testutil"
)

var catalogMetrics = sync.OnceValue(storecatalog.NewMetrics)

// The same buyer uses the same checkout key and basket in two shops. A second
// buyer is admitted to just one shop and must not see the first buyer's orders.
// Exercise the real HTTP boundaries and replay actual outbox records in place
// of the Kafka transport.
func TestScopedCheckout(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	pool := testutil.Postgres(t, "orders", "payments", "inventory", "catalog", "reporting")
	t.Setenv("ENV", "test")
	t.Setenv("PAYMENT_PROVIDER", "mock")
	t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "")
	t.Setenv("PAYMENT_MOCK_CONFIG", `{"authorize_success_rate":1,"capture_success_rate":1,"refund_success_rate":1}`)

	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	buyer, other := uuid.New(), uuid.New()
	staff := map[scope.Pair]uuid.UUID{a: uuid.New(), b: uuid.New()}
	policy := func(users string, permissions ...string) *scope.Policy {
		t.Helper()
		var grants []map[string]any
		for _, p := range []scope.Pair{a, b} {
			g := map[string]any{"application_id": p.ApplicationID, "shop_id": p.ShopID,
				"tokens": []string{uuid.NewString()}, "permissions": permissions}
			switch users {
			case "staff":
				g["users"] = []uuid.UUID{staff[p]}
			case "buyer":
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
	orderAccess := policy("buyer", "orders.create", "orders.read", "orders.cancel")
	paymentAccess := policy("service", "payments.methods", "payments.create", "payments.read", "payments.capture", "payments.void", "payments.refund")

	repo := payments.NewRepository(pool, log)
	paymentRoutes := chi.NewRouter()
	var paymentCalls, lookups atomic.Int32
	paymentServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/payments/methods") {
			lookups.Add(1)
		} else if r.Method == "POST" && !strings.Contains(r.URL.Path, "/webhooks/") {
			paymentCalls.Add(1)
		}
		paymentRoutes.ServeHTTP(w, r)
	}))
	connection := uuid.New()
	qrKey, hook := "qrs_test_"+uuid.NewString(), "qrwhsec_"+uuid.NewString()
	sim, err := qrsim.New(qrsim.Config{AccountID: "sim_b", ConnectionID: connection, APIKey: qrKey, WebhookSecret: hook,
		WebhookURL: "http://" + paymentServer.Listener.Addr().String() + "/api/v2/payments/webhooks/qr_simulator/" + connection.String(),
		StateFile:  filepath.Join(t.TempDir(), "sim.json")})
	if err != nil {
		t.Fatal(err)
	}
	qr := httptest.NewServer(sim)
	defer qr.Close()
	secret := func(s string) string {
		t.Helper()
		name := filepath.Join(t.TempDir(), "credential")
		if err := os.WriteFile(name, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		return name
	}
	manifest := map[string]any{"revision": 1, "actor_id": uuid.New(), "connections": []any{
		map[string]any{"application_id": a.ApplicationID, "shop_id": a.ShopID, "connection_id": uuid.New(), "account_id": "store_a", "partial_refunds": true, "mode": "test", "provider": "mock", "enabled": true, "capabilities": []any{
			map[string]any{"method_id": "card", "capture_mode": "manual", "currencies": []string{"EUR"}, "minimum_minor": 1, "maximum_minor": 10000},
		}},
		map[string]any{"application_id": b.ApplicationID, "shop_id": b.ShopID, "connection_id": uuid.New(), "account_id": "store_b", "mode": "test", "provider": "mock", "enabled": true, "capabilities": []any{
			map[string]any{"method_id": "card", "capture_mode": "manual", "currencies": []string{"SGD"}, "minimum_minor": 1, "maximum_minor": 10000},
		}},
		map[string]any{"application_id": b.ApplicationID, "shop_id": b.ShopID, "connection_id": connection, "account_id": "sim_b",
			"mode": "test", "provider": "qr_simulator", "enabled": true, "key_file": secret(qrKey), "webhook_files": []string{secret(hook)},
			"simulator_url": qr.URL, "capabilities": []any{
				map[string]any{"method_id": "qr", "capture_mode": "automatic", "currencies": []string{"SGD"}, "minimum_minor": 2500, "maximum_minor": 10000},
			}},
	}}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "connections.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	registry, err := repo.ConfigureConnections(ctx, paymentAccess, path)
	if err != nil {
		t.Fatal(err)
	}
	paymentSvc := payments.NewService(repo, log, paymentMetrics(), 24*time.Hour, registry)
	payments.NewHandler(paymentSvc, log, "", "").RegisterScopedRoutes(paymentRoutes, paymentAccess)
	paymentServer.Start()
	defer paymentServer.Close()

	catalogAccess := policy("staff", "catalog.write", "catalog.read")
	inventoryAccess := policy("staff", "inventory.adjust", "inventory.reserve")
	cm := catalogMetrics()
	catRoutes := chi.NewRouter()
	cat := storecatalog.NewService(storecatalog.NewRepository(pool, log), log, cm)
	storecatalog.NewHandler(cat, log, cm).RegisterScopedRoutes(catRoutes, catalogAccess)
	catServer := httptest.NewServer(catRoutes)
	defer catServer.Close()
	stockRepo := inventory.NewScopedRepository(pool, log, inventoryAccess.Pairs())
	stock := inventory.NewService(stockRepo, log, inventoryMetrics(), nil)
	invRoutes := chi.NewRouter()
	inventory.NewHandler(stock, log).RegisterScopedRoutes(invRoutes, inventoryAccess)
	invServer := httptest.NewServer(invRoutes)
	defer invServer.Close()
	reportAccess := policy("staff", "reports.read")
	reports := reporting.NewService(reporting.NewScopedRepository(pool, log, reportAccess.Pairs()), log)
	reportRoutes := chi.NewRouter()
	reporting.NewHandler(reports, log).RegisterScopedRoutes(reportRoutes, reportAccess)
	reportServer := httptest.NewServer(reportRoutes)
	defer reportServer.Close()

	orderRepo := orders.NewScopedRepository(pool, log, orderAccess.Pairs())
	svc := orders.NewService(orderRepo, log, orderMetrics(), orders.NewScopedPaymentClient(paymentServer.URL, paymentAccess, log), orders.NewScopedCatalogClient(catServer.URL, catalogAccess, log), "USD")
	orderRoutes := chi.NewRouter()
	orders.NewHandler(svc, log, orderMetrics()).RegisterScopedRoutes(orderRoutes, orderAccess)
	orderServer := httptest.NewServer(orderRoutes)
	defer orderServer.Close()

	jwtSecret := uuid.NewString()
	jwt := auth.NewJWTService(jwtSecret, "", time.Hour, time.Hour)
	router := chi.NewRouter()
	router.Use(gateway.NewJWTValidator(jwtSecret, log).Middleware())
	gateway.RegisterScopedOrders(router, &gateway.Config{OrdersAccess: orderAccess, Services: gateway.ServiceEndpoints{Orders: orderServer.URL}}, log)

	gateway.RegisterScopedStore(router, &gateway.Config{CatalogAccess: catalogAccess, InventoryAccess: inventoryAccess, ReportingAccess: reportAccess,
		Services: gateway.ServiceEndpoints{Catalog: catServer.URL, Inventory: invServer.URL, Reporting: reportServer.URL}}, log)
	storeRequest := func(user uuid.UUID, pair scope.Pair, method, path, body string, want int) []byte {
		t.Helper()
		// Even a self-declared admin cannot acquire another store's grant.
		token, err := jwt.GenerateAccessToken(user, "admin")
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, method, pair.Path()+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-User-ID", staff[pair].String())
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "same-stock")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s HTTP %d want %d", method, path, rec.Code, want)
		}
		return rec.Body.Bytes()
	}
	products := map[scope.Pair]uuid.UUID{}
	prices := map[scope.Pair]int{a: 1250, b: 3300}
	currencies := map[scope.Pair]string{a: "EUR", b: "SGD"}
	quantities := map[scope.Pair]int{a: 4, b: 9}
	for _, pair := range []scope.Pair{a, b} {
		offer := fmt.Sprintf(`{"sku":"shared-sku","name":"Tea","enabled":true,"price_cents":%d,"currency":"%s"}`, prices[pair], currencies[pair])
		storeRequest(buyer, pair, "POST", "/products", offer, 403)
		var product storecatalog.ProductResponse
		if err := json.Unmarshal(storeRequest(staff[pair], pair, "POST", "/products", offer, 201), &product); err != nil || product.ID == uuid.Nil {
			t.Fatal("create offer", err)
		}
		products[pair] = product.ID
		adjust := fmt.Sprintf(`{"product_id":"%s","delta":%d}`, product.ID, quantities[pair])
		storeRequest(buyer, pair, "POST", "/stocks/adjust", adjust, 403)
		storeRequest(staff[pair], pair, "POST", "/stocks/adjust", adjust, 200)
		storeRequest(buyer, pair, "PUT", "/products/"+product.ID.String(), `{"price_cents":1}`, 403)
	}
	storeRequest(staff[a], b, "PUT", "/products/"+products[b].String(), `{"price_cents":1}`, 403)
	badBasket := fmt.Sprintf(`{"currency":"EUR","payment_method":"pm_card_visa","items":[{"product_id":"%s","qty":1},{"product_id":"%s","qty":1}]}`, products[a], products[b])
	storeRequest(buyer, a, "POST", "/orders", badBasket, 400)
	for _, pair := range []scope.Pair{a, b} {
		basket := fmt.Sprintf(`{"items":[{"product_id":"%s","qty":2}]}`, products[pair])
		var methods paymentv2.Methods
		body := storeRequest(buyer, pair, "POST", "/orders/payment-methods", basket, 200)
		if err := json.Unmarshal(body, &methods); err != nil || methods.Pair != pair || methods.AmountMinor != 2*prices[pair] || methods.Currency != currencies[pair] {
			t.Fatalf("unexpected quote %+v, err=%v", methods, err)
		}
		listed := map[string]string{}
		for _, m := range methods.Methods {
			listed[m.MethodID] = m.CaptureMode
		}
		if listed["card"] != "manual" || pair == a && len(listed) != 1 || pair == b && (len(listed) != 2 || listed["qr"] != "automatic") {
			t.Fatalf("wrong store methods %v", listed)
		}
	}
	for _, choice := range []string{`"method_id":"qr"`, `"method_id":"bank"`, `"method_id":"card","instrument_token":"4242424242424242"`, `"method_id":"card","cvc":"123"`, `"method_id":"card","currency":"EUR","expected_amount_minor":2000`} {
		storeRequest(buyer, a, "POST", "/orders", fmt.Sprintf(`{%s,"items":[{"product_id":"%s","qty":2}]}`, choice, products[a]), 400)
	}
	if paymentCalls.Load() != 0 || lookups.Load() < 2 {
		t.Fatal("checkout skipped preflight or sent a monetary operation")
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orders.outbox").Scan(&count); err != nil || count != 0 {
		t.Fatal("invalid basket or method reached reservation", err)
	}
	request := func(user uuid.UUID, pair scope.Pair, method, suffix string, expected int) orders.OrderResponse {
		t.Helper()
		token, err := jwt.GenerateAccessToken(user, "customer")
		if err != nil {
			t.Fatal(err)
		}
		body := ""
		if method == "POST" && suffix == "" {
			choice := `"payment_method":"pm_card_visa"` // compatibility with clients before explicit selection
			if pair == b {
				choice = `"method_id":"qr","expected_amount_minor":6600`
			}
			body = fmt.Sprintf(`{"currency":"%s",%s,"items":[{"product_id":"%s","qty":2}]}`, currencies[pair], choice, products[pair])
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

	deliver := func(o orders.OrderResponse, kind string) {
		t.Helper()
		e := kafka.Event{Topic: "orders.events", SchemaVersion: 1, AggregateID: o.ID.String(), EventType: kind}
		err := pool.QueryRow(ctx, `SELECT event_id::text,created_at,payload FROM orders.outbox
        WHERE application_id=$1 AND shop_id=$2 AND payload->>'order_id'=$3 AND event_type=$4`, o.ApplicationID, o.ShopID, o.ID.String(), kind).Scan(&e.EventID, &e.OccurredAt, &e.Data)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := stock.HandleOrderEvent(ctx, &e); err != nil {
				t.Fatal(err)
			}
			if err := reports.HandleEvent(ctx, &e); err != nil {
				t.Fatal(err)
			}
		}
	}
	expectedRefund := map[scope.Pair]int{}
	verifyStore := func(pair scope.Pair, sold int, remaining int) {
		t.Helper()
		scoped := scope.WithContext(ctx, pair)
		item, err := stockRepo.GetStock(scoped, products[pair])
		if err != nil || item.Qty != remaining {
			t.Fatalf("inventory %v want %d err=%v", item, remaining, err)
		}
		now := time.Now().UTC()
		path := fmt.Sprintf("/reports/sales?currency=%s&from=%s&to=%s", currencies[pair], now.Add(-24*time.Hour).Format(time.DateOnly), now.Add(24*time.Hour).Format(time.DateOnly))
		storeRequest(buyer, pair, "GET", path, "", 403)
		var report reporting.SalesReportResponse
		err = json.Unmarshal(storeRequest(staff[pair], pair, "GET", path, "", 200), &report)
		if err != nil || report.TotalAmount != int64(sold*prices[pair]*2-expectedRefund[pair]) || report.TotalOrders != sold || report.Currency != currencies[pair] {
			t.Fatalf("wrong sales %v err=%v", report, err)
		}
	}
	checkReservation := func(o orders.OrderResponse, want string) {
		t.Helper()
		var status string
		err := pool.QueryRow(ctx, `SELECT status FROM inventory.reservations
			WHERE application_id=$1 AND shop_id=$2 AND order_id=$3 AND source='orders'`,
			o.ApplicationID, o.ShopID, o.ID).Scan(&status)
		if err != nil || status != want {
			t.Fatalf("reservation %s, want %s, err=%v", status, want, err)
		}
	}
	buy := func(pair scope.Pair) orders.OrderResponse {
		t.Helper()
		o := request(buyer, pair, "POST", "", 201)
		if repeated := request(buyer, pair, "POST", "", 201); repeated.ID != o.ID {
			t.Fatal("duplicate checkout")
		}
		deliver(o, "order.created")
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
		if pair == b {
			if paid.Status != "pending" || paid.PaymentStatus != "requires_action" || paid.NextAction == nil || paid.NextAction.Type != "qr" || paid.CanRetry {
				t.Fatal("expected a pending QR order")
			}
			parts := strings.Split(paid.NextAction.Payload, ":")
			if len(parts) != 5 || parts[0] != "SIMQR" || parts[3] != "SGD" || parts[4] != "6600" {
				t.Fatal("incorrect simulator invoice")
			}
			checkReservation(paid, "reserved")
			verifyStore(pair, 0, quantities[pair]-2)
			storeRequest(buyer, pair, "POST", "/orders/"+o.ID.String()+"/payment-attempts", `{"method_id":"card"}`, 409)
			for _, op := range []string{"pay", "notify"} {
				req, err := http.NewRequestWithContext(ctx, "POST", qr.URL+"/v1/payments/"+parts[2]+"/"+op, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+qrKey)
				res, err := qrsim.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				res.Body.Close()
				if res.StatusCode != 200 {
					t.Fatalf("QR control %s returned %d", op, res.StatusCode)
				}
			}
			var captured kafka.Event
			captured.Topic = pair.Topic("payments.events")
			captured.SchemaVersion = 2
			err := pool.QueryRow(ctx, `SELECT event_id::text,aggregate_id::text,event_type,payload,created_at FROM payments.outbox
				WHERE application_id=$1 AND shop_id=$2 AND aggregate_id=$3 AND event_type='payment.captured'`,
				pair.ApplicationID, pair.ShopID, paid.LatestPaymentID).Scan(&captured.EventID, &captured.AggregateID, &captured.EventType, &captured.Data, &captured.OccurredAt)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := svc.HandleEvent(ctx, &captured); err != nil {
					t.Fatal(err)
				}
			}
			paid = request(buyer, pair, "GET", "/"+o.ID.String(), 200)
		}
		if paid.Status != "confirmed" || paid.PaymentStatus != "captured" || paid.TotalCents != 2*prices[pair] || paid.Currency != currencies[pair] || paid.LatestPaymentID == uuid.Nil {
			t.Fatalf("unexpected settlement %s/%s", paid.Status, paid.PaymentStatus)
		}
		deliver(paid, "order.confirmed")
		checkReservation(paid, "committed")
		if paid.CanRetry || paid.ReservationExpiresAt.IsZero() {
			t.Fatal("confirmed order lost reservation deadline or allowed another payment")
		}
		storeRequest(buyer, pair, "POST", "/orders/"+o.ID.String()+"/payment-attempts", `{"method_id":"card"}`, 409)
		verifyStore(pair, 1, quantities[pair]-2)
		return paid
	}
	checks := lookups.Load()
	first, second := buy(a), buy(b)
	if lookups.Load() != checks+2 {
		t.Fatal("expected one method check per new checkout and none on replay")
	}
	if first.MethodID != "card" || first.CaptureMode != "manual" || second.MethodID != "qr" || second.CaptureMode != "automatic" {
		t.Fatal("order lost payment choice")
	}
	var captures int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM payments.idempotency_keys WHERE payment_id=$1 AND operation='capture'`, second.LatestPaymentID).Scan(&captures); err != nil || captures != 0 {
		t.Fatal("automatic checkout attempted a second charge", err)
	}
	if first.ID == second.ID || first.LatestPaymentID == second.LatestPaymentID || paymentCalls.Load() != 3 {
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
	if paymentCalls.Load() != 3 {
		t.Fatal("foreign request reached Payments")
	}
	storeRequest(staff[a], a, "PUT", "/products/"+products[a].String(), `{"price_cents":2100}`, 200)
	snapshot := request(buyer, a, "GET", ownA, 200)
	if len(snapshot.Items) != 1 || snapshot.Items[0].PriceCents != prices[a] || snapshot.Items[0].Currency != currencies[a] {
		t.Fatal("order lost its original offer")
	}
	// A merchant refund is independent of the buyer's cancellation.
	// Replay both event streams and then cancel only the remaining balance.
	key, ok := paymentAccess.Token(a, "payments.refund")
	if !ok {
		t.Fatal("missing refund grant")
	}
	refundPath := a.Path() + "/payments/" + first.LatestPaymentID.String() + "/operations"
	for range 2 {
		req := httptest.NewRequestWithContext(ctx, "POST", refundPath, strings.NewReader(`{"operation":"refund","amount_minor":1000,"currency":"EUR"}`))
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Idempotency-Key", "return-1")
		rec := httptest.NewRecorder()
		paymentRoutes.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("partial refund status %d", rec.Code)
		}
	}
	part := kafka.Event{Topic: a.Topic("payments.events"), SchemaVersion: 2}
	err = pool.QueryRow(ctx, `SELECT event_id::text, aggregate_id::text,event_type,payload,created_at FROM payments.outbox
      WHERE application_id=$1 AND shop_id=$2 AND aggregate_id=$3 AND event_type='payment.partially_refunded'`,
		a.ApplicationID, a.ShopID, first.LatestPaymentID).Scan(&part.EventID, &part.AggregateID, &part.EventType, &part.Data, &part.OccurredAt)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := svc.HandleEvent(ctx, &part); err != nil {
			t.Fatal(err)
		}
	}
	current := request(buyer, a, "GET", ownA, 200)
	if current.Status != "confirmed" || current.PaymentStatus != "captured" || current.RefundedAmountMinor != 1000 || current.RefundableAmountMinor != 1500 {
		t.Fatalf("partial refund: %s/%s refunded=%d remaining=%d", current.Status, current.PaymentStatus, current.RefundedAmountMinor, current.RefundableAmountMinor)
	}
	deliver(first, "order.partially_refunded")
	checkReservation(first, "committed")
	expectedRefund[a] = 1000
	verifyStore(a, 1, quantities[a]-2)
	verifyStore(b, 1, quantities[b]-2)
	request(buyer, a, "POST", ownA+"/cancel", 204)
	expectedRefund[a] = 0
	var refunded int
	if err := pool.QueryRow(ctx, `SELECT sum(amount_minor) FROM payments.refunds WHERE payment_id=$1 AND state='succeeded'`, first.LatestPaymentID).Scan(&refunded); err != nil || refunded != 2500 {
		t.Fatal("cancellation did not refund exactly the remainder", err)
	}
	deliver(first, "order.cancelled")
	checkReservation(first, "released")
	checkReservation(second, "committed")
	verifyStore(a, 0, quantities[a])
	verifyStore(b, 1, quantities[b]-2)
	if got := request(buyer, a, "GET", ownA, 200); got.Status != "cancelled" || got.PaymentStatus != "refunded" {
		t.Fatal("missing refund")
	}
	if got := request(buyer, b, "GET", ownB, 200); got.Status != "confirmed" || got.PaymentStatus != "captured" {
		t.Fatal("other shop changed after refund")
	}
	if paymentCalls.Load() != 4 {
		t.Fatal("unexpected payment operation count")
	}
}
