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
	"strings"
	"sync"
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
	"shop-platform/internal/orders"
	"shop-platform/internal/testutil"
)

var savedCardOrderMetrics = sync.OnceValue(orders.NewMetrics)

type cardCatalog struct{}

func (cardCatalog) GetProductPrice(context.Context, uuid.UUID) (int, error)  { return 1250, nil }
func (cardCatalog) GetOffer(context.Context, uuid.UUID) (int, string, error) { return 1250, "EUR", nil }

// The SDK completes setup on a local Stripe stand-in. Orders, Payments,
// Gateway and the SQL schemas are real. Inventory delivery is explicit.
func TestSavedCardCheckout(t *testing.T) {
	t.Run("full", func(t *testing.T) { savedCardCheckout(t, false) })
	t.Run("partial_and_remainder", func(t *testing.T) { savedCardCheckout(t, true) })
}

func savedCardCheckout(t *testing.T, partial bool) {
	t.Setenv("ENV", "test")
	ctx, log := t.Context(), zaptest.NewLogger(t)
	pool := testutil.Postgres(t, "orders", "payments")
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	owner, other := uuid.New(), uuid.New()
	save := func(data string) string {
		t.Helper()
		name := filepath.Join(t.TempDir(), "input")
		if err := os.WriteFile(name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return name
	}
	var grants []map[string]any
	var conf manifest
	conf.Actor, conf.Revision = uuid.New(), 1
	accounts := map[string]string{}
	for _, p := range []scope.Pair{a, b} {
		key, account := "sk_test_"+uuid.NewString(), "acct_"+strings.ReplaceAll(uuid.NewString(), "-", "")
		accounts[key] = account
		conf.Connections = append(conf.Connections, connectionConfig{connectionInfo: connectionInfo{Pair: p, ID: uuid.New(), Provider: ProviderStripe, Account: account, Mode: "test", Enabled: true, PartialRefunds: partial,
			Capabilities: []capability{{Method: "card", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 100, Maximum: 2000}}},
			KeyFile: save(key), WebhookFiles: []string{save("whsec_" + uuid.NewString())}})
		for _, permissions := range [][]string{
			{"orders.create", "orders.read", "orders.cancel"},
			{"payments.instruments.read", "payments.instruments.setup", "payments.instruments.detach"},
			{"payments.methods", "payments.create", "payments.read", "payments.capture", "payments.refund", "payments.void"},
			{"payments.methods", "payments.create", "payments.instruments.use"},
		} {
			grants = append(grants, map[string]any{"application_id": p.ApplicationID, "shop_id": p.ShopID, "tokens": []string{uuid.NewString()}, "users": []uuid.UUID{owner, other}, "permissions": permissions})
		}
	}
	raw, err := json.Marshal(grants)
	if err != nil {
		t.Fatal(err)
	}
	access, err := scope.Load(save(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	var setupID atomic.Value
	var signed atomic.Bool
	var charges, refunds atomic.Int32
	stripe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, _, _ := r.BasicAuth()
		account := accounts[key]
		if r.URL.Path == "/v1/account" {
			fmt.Fprintf(w, `{"id":%q}`, account)
			return
		}
		if account != conf.Connections[0].Account {
			t.Error("cross-account request")
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/v1/customers":
			fmt.Fprint(w, `{"id":"cus_buy"}`)
		case "/v1/setup_intents", "/v1/setup_intents/seti_new":
			if r.Method == http.MethodPost {
				if r.FormValue("customer") != "cus_buy" || r.FormValue("usage") != "on_session" {
					t.Error("wrong setup intent")
				}
				setupID.Store(r.FormValue("metadata[internal_setup_id]"))
			}
			status := "requires_payment_method"
			if signed.Load() {
				status = "succeeded"
			}
			fmt.Fprintf(w, `{"id":"seti_new","customer":"cus_buy","usage":"on_session","client_secret":"seti_new_secret_test","status":%q,
				"livemode":false,"payment_method":"pm_saved","metadata":{"internal_setup_id":%q}}`, status, setupID.Load())
		case "/v1/payment_methods/pm_saved":
			fmt.Fprint(w, `{"id":"pm_saved","type":"card","customer":"cus_buy","livemode":false,"card":{"brand":"visa","last4":"4242","exp_month":12,"exp_year":2040}}`)
		case "/v1/payment_methods/pm_saved/detach":
			fmt.Fprint(w, `{"id":"pm_saved","customer":null,"livemode":false}`)
		case "/v1/payment_intents":
			if r.FormValue("payment_method") == "pm_decline" {
				fmt.Fprint(w, `{"id":"pi_decline","status":"requires_payment_method","amount":1250,"currency":"eur"}`)
				return
			}
			n := charges.Add(1)
			if r.FormValue("customer") != "cus_buy" || r.FormValue("payment_method") != "pm_saved" {
				t.Error("wrong instrument at Stripe")
			}
			if n == 2 {
				fmt.Fprint(w, `{"id":"pi_retry","status":"requires_payment_method","customer":"cus_buy","payment_method":"pm_saved","amount":1250,"currency":"eur"}`)
				return
			}
			fmt.Fprint(w, `{"id":"pi_buy","status":"requires_capture","customer":"cus_buy","payment_method":"pm_saved","amount":1250,"amount_capturable":1250,"currency":"eur"}`)
		case "/v1/payment_intents/pi_buy/capture":
			fmt.Fprint(w, `{"id":"pi_buy","status":"succeeded","amount":1250,"amount_received":1250,"currency":"eur"}`)
		case "/v1/refunds":
			n := refunds.Add(1)
			if r.FormValue("payment_intent") != "pi_buy" || r.FormValue("customer") != "" || r.FormValue("payment_method") != "" {
				t.Error("refund must reference original charge without a saved card")
			}
			amount := 1250
			if partial {
				amount = 1000
				if n == 1 {
					amount = 250
				}
				if r.FormValue("amount") != fmt.Sprint(amount) {
					t.Error("unexpected partial refund amount")
				}
			} else if r.FormValue("amount") != "" {
				t.Error("unexpected change to implicit full refund")
			}
			fmt.Fprintf(w, `{"id":"re_buy_%d","payment_intent":"pi_buy","status":"succeeded","amount":%d,"currency":"eur"}`, n, amount)
		default:
			t.Errorf("unexpected Stripe call %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer stripe.Close()
	raw, err = json.Marshal(conf)
	if err != nil {
		t.Fatal(err)
	}
	reg, m, digest, err := loadConnections(ctx, save(string(raw)), access.Pairs(), stripe.URL)
	if err != nil {
		t.Fatal(err)
	}
	repo := NewRepository(pool, log)
	if err := repo.applyConnections(ctx, m, digest, reg); err != nil {
		t.Fatal(err)
	}
	paymentsAPI := chi.NewRouter()
	NewHandler(NewService(repo, log, testMetrics(), time.Hour, reg), log, "", "").RegisterScopedRoutes(paymentsAPI, access)
	paymentsServer := httptest.NewServer(paymentsAPI)
	defer paymentsServer.Close()
	orderSvc := orders.NewService(orders.NewScopedRepository(pool, log, access.Pairs()), log, savedCardOrderMetrics(), orders.NewScopedPaymentClient(paymentsServer.URL, access, log), cardCatalog{}, "EUR")
	ordersAPI := chi.NewRouter()
	orders.NewHandler(orderSvc, log, savedCardOrderMetrics()).RegisterScopedRoutes(ordersAPI, access)
	orderServer := httptest.NewServer(ordersAPI)
	defer orderServer.Close()
	cfg := &gateway.Config{OrdersAccess: access, InstrumentsAccess: access, Services: gateway.ServiceEndpoints{Orders: orderServer.URL, Payments: paymentsServer.URL}}
	jwtSecret := uuid.NewString()
	tokens := auth.NewJWTService(jwtSecret, "", time.Hour, time.Hour)
	router := chi.NewRouter()
	router.Use(gateway.NewJWTValidator(jwtSecret, log).Middleware())
	gateway.RegisterScopedInstruments(router, cfg, log)
	gateway.RegisterScopedOrders(router, cfg, log)
	call := func(p scope.Pair, buyer uuid.UUID, path, key, body string, want int, dst any) {
		t.Helper()
		method := http.MethodPost
		if body == "" {
			method = http.MethodGet
		}
		req := httptest.NewRequestWithContext(ctx, method, p.Path()+path, strings.NewReader(body))
		jwt, err := tokens.GenerateAccessToken(buyer, "customer")
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("X-User-ID", owner.String())
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s HTTP %d, want %d", path, rec.Code, want)
		}
		if dst != nil && json.Unmarshal(rec.Body.Bytes(), dst) != nil {
			t.Fatalf("invalid response to %s", path)
		}
		if strings.HasPrefix(path, "/orders") && strings.Contains(rec.Body.String(), "saved_instrument_id") {
			t.Fatal("order disclosed instrument")
		}
	}
	const cards = "/payments/instruments/"
	var setup paymentv2.SetupInstrumentResponse
	call(a, owner, cards+"setup", "consent", `{"currency":"EUR","consent":true}`, 200, &setup)
	confirm := fmt.Sprintf(`{"setup_id":"%s"}`, setup.SetupID)
	call(a, owner, cards+"confirm", "", confirm, 409, nil)
	signed.Store(true)
	call(a, other, cards+"confirm", "", confirm, 404, nil)
	var saved paymentv2.SavedInstrument
	call(a, owner, cards+"confirm", "", confirm, 200, &saved)
	var list paymentv2.SavedInstruments
	call(a, owner, cards+"list", "", "{}", 200, &list)
	if len(list.Instruments) != 1 || list.Instruments[0] != saved || saved.Last4 != "4242" {
		t.Fatal("missing saved card")
	}
	product := uuid.New()
	body := fmt.Sprintf(`{"items":[{"product_id":"%s","qty":1}],"method_id":"card","saved_instrument_id":"%s"}`, product, saved.SavedInstrumentID)
	detach := fmt.Sprintf(`{"saved_instrument_id":"%s"}`, saved.SavedInstrumentID)
	for _, foreign := range []struct {
		p    scope.Pair
		user uuid.UUID
	}{{a, other}, {b, owner}} {
		call(foreign.p, foreign.user, cards+"list", "", "{}", 200, &list)
		if len(list.Instruments) != 0 {
			t.Fatal("cross-owner disclosure")
		}
		call(foreign.p, foreign.user, cards+"detach", "", detach, 404, nil)
		call(foreign.p, foreign.user, "/orders", "foreign", body, 400, nil)
	}
	var order orders.OrderResponse
	for _, extra := range []string{`"instrument_token":"pm_untrusted"`, `"owner_id":"` + other.String() + `"`, `"payment_method":null`, `"saved_instrument_id":null`} {
		call(a, owner, "/orders", "malformed", strings.TrimSuffix(body, "}")+","+extra+"}", 400, nil)
	}
	call(a, owner, "/orders", "buy", body, 201, &order)
	original := order.ID
	call(a, owner, "/orders", "buy", strings.Replace(body, saved.SavedInstrumentID.String(), uuid.NewString(), 1), 409, nil)
	var persisted uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT saved_instrument_id FROM orders.orders WHERE id=$1", original).Scan(&persisted); err != nil || persisted != saved.SavedInstrumentID {
		t.Fatal("missing durable selection", err)
	}
	reserve := func(id uuid.UUID) {
		t.Helper()
		event, err := kafka.NewEvent("inventory.reserved", id.String(), map[string]any{
			"order_id": id, "application_id": a.ApplicationID, "shop_id": a.ShopID, "reservations": []orders.OrderItemRequest{{ProductID: product, Qty: 1}}}, "")
		if err != nil {
			t.Fatal(err)
		}
		event.Topic = "inventory.events"
		for range 2 {
			if err := orderSvc.HandleEvent(ctx, event); err != nil {
				t.Fatal(err)
			}
		}
	}
	reserve(original)
	detail := "/orders/" + original.String()
	call(a, owner, detail, "", "", 200, &order)
	if order.PaymentStatus != "captured" || charges.Load() != 1 {
		t.Fatalf("expected one capture, status %s", order.PaymentStatus)
	}
	// A declined one-time card can be replaced with the saved card. Its
	// replay is still the same attempt even after the card has been removed.
	decline := fmt.Sprintf(`{"items":[{"product_id":"%s","qty":1}],"method_id":"card","instrument_token":"pm_decline"}`, product)
	var retry orders.OrderResponse
	call(a, owner, "/orders", "failed", decline, 201, &retry)
	reserve(retry.ID)
	retryPath := "/orders/" + retry.ID.String() + "/payment-attempts"
	attempt := fmt.Sprintf(`{"method_id":"card","saved_instrument_id":"%s"}`, saved.SavedInstrumentID)
	call(a, owner, retryPath, "retry", attempt, 200, &retry)
	if !retry.CanRetry || retry.PaymentStatus != "failed" || charges.Load() != 2 {
		t.Fatal("saved card retry was not executed")
	}
	call(a, owner, retryPath, "retry", strings.Replace(attempt, saved.SavedInstrumentID.String(), uuid.NewString(), 1), 409, nil)
	// A preflight check cannot authorize a charge after revocation.
	var waiting orders.OrderResponse
	call(a, owner, "/orders", "waiting", body, 201, &waiting)
	call(a, owner, cards+"detach", "", detach, 204, nil)
	reserve(waiting.ID)
	call(a, owner, "/orders/"+waiting.ID.String(), "", "", 200, &waiting)
	if !waiting.CanRetry || waiting.PaymentStatus != "failed" {
		t.Fatal("queued selection survived revocation")
	}
	call(a, owner, retryPath, "retry", attempt, 200, nil)
	call(a, owner, retryPath, "another", attempt, 400, nil)
	call(a, owner, "/orders", "buy", body, 201, &order)
	if order.ID != original {
		t.Fatal("duplicate checkout after detach")
	}
	call(a, owner, "/orders", "new", body, 400, nil)
	wantRefunds := int32(1)
	if partial {
		// A store can adjust the original charge after revocation. Its
		// event has not yet reached Orders when the buyer requests cancellation.
		token, ok := access.Token(a, "payments.refund")
		if !ok {
			t.Fatal("missing merchant grant")
		}
		api := a.Path() + "/payments/" + order.LatestPaymentID.String() + "/operations"
		for range 2 {
			req := httptest.NewRequestWithContext(ctx, "POST", api, strings.NewReader(`{"operation":"refund","amount_minor":250,"currency":"EUR"}`))
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Idempotency-Key", "post-detach")
			rec := httptest.NewRecorder()
			paymentsAPI.ServeHTTP(rec, req)
			if rec.Code != 200 {
				t.Fatalf("merchant refund after detach: %d", rec.Code)
			}
		}
		wantRefunds = 2
	}
	call(a, owner, detail+"/cancel", "", "{}", 204, nil)
	call(a, owner, detail, "", "", 200, &order)
	if order.PaymentStatus != "refunded" || order.RefundedAmountMinor != 1250 || refunds.Load() != wantRefunds || charges.Load() != 2 {
		t.Fatalf("refund after detach: %s", order.PaymentStatus)
	}
	var leaked bool
	err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM orders.orders WHERE saved_instrument_id IS NOT NULL)
		OR EXISTS(SELECT FROM (SELECT payload FROM orders.outbox UNION ALL SELECT payload FROM payments.outbox) e
			WHERE payload::text ~ $1)`, saved.SavedInstrumentID.String()+"|cus_buy|seti_new|pm_saved|last4|client_secret").Scan(&leaked)
	if err != nil || leaked {
		t.Fatal("instrument data retained or disclosed", err)
	}
}
