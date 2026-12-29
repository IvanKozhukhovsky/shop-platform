//go:build integration

package checkout_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/inventory"
	"shop-platform/internal/orders"
	"shop-platform/internal/payments"
	"shop-platform/internal/testutil"
)

type catalog struct{}

func (catalog) GetProductPrice(context.Context, uuid.UUID) (int, error) { return 1250, nil }

var (
	orderMetrics     = sync.OnceValue(orders.NewMetrics)
	paymentMetrics   = sync.OnceValue(payments.NewMetrics)
	inventoryMetrics = sync.OnceValue(inventory.NewMetrics)
)

// Use real HTTP handlers, PostgreSQL and outbox payloads. Only the external
// processor, catalog price and Kafka transport are replaced for this test.
func TestCheckout(t *testing.T) {
	pool := testutil.Postgres(t, "orders", "payments", "inventory")
	t.Setenv("ENV", "test")
	t.Setenv("PAYMENT_MOCK_CONFIG", `{"authorize_success_rate":1,"capture_success_rate":1}`)
	t.Setenv("PAYMENT_STRIPE_RETURN_URL", "")
	t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "")

	for _, provider := range []string{"mock", "stripe"} {
		t.Run(provider, func(t *testing.T) {
			ctx, log := t.Context(), zaptest.NewLogger(t)
			t.Setenv("PAYMENT_PROVIDER", provider)
			var authorized, captured atomic.Int32
			if provider == "stripe" {
				stripe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") == "" {
						t.Errorf("expected idempotent POST, got %s %s", r.Method, r.URL.Path)
					}
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/v1/payment_intents":
						authorized.Add(1)
						if r.FormValue("payment_method") != "pm_checkout" || r.FormValue("amount") != "2500" ||
							r.FormValue("currency") != "usd" || r.FormValue("capture_method") != "manual" {
							t.Error("invalid authorization form")
						}
						_, _ = io.WriteString(w, `{"id":"pi_checkout","status":"requires_capture","currency":"usd","amount":2500,"amount_capturable":2500}`)
					case "/v1/payment_intents/pi_checkout/capture":
						captured.Add(1)
						_, _ = io.WriteString(w, `{"id":"pi_checkout","status":"succeeded","currency":"usd","amount":2500,"amount_received":2500}`)
					default:
						t.Errorf("unexpected processor path %s", r.URL.Path)
						http.NotFound(w, r)
					}
				}))
				defer stripe.Close()
				t.Setenv("PAYMENT_STRIPE_API_BASE", stripe.URL)
				t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "synthetic-test-only")
			}
			registry, err := payments.NewProviderRegistry()
			if err != nil {
				t.Fatal(err)
			}
			paymentRepo := payments.NewRepository(pool, log)
			paymentService := payments.NewService(paymentRepo, log, paymentMetrics(), 24*time.Hour, registry)
			paymentRouter := chi.NewRouter()
			paymentToken := uuid.NewString()
			payments.NewHandler(paymentService, log, paymentToken, "").RegisterRoutes(paymentRouter)
			paymentServer := httptest.NewServer(paymentRouter)
			defer paymentServer.Close()

			client := orders.NewHTTPPaymentClient(paymentServer.URL, paymentToken, log)
			service := orders.NewService(orders.NewRepository(pool, log), log, orderMetrics(), client, catalog{}, "USD")
			router := chi.NewRouter()
			gatewayToken, owner := uuid.NewString(), uuid.NewString()
			orders.NewHandler(service, log, orderMetrics()).RegisterRoutes(router, gatewayToken)
			request := func(method, path, body string, want int) orders.OrderResponse {
				t.Helper()
				req := httptest.NewRequestWithContext(ctx, method, "/api/v1/orders/"+path, strings.NewReader(body))
				req.Header.Set("X-Service-Token", gatewayToken)
				req.Header.Set("X-User-ID", owner)
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				if w.Code != want || strings.Contains(w.Body.String(), "pm_checkout") {
					t.Fatalf("unexpected order response HTTP %d", w.Code)
				}
				var resp orders.OrderResponse
				if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
					t.Fatal(err)
				}
				return resp
			}
			product := uuid.New()
			stock := inventory.NewService(inventory.NewRepository(pool, log), log, inventoryMetrics(), nil)
			if _, err := stock.AdjustStock(ctx, &inventory.AdjustStockRequest{ProductID: product, Delta: 2}, "", "trace"); err != nil {
				t.Fatal(err)
			}
			created := request(http.MethodPost, "", `{"payment_method":"pm_checkout","currency":"USD","items":[{"product_id":"`+product.String()+`","qty":2}]}`, http.StatusCreated)
			var data inventory.OrderCreatedEventData
			if err := pool.QueryRow(ctx, `SELECT payload FROM orders.outbox WHERE event_type='order.created' AND payload->>'order_id'=$1`, created.ID.String()).Scan(&data); err != nil {
				t.Fatal(err)
			}
			if err := stock.HandleOrderCreated(ctx, &data, "trace"); err != nil {
				t.Fatal(err)
			}
			var reserved kafka.Event
			err = pool.QueryRow(ctx, `SELECT payload FROM inventory.outbox WHERE event_type='inventory.reserved' AND aggregate_id=$1`, created.ID).Scan(&reserved)
			if err != nil {
				t.Fatal(err)
			}
			if err := service.HandleEvent(ctx, &reserved); err != nil {
				t.Fatal(err)
			}
			confirmed := request(http.MethodGet, created.ID.String(), "", http.StatusOK)
			if confirmed.Status != "confirmed" || confirmed.PaymentStatus != "captured" || confirmed.TotalCents != 2500 || confirmed.Currency != "USD" {
				t.Fatalf("checkout did not settle synchronously: order=%s payment=%s amount=%d %s", confirmed.Status, confirmed.PaymentStatus, confirmed.TotalCents, confirmed.Currency)
			}
			payment, err := paymentRepo.GetPaymentByID(ctx, confirmed.LatestPaymentID)
			if err != nil || payment.OrderID != confirmed.ID || payment.Status != payments.PaymentStatusCaptured || string(payment.ProviderName) != provider {
				t.Fatalf("incorrect payment for order %s: %v", confirmed.ID, err)
			}

			var event kafka.Event
			event.SchemaVersion = 1
			err = pool.QueryRow(ctx, `SELECT event_id::text, aggregate_id::text, event_type, payload, created_at
				FROM payments.outbox WHERE aggregate_id=$1 AND event_type='payment.captured'`, payment.ID).
				Scan(&event.EventID, &event.AggregateID, &event.EventType, &event.Data, &event.OccurredAt)
			if err != nil {
				t.Fatal(err)
			}
			for _, repeated := range []*kafka.Event{&event, &reserved, &event} {
				if err := service.HandleEvent(ctx, repeated); err != nil {
					t.Fatal(err)
				}
			}
			var attempts, captures, confirmations int
			err = pool.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM payments.payments WHERE order_id=$1),
				(SELECT count(*) FROM payments.outbox WHERE aggregate_id=$2 AND event_type='payment.captured'),
				(SELECT count(*) FROM orders.outbox WHERE payload->>'order_id'=$1::uuid::text AND event_type='order.confirmed')`,
				created.ID, payment.ID).Scan(&attempts, &captures, &confirmations)
			if err != nil || attempts != 1 || captures != 1 || confirmations != 1 {
				t.Fatalf("attempts=%d captures=%d confirmations=%d err=%v", attempts, captures, confirmations, err)
			}
			if provider == "stripe" && (authorized.Load() != 1 || captured.Load() != 1) {
				t.Fatalf("unexpected processor calls: authorize=%d capture=%d", authorized.Load(), captured.Load())
			}
		})
	}
}
