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
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

// A successful capture loses its HTTP response. More than 23 hours later
// support must be able to recover it without another monetary request.
func TestOperatorRecovery(t *testing.T) {
	pool := testutil.Postgres(t, "payments")
	ctx := t.Context()
	log := zaptest.NewLogger(t)
	var mutations, reads atomic.Int32
	var invalid atomic.Bool
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			mutations.Add(1)
			switch r.URL.Path {
			case "/v1/payment_intents":
				// Force a fresh connection for the interrupted POST so the Go
				// transport cannot transparently retry on a stale keep-alive.
				w.Header().Set("Connection", "close")
				fmt.Fprint(w, `{"id":"pi_case","status":"requires_capture","amount":1000,"currency":"eur","amount_capturable":1000}`)
			case "/v1/payment_intents/pi_case/capture":
				// No usable response after the remote commit.
				panic(http.ErrAbortHandler)
			default:
				t.Error("unexpected provider command")
				w.WriteHeader(400)
			}
			return
		}
		reads.Add(1)
		if r.Method != "GET" || r.URL.Path != "/v1/payment_intents/pi_case" {
			t.Error("unexpected lookup")
			w.WriteHeader(404)
			return
		}
		if invalid.Load() {
			fmt.Fprint(w, `{"id":"pi_case","status":"succeeded","amount":999,"amount_received":999,"currency":"eur"}`)
			return
		}
		fmt.Fprint(w, `{"id":"pi_case","status":"succeeded","amount":1000,"amount_received":1000,"currency":"eur","client_secret":"provider_secret_private"}`)
	}))
	defer remote.Close()
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id, actor := uuid.New(), uuid.New()
	user, operator := uuid.NewString(), uuid.NewString()
	config := func(body string) string {
		filename := filepath.Join(t.TempDir(), "access.json")
		if err := os.WriteFile(filename, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return filename
	}
	grants, err := scope.Load(config(fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","permissions":["payments.create","payments.capture","payments.read"],"tokens":["%s"]}]`, pair.ApplicationID, pair.ShopID, user)))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := scope.LoadOperators(config(fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","actor_id":"%s","permissions":["support.read","support.reconcile","support.redeliver"],"tokens":["%s"]}]`, pair.ApplicationID, pair.ShopID, actor, operator)), grants)
	if err != nil {
		t.Fatal(err)
	}
	reg := &ProviderRegistry{defaultName: ProviderStripe, providers: map[ProviderName]PaymentProvider{
		ProviderStripe: NewStripeProvider("secret_test", remote.URL)}}
	registry := prometheus.NewRegistry()
	svc := NewService(NewRepository(pool, log), log, newMetrics(registry), time.Hour, reg)
	age := func(name string, expectedLabel string) float64 {
		t.Helper()
		if err := svc.collectBacklogMetrics(ctx); err != nil {
			t.Fatal(err)
		}
		metrics, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range metrics {
			if family.GetName() != name {
				continue
			}
			for _, m := range family.Metric {
				if expectedLabel == "" || m.Label[0].GetValue() == expectedLabel {
					return m.GetGauge().GetValue()
				}
			}
		}
		t.Fatal("missing metric", name)
		return 0
	}
	router := chi.NewRouter()
	h := NewHandler(svc, log, "", "")
	h.RegisterScopedRoutes(router, grants)
	h.RegisterSupportRoutes(router, policy)
	request := func(method, path, token, key, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, pair.Path()+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		result := w.Body.String()
		if w.Code != want {
			t.Fatalf("%s %s got %d want %d", method, path, w.Code, want)
		}
		for _, marker := range []string{user, operator, "secret", "private", "capture-key", "pm_test_"} {
			if strings.Contains(result, marker) {
				t.Fatal("credential in response")
			}
		}
		return result
	}
	payment := "/payments/" + id.String()
	support := "/support/payments/" + id.String()
	request("POST", "/payments", user, "auth-key", fmt.Sprintf(`{"external_order_id":"42","payment_id":"%s","amount_minor":1000,"currency":"EUR","method_id":"card","instrument_token":"pm_test_card","capture_mode":"manual"}`, id), 200)
	const capturePayload = `{"operation":"capture"}`
	request("POST", payment+"/operations", user, "capture-key", capturePayload, 503)
	if _, err = pool.Exec(ctx, `UPDATE payments.idempotency_keys SET created_at=now()-interval '25 hours',retry_at=now()-interval '24 hours' WHERE operation='capture';
        UPDATE payments.outbox SET processed_at=now()`); err != nil {
		t.Fatal(err)
	}
	const ageMetric = "payments_oldest_unfinished_operation_seconds"
	if age(ageMetric, "unresolved") < 23*3600 {
		t.Fatal("lost reply did not trigger unresolved threshold")
	}
	if err := svc.resumeOperations(ctx); err != nil {
		t.Fatal(err)
	}
	request("POST", support+"/reconcile", user, "", "", 401)
	if reads.Load() != 0 || mutations.Load() != 2 {
		t.Fatalf("unauthorized access or retry outside idempotency window, reads=%d writes=%d", reads.Load(), mutations.Load())
	}
	list := request("GET", "/support/payments?provider=stripe", operator, "", "", 200)
	var report SupportReport
	if err = json.Unmarshal([]byte(list), &report); err != nil || report.Scanned != 1 || len(report.Cases) != 1 ||
		report.Cases[0].Finding != "mismatch" || report.Cases[0].ObservedStatus != "succeeded" ||
		report.Cases[0].LocalStatus != PaymentStatusAuthorized || report.Cases[0].AgeSeconds < 86400 {
		t.Fatal("lost charge not visible")
	}
	invalid.Store(true)
	if !strings.Contains(request("POST", support+"/reconcile", operator, "", "", 200), `"finding":"mismatch"`) {
		t.Fatal("mismatched amount accepted")
	}
	invalid.Store(false)
	for _, expected := range []string{"reconciled", "matched"} {
		if !strings.Contains(request("POST", support+"/reconcile", operator, "", "", 200), `"finding":"`+expected+`"`) {
			t.Fatalf("expected %s", expected)
		}
	}
	if age(ageMetric, "unresolved") != 0 {
		t.Fatal("recovered operation still marked unresolved")
	}
	if _, err = pool.Exec(ctx, `UPDATE payments.outbox SET created_at=now()-interval '5 minutes' WHERE processed_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	if age("payments_oldest_unpublished_event_seconds", "") < 120 {
		t.Fatal("lost event not visible")
	}
	paid := request("POST", payment+"/operations", user, "capture-key", capturePayload, 200)
	var p paymentv2.Payment
	if json.Unmarshal([]byte(paid), &p) != nil || p.Data.OperationID != report.Cases[0].OperationID || p.Data.PaymentVersion != 2 || p.Data.Status != "captured" {
		t.Fatal("original capture not restored")
	}
	if _, err = pool.Exec(ctx, `UPDATE payments.outbox SET processed_at=now()`); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"queued", "pending"} {
		if !strings.Contains(request("POST", support+"/redeliver", operator, "", "", 200), expected) {
			t.Fatal("incorrect delivery state")
		}
	}
	var events, audits int
	err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM payments.outbox WHERE event_type='payment.captured'),
        (SELECT count(*) FROM payments.support_audit WHERE actor_id=$1 AND application_id=$2 AND shop_id=$3)`, actor, pair.ApplicationID, pair.ShopID).Scan(&events, &audits)
	if err != nil || events != 1 || audits != 6 || mutations.Load() != 2 {
		t.Fatalf("events=%d audit=%d mutations=%d err=%v", events, audits, mutations.Load(), err)
	}
}
