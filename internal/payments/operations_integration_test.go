//go:build integration

package payments

import (
	"context"
	"errors"
	"fmt"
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

	"shop-platform/internal/testutil"
)

func TestPaymentOperations(t *testing.T) {
	ctx := t.Context()
	pool := testutil.Postgres(t, "payments")
	log := zaptest.NewLogger(t)
	var authCalls atomic.Int32
	var keys sync.Map
	stripe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			key := r.Header.Get("Idempotency-Key")
			if key == "" {
				t.Error("missing provider idempotency key")
			}
			if old, _ := keys.LoadOrStore(r.URL.Path+"|"+r.FormValue("payment_method"), key); old != key {
				t.Error("provider key changed during retry")
			}
		}
		switch r.URL.Path {
		case "/v1/payment_intents":
			method := r.FormValue("payment_method")
			status := "requires_capture"
			switch method {
			case "pm_concurrent":
				authCalls.Add(1)
				time.Sleep(100 * time.Millisecond)
			case "pm_action":
				status = "requires_action"
			case "pm_processing":
				status = "processing"
			case "pm_paid":
				status = "succeeded"
			case "pm_short":
				io.WriteString(w, `{"id":"pi_wrong","status":"succeeded","currency":"usd","amount":500,"amount_received":499}`)
				return
			case "pm_declined":
				w.WriteHeader(http.StatusPaymentRequired)
				return
			}
			fmt.Fprintf(w, `{"id":"pi_%s","status":"%s","currency":"usd","amount":500,"amount_capturable":500,"amount_received":500,"client_secret":"private"}`, method, status)
		case "/v1/payment_intents/pi_pm_concurrent/capture":
			io.WriteString(w, `{"id":"pi_pm_concurrent","status":"succeeded","currency":"usd","amount":500,"amount_received":500}`)
		case "/v1/refunds":
			io.WriteString(w, `{"id":"re_stub","payment_intent":"pi_pm_concurrent","amount":500,"currency":"usd","status":"pending"}`)
		case "/v1/payment_intents/pi_pm_processing":
			io.WriteString(w, `{"id":"pi_pm_processing","status":"succeeded","amount":500,"amount_received":500,"currency":"usd"}`)
		case "/v1/payment_intents/pi_pm_cancel_race/cancel":
			w.WriteHeader(http.StatusBadRequest)
		case "/v1/payment_intents/pi_pm_cancel_race":
			io.WriteString(w, `{"id":"pi_pm_cancel_race","status":"succeeded","amount":500,"amount_received":500,"currency":"usd"}`)
		default:
			t.Errorf("unexpected Stripe request: %s", r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer stripe.Close()
	t.Setenv("ENV", "test")
	t.Setenv("PAYMENT_PROVIDER", "stripe")
	t.Setenv("PAYMENT_STRIPE_API_BASE", stripe.URL)
	t.Setenv("PAYMENT_STRIPE_RETURN_URL", "")
	t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "test-only")
	registry, err := NewProviderRegistry()
	if err != nil {
		t.Fatal(err)
	}
	repo := NewRepository(pool, log)
	svc := NewService(repo, log, testMetrics(), 24*time.Hour, registry)
	router := chi.NewRouter()
	NewHandler(svc, log, "service", "signing").RegisterRoutes(router)

	request := func(method string) *AuthorizeRequest {
		return &AuthorizeRequest{OrderID: uuid.New(), AmountCents: 500, Currency: "USD", PaymentMethod: method}
	}
	assertState := func(id uuid.UUID, status PaymentStatus, event string, n int) {
		t.Helper()
		p, err := repo.GetPaymentByID(ctx, id)
		if err != nil || p.Status != status {
			t.Fatalf("payment state want %s got %+v, %v", status, p, err)
		}
		var count int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM payments.outbox WHERE aggregate_id=$1 AND event_type=$2`, id, event).Scan(&count); err != nil || count != n {
			t.Fatalf("%s count %d want %d err %v", event, count, n, err)
		}
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	exec := func(sql string) { t.Helper(); _, err := pool.Exec(ctx, sql); check(err) }
	notify := func(kind, obj string, want int) {
		t.Helper()
		body := fmt.Sprintf(`{"type":%q,"data":{"object":%s}}`, kind, obj)
		r := httptest.NewRequest(http.MethodPost, "/api/v1/payments/webhooks/stripe", strings.NewReader(body))
		r.Header.Set("Stripe-Signature", sign("signing", time.Now().Unix(), body))
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: webhook returned %d", kind, w.Code)
		}
	}

	req := request("pm_concurrent")
	type outcome struct {
		response *AuthorizeResponse
		err      error
	}
	done := make(chan outcome, 2)
	for range 2 {
		go func() {
			res, err := svc.Authorize(ctx, req, "same-key")
			done <- outcome{res, err}
		}()
	}
	first, second := <-done, <-done
	check(first.err)
	check(second.err)
	id := first.response.PaymentID
	if second.response.PaymentID != id || authCalls.Load() != 1 {
		t.Fatal("duplicate provider authorization")
	}
	assertState(id, PaymentStatusAuthorized, "payment.authorized", 1)
	changed := *req
	changed.AmountCents++
	if _, err := svc.Authorize(ctx, &changed, "same-key"); !errors.Is(err, errConflict) {
		t.Fatalf("key reused with new amount: %v", err)
	}
	if _, err := svc.Capture(ctx, &CaptureRequest{PaymentID: id}, "same-key"); !errors.Is(err, errConflict) {
		t.Fatalf("key reused across operations: %v", err)
	}

	// Simulate losing the local transaction after capture succeeds at the PSP.
	exec(`ALTER TABLE payments.outbox ADD CONSTRAINT simulate_failure CHECK (event_type <> 'payment.captured') NOT VALID`)
	if _, err := svc.Capture(ctx, &CaptureRequest{PaymentID: id}, "capture"); err == nil {
		t.Fatal("acknowledged without outbox")
	}
	assertState(id, PaymentStatusAuthorized, "payment.captured", 0)
	exec(`ALTER TABLE payments.outbox DROP CONSTRAINT simulate_failure`)
	exec(`UPDATE payments.idempotency_keys SET retry_at=now() WHERE response_status=0`)
	check(svc.resumeOperations(ctx))
	assertState(id, PaymentStatusCaptured, "payment.captured", 1)
	_, err = svc.Capture(ctx, &CaptureRequest{PaymentID: id}, "capture")
	check(err)
	assertState(id, PaymentStatusCaptured, "payment.captured", 1)
	ref, err := svc.Refund(ctx, &RefundRequest{PaymentID: id}, "refund")
	check(err)
	if ref.Status != PaymentStatusRefundPending {
		t.Fatal("pending refund reported as final")
	}
	assertState(id, PaymentStatusRefundPending, "payment.refunded", 0)
	for range 2 {
		notify("refund.updated", `{"id":"re_stub","payment_intent":"pi_pm_concurrent","amount":500,"currency":"usd","status":"succeeded"}`, 204)
	}
	assertState(id, PaymentStatusRefunded, "payment.refunded", 1)

	challenge := request("pm_action")
	action, err := svc.Authorize(ctx, challenge, "action")
	check(err)
	if action.Status != PaymentStatusRequiresAction || action.ClientSecret != "private" {
		t.Fatal("challenge lost")
	}
	notify("payment_intent.succeeded", `{"id":"pi_pm_action","status":"succeeded","amount":5,"amount_received":5,"currency":"usd"}`, 503)
	assertState(action.PaymentID, PaymentStatusRequiresAction, "payment.failed", 0)
	for range 2 {
		notify("payment_intent.amount_capturable_updated", `{"id":"pi_pm_action","status":"requires_capture","amount":500,"currency":"usd","amount_capturable":500}`, 204)
	}
	assertState(action.PaymentID, PaymentStatusAuthorized, "payment.authorized", 1)
	replayed, err := svc.Authorize(ctx, challenge, "action")
	check(err)
	if replayed.ClientSecret != "" || replayed.NextActionURL != "" {
		t.Fatal("retained the credentials for a completed challenge")
	}

	waiting, err := svc.Authorize(ctx, request("pm_processing"), "wait")
	check(err)
	assertState(waiting.PaymentID, PaymentStatusProcessing, "payment.failed", 0)
	exec(`UPDATE payments.payments SET next_check_at=now() WHERE status='processing'`)
	check(svc.checkPending(ctx))
	assertState(waiting.PaymentID, PaymentStatusCaptured, "payment.captured", 1)
	paid, err := svc.Authorize(ctx, request("pm_paid"), "paid")
	check(err)
	assertState(paid.PaymentID, PaymentStatusCaptured, "payment.authorized", 0)
	refused := request("pm_declined")
	for range 2 {
		if _, err := svc.Authorize(ctx, refused, "declined"); !errors.Is(err, ErrPaymentAuthorizationFailed) {
			t.Fatalf("decline: %v", err)
		}
	}
	p, err := repo.GetPaymentByOrderID(ctx, refused.OrderID)
	check(err)
	assertState(p.ID, PaymentStatusFailed, "payment.failed", 1)

	racing, err := svc.Authorize(ctx, request("pm_cancel_race"), "racing")
	check(err)
	observed, err := svc.Void(ctx, &VoidRequest{PaymentID: racing.PaymentID}, "cancel-race")
	check(err)
	if observed.Status != PaymentStatusCaptured {
		t.Fatal("cancellation hid an actual capture")
	}
	assertState(racing.PaymentID, PaymentStatusCaptured, "payment.captured", 1)

	short := request("pm_short")
	if _, err := svc.Authorize(ctx, short, "short"); !errors.Is(err, errStripeMismatch) {
		t.Fatalf("partial payment: %v", err)
	}
	unsettled, err := repo.GetPaymentByOrderID(ctx, short.OrderID)
	check(err)
	assertState(unsettled.ID, PaymentStatusPending, "payment.captured", 0)
	verifyOutbox(t, ctx, repo)
}

func verifyOutbox(t *testing.T, ctx context.Context, repo *Repository) {
	t.Helper()
	rows, err := repo.GetPendingOutboxEvents(ctx, 100)
	if err != nil || len(rows) == 0 {
		t.Fatalf("no pending events: %v", err)
	}
	for _, row := range rows {
		if row.EventID == uuid.Nil || strings.Contains(string(row.Payload), "private") {
			t.Fatal("event identity or confidentiality violated")
		}
	}
}
