//go:build integration

package payments

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

// Both shops use identical amounts, intent IDs and refund IDs. Only the
// connection distinguishes the correct payment and provider credential.
func TestStripeConnectionsSeparateWebhookPollAndSupport(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	pool := testutil.Postgres(t, "payments")
	repo := NewRepository(pool, log)
	const processing = `{"id":"pi_shared","amount":500,"currency":"usd","status":"processing"}`
	const ready = `{"id":"pi_shared","amount":500,"currency":"usd","amount_capturable":500,"status":"requires_capture"}`
	const refunded = `{"id":"re_shared","amount":500,"currency":"usd","payment_intent":"pi_shared","status":"succeeded"}`
	var readA, readB atomic.Int32
	var authorizeB atomic.Bool
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, _, ok := r.BasicAuth()
		if !ok || (key != "acct_A" && key != "acct_B") {
			t.Error("unexpected credential")
			w.WriteHeader(401)
			return
		}
		if r.Method == "GET" {
			if key == "acct_A" {
				readA.Add(1)
			} else {
				readB.Add(1)
			}
		}
		var reply string
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/payment_intents":
			reply = processing
		case "GET /v1/payment_intents/pi_shared":
			reply = ready
			if key == "acct_B" && !authorizeB.Load() {
				reply = processing
			}
		case "POST /v1/payment_intents/pi_shared/capture":
			reply = `{"id":"pi_shared","amount":500,"currency":"usd","amount_received":500,"status":"succeeded"}`
		case "POST /v1/refunds":
			reply = `{"id":"re_shared","amount":500,"currency":"usd","payment_intent":"pi_shared","status":"pending"}`
		case "GET /v1/refunds/re_shared":
			reply = refunded
		default:
			t.Errorf("unexpected Stripe request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
			return
		}
		fmt.Fprint(w, reply)
	}))
	defer remote.Close()

	reg := &ProviderRegistry{revision: 1, connections: map[uuid.UUID]*connection{}}
	m := &manifest{Revision: 1, Actor: uuid.New()}
	app := uuid.New()
	add := func(account string) *connection {
		c := &connection{
			connectionInfo: connectionInfo{Pair: scope.Pair{ApplicationID: app, ShopID: uuid.New()}, ID: uuid.New(), Provider: ProviderStripe,
				Account: account, Mode: "test", Enabled: true, Capabilities: []capability{{Method: "card", Mode: "manual", Currencies: []string{"USD"}, Minimum: 1, Maximum: 1000}}},
			provider: NewStripeProvider(account, remote.URL), webhookSecrets: []string{account + "-key"},
		}
		m.Connections = append(m.Connections, connectionConfig{connectionInfo: c.connectionInfo})
		reg.connections[c.ID] = c
		return c
	}
	a, b := add("acct_A"), add("acct_B")
	if err := repo.applyConnections(ctx, m, []byte("first"), reg); err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	r := chi.NewRouter()
	NewHandler(svc, log, "", "").RegisterScopedRoutes(r, nil)
	idA, idB := uuid.New(), uuid.New()
	command := func(c *connection, id uuid.UUID, kind string) {
		t.Helper()
		op := &operation{Pair: c.Pair, Kind: kind, Key: kind, PaymentID: id}
		if kind == authorize {
			op.Create = &paymentv2.Create{PaymentID: id, ExternalOrderID: "same", AmountMinor: 500, Currency: "USD", MethodID: "card", CaptureMode: "manual", InstrumentToken: "pm_test_card"}
		}
		if err := svc.executeV2(ctx, op); err != nil {
			t.Fatal(err)
		}
	}
	state := func(c *connection, id uuid.UUID, want PaymentStatus, version int64) {
		t.Helper()
		snapshot, err := repo.snapshot(ctx, c.Pair, id)
		if err != nil || snapshot.Data.Status != string(want) || snapshot.Data.PaymentVersion != version {
			t.Fatalf("%s status %s v%d want %s v%d, err=%v", c.Account, snapshot.Data.Status, snapshot.Data.PaymentVersion, want, version, err)
		}
	}
	command(a, idA, authorize)
	command(b, idB, authorize)
	a.Enabled, b.Enabled = false, false
	hookA, hookB := connectionHook+a.ID.String(), connectionHook+b.ID.String()
	const direct = `{"livemode":false,"type":"payment_intent.amount_capturable_updated","data":{"object":` + ready + `}}`
	postConnectionEvent(t, r, hookB, "acct_A-key", direct, 400)
	postConnectionEvent(t, r, hookB, "acct_B-key", `{"livemode":false,"type":"payment_intent.succeeded","data":{"object":{"id":"pi_unrelated"}}}`, 204)
	postConnectionEvent(t, r, hookB, "acct_B-key", `{"account":"acct_A","livemode":false,"type":"payment_intent.amount_capturable_updated","data":{"object":`+ready+`}}`, 400)
	if readA.Load()+readB.Load() != 0 {
		t.Fatal("invalid event triggered a GET")
	}
	// Even a valid direct event may be from a misconfigured endpoint.
	// Its claimed status cannot override B's pending state on Stripe.
	postConnectionEvent(t, r, hookB, "acct_B-key", direct, 204)
	state(a, idA, PaymentStatusProcessing, 1)
	state(b, idB, PaymentStatusProcessing, 1)
	authorizeB.Store(true)
	for range 2 {
		postConnectionEvent(t, r, hookB, "acct_B-key", direct, 204)
	}
	state(a, idA, PaymentStatusProcessing, 1)
	state(b, idB, PaymentStatusAuthorized, 2)
	if readB.Load() < 2 || readA.Load() != 0 {
		t.Fatal("direct event used another credential")
	}
	if _, err := pool.Exec(ctx, `UPDATE payments.payments SET next_check_at=now() WHERE id=$1`, idA); err != nil {
		t.Fatal(err)
	}
	if err := svc.checkPending(ctx); err != nil {
		t.Fatal(err)
	}
	state(a, idA, PaymentStatusAuthorized, 2)
	if readA.Load() != 1 {
		t.Fatal("poll used another credential")
	}

	for _, kind := range []string{capture, refund} {
		command(a, idA, kind)
		command(b, idB, kind)
	}
	state(a, idA, PaymentStatusRefundPending, 4)
	state(b, idB, PaymentStatusRefundPending, 4)
	before := readB.Load()
	report, err := svc.supportReport(ctx, b.Pair, m.Actor, "stripe", idB, uuid.Nil)
	if err != nil || len(report.Cases) != 1 || report.Cases[0].Finding != "mismatch" {
		t.Fatalf("refund report: %v", err)
	}
	got, err := svc.supportReconcile(ctx, b.Pair, m.Actor, idB)
	if err != nil || got.Finding != "reconciled" || readB.Load() != before+2 || readA.Load() != 1 {
		t.Fatalf("wrong account during support reconciliation: %v", err)
	}
	state(a, idA, PaymentStatusRefundPending, 4)
	state(b, idB, PaymentStatusRefunded, 5)
	const notice = `{"account":"acct_A","livemode":false,"type":"refund.updated","data":{"object":` + refunded + `}}`
	reg.revision = 0
	postConnectionEvent(t, r, hookA, "acct_A-key", notice, 503)
	state(a, idA, PaymentStatusRefundPending, 4)
	reg.revision = 1
	for range 2 {
		postConnectionEvent(t, r, hookA, "acct_A-key", notice, 204)
	}
	state(a, idA, PaymentStatusRefunded, 5)
	state(b, idB, PaymentStatusRefunded, 5)
}
