//go:build integration

package payments

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/qrsim"
	"shop-platform/internal/testutil"
)

func TestQRLifecycle(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	router := chi.NewRouter()
	local := httptest.NewUnstartedServer(router)
	cfg := qrFixture(t, "http://"+local.Listener.Addr().String())
	simulator, err := qrsim.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(simulator)
	defer server.Close()
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	m := qrManifest(t, cfg, server.URL, pair)
	reg, parsed, digest, err := loadConnections(ctx, qrConfigFile(t, m), []scope.Pair{pair}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.applyConnections(ctx, parsed, digest, reg); err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	NewHandler(svc, log, "", "").RegisterScopedRoutes(router, nil)
	local.Start()
	defer local.Close()

	type attempt struct {
		op       *operation
		endpoint string
		notice   qrsim.Notice
	}
	start := func() attempt {
		t.Helper()
		id := uuid.New()
		in := &paymentv2.Create{PaymentID: id, ExternalOrderID: id.String(), AmountMinor: 715, Currency: "SGD", MethodID: "qr", CaptureMode: "automatic"}
		op := &operation{Pair: pair, Kind: authorize, Key: id.String(), PaymentID: id, Create: in}
		if err := svc.executeV2(ctx, op); err != nil || op.Code != 202 || op.V2.Data.Status != "requires_action" || !paymentv2.ValidAction(op.V2.NextAction) {
			t.Fatalf("start QR: %v", err)
		}
		a := op.V2.NextAction
		parts := strings.Split(a.Payload, ":")
		if a.Type != "qr" || len(parts) != 5 || parts[0] != "SIMQR" || parts[1] != "1" || parts[3] != "SGD" || parts[4] != "715" {
			t.Fatal("wrong QR payload")
		}
		replay := &operation{Pair: pair, Kind: authorize, Key: id.String(), PaymentID: id, Create: in}
		if err := svc.executeV2(ctx, replay); err != nil || replay.V2.Data != op.V2.Data || replay.V2.NextAction == nil || replay.V2.NextAction.Payload != a.Payload {
			t.Fatal("QR create replay")
		}
		return attempt{op, server.URL + "/v1/payments/" + parts[2], qrsim.Notice{Account: qrsim.Account{AccountID: cfg.AccountID, ConnectionID: cfg.ConnectionID}, ID: uuid.MustParse(parts[2])}}
	}
	check := func(a attempt, status, reason string, version int64) {
		t.Helper()
		got, err := repo.snapshot(ctx, pair, a.op.PaymentID)
		if err != nil || got.Data.Status != status || got.Data.PaymentVersion != version || got.Data.Reason != reason ||
			(status == "requires_action") != (got.NextAction != nil) || (version == 2 && got.Data.Operation == "create" && got.Data.OperationID != a.op.ID) {
			t.Fatalf("state %s v%d (%s), wanted %s v%d, err=%v", got.Data.Status, got.Data.PaymentVersion, got.Data.Reason, status, version, err)
		}
	}
	post := func(n qrsim.Notice, key string, age time.Duration, want int) {
		t.Helper()
		raw, _ := json.Marshal(n)
		req := httptest.NewRequest(http.MethodPost, cfg.WebhookURL, strings.NewReader(string(raw)))
		req.Header.Set("QR-Signature", sign(key, time.Now().Add(age).Unix(), string(raw)))
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("webhook %d want %d", w.Code, want)
		}
	}
	poll := func(a attempt) {
		t.Helper()
		if _, err := db.Exec(ctx, `UPDATE payments.payments SET next_check_at=now() WHERE id=$1`, a.op.PaymentID); err != nil {
			t.Fatal(err)
		}
		if err := svc.checkPending(ctx); err != nil {
			t.Fatal(err)
		}
	}
	command := func(a attempt, kind string) {
		t.Helper()
		for range 2 {
			op := &operation{Pair: pair, Kind: kind, Key: kind + a.op.Key, PaymentID: a.op.PaymentID}
			if err := svc.executeV2(ctx, op); err != nil || op.Code != 200 {
				t.Fatalf("command %s: %v", kind, err)
			}
		}
	}

	paid := start()
	qrControl(t, paid.endpoint, cfg.APIKey, "pay?notify=off", 200)
	check(paid, "requires_action", "", 1)
	post(paid.notice, "qrwhsec_"+uuid.NewString(), 0, 400)
	post(paid.notice, cfg.WebhookSecret, -time.Hour, 400)
	foreign := paid.notice
	foreign.AccountID = "sim_other"
	post(foreign, cfg.WebhookSecret, 0, 400)
	foreign = paid.notice
	foreign.ID = uuid.New()
	post(foreign, cfg.WebhookSecret, 0, 204)
	check(paid, "requires_action", "", 1)
	qrControl(t, paid.endpoint, cfg.APIKey, "notify", 200)
	qrControl(t, paid.endpoint, cfg.APIKey, "notify", 200)
	check(paid, "captured", "", 2)
	command(paid, refund)
	qrControl(t, paid.endpoint, cfg.APIKey, "notify", 200)
	check(paid, "refunded", "", 3)
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM payments.outbox WHERE aggregate_id=$1`, paid.op.PaymentID).Scan(&n); err != nil || n != 3 {
		t.Fatalf("duplicate events: %d, %v", n, err)
	}

	declined := start()
	qrControl(t, declined.endpoint, cfg.APIKey, "decline", 200)
	check(declined, "failed", "provider_declined", 2)
	expired := start()
	qrControl(t, expired.endpoint, cfg.APIKey, "expire?notify=off", 200)
	poll(expired)
	check(expired, "failed", "expired", 2)
	qrControl(t, expired.endpoint, cfg.APIKey, "pay", 409)
	cancelled := start()
	command(cancelled, void)
	check(cancelled, "voided", "", 2)
	qrControl(t, cancelled.endpoint, cfg.APIKey, "pay", 409)
	qrControl(t, cancelled.endpoint, cfg.APIKey, "late_pay", 200)
	qrControl(t, cancelled.endpoint, cfg.APIKey, "notify", 200)
	qrControl(t, expired.endpoint, cfg.APIKey, "late_pay?notify=off", 200)
	poll(expired)
	for range 2 {
		if err := svc.processCompensations(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, late := range []attempt{cancelled, expired} {
		var refundID string
		if err := db.QueryRow(ctx, `SELECT refund_id FROM payments.late_settlements WHERE payment_id=$1 AND state='refunded'`, late.op.PaymentID).Scan(&refundID); err != nil || refundID == "" {
			t.Fatalf("late settlement not refunded: %v", err)
		}
		if got := qrControl(t, late.endpoint, cfg.APIKey, "notify", 200); got.Status != qrsim.Refunded || got.RefundID.String() != refundID {
			t.Fatal("late refund mismatch")
		}
	}
	check(cancelled, "voided", "", 2)
	check(expired, "failed", "expired", 2)
	delayed := start()
	qrControl(t, delayed.endpoint, cfg.APIKey, "pay?notify=off", 200)
	poll(delayed)
	qrControl(t, delayed.endpoint, cfg.APIKey, "notify", 200)
	check(delayed, "captured", "", 2)
	reconciled := start()
	qrControl(t, reconciled.endpoint, cfg.APIKey, "pay?notify=off", 200)
	report, err := svc.supportReport(ctx, pair, m.Actor, "qr_simulator", reconciled.op.PaymentID, uuid.Nil)
	if err != nil || len(report.Cases) != 1 || report.Cases[0].Finding != "mismatch" {
		t.Fatalf("support check: %v", err)
	}
	check(reconciled, "requires_action", "", 1)
	result, err := svc.supportReconcile(ctx, pair, m.Actor, reconciled.op.PaymentID)
	if err != nil || result.Finding != "reconciled" {
		t.Fatalf("support reconciliation: %v", err)
	}
	check(reconciled, "captured", "", 2)
	rotated := start()
	qrControl(t, rotated.endpoint, cfg.APIKey, "pay?notify=off", 200)
	current, err := os.ReadFile(m.Connections[0].WebhookFiles[0])
	if err != nil {
		t.Fatal(err)
	}
	post(rotated.notice, string(current), 0, 204)
	check(rotated, "captured", "", 2)
	events, err := repo.GetPendingOutboxEvents(ctx, 100)
	if err != nil || len(events) == 0 {
		t.Fatalf("outbox: %v", err)
	}
	for _, e := range events {
		if !paymentscontract.ValidDataV2(e.Payload) || strings.Contains(string(e.Payload), "SIMQR") || strings.Contains(string(e.Payload), "sim_shop") {
			t.Fatal("unsafe QR outbox event")
		}
	}
}
