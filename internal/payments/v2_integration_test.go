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
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap/zaptest"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

type observedProvider struct {
	calls atomic.Int32
	MockProvider
}

func (p *observedProvider) Authorize(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	p.calls.Add(1)
	switch in.PaymentMethod {
	case "pm_test_challenge":
		return &ProviderResult{ProviderPaymentID: in.InternalPaymentID.String(), Status: PaymentStatusRequiresAction, ClientSecret: "synthetic_secret_once"}, nil
	case "pm_test_decline":
		return nil, ErrPaymentAuthorizationFailed
	}
	return p.MockProvider.Authorize(ctx, in)
}
func (p *observedProvider) Capture(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	p.calls.Add(1)
	return p.MockProvider.Capture(ctx, in)
}
func (p *observedProvider) Void(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	p.calls.Add(1)
	return p.MockProvider.Void(ctx, in)
}
func (p *observedProvider) Refund(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	p.calls.Add(1)
	return p.MockProvider.Refund(ctx, in)
}

func TestV2Isolation(t *testing.T) {
	pool := testutil.Postgres(t, "payments")
	log := zaptest.NewLogger(t)
	spy := &observedProvider{MockProvider: MockProvider{AuthorizeSuccessRate: 1, CaptureSuccessRate: 1, RefundSuccessRate: 1}}
	reg := &ProviderRegistry{defaultName: ProviderMock, providers: map[ProviderName]PaymentProvider{ProviderMock: spy}}
	repo := NewRepository(pool, log)
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	c := scope.Pair{ApplicationID: a.ApplicationID, ShopID: b.ShopID}
	ta, tb, tc, ro, old := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	rights := []string{"payments.create", "payments.read", "payments.void", "payments.capture", "payments.refund"}
	type grant struct {
		scope.Pair
		Tokens      []string `json:"tokens"`
		Permissions []string `json:"permissions"`
	}
	raw, err := json.Marshal([]grant{{a, []string{ta, old}, rights}, {b, []string{tb}, rights}, {c, []string{tc}, rights}, {a, []string{ro}, []string{"payments.read"}}})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "grants.json")
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	router := chi.NewRouter()
	NewHandler(svc, log, "v1-only", "").RegisterScopedRoutes(router, policy)
	call := func(pair scope.Pair, token, key, path, body string, want int) paymentv2.Payment {
		t.Helper()
		method := http.MethodPost
		if body == "" {
			method = http.MethodGet
		}
		req := httptest.NewRequest(method, pair.Path()+"/payments"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Service-Token", "v1-only")
		req.Header.Set("X-Shop-ID", a.ShopID.String())
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s: got %d want %d", method, path, w.Code, want)
		}
		var resp paymentv2.Payment
		if want == 200 || want == 202 || want == 402 {
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp.Data.Pair != pair || resp.Data.OperationID == uuid.Nil {
				t.Fatal("invalid response or mismatched tenant")
			}
		} else if strings.Contains(w.Body.String(), "payment_id") {
			t.Fatal("foreign payment disclosed")
		}
		return resp
	}
	makeBody := func(id uuid.UUID, ext, token string) string {
		return fmt.Sprintf(`{"external_order_id":"%s","payment_id":"%s","amount_minor":2500,"currency":"USD","method_id":"card","instrument_token":"%s","capture_mode":"manual"}`, ext, id, token)
	}
	id1, id2 := uuid.New(), uuid.New()
	body1 := makeBody(id1, "A-42", "pm_test_card")
	body2 := makeBody(id2, "A-42", "pm_test_card")
	one := call(a, ta, "same", "", body1, 200)
	two := call(b, tb, "same", "", body2, 200)
	if one.Data.OperationID == two.Data.OperationID || one.Data.PaymentID != id1 || two.Data.PaymentID != id2 || one.Data.PaymentVersion != 1 {
		t.Fatal("operation collision")
	}
	p := "/" + id1.String()
	if call(a, old, "same", "", body1, 200).Data != one.Data || call(a, ro, "", p, "", 200).Data != one.Data {
		t.Fatal("rotation or replay lost the original operation")
	}
	call(a, ta, "same", "", body2, 409)
	call(a, ta, "second", "", makeBody(uuid.New(), "A-42", "pm_test_card"), 409)
	call(a, "v1-only", "", p, "", 401)
	call(a, tb, "", p, "", 403)
	call(b, tb, "", p, "", 404)
	call(c, tc, "", p, "", 404)
	for _, cmd := range []string{"void", "capture", "refund"} {
		op := fmt.Sprintf(`{"operation":"%s"}`, cmd)
		call(a, tb, cmd, p+"/operations", op, 403)
		call(a, ro, cmd, p+"/operations", op, 403)
		call(b, tb, cmd, p+"/operations", op, 404)
		call(c, tc, cmd, p+"/operations", op, 404)
	}
	if spy.calls.Load() != 2 {
		t.Fatal("denied or replayed command contacted provider")
	}
	if err := repo.ValidateScopes(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
	if repo.ValidateScopes(t.Context(), nil) == nil {
		t.Fatal("tenant downgrade accepted")
	}
	if _, err := repo.GetPaymentByID(t.Context(), id1); err != ErrPaymentNotFound {
		t.Fatal("v1 repository disclosed scoped payment")
	}
	captureBody := `{"operation":"capture"}`
	call(a, ta, "same", p+"/operations", captureBody, 409)
	paid := call(a, ta, "capture", p+"/operations", captureBody, 200)
	call(b, tb, "capture", "/"+id2.String()+"/operations", `{"operation":"void"}`, 200)
	returned := call(a, ta, "refund", p+"/operations", `{"operation":"refund"}`, 200)
	if paid.Data.Status != "captured" || returned.Data.Status != "refunded" || returned.Data.PaymentVersion != 3 ||
		call(a, ta, "capture", p+"/operations", captureBody, 200).Data != paid.Data || call(a, ta, "", p, "", 200).Data != returned.Data || spy.calls.Load() != 5 {
		t.Fatal("invalid settlement or replay")
	}
	if _, err := pool.Exec(t.Context(), `UPDATE payments.idempotency_keys SET expires_at=now()-interval '1 day' WHERE operation_id=$1`, paid.Data.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := repo.CleanupExpiredIdempotencyKeys(t.Context()); err != nil {
		t.Fatal(err)
	}
	call(a, ta, "capture", p+"/operations", captureBody, 409)
	call(b, tb, "retry", "", makeBody(uuid.New(), "A-42", "pm_test_decline"), 402)
	third := uuid.New()
	challenge := makeBody(third, "A-42", "pm_test_challenge")
	challengePath := "/" + third.String()
	pending := call(b, tb, "challenge", "", challenge, 202)
	if pending.NextAction == nil || pending.NextAction.ClientSecret == "" {
		t.Fatal("missing action")
	}
	call(a, ta, "", challengePath, "", 404)
	call(b, tb, "cancel", challengePath+"/operations", `{"operation":"void"}`, 200)
	call(b, tb, "challenge", "", challenge, 409)
	if call(b, tb, "", challengePath, "", 200).NextAction != nil {
		t.Fatal("stale action")
	}
	// A delayed provider notification completes the same operation once.
	delayed := uuid.New()
	delayedBody := makeBody(delayed, "A-43", "pm_test_challenge")
	before := call(a, ta, "delayed", "", delayedBody, 202)
	if _, err := pool.Exec(t.Context(), `UPDATE payments.payments SET provider_name='stripe' WHERE id=$1`, delayed); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := svc.applyStripe(t.Context(), &stripeObject{ID: delayed.String(), Status: "requires_capture", Amount: 2500, AmountCapturable: 2500, Currency: "usd"}, false); err != nil {
			t.Fatal(err)
		}
	}
	after := call(a, ta, "delayed", "", delayedBody, 200)
	if after.Data.OperationID != before.Data.OperationID || after.Data.PaymentVersion != 2 || after.Data.Status != "authorized" || after.NextAction != nil {
		t.Fatal("asynchronous outcome diverged")
	}
	rows, err := pool.Query(t.Context(), `SELECT event_id,aggregate_id,event_type,payload,created_at,application_id,shop_id FROM payments.outbox`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var e kafka.Event
		var pair scope.Pair
		e.SchemaVersion = 2
		if err := rows.Scan(&e.EventID, &e.AggregateID, &e.EventType, &e.Data, &e.OccurredAt, &pair.ApplicationID, &pair.ShopID); err != nil {
			t.Fatal(err)
		}
		raw, err := e.ToJSON()
		var data paymentv2.Data
		if err != nil || !paymentscontract.ValidEventV2(raw) || json.Unmarshal(e.Data, &data) != nil || pair != data.Pair || strings.Contains(string(raw), "secret") {
			t.Fatal("unsafe or invalid event", e.EventType)
		}
		count++
	}
	if rows.Err() != nil || count != 10 {
		t.Fatalf("got %d outbox records: %v", count, rows.Err())
	}
}

func TestAdoptPayments(t *testing.T) {
	ctx := t.Context()
	db := testutil.Postgres(t, "payments")
	sql, err := os.ReadFile("../../infra/preflight/adopt_payments.sql")
	if err != nil {
		t.Fatal(err)
	}
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	script := strings.NewReplacer(":'application_id'", "'"+pair.ApplicationID.String()+"'", ":'shop_id'", "'"+pair.ShopID.String()+"'").Replace(string(sql))
	run := func() error {
		return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error { _, err := tx.Exec(ctx, script); return err })
	}
	id := uuid.New()
	if _, err = db.Exec(ctx, `INSERT INTO payments.payments(id,order_id,amount_cents) VALUES($1,gen_random_uuid(),100)`, id); err != nil {
		t.Fatal(err)
	}
	if run() == nil {
		t.Fatal("unsettled payment migrated")
	}
	if _, err = db.Exec(ctx, `UPDATE payments.payments SET status='captured';
        INSERT INTO payments.idempotency_keys(key,response_status,response_body) VALUES('used',200,'{}');
        INSERT INTO payments.outbox(aggregate_id,event_type,payload,processed_at) SELECT id,'payment.captured','{}',now() FROM payments.payments`); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if run() == nil {
		t.Fatal("duplicate migration")
	}
	result, err := NewRepository(db, zaptest.NewLogger(t)).snapshot(ctx, pair, id)
	if err != nil || result.Data.Status != "captured" || result.Data.PaymentVersion != 1 {
		t.Fatal("unreadable migrated payment", err)
	}
}
