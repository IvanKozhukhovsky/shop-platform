//go:build integration

package payments

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestPinnedProviderConnections(t *testing.T) {
	t.Setenv("ENV", "test")
	ctx := t.Context()
	log := zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	pairs := []scope.Pair{a, b}
	dir := t.TempDir()
	save := func(name, stringData string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(stringData), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	keys := map[string]string{}
	newRoute := func(p scope.Pair, account string, enabled bool) connectionConfig {
		key := "sk_test_" + uuid.NewString()
		keys[key] = account
		return connectionConfig{connectionInfo: connectionInfo{Pair: p, ID: uuid.New(), Provider: ProviderStripe, Account: account, Mode: "test", Enabled: enabled,
			Capabilities: []capability{{Method: "card", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 100, Maximum: 2000}}},
			KeyFile: save(account, key), WebhookFiles: []string{save(account+".hook", "whsec_"+uuid.NewString())}}
	}
	m := manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{newRoute(a, "acct_A", true), newRoute(b, "acct_B", true), newRoute(a, "acct_C", false)}}
	var mu sync.Mutex
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, _, _ := r.BasicAuth()
		account := keys[key]
		if account == "" {
			w.WriteHeader(401)
			return
		}
		if r.Method == "GET" && r.URL.Path == "/v1/account" {
			_, _ = fmt.Fprintf(w, `{"id":%q}`, account)
			return
		}
		if r.Method != "POST" || r.Header.Get("Idempotency-Key") == "" {
			t.Error("unexpected method or missing operation key")
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, account+r.URL.Path)
		switch r.URL.Path {
		case "/v1/payment_intents":
			_, _ = w.Write([]byte(`{"id":"pi_shared","status":"requires_capture","amount":1250,"amount_capturable":1250,"currency":"eur"}`))
		case "/v1/payment_intents/pi_shared/capture":
			_, _ = w.Write([]byte(`{"id":"pi_shared","status":"succeeded","amount":1250,"amount_received":1250,"currency":"eur"}`))
		case "/v1/refunds":
			_, _ = w.Write([]byte(`{"id":"re_shared","payment_intent":"pi_shared","status":"succeeded","amount":1250,"currency":"eur"}`))
		case "/v1/payment_intents/pi_shared/cancel":
			_, _ = w.Write([]byte(`{"id":"pi_shared","status":"canceled","amount":1250,"currency":"eur"}`))
		default:
			t.Error("unexpected provider path")
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	load := func() (*ProviderRegistry, error) {
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		reg, conf, hash, err := loadConnections(ctx, save("manifest", string(raw)), pairs, server.URL)
		if err != nil {
			return nil, err
		}
		return reg, repo.applyConnections(ctx, conf, hash, reg)
	}
	start := func() *Service {
		t.Helper()
		reg, err := load()
		if err != nil {
			t.Fatal(err)
		}
		return NewService(repo, log, testMetrics(), time.Hour, reg)
	}
	initial := start()
	create := func(p scope.Pair, key string) *operation {
		id := uuid.New()
		return &operation{Pair: p, Kind: authorize, PaymentID: id, Key: key, Create: &paymentv2.Create{PaymentID: id, ExternalOrderID: key, AmountMinor: 1250, Currency: "EUR", MethodID: "card", CaptureMode: "manual", InstrumentToken: "pm_test_visa"}}
	}
	run := func(s *Service, op *operation, want string) {
		t.Helper()
		if err := s.executeV2(ctx, op); err != nil || op.V2.Data.Status != want {
			t.Fatalf("command %s: %s, expected %s, err=%v", op.Kind, op.V2.Data.Status, want, err)
		}
	}
	old := create(a, "order")
	other := create(b, "order")
	run(initial, old, "authorized")
	run(initial, other, "authorized")
	for _, amt := range []int{99, 2001} {
		invalid := create(a, "wrong-range")
		invalid.Create.AmountMinor = amt
		if err := initial.executeV2(ctx, invalid); !errors.Is(err, errInvalidRequest) {
			t.Fatalf("accepted invalid amount %d: %v", amt, err)
		}
	}
	// A new revision disables A and transfers future orders to C. Startup
	// with identical contents is idempotent across repeated starts.
	m.Revision++
	m.Connections[0].Enabled = false
	m.Connections[2].Enabled = true
	current := start()
	_ = start()
	if err := initial.executeV2(ctx, create(a, "stale")); !errors.Is(err, errConnection) {
		t.Fatalf("stale route: %v", err)
	}
	stale := create(a, "stale-range")
	stale.Create.AmountMinor = 2001
	if err := initial.executeV2(ctx, stale); !errors.Is(err, errConnection) {
		t.Fatalf("stale replica returned a final rejection: %v", err)
	}
	run(current, &operation{Pair: a, Kind: authorize, PaymentID: old.PaymentID, Key: old.Key, Create: old.Create}, "authorized")
	run(current, create(a, "second"), "authorized")
	run(current, &operation{Pair: a, Kind: capture, PaymentID: old.PaymentID, Key: "capture"}, "captured")
	run(current, &operation{Pair: a, Kind: refund, PaymentID: old.PaymentID, Key: "refund"}, "refunded")
	run(current, &operation{Pair: b, Kind: void, PaymentID: other.PaymentID, Key: "void"}, "voided")
	mu.Lock()
	observed := slices.Clone(calls)
	mu.Unlock()
	want := []string{"acct_A/v1/payment_intents", "acct_B/v1/payment_intents", "acct_C/v1/payment_intents", "acct_A/v1/payment_intents/pi_shared/capture", "acct_A/v1/refunds", "acct_B/v1/payment_intents/pi_shared/cancel"}
	if !slices.Equal(observed, want) {
		t.Fatalf("provider mutations: %v", observed)
	}
	m.Revision = 1
	if _, err := load(); err == nil {
		t.Fatal("rollback accepted")
	}
	m.Revision = 2
	m.Actor = uuid.New()
	if _, err := load(); err == nil {
		t.Fatal("modified existing revision")
	}
	m.Revision = 3
	m.Connections[1].KeyFile = m.Connections[0].KeyFile
	if _, err := load(); err == nil {
		t.Fatal("key belongs to another account")
	}
	m.Connections = m.Connections[2:]
	if _, err := load(); err == nil {
		t.Fatal("forgot historical accounts")
	}
	var history string
	if err := db.QueryRow(ctx, "SELECT jsonb_agg(routes ORDER BY revision)::text FROM payments.connection_revisions").Scan(&history); err != nil || strings.Contains(history, dir) || strings.Contains(history, "sk_test_") || strings.Count(history, "acct_A") != 2 {
		t.Fatalf("invalid routing audit: %v", err)
	}
}
