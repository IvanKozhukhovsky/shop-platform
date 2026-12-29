package main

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

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/auth"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/gateway"
)

func TestInstrumentOwnerBoundary(t *testing.T) {
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	owner, other := uuid.New(), uuid.New()
	path := filepath.Join(t.TempDir(), "policy.json")
	policy := fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","users":["%s"],"tokens":["%s"],
		"permissions":["payments.instruments.setup","payments.instruments.read","payments.instruments.detach"]}]`,
		p.ApplicationID, p.ShopID, owner, scopedToken)
	if err := os.WriteFile(path, []byte(policy), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENV", "test")
	t.Setenv("REDIS_ADDR", "")
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", path)
	t.Setenv("GATEWAY_INSTRUMENTS_ACCESS_FILE", path)
	cfg := gateway.LoadConfig()
	tokens := auth.NewJWTService(cfg.JWTSecret, cfg.JWTSecret, time.Hour, time.Hour)
	buyer, err := tokens.GenerateAccessToken(owner, "customer")
	if err != nil {
		t.Fatal(err)
	}
	stranger, err := tokens.GenerateAccessToken(other, "admin")
	if err != nil {
		t.Fatal(err)
	}
	base := p.Path() + "/payments/instruments/"
	var calls atomic.Int32
	psp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		if r.Header.Get("Authorization") != "Bearer "+scopedToken || r.Header.Get("X-User-ID") != "" || r.Header.Get("Cookie") != "" ||
			json.NewDecoder(r.Body).Decode(&body) != nil || body["owner_id"] != owner.String() {
			t.Error("invalid downstream identity")
		}
		switch r.URL.Path {
		case base + "setup":
			if body["consent"] != true || body["currency"] != "SGD" || r.Header.Get("Idempotency-Key") != "once" {
				t.Error("missing setup consent or key")
			}
			fmt.Fprintf(w, `{"setup_id":"%s","expires_at":"2099-01-01T00:00:00Z","client_secret":"setup_secret","extra":"private"}`, uuid.New())
		case base + "list":
			if len(body) != 1 {
				t.Error("unexpected list body")
			}
			fmt.Fprint(w, `{"instruments":[],"client_secret":"private"}`)
		case base + "confirm":
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"error":"private"}`)
		case base + "detach":
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{"payment_method":"private"}`)
		default:
			t.Error("unexpected path")
		}
	}))
	defer psp.Close()
	cfg.Services.Payments = psp.URL
	router := newRouter(cfg, zap.NewNop(), "test")
	setup := `{"currency":"SGD","consent":true}`
	for _, tc := range []struct {
		op, jwt, body, key string
		code, n            int32
	}{
		{"list", "", "{}", "", 401, 0},
		{"list", stranger, "{}", "", 403, 0},
		{"list", buyer, `{"owner_id":"` + other.String() + `"}`, "", 400, 0},
		{"list?owner_id=" + owner.String(), buyer, "{}", "", 400, 0},
		{"list", buyer, "null", "", 400, 0},
		{"list", buyer, "{} {}", "", 400, 0},
		{"setup", buyer, setup, "", 400, 0},
		{"setup", buyer, `{"currency":"SGD","consent":false}`, "once", 400, 0},
		{"setup", buyer, `{"currency":"SGD","consent":false,"consent":true}`, "once", 400, 0},
		{"setup", buyer, `{"currency":"SGD","consent":true,"card":{}}`, "once", 400, 0},
		{"detach", buyer, `{"saved_instrument_id":null}`, "", 400, 0},
		{"setup", buyer, setup, "once", 200, 1},
		{"list", buyer, "{}", "", 200, 1},
		{"confirm", buyer, `{"setup_id":"` + uuid.NewString() + `"}`, "", 409, 1},
		{"detach", buyer, `{"saved_instrument_id":"` + uuid.NewString() + `"}`, "", 202, 1},
	} {
		prev := calls.Load()
		r := httptest.NewRequest(http.MethodPost, base+tc.op, strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer "+tc.jwt)
		r.Header.Set("X-User-ID", other.String())
		r.Header.Set("Cookie", "forged=yes")
		if tc.key != "" {
			r.Header.Set("Idempotency-Key", tc.key)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		if w.Code != int(tc.code) || calls.Load() != prev+tc.n || strings.Contains(w.Body.String(), "private") ||
			(tc.n > 0 && !strings.Contains(w.Header().Get("Cache-Control"), "no-store")) {
			t.Errorf("instrument %s returned status %d, calls %d", tc.op, w.Code, calls.Load()-prev)
		}
	}
}
