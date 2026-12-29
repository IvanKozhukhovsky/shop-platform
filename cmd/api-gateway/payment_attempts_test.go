package main

import (
	"fmt"
	"io"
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

func TestGatewayPaymentAttemptsRequireOwnerAndBothGrants(t *testing.T) {
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	buyer, reader, creator, other, id := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	readKey, writeKey := uuid.NewString(), uuid.NewString()
	raw := fmt.Sprintf(`[
 {"application_id":"%s","shop_id":"%s","tokens":["%s"],"users":["%s","%s"],"permissions":["orders.read"]},
 {"application_id":"%s","shop_id":"%s","tokens":["%s"],"users":["%s","%s"],"permissions":["orders.create"]}
 ]`, p.ApplicationID, p.ShopID, readKey, buyer, reader, p.ApplicationID, p.ShopID, writeKey, buyer, creator)
	path := filepath.Join(t.TempDir(), "grants.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", path)
	t.Setenv("ENV", "test")
	t.Setenv("REDIS_ADDR", "")
	cfg := gateway.LoadConfig()
	jwt := auth.NewJWTService(cfg.JWTSecret, "", time.Hour, time.Hour)
	detail := p.Path() + "/orders/" + id.String()
	attempt := detail + "/payment-attempts"
	methods := p.Path() + "/orders/payment-methods"
	quote := fmt.Sprintf(`{"order_id":"%s"}`, id)
	const body = `{"method_id":"card","instrument_token":"pm_demo"}`
	var reads, writes atomic.Int32
	var behavior atomic.Value
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-User-ID") != buyer.String() || r.Header.Get("Cookie") != "" || r.URL.RawQuery != "" {
			t.Error("wrong identity or untrusted headers")
		}
		owner, order, shop := buyer, id, p.ShopID
		mode := behavior.Load().(string)
		switch r.Method + " " + r.URL.Path {
		case "POST " + methods:
			reads.Add(1)
			if r.Header.Get("Authorization") != "Bearer "+writeKey {
				t.Error("missing quote grant")
			}
			fmt.Fprintf(w, `{"application_id":"%s","shop_id":"%s","amount_minor":1980,"currency":"SGD","methods":[]}`, p.ApplicationID, p.ShopID)
			return
		case "GET " + detail:
			reads.Add(1)
			if r.Header.Get("Authorization") != "Bearer "+readKey || r.Header.Get("Idempotency-Key") != "" {
				t.Error("missing read grant or leaked key")
			}
			if mode == "foreign" {
				owner = other
			}
		case "POST " + attempt:
			writes.Add(1)
			input, err := io.ReadAll(r.Body)
			if r.Header.Get("Authorization") != "Bearer "+writeKey || r.Header.Get("Idempotency-Key") != "retry" || err != nil || string(input) != body {
				t.Error("wrong retry body, grant or key")
			}
			switch mode {
			case "wrong owner":
				owner = other
			case "wrong id":
				order = uuid.New()
			case "wrong shop":
				shop = uuid.New()
			case "unknown":
				w.WriteHeader(503)
				fmt.Fprint(w, "secret")
				return
			case "empty":
				w.WriteHeader(204)
				return
			}
		default:
			t.Error("unexpected backend request")
		}
		fmt.Fprintf(w, `{"id":"%s","user_id":"%s","application_id":"%s","shop_id":"%s","status":"pending"}`, order, owner, p.ApplicationID, shop)
	}))
	defer backend.Close()
	cfg.Services.Orders = backend.URL
	router := newRouter(cfg, zap.NewNop(), "test")
	for _, tc := range []struct {
		mode              string
		user              uuid.UUID
		input             string
		want, read, write int32
	}{
		{"quote", buyer, quote, 200, 1, 0},
		{"quote", creator, quote, 403, 0, 0},
		{"quote", reader, quote, 403, 0, 0},
		{"success", buyer, body, 200, 1, 1},
		{"missing grant", reader, body, 403, 0, 0},
		{"missing grant", creator, body, 403, 0, 0},
		{"foreign", buyer, body, 404, 1, 0},
		{"wrong owner", buyer, body, 404, 1, 1},
		{"wrong shop", buyer, body, 404, 1, 1},
		{"wrong id", buyer, body, 404, 1, 1},
		{"unknown", buyer, body, 503, 1, 1},
		{"empty", buyer, body, 502, 1, 1},
		{"no key", buyer, body, 400, 0, 0},
		{"dup key", buyer, body, 400, 0, 0},
		{"malformed", buyer, `{"method_id":"card","instrument_token":"123"}`, 400, 0, 0},
		{"malformed", buyer, `{"method_id":"card","amount":1}`, 400, 0, 0},
	} {
		reads.Store(0)
		writes.Store(0)
		behavior.Store(tc.mode)
		access, err := jwt.GenerateAccessToken(tc.user, "admin")
		if err != nil {
			t.Fatal(err)
		}
		endpoint := attempt
		if tc.mode == "quote" {
			endpoint = methods
		}
		req := httptest.NewRequest("POST", endpoint+"?shop_id=spoof", strings.NewReader(tc.input))
		req.Header.Set("X-User-ID", other.String())
		req.Header.Set("Cookie", "spoof")
		req.Header.Set("Authorization", "Bearer "+access)
		if tc.mode != "no key" {
			req.Header.Set("Idempotency-Key", "retry")
		}
		if tc.mode == "dup key" {
			req.Header.Add("Idempotency-Key", "retry")
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != int(tc.want) || reads.Load() != tc.read || writes.Load() != tc.write || strings.Contains(rec.Body.String(), "secret") ||
			!strings.Contains(rec.Header().Get("Cache-Control"), "no-store") {
			t.Fatalf("%s status=%d reads=%d writes=%d", tc.mode, rec.Code, reads.Load(), writes.Load())
		}
	}
}
