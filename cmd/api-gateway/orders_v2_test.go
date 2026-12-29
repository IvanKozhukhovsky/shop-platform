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

const scopedToken = "0123456789abcdef0123456789abcdef"

func TestScopedOrderGateway(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	otherShop := scope.Pair{ApplicationID: pair.ApplicationID, ShopID: uuid.New()}
	otherApp := scope.Pair{ApplicationID: uuid.New(), ShopID: pair.ShopID}
	user, other, order := uuid.New(), uuid.New(), uuid.New()
	config := fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","tokens":["%s"],
		"users":["%s"],"permissions":["orders.create","orders.read","orders.cancel"]}]`,
		pair.ApplicationID, pair.ShopID, scopedToken, user)
	path := filepath.Join(t.TempDir(), "access.json")
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("ENV", "test")
	t.Setenv("REDIS_ADDR", "")
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", path)
	t.Setenv("ORDERS_SERVICE_TOKEN", "legacy")
	cfg := gateway.LoadConfig()
	tokens := auth.NewJWTService(cfg.JWTSecret, cfg.JWTSecret, time.Hour, time.Hour)
	access, err := tokens.GenerateAccessToken(user, "customer")
	if err != nil {
		t.Fatal(err)
	}
	admin, err := tokens.GenerateAccessToken(other, "admin")
	if err != nil {
		t.Fatal(err)
	}
	refresh, err := tokens.GenerateRefreshToken(user, uuid.New())
	if err != nil {
		t.Fatal(err)
	}

	orders := pair.Path() + "/orders"
	methods := orders + "/payment-methods"
	quoteBody := fmt.Sprintf(`{"items":[{"product_id":"%s","qty":2}]}`, uuid.New())
	createBody := strings.TrimSuffix(quoteBody, "}") + `,"method_id":"card","instrument_token":"pm_example"}`
	detail := orders + "/" + order.String()
	cancel := detail + "/cancel"
	foreign := uuid.NewString()
	var requests, cancels atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+scopedToken || r.Header.Get("X-User-ID") != user.String() ||
			len(r.Header.Values("Authorization")) != 1 || len(r.Header.Values("X-User-ID")) != 1 || r.URL.RawQuery != "" {
			t.Error("wrong downstream identity or forwarded query")
		}
		for _, header := range []string{"Cookie", "X-Shop-ID", "X-User-Role", "X-Application-ID", "X-Service-Token"} {
			if r.Header.Get(header) != "" {
				t.Errorf("unexpected %s", header)
			}
		}
		p, owner, id := pair, user, order
		switch r.URL.Path {
		case methods:
			body, e := io.ReadAll(r.Body)
			if r.Method != "POST" || e != nil || string(body) != quoteBody {
				t.Error("invalid checkout quote request")
			}
			fmt.Fprintf(w, `{"application_id":"%s","shop_id":"%s","amount_minor":900,"currency":"USD",
				"methods":[{"method_id":"card","capture_mode":"manual","instrument_required":true,"provider":"private"}],
				"account_id":"private","client_secret":"private"}`, pair.ApplicationID, pair.ShopID)
			return
		case orders:
			body, e := io.ReadAll(r.Body)
			if e != nil || string(body) != createBody || r.Header.Get("Idempotency-Key") != "checkout" {
				t.Error("wrong create body or key")
			}
			w.WriteHeader(http.StatusCreated)
		case detail:
			if r.Method != http.MethodGet {
				t.Error("missing read before cancellation")
			}
		case cancel:
			cancels.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		case orders + "/" + foreign:
			id = uuid.MustParse(foreign)
			owner = other
		case orders + "/" + otherShop.ShopID.String():
			id = otherShop.ShopID
			p = otherShop
		case orders + "/" + otherApp.ApplicationID.String():
			id = otherApp.ApplicationID
			p = otherApp
		case orders + "/" + user.String():
			// Right owner, wrong order ID.
		case orders + "/" + other.String():
			w.WriteHeader(http.StatusForbidden)
		case orders + "/" + pair.ShopID.String():
			http.Redirect(w, r, detail, http.StatusTemporaryRedirect)
			return
		default:
			t.Error("unexpected upstream route")
		}
		fmt.Fprintf(w, `{"id":"%s","user_id":"%s","application_id":"%s","shop_id":"%s","client_secret":"challenge"}`, id, owner, p.ApplicationID, p.ShopID)
	}))
	defer server.Close()
	cfg.Services.Orders = server.URL
	cfg.Services.Payments = server.URL
	router := newRouter(cfg, zap.NewNop(), "test")

	for _, tc := range []struct {
		method, path, bearer string
		status, calls        int
	}{
		{"POST", methods, access, 200, 1},
		{"POST", methods, "", 401, 0},
		{"POST", methods, admin, 403, 0},
		{"POST", otherShop.Path() + "/orders/payment-methods", access, 403, 0},
		{"POST", pair.Path() + "/payments/payment-methods", access, 404, 0},
		{"POST", orders, access, 201, 1},
		{"GET", detail, access, 200, 1},
		{"POST", cancel, access, 204, 2},
		{"GET", detail, "", 401, 0},
		{"GET", detail, refresh, 401, 0},
		{"GET", detail, admin, 403, 0},
		{"GET", detail, "duplicate", 401, 0},
		{"POST", otherShop.Path() + "/orders", access, 403, 0},
		{"GET", otherShop.Path() + "/orders/" + order.String(), access, 403, 0},
		{"POST", otherApp.Path() + "/orders/" + order.String() + "/cancel", access, 403, 0},
		{"GET", orders + "/" + foreign, access, 404, 1},
		{"POST", orders + "/" + foreign + "/cancel", access, 404, 1},
		{"GET", orders + "/" + otherShop.ShopID.String(), access, 404, 1},
		{"GET", orders + "/" + otherApp.ApplicationID.String(), access, 404, 1},
		{"GET", orders + "/" + user.String(), access, 404, 1},
		{"GET", orders + "/" + other.String(), access, 403, 1},
		{"GET", orders + "/" + pair.ShopID.String(), access, 502, 1},
		{"GET", "/api/v1/orders/" + order.String(), access, 404, 0},
		{"GET", "/orders/api/v1/orders/" + order.String(), access, 404, 0},
		{"GET", "/orders" + detail, access, 404, 0},
		{"POST", pair.Path() + "/payments", access, 404, 0},
		{"POST", pair.Path() + "/payments/" + order.String() + "/operations", access, 404, 0},
	} {
		start := requests.Load()
		body := quoteBody
		if tc.path == orders {
			body = createBody
		}
		req := httptest.NewRequest(tc.method, tc.path+"?shop_id=forged", strings.NewReader(body))
		if tc.bearer == "duplicate" {
			req.Header.Add("Authorization", "Bearer "+access)
			req.Header.Add("Authorization", "Bearer "+admin)
		} else if tc.bearer != "" {
			req.Header.Set("Authorization", "Bearer "+tc.bearer)
		}
		req.Header.Set("Connection", "X-User-ID, Authorization")
		req.Header.Set("X-User-ID", user.String())
		req.Header.Add("X-User-ID", other.String())
		req.Header.Set("X-Application-ID", pair.ApplicationID.String())
		req.Header.Set("X-Shop-ID", pair.ShopID.String())
		req.Header.Set("X-Service-Token", "legacy")
		req.Header.Set("Idempotency-Key", "checkout")
		req.Header.Set("Cookie", "spoof")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != tc.status || int(requests.Load()-start) != tc.calls {
			t.Errorf("%s %s got %d, calls %d want %d/%d", tc.method, tc.path, rec.Code, requests.Load()-start, tc.status, tc.calls)
		}
		if tc.path == methods && tc.status == 200 {
			if !strings.Contains(rec.Body.String(), `"instrument_required":true`) || strings.Contains(rec.Body.String(), "private") {
				t.Error("lost quote or leaked internal fields")
			}
		} else if (tc.status == 200 || tc.status == 201) != strings.Contains(rec.Body.String(), "challenge") {
			t.Errorf("%s unexpected payment action exposure", tc.path)
		}
		if tc.status < 300 && !strings.Contains(rec.Header().Get("Cache-Control"), "no-store") {
			t.Error("missing private response header")
		}
	}
	if cancels.Load() != 1 {
		t.Fatal("gateway did not enforce ownership before cancellation")
	}
}
