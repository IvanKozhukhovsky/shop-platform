package main

import (
	"encoding/json"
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

func TestStoreAccessByShopAndSubject(t *testing.T) {
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	customer, staff := uuid.New(), uuid.New()
	orderKey, catalogKey, stockKey, reportKey := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	writeKey := uuid.NewString()
	var calls atomic.Int32
	backend := func(token string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			want := token
			if token == catalogKey && r.Method != "GET" {
				want = writeKey
			}
			if r.Header.Get("Authorization") != "Bearer "+want || len(r.Header.Values("Authorization")) != 1 {
				t.Error("service credential missing or crossed services")
			}
			for _, header := range []string{"Cookie", "X-Application-ID", "X-Shop-ID", "X-User-Role", "X-Service-Token"} {
				if r.Header.Get(header) != "" {
					t.Errorf("forwarded user-controlled %s", header)
				}
			}
			user := staff
			if token == catalogKey && r.Method == "GET" {
				user = customer
			}
			if r.Header.Get("X-User-ID") != user.String() || len(r.Header.Values("X-User-ID")) != 1 || !strings.HasPrefix(r.URL.Path, a.Path()+"/") {
				t.Error("bad scoped request")
			}
			if token == reportKey && r.URL.Query().Get("currency") != "USD" {
				t.Error("lost currency filter")
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	t.Setenv("ENV", "test")
	t.Setenv("REDIS_ADDR", "")
	grant := func(p scope.Pair, token string, users []uuid.UUID, permissions ...string) map[string]any {
		return map[string]any{"application_id": p.ApplicationID, "shop_id": p.ShopID, "tokens": []string{token}, "permissions": permissions, "users": users}
	}
	configure := func(name, token string, grants ...map[string]any) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "policy.json")
		raw, err := json.Marshal(grants)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("GATEWAY_"+name+"_ACCESS_FILE", path)
		t.Setenv(name+"_SERVICE_URL", backend(token))
	}
	both := []uuid.UUID{customer, staff}
	configure("ORDERS", orderKey, grant(a, orderKey, both, "orders.read"), grant(b, orderKey, both, "orders.read"))
	configure("CATALOG", catalogKey, grant(a, catalogKey, []uuid.UUID{customer}, "catalog.read"), grant(a, writeKey, []uuid.UUID{staff}, "catalog.write"))
	configure("INVENTORY", stockKey, grant(a, stockKey, []uuid.UUID{staff}, "inventory.adjust", "inventory.reserve"))
	configure("REPORTING", reportKey, grant(a, reportKey, []uuid.UUID{staff}, "reports.read"))
	cfg := gateway.LoadConfig()
	router := newRouter(cfg, zap.NewNop(), "test")
	issuer := auth.NewJWTService(cfg.JWTSecret, "", time.Hour, time.Hour)
	request := func(user uuid.UUID, method, path string, want int) {
		t.Helper()
		// The role is deliberately unhelpful. Only the subject grants matter.
		jwt, err := issuer.GenerateAccessToken(user, "admin")
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("X-User-ID", staff.String())
		req.Header.Set("X-Shop-ID", b.ShopID.String())
		req.Header.Set("X-Application-ID", uuid.NewString())
		req.Header.Set("X-Service-Token", stockKey)
		req.Header.Set("Cookie", "forged")
		req.Header.Set("Connection", "Authorization, X-User-ID")
		rec := httptest.NewRecorder()
		old := calls.Load()
		router.ServeHTTP(rec, req)
		n := calls.Load() - old
		if rec.Code != want || (n != 0 && want != 204) || (n != 1 && want == 204) {
			t.Errorf("%s %s got %d calls=%d want %d", method, path, rec.Code, n, want)
		}
	}
	id := uuid.NewString()
	request(customer, "GET", a.Path()+"/products", 204)
	request(customer, "GET", a.Path()+"/products/"+id, 204)
	request(customer, "GET", a.Path()+"/products?shop_id="+b.ShopID.String(), 400)
	for _, op := range []struct{ method, path string }{
		{"POST", "/products"}, {"PUT", "/products/" + id}, {"DELETE", "/products/" + id},
		{"POST", "/stocks/adjust"}, {"POST", "/reservations"}, {"DELETE", "/reservations/" + id},
		{"GET", "/reports/sales?currency=USD"}, {"GET", "/reports/orders/by-status?currency=USD"},
	} {
		request(customer, op.method, a.Path()+op.path, 403)
		request(staff, op.method, b.Path()+op.path, 403)
		request(staff, op.method, a.Path()+op.path, 204)
	}
	for _, path := range []string{"/api/v1/products", "/catalog/api/v1/products", "/api/v1/stocks/adjust", "/inventory/api/v1/stocks/adjust",
		"/api/v1/reservations", "/reports/api/v1/reports/sales", "/api/v1/reports/sales", "/notifications/api/v1/webhooks/test", "/catalog" + a.Path() + "/products"} {
		request(customer, "POST", path, 404)
	}
}
