package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
	"shop-platform/internal/gateway"
)

func TestStripeConnectionWebhookIsOnlyPublicPaymentPath(t *testing.T) {
	const prefix = "/api/v2/payments/webhooks/stripe/"
	const raw = "{ \"signed\": true }\n"
	path := prefix + uuid.NewString()
	var hits atomic.Int32
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != raw || r.URL.RequestURI() != path || r.Header.Get("Stripe-Signature") != "signature" {
			t.Error("wrong endpoint, signature or raw payload")
		}
		for _, key := range []string{"Authorization", "Cookie", "X-Service-Token", "X-User-ID", "Stripe-Account", "X-Connection-ID"} {
			if r.Header.Get(key) != "" {
				t.Errorf("forwarded %s", key)
			}
		}
		w.WriteHeader(204)
	}))
	defer service.Close()
	t.Setenv("ENV", "test")
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", "")
	t.Setenv("REDIS_ADDR", "")
	cfg := gateway.LoadConfig()
	cfg.OrdersAccess = &scope.Policy{}
	cfg.Services.Payments = service.URL
	r := newRouter(cfg, zap.NewNop(), "test")
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"POST", path + "?account=ignored", 204},
		{"GET", path, 405}, {"POST", prefix + "bad", 404}, {"POST", prefix + uuid.Nil.String(), 404},
		{"POST", path + "/extra", 404}, {"POST", "/api/v1/payments/webhooks/stripe", 404},
		{"POST", "/api/v2/payments/authorize", 404},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(raw))
		req.Header.Set("Stripe-Signature", "signature")
		req.Header.Set("Stripe-Account", "forged")
		req.Header.Set("Authorization", "Bearer admin")
		req.Header.Set("X-Connection-ID", uuid.NewString())
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s %s status=%d want=%d", tc.method, tc.path, w.Code, tc.status)
		}
	}
	if hits.Load() != 1 {
		t.Fatal("unexpected calls to payments")
	}
}
