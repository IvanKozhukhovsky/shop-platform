package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/auth"
	"shop-platform/internal/gateway"
)

func testGateway(t *testing.T, token string, handler http.HandlerFunc) (http.Handler, string, string) {
	t.Helper()
	t.Setenv("ENV", "development")
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", "")
	t.Setenv("ORDERS_SERVICE_TOKEN", token)
	t.Setenv("REDIS_ADDR", "")
	config := gateway.LoadConfig()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	config.Services.Auth = server.URL
	config.Services.Payments = server.URL
	config.Services.Orders = server.URL
	config.Services.Catalog = server.URL

	userID := uuid.New()
	jwt, err := auth.NewJWTService(config.JWTSecret, "", time.Hour, time.Hour).GenerateAccessToken(userID, "customer")
	if err != nil {
		t.Fatal(err)
	}
	return newRouter(config, zap.NewNop(), "test"), "Bearer " + jwt, userID.String()
}

func TestGatewayAuthPreservesPrefix(t *testing.T) {
	router, _, _ := testGateway(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Received-Path", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	for _, path := range []string{"/auth/register", "/auth/login", "/auth/refresh", "/auth/me"} {
		method := http.MethodPost
		if path == "/auth/me" {
			method = http.MethodGet
		}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(method, path, nil))
		if recorder.Code != http.StatusNoContent || recorder.Header().Get("X-Received-Path") != path {
			t.Fatalf("expected auth-service to receive %s, got %d %q", path, recorder.Code, recorder.Header().Get("X-Received-Path"))
		}
	}
}

func TestGatewayPaymentCommandsArePrivate(t *testing.T) {
	router, bearer, _ := testGateway(t, "", func(http.ResponseWriter, *http.Request) {
		t.Error("payment command forwarded")
	})
	for _, path := range []string{
		"/api/v1/payments/authorize", "/api/v1/payments/capture", "/api/v1/payments/void",
		"/api/v1/payments/refund", "/api/v1/payments", "/api/v1/payments/webhooks/stripe/extra",
		"/payments/api/v1/payments/authorize", "/payments/api/v1/payments/webhooks/stripe",
		"/payments/api/v1/payments/refund", "/payments/void", "/payments/health",
	} {
		request := httptest.NewRequest(http.MethodPost, path, nil)
		request.Header.Set("Authorization", bearer)
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNotFound {
			t.Errorf("%s: got %d, want 404", path, recorder.Code)
		}
	}
}

func TestGatewayStripeWebhookPreservesSignedBody(t *testing.T) {
	const path = "/api/v1/payments/webhooks/stripe"
	const payload = "{ \"test\": true }\n"
	router, _, _ := testGateway(t, "private", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != payload || r.URL.RequestURI() != path {
			t.Errorf("invalid proxied request %q %q: %v", r.URL, body, err)
		}
		if r.Header.Get("Stripe-Signature") != "t=1,v1=test" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("missing Stripe headers")
		}
		for _, name := range []string{"Authorization", "X-Service-Token", "Cookie", "X-User-ID", "X-User-Role", "X-Api-Key"} {
			if r.Header.Get(name) != "" {
				t.Errorf("unexpected %s header", name)
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	request := httptest.NewRequest(http.MethodPost, path+"?token=ignored", strings.NewReader(payload))
	request.Header.Set("Stripe-Signature", "t=1,v1=test")
	request.Header.Set("Content-Type", "application/json")
	for _, name := range []string{"Authorization", "Cookie", "X-Service-Token", "X-User-ID", "X-User-Role", "X-Api-Key"} {
		request.Header.Set(name, "ignored")
	}
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("got %d, want 204", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET got %d, want 405", recorder.Code)
	}
}

func TestGatewayOrdersIdentity(t *testing.T) {
	for _, token := range []string{"", "configured-token"} {
		received := make(chan http.Header, 1)
		router, bearer, userID := testGateway(t, token, func(w http.ResponseWriter, r *http.Request) {
			received <- r.Header
			w.WriteHeader(http.StatusNoContent)
		})
		for _, path := range []string{"/api/v1/orders", "/orders/api/v1/orders"} {
			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Header.Set("Authorization", bearer)
			req.Header.Set("Connection", "X-User-ID, X-Service-Token")
			for _, name := range []string{"X-User-ID", "X-User-Role", "X-Service-Token"} {
				req.Header.Add(name, "spoofed")
				req.Header.Add(name, "also-spoofed")
			}
			recorder := httptest.NewRecorder()
			router.ServeHTTP(recorder, req)
			if recorder.Code != http.StatusNoContent {
				t.Fatalf("%s: got %d, want 204", path, recorder.Code)
			}
			headers := <-received
			for name, want := range map[string]string{
				"X-User-ID": userID, "X-User-Role": "customer", "X-Service-Token": token, "Authorization": "",
			} {
				if headers.Get(name) != want || len(headers.Values(name)) > 1 {
					t.Errorf("%s: invalid %s header", path, name)
				}
			}
			recorder = httptest.NewRecorder()
			router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, nil))
			if recorder.Code != http.StatusUnauthorized {
				t.Fatalf("%s: unauthenticated request got %d, want 401", path, recorder.Code)
			}
		}

		request := httptest.NewRequest(http.MethodGet, "/api/v1/products", nil)
		request.Header.Set("Authorization", bearer)
		request.Header.Set("X-Service-Token", "untrusted")
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNoContent || (<-received).Get("X-Service-Token") != "" {
			t.Fatal("unrelated backend received a service token or did not respond")
		}
	}
}
