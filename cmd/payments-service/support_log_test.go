package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"shop-platform/internal/common"
)

func TestSupportAccessLogSuppressesCallerData(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	r := chi.NewRouter()
	r.Use(paymentRequestID, common.HTTPZapAccessLog(zap.New(core)))
	r.Get("/support/payments", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})
	req := httptest.NewRequest(http.MethodGet, "/support/payments?provider=private-value", nil)
	req.Header.Set("X-Request-ID", "private-id")
	req.Header.Set("Authorization", "Bearer private-token")
	r.ServeHTTP(httptest.NewRecorder(), req)
	if logs.Len() != 1 {
		t.Fatal("missing access log")
	}
	fields := logs.All()[0].ContextMap()
	if fields["request_id"] == "" || strings.Contains(fmt.Sprint(fields), "private-") {
		t.Fatal("missing local request ID or sensitive data in logs")
	}
}
