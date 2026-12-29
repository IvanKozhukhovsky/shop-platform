package common

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

func TestHTTPMetricsUseRoutePatterns(t *testing.T) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(httpRequestsTotal, httpRequestDuration)
	router := chi.NewRouter()
	router.Use(PrometheusMiddleware)
	const pattern = "/shops/{shop}/support/payments/{id}/reconcile"
	router.Post(pattern, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	raw := uuid.NewString()
	for _, path := range []string{"/shops/" + raw + "/support/payments/" + raw + "/reconcile", "/missing/" + raw} {
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, path, nil))
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 2 {
		t.Fatal("missing HTTP metrics")
	}
	for _, family := range families {
		var matched, unmatched bool
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() != "route" {
					continue
				}
				value := label.GetValue()
				if strings.Contains(value, raw) {
					t.Fatal("raw path in labels")
				}
				matched = matched || value == pattern
				unmatched = unmatched || value == "unmatched"
			}
		}
		if !matched || !unmatched {
			t.Fatalf("missing route pattern or unmatched bucket for %s", family.GetName())
		}
	}
}
