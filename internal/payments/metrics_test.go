package payments

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func paymentMetricValue(t *testing.T, reg *prometheus.Registry, name, label string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			if (label == "" && len(m.Label) == 0) || (len(m.Label) == 1 && m.Label[0].GetName()+"="+m.Label[0].GetValue() == label) {
				return m.GetCounter().GetValue() + m.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("missing metric %s{%s}", name, label)
	return 0
}

func TestDiscrepancyMetricsBoundedReasons(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := newMetrics(reg)
	const metric = "payments_reconciliation_discrepancies_total"
	for _, reason := range []string{"unknown", "overdue", "mismatch", "unavailable", "missing_event"} {
		if paymentMetricValue(t, reg, metric, "reason="+reason) != 0 {
			t.Fatal("reason not initialized to zero")
		}
		metrics.RecordDiscrepancy(reason)
		if paymentMetricValue(t, reg, metric, "reason="+reason) != 1 {
			t.Fatalf("reason %q not counted", reason)
		}
	}
	metrics.RecordDiscrepancy("untrusted provider text")
	if paymentMetricValue(t, reg, metric, "reason=unknown") != 2 {
		t.Fatal("unexpected reason did not map to unknown")
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == metric && len(family.Metric) != 5 {
			t.Fatal("unbounded discrepancy reasons")
		}
	}
}

func TestWebhookSignatureMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	handler := NewHandler(&Service{metrics: newMetrics(reg)}, zap.NewNop(), "", "test")
	now := time.Now().Unix()
	for _, tt := range []struct {
		body, header string
		code         int
		errors       float64
	}{
		{"{}", "", 400, 1},
		{"{}", sign("wrong", now, "{}"), 400, 2},
		{"{}", sign("test", now-301, "{}"), 400, 3},
		{"{", sign("test", now, "{"), 400, 3},
		{strings.Repeat("x", 1<<20+1), "", 400, 3},
		{"{}", sign("test", now, "{}"), 204, 3},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tt.body))
		r.Header.Set("Stripe-Signature", tt.header)
		w := httptest.NewRecorder()
		handler.stripeWebhook(w, r)
		got := paymentMetricValue(t, reg, "payments_webhook_signature_errors_total", "")
		if w.Code != tt.code || got != tt.errors {
			t.Fatalf("status %d, signature errors %v, want %d and %v", w.Code, got, tt.code, tt.errors)
		}
	}
}
