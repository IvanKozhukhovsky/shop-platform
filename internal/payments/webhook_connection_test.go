package payments

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const connectionHook = "/api/v2/payments/webhooks/stripe/"

func postConnectionEvent(t *testing.T, r http.Handler, path, key, raw string, want int) {
	t.Helper()
	req := httptest.NewRequest("POST", path, strings.NewReader(raw))
	req.Header.Set("Stripe-Signature", sign(key, time.Now().Unix(), raw))
	req.Header.Set("Stripe-Account", "acct_forged")
	req.Header.Set("X-Connection-ID", uuid.NewString())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("webhook %s status %d want %d", path, w.Code, want)
	}
}

func TestStripeConnectionWebhookRejectsOtherIdentities(t *testing.T) {
	a, b, mock := uuid.New(), uuid.New(), uuid.New()
	reg := &ProviderRegistry{connections: map[uuid.UUID]*connection{
		a:    {connectionInfo: connectionInfo{ID: a, Account: "acct_A", Mode: "test", Provider: ProviderStripe}, webhookSecrets: []string{"A", "previous"}},
		b:    {connectionInfo: connectionInfo{ID: b, Account: "acct_B", Mode: "live", Provider: ProviderStripe}, webhookSecrets: []string{"B"}},
		mock: {connectionInfo: connectionInfo{ID: mock, Provider: ProviderMock}},
	}}
	r := chi.NewRouter()
	svc := &Service{registry: reg, metrics: newMetrics(prometheus.NewRegistry())}
	NewHandler(svc, zap.NewNop(), "", "legacy").RegisterScopedRoutes(r, nil)
	// An irrelevant event is acknowledged only after validating the identity.
	const raw = `{"account":"acct_A","livemode":false,"type":"customer.created"}`
	path := connectionHook + a.String()
	for _, tc := range []struct {
		path, key, body string
		status          int
	}{
		{path, "A", raw, 204}, {path, "previous", raw, 204}, {path, "B", raw, 400}, {path, "legacy", raw, 400},
		{connectionHook + b.String(), "A", raw, 400},
		{connectionHook + b.String(), "B", `{"account":"acct_B","livemode":true}`, 204},
		{path, "A", `{"account":"acct_B","livemode":false}`, 400},
		{path, "A", `{"livemode":true}`, 400}, {path, "A", `{}`, 400},
		{connectionHook + mock.String(), "A", raw, 404},
		{connectionHook + uuid.NewString(), "A", raw, 404},
		{connectionHook + "invalid", "A", raw, 404},
		{"/api/v1/payments/webhooks/stripe", "legacy", raw, 404},
	} {
		postConnectionEvent(t, r, tc.path, tc.key, tc.body, tc.status)
	}
}
