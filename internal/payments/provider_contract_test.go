package payments

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/qrsim"
)

func qrFixture(t *testing.T, webhook string) qrsim.Config {
	t.Helper()
	t.Setenv("ENV", "test")
	id := uuid.New()
	if webhook != "" {
		webhook += "/api/v2/payments/webhooks/qr_simulator/" + id.String()
	}
	return qrsim.Config{AccountID: "sim_shop", ConnectionID: id, APIKey: "qrs_test_" + uuid.NewString(), WebhookSecret: "qrwhsec_" + uuid.NewString(),
		StateFile: filepath.Join(t.TempDir(), "state.json"), TTL: time.Minute, WebhookURL: webhook}
}

func qrManifest(t *testing.T, c qrsim.Config, base string, pair scope.Pair) *manifest {
	t.Helper()
	write := func(secret string) string {
		f := filepath.Join(t.TempDir(), "key")
		if err := os.WriteFile(f, []byte(secret), 0600); err != nil {
			t.Fatal(err)
		}
		return f
	}
	return &manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{{connectionInfo: connectionInfo{Pair: pair, ID: c.ConnectionID, Account: c.AccountID,
		Provider: ProviderQRSimulator, Mode: "test", Enabled: true, Capabilities: []capability{{Method: "qr", Mode: "automatic", Minimum: 1, Maximum: 10000, Currencies: []string{"SGD", "EUR"}}}},
		KeyFile: write(c.APIKey), WebhookFiles: []string{write("qrwhsec_" + uuid.NewString()), write(c.WebhookSecret)}, SimulatorURL: base}}}
}

func qrConfigFile(t *testing.T, m *manifest) string {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func qrControl(t *testing.T, url, key, action string, want int) qrsim.Payment {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", url+"/"+action, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := qrsim.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("QR control %s: %d want %d", action, resp.StatusCode, want)
	}
	var p qrsim.Payment
	if want == 200 && json.NewDecoder(resp.Body).Decode(&p) != nil {
		t.Fatal("malformed QR response")
	}
	return p
}

func TestSimulatorConnectionPolicy(t *testing.T) {
	cfg := qrFixture(t, "")
	sim, err := qrsim.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(sim)
	defer server.Close()
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	for name, change := range map[string]func(*connectionConfig){
		"live":                 func(c *connectionConfig) { c.Mode = "live" },
		"foreign":              func(c *connectionConfig) { c.ID = uuid.New() },
		"wrong account":        func(c *connectionConfig) { c.Account = "sim_other" },
		"not loopback":         func(c *connectionConfig) { c.SimulatorURL = "http://192.0.2.1:9000" },
		"with path":            func(c *connectionConfig) { c.SimulatorURL += "/other" },
		"unsupported currency": func(c *connectionConfig) { c.Capabilities[0].Currencies = []string{"USD"} },
		"unsupported method":   func(c *connectionConfig) { c.Capabilities[0].Method = "card" },
		"unsupported mode":     func(c *connectionConfig) { c.Capabilities[0].Mode = "manual" },
		"duplicate webhook":    func(c *connectionConfig) { c.WebhookFiles[0] = c.WebhookFiles[1] },
		"wrong key":            func(c *connectionConfig) { c.KeyFile = c.WebhookFiles[1] },
		"production":           func(c *connectionConfig) { c.Enabled = false },
	} {
		t.Run(name, func(t *testing.T) {
			m := qrManifest(t, cfg, server.URL, pair)
			change(&m.Connections[0])
			if name == "production" {
				t.Setenv("ENV", "production")
			}
			if _, _, _, err := loadConnections(t.Context(), qrConfigFile(t, m), []scope.Pair{pair}, ""); err == nil {
				t.Fatal("accepted unsafe simulator configuration")
			}
		})
	}
}

// Exercise both adapters through the same interface and the same result
// validator. Both remote endpoints are in-process test servers.
func TestProviderContract(t *testing.T) {
	ctx := t.Context()
	qrCfg := qrFixture(t, "")
	sim, err := qrsim.New(qrCfg)
	if err != nil {
		t.Fatal(err)
	}
	qrServer := httptest.NewServer(sim)
	defer qrServer.Close()
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	m := qrManifest(t, qrCfg, qrServer.URL, pair)
	q, err := connectQR(ctx, m.Connections[0], qrCfg.APIKey)
	if err != nil {
		t.Fatal(err)
	}
	stripeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if r.Method != "POST" || key == "" {
			t.Error("missing provider key")
		}
		obj := map[string]any{"amount": 500, "currency": "eur"}
		switch r.URL.Path {
		case "/v1/payment_intents":
			obj["id"], obj["status"], obj["client_secret"] = "pi_"+key, "requires_action", "synthetic"
		case "/v1/refunds":
			obj["id"], obj["status"], obj["payment_intent"] = "re_"+key, "succeeded", r.FormValue("payment_intent")
		default:
			path := strings.Split(r.URL.Path, "/")
			obj["id"] = path[3]
			switch path[4] {
			case "capture":
				obj["status"], obj["amount_received"] = "succeeded", 500
			case "cancel":
				obj["status"] = "canceled"
			default:
				t.Error("unexpected operation")
			}
		}
		_ = json.NewEncoder(w).Encode(obj)
	}))
	defer stripeServer.Close()
	for _, tc := range []struct {
		p                           PaymentProvider
		method, mode, token, action string
	}{
		{NewStripeProvider("test", stripeServer.URL), "card", "manual", "pm_test_visa", "sdk"},
		{q, "qr", "automatic", "", "qr"},
	} {
		t.Run(string(tc.p.Name()), func(t *testing.T) {
			create := func() ProviderInput {
				in := ProviderInput{OperationID: uuid.New(), InternalPaymentID: uuid.New(), OrderID: uuid.New(), AmountCents: 500, Currency: "EUR", MethodID: tc.method, CaptureMode: tc.mode, PaymentMethod: tc.token}
				if !tc.p.ValidateInstrument(tc.method, tc.mode, tc.token) || tc.p.ValidateInstrument(tc.method, tc.mode, "123") {
					t.Fatal("invalid token policy")
				}
				first, err := tc.p.Authorize(ctx, &in)
				if err != nil || first.Status != PaymentStatusRequiresAction || first.ProviderPaymentID == "" {
					t.Fatalf("create: %v", err)
				}
				a, err := nextAction(first)
				if err != nil || !paymentv2.ValidAction(a) || a.Type != tc.action {
					t.Fatal("action")
				}
				second, err := tc.p.Authorize(ctx, &in)
				if err != nil || second.ProviderPaymentID != first.ProviderPaymentID {
					t.Fatal("create replay")
				}
				in.ProviderPaymentID, in.OperationID, in.PaymentMethod = first.ProviderPaymentID, uuid.New(), ""
				return in
			}
			cancel := create()
			for range 2 {
				result, err := tc.p.Void(ctx, &cancel)
				if err != nil || result.Status != PaymentStatusVoided {
					t.Fatalf("void: %v", err)
				}
			}
			in := create()
			paid, err := tc.p.Capture(ctx, &in)
			if tc.mode == "manual" {
				if err != nil || paid.Status != PaymentStatusCaptured {
					t.Fatalf("capture: %v", err)
				}
			} else {
				if err == nil {
					t.Fatal("unexpected second capture")
				}
				qrControl(t, qrServer.URL+"/v1/payments/"+in.ProviderPaymentID, qrCfg.APIKey, "pay", 200)
				if status, err := q.VerifyLate(ctx, &in, ""); err != nil || status != PaymentStatusCaptured {
					t.Fatal("unverified capture")
				}
				bad := in
				bad.AmountCents++
				if _, err := q.VerifyLate(ctx, &bad, ""); err == nil {
					t.Fatal("accepted mismatched payment")
				}
			}
			in.OperationID = uuid.New()
			ref, err := tc.p.Refund(ctx, &in)
			if err != nil || ref.Status != PaymentStatusRefunded || ref.RefundID == "" {
				t.Fatalf("refund: %v", err)
			}
			replay, err := tc.p.Refund(ctx, &in)
			if err != nil || replay.RefundID != ref.RefundID {
				t.Fatal("duplicate refund")
			}
			if tc.mode == "automatic" {
				if status, err := q.VerifyLate(ctx, &in, ref.RefundID); err != nil || status != PaymentStatusRefunded {
					t.Fatal("unverified refund")
				}
				if _, err := q.VerifyLate(ctx, &in, uuid.NewString()); err == nil {
					t.Fatal("accepted unrelated refund")
				}
			}
		})
	}
}
