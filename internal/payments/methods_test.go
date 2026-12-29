package payments

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

func TestAdapterMethodsAndTokens(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	for _, provider := range []PaymentProvider{NewMockProvider(), NewStripeProvider("test", "")} {
		name := provider.Name()
		reg := &ProviderRegistry{defaultName: name, providers: map[ProviderName]PaymentProvider{name: provider}}
		svc := &Service{repo: &Repository{}, registry: reg}
		query := paymentv2.MethodQuery{AmountMinor: 1, Currency: "USD"}
		list, err := svc.methods(t.Context(), pair, query)
		if err != nil || !slices.Equal(list.Methods, adapterMethods(name)) {
			t.Fatalf("%s adapter capabilities: %v", name, err)
		}
		for _, token := range []string{"123", "4242424242424242", "pm_123", "pm_4242424242424242", "pm_test_4242424242424242", "pm_", "other_card"} {
			if provider.ValidateInstrument("card", "manual", token) {
				t.Errorf("%s accepted an invalid instrument", name)
			}
		}
		if !provider.ValidateInstrument("card", "manual", "pm_test_card") ||
			provider.ValidateInstrument("card", "manual", "") != (name == ProviderMock) ||
			provider.ValidateInstrument("qr", "automatic", "") != (name == ProviderMock) ||
			provider.ValidateInstrument("qr", "automatic", "pm_test_card") {
			t.Errorf("%s method requirements", name)
		}
		_, err = provider.Capture(t.Context(), &ProviderInput{CaptureMode: "automatic"})
		if err == nil {
			t.Errorf("%s allowed an additional capture", name)
		}
	}
}

func TestMethodConfiguration(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	card := capability{Method: "card", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 20, Maximum: 200}
	qr := capability{Method: "qr", Mode: "automatic", Currencies: []string{"EUR"}, Minimum: 20, Maximum: 200}
	for _, tc := range []struct {
		provider ProviderName
		cap      capability
		valid    bool
	}{
		{ProviderMock, qr, true},
		{ProviderStripe, qr, false},
		{ProviderStripe, card, false}, // Two accounts for the same method.
		{ProviderMock, card, false},
		{ProviderMock, capability{Method: "qr", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 20, Maximum: 200}, false},
		{ProviderMock, capability{Method: "card", Mode: "automatic", Currencies: []string{"USD"}, Minimum: 20, Maximum: 200}, false},
		{ProviderMock, capability{Method: "card", Mode: "manual", Currencies: []string{"USD"}, Minimum: 20, Maximum: 200}, true},
	} {
		m := manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{
			{connectionInfo: connectionInfo{Pair: pair, ID: uuid.New(), Provider: ProviderStripe, Account: "acct_first", Mode: "test", Enabled: true, Capabilities: []capability{card}}},
			{connectionInfo: connectionInfo{Pair: pair, ID: uuid.New(), Provider: tc.provider, Account: "acct_second", Mode: "test", Enabled: true, Capabilities: []capability{tc.cap}}},
		}}
		if err := m.validate([]scope.Pair{pair}); (err == nil) != tc.valid {
			t.Errorf("%s %v: %v", tc.provider, tc.cap, err)
		}
	}
}

func TestNextActionAndAutomaticOutcome(t *testing.T) {
	future := time.Now().Add(time.Minute)
	qr := &paymentv2.NextAction{Type: "qr", Payload: "opaque_payload", ExpiresAt: future}
	for _, result := range []ProviderResult{
		{Status: PaymentStatusRequiresAction, NextAction: qr},
		{Status: PaymentStatusRequiresAction, NextActionURL: "https://example.org/checkout"},
		{Status: PaymentStatusRequiresAction, ClientSecret: "local_sdk_value"},
	} {
		a, err := nextAction(&result)
		if err != nil || !paymentv2.ValidAction(a) {
			t.Errorf("valid action rejected: %v", err)
		}
	}
	for _, result := range []ProviderResult{
		{Status: PaymentStatusRequiresAction},
		{Status: PaymentStatusCaptured, NextAction: qr},
		{Status: PaymentStatusRequiresAction, NextAction: qr, ClientSecret: "extra"},
		{Status: PaymentStatusRequiresAction, NextActionURL: "https://example.org", ClientSecret: "extra"},
		{Status: PaymentStatusRequiresAction, NextAction: &paymentv2.NextAction{Type: "qr", Payload: "expired"}},
		{Status: PaymentStatusRequiresAction, NextAction: &paymentv2.NextAction{Type: "qr", Payload: "one", URL: "https://example.org", ExpiresAt: future}},
	} {
		if _, err := nextAction(&result); err == nil {
			t.Error("invalid action accepted")
		}
	}
	for _, tc := range []struct {
		kind, mode string
		status     PaymentStatus
	}{
		{authorize, "manual", PaymentStatusCaptured},
		{authorize, "automatic", PaymentStatusAuthorized},
		{capture, "automatic", PaymentStatusCaptured},
		{capture, "automatic", PaymentStatusProcessing},
	} {
		if _, _, _, err := outcome(tc.kind, tc.mode, tc.status, false); err == nil {
			t.Errorf("unexpected outcome accepted: %+v", tc)
		}
	}
}

func TestStripeCardMethodOnly(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("payment_method_types[]") != "card" || r.FormValue("capture_method") != "manual" ||
			r.FormValue("payment_method") != "pm_test_visa" || r.FormValue("automatic_payment_methods[enabled]") != "" {
			t.Error("Stripe was not restricted to manual card payments")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "pi_synthetic", "amount": 50, "currency": "eur", "status": "requires_action",
			"client_secret": "not_for_redirect", "next_action": map[string]any{"redirect_to_url": map[string]string{"url": "https://example.org/checkout"}},
		})
	}))
	defer server.Close()
	stripe := NewStripeProvider("test", server.URL)
	result, err := stripe.Authorize(t.Context(), &ProviderInput{OperationID: uuid.New(), AmountCents: 50, Currency: "EUR", MethodID: "card", CaptureMode: "manual", PaymentMethod: "pm_test_visa"})
	if err != nil {
		t.Fatal(err)
	}
	a, err := nextAction(result)
	if err != nil || a.Type != "redirect" || a.ClientSecret != "" {
		t.Error("unexpected redirect action")
	}
}
