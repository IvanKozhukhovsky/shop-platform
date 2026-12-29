package payments

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
)

type stripeTestTransport func(*http.Request) (*http.Response, error)

func (f stripeTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestStripeUseSDK(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("PAYMENT_PROVIDER", "stripe")
	t.Setenv("PAYMENT_MOCK_CONFIG", "")
	t.Setenv("PAYMENT_STRIPE_SECRET_KEY", "test-only")
	t.Setenv("PAYMENT_STRIPE_API_BASE", "https://stripe.invalid")
	t.Setenv("PAYMENT_STRIPE_RETURN_URL", "https://checkout.invalid/return")
	for _, tc := range []struct {
		name, value   string
		send, invalid bool
	}{
		{name: "default"},
		{name: "disabled", value: "false"},
		{name: "enabled", value: "true", send: true},
		{name: "invalid", value: "maybe", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("PAYMENT_STRIPE_USE_SDK", tc.value)
			registry, err := NewProviderRegistry()
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "PAYMENT_STRIPE_USE_SDK") {
					t.Fatalf("expected SDK configuration error, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			provider, _ := registry.ByName(ProviderStripe)
			stripe, ok := provider.(*StripeProvider)
			if !ok {
				t.Fatal("missing Stripe provider")
			}
			stripe.client.Transport = stripeTestTransport(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				if err := r.ParseForm(); err != nil {
					return nil, err
				}
				if r.Method != http.MethodPost || r.URL.Path != "/v1/payment_intents" ||
					r.PostForm.Get("confirm") != "true" || r.PostForm.Get("capture_method") != "manual" ||
					r.PostForm.Get("return_url") != "https://checkout.invalid/return" {
					t.Fatal("expected server confirmation with manual capture and a return URL")
				}
				if r.PostForm.Has("use_stripe_sdk") != tc.send || tc.send && r.PostForm.Get("use_stripe_sdk") != "true" {
					t.Errorf("unexpected use_stripe_sdk: %v", r.PostForm["use_stripe_sdk"])
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
					`{"id":"pi_demo","status":"requires_action","amount":500,"currency":"usd","client_secret":"private"}`))}, nil
			})
			result, err := stripe.Authorize(t.Context(), &ProviderAuthorizeInput{
				OperationID: uuid.New(), AmountCents: 500, Currency: "USD", PaymentMethod: "pm_demo",
			})
			if err != nil || result.Status != PaymentStatusRequiresAction || result.ClientSecret != "private" {
				t.Fatalf("expected a customer challenge, got %v", err)
			}
		})
	}
}
