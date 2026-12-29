package payments

import (
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/google/uuid"
)

type ProviderRegistry struct {
	revision    int64
	connections map[uuid.UUID]*connection
	defaultName ProviderName
	providers   map[ProviderName]PaymentProvider
}

func NewProviderRegistry() (*ProviderRegistry, error) {
	name := ProviderName(strings.ToLower(strings.TrimSpace(os.Getenv("PAYMENT_PROVIDER"))))
	production := strings.EqualFold(strings.TrimSpace(os.Getenv("ENV")), "production")
	if name == "" && !production {
		name = ProviderMock
	}
	if name != ProviderMock && name != ProviderStripe {
		return nil, fmt.Errorf("set PAYMENT_PROVIDER to mock or stripe")
	}
	mock, err := NewMockProviderFromConfig(os.Getenv("PAYMENT_MOCK_CONFIG"))
	if err != nil {
		return nil, err
	}
	registry := &ProviderRegistry{defaultName: name, providers: map[ProviderName]PaymentProvider{ProviderMock: mock}}
	// Keep previously created Stripe payments serviceable when switching defaults.
	secret := strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_SECRET_KEY"))
	if secret != "" || name == ProviderStripe {
		if secret == "" {
			return nil, fmt.Errorf("PAYMENT_PROVIDER=stripe requires PAYMENT_STRIPE_SECRET_KEY")
		}
		apiBase := strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_API_BASE"))
		if production && apiBase != "" && apiBase != "https://api.stripe.com" {
			return nil, fmt.Errorf("custom Stripe API base is disabled in production")
		}
		stripe := NewStripeProvider(secret, apiBase)
		if err := stripe.configure(); err != nil {
			return nil, err
		}
		registry.providers[ProviderStripe] = stripe
	}
	return registry, nil
}

func (stripe *StripeProvider) configure() error {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_USE_SDK"))) {
	case "true":
		stripe.useSDK = true
	case "", "false":
	default:
		return fmt.Errorf("PAYMENT_STRIPE_USE_SDK must be true or false")
	}
	stripe.returnURL = strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_RETURN_URL"))
	if stripe.returnURL != "" {
		u, err := url.Parse(stripe.returnURL)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
			return fmt.Errorf("PAYMENT_STRIPE_RETURN_URL must be an HTTPS URL")
		}
	}
	return nil
}

func (r *ProviderRegistry) DefaultName() ProviderName { return r.defaultName }

func (r *ProviderRegistry) ByName(name ProviderName) (PaymentProvider, bool) {
	p, ok := r.providers[name]
	return p, ok
}
