package payments

import (
	"fmt"
	"os"
	"strings"
)

// ProviderRegistry resolves PaymentProvider by name (from config / env).
type ProviderRegistry struct {
	defaultName ProviderName
	providers   map[ProviderName]PaymentProvider
}

// NewProviderRegistry builds the registry from environment (single default provider for all new payments).
func NewProviderRegistry() (*ProviderRegistry, error) {
	name := strings.TrimSpace(os.Getenv("PAYMENT_PROVIDER"))
	if name == "" {
		name = string(ProviderMock)
	}
	pn := ProviderName(strings.ToLower(name))

	providers := make(map[ProviderName]PaymentProvider)

	mockCfg := os.Getenv("PAYMENT_MOCK_CONFIG")
	mock, err := NewMockProviderFromConfig(mockCfg)
	if err != nil {
		return nil, err
	}
	providers[ProviderMock] = mock

	switch pn {
	case ProviderMock:
		// already added
	case ProviderStripe:
		secret := strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_SECRET_KEY"))
		if secret == "" {
			return nil, fmt.Errorf("PAYMENT_PROVIDER=stripe requires PAYMENT_STRIPE_SECRET_KEY")
		}
		apiBase := strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_API_BASE"))
		providers[ProviderStripe] = NewStripeProvider(secret, apiBase)
	default:
		return nil, fmt.Errorf("unknown PAYMENT_PROVIDER %q (supported: mock, stripe)", name)
	}

	if _, ok := providers[pn]; !ok {
		return nil, fmt.Errorf("payment provider %q is not registered", name)
	}

	return &ProviderRegistry{
		defaultName: pn,
		providers:   providers,
	}, nil
}

// Default returns the configured primary provider.
func (r *ProviderRegistry) Default() PaymentProvider {
	return r.providers[r.defaultName]
}

// DefaultName returns the configured provider id (stored on payment rows).
func (r *ProviderRegistry) DefaultName() ProviderName {
	return r.defaultName
}

// ByName returns a provider implementation or false.
func (r *ProviderRegistry) ByName(name ProviderName) (PaymentProvider, bool) {
	p, ok := r.providers[name]
	return p, ok
}
