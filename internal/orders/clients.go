package orders

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

// HTTPCatalogClient implements CatalogClient using HTTP
type HTTPCatalogClient struct {
	baseURL    *url.URL
	httpClient *http.Client
	logger     *zap.Logger
	policy     *scope.Policy
}

// NewHTTPCatalogClient creates a new HTTP catalog client
func NewHTTPCatalogClient(baseURL string, logger *zap.Logger) *HTTPCatalogClient {
	return &HTTPCatalogClient{
		baseURL:    mustParseBaseURL(baseURL),
		httpClient: &http.Client{Timeout: 10 * time.Second},
		logger:     logger,
	}
}

func NewScopedCatalogClient(baseURL string, policy *scope.Policy, logger *zap.Logger) *HTTPCatalogClient {
	c := NewHTTPCatalogClient(baseURL, logger)
	c.policy = policy
	c.httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return c
}

type productOffer struct {
	scope.Pair
	ID         uuid.UUID `json:"id"`
	PriceCents *int      `json:"price_cents"`
	Currency   string    `json:"currency"`
	Enabled    bool      `json:"enabled"`
}

func (c *HTTPCatalogClient) GetProductPrice(ctx context.Context, productID uuid.UUID) (int, error) {
	if c.policy != nil || scope.FromContext(ctx) != (scope.Pair{}) {
		return 0, ErrInvalidOrder
	}
	offer, err := c.product(ctx, "/api/v1/products/"+productID.String(), "")
	if err != nil {
		return 0, err
	}
	return *offer.PriceCents, nil
}

// GetOffer binds the HTTP result to the exact shop and product requested.
func (c *HTTPCatalogClient) GetOffer(ctx context.Context, productID uuid.UUID) (int, string, error) {
	p := scope.FromContext(ctx)
	if !p.Valid() || c.policy == nil || productID == uuid.Nil {
		return 0, "", ErrInvalidOrder
	}
	token, ok := c.policy.Token(p, "catalog.read")
	if !ok {
		return 0, "", ErrInvalidOrder
	}
	offer, err := c.product(ctx, p.Path()+"/products/"+productID.String(), token)
	if err != nil {
		return 0, "", err
	}
	if offer.ID != productID || offer.Pair != p || !offer.Enabled || !currencyCode.MatchString(offer.Currency) || *offer.PriceCents < 0 {
		return 0, "", ErrInvalidOrder
	}
	return *offer.PriceCents, offer.Currency, nil
}

func (c *HTTPCatalogClient) product(ctx context.Context, path, token string) (*productOffer, error) {
	requestURL := c.baseURL.ResolveReference(&url.URL{Path: path})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	//nolint:gosec // Downstream origin is trusted configuration and paths use UUIDs only.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			c.logger.Warn("failed to close catalog response body", zap.Error(closeErr))
		}
	}()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrInvalidOrder
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var offer productOffer
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &offer) != nil || offer.PriceCents == nil {
		return nil, fmt.Errorf("invalid catalog response")
	}
	return &offer, nil
}

func mustParseBaseURL(raw string) *url.URL {
	parsed, err := url.Parse(raw)
	if err != nil {
		panic(fmt.Sprintf("invalid downstream base URL %q: %v", raw, err))
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		panic(fmt.Sprintf("unsupported downstream URL scheme for %q", raw))
	}
	if strings.TrimSpace(parsed.Host) == "" {
		panic(fmt.Sprintf("downstream URL host is required for %q", raw))
	}
	return parsed
}
