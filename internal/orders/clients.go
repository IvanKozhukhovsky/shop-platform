package orders

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

// HTTPCatalogClient implements CatalogClient using HTTP
type HTTPCatalogClient struct {
	baseURL    *url.URL
	httpClient *http.Client
	logger     *zap.Logger
}

// NewHTTPCatalogClient creates a new HTTP catalog client
func NewHTTPCatalogClient(baseURL string, logger *zap.Logger) *HTTPCatalogClient {
	return &HTTPCatalogClient{
		baseURL:    mustParseBaseURL(baseURL),
		httpClient: &http.Client{Timeout: 10 * time.Second},
		logger:     logger,
	}
}

// GetProductPrice gets product price
func (c *HTTPCatalogClient) GetProductPrice(ctx context.Context, productID uuid.UUID) (int, error) {
	requestURL := c.baseURL.ResolveReference(&url.URL{Path: "/api/v1/products/" + productID.String()})

	//nolint:gosec // The downstream base URL comes from trusted service configuration and is validated in mustParseBaseURL.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("failed to create request: %w", err)
	}

	//nolint:gosec // The request target is restricted to a validated internal service base URL.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("request failed: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			c.logger.Warn("failed to close catalog response body", zap.Error(closeErr))
		}
	}()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	var product struct {
		PriceCents int `json:"price_cents"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&product); err != nil {
		return 0, fmt.Errorf("failed to decode response: %w", err)
	}

	return product.PriceCents, nil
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
