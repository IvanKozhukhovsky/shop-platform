package orders

import (
	"bytes"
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
)

// HTTPPaymentClient implements PaymentClient using HTTP
type HTTPPaymentClient struct {
	baseURL    *url.URL
	httpClient *http.Client
	logger     *zap.Logger
}

// HTTPStatusError represents a non-2xx HTTP response from a downstream service.
// It allows callers to distinguish retryable (5xx/network) from non-retryable (most 4xx) errors.
type HTTPStatusError struct {
	StatusCode int
	Body       []byte
}

func (e *HTTPStatusError) Error() string {
	body := string(e.Body)
	if len(body) > 200 {
		body = body[:200] + "..."
	}
	if body == "" {
		return fmt.Sprintf("unexpected status code: %d", e.StatusCode)
	}
	return fmt.Sprintf("unexpected status code: %d, body: %s", e.StatusCode, body)
}

// NewHTTPPaymentClient creates a new HTTP payment client
func NewHTTPPaymentClient(baseURL string, logger *zap.Logger) *HTTPPaymentClient {
	return &HTTPPaymentClient{
		baseURL:    mustParseBaseURL(baseURL),
		httpClient: &http.Client{Timeout: 10 * time.Second},
		logger:     logger,
	}
}

// AuthorizePayment authorizes a payment and returns payment_id for capture/refund
func (c *HTTPPaymentClient) AuthorizePayment(ctx context.Context, orderID uuid.UUID, amountCents int) (uuid.UUID, error) {
	reqBody := map[string]interface{}{
		"order_id":     orderID.String(),
		"amount_cents": amountCents,
		"currency":     "USD",
	}

	idempotencyKey := "payments.authorize:" + orderID.String()
	body, err := c.doRequest(ctx, "POST", "/api/v1/payments/authorize", reqBody, idempotencyKey)
	if err != nil {
		return uuid.Nil, err
	}
	var resp struct {
		PaymentID string `json:"payment_id"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return uuid.Nil, fmt.Errorf("failed to decode authorize response: %w", err)
	}
	if resp.PaymentID == "" {
		return uuid.Nil, fmt.Errorf("authorize response missing payment_id")
	}
	paymentID, err := uuid.Parse(resp.PaymentID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("invalid payment_id in response: %w", err)
	}
	return paymentID, nil
}

// CapturePayment captures a payment by payment_id
func (c *HTTPPaymentClient) CapturePayment(ctx context.Context, paymentID uuid.UUID, _ int) error {
	reqBody := map[string]interface{}{
		"payment_id": paymentID.String(),
	}

	idempotencyKey := "payments.capture:" + paymentID.String()
	_, err := c.doRequest(ctx, "POST", "/api/v1/payments/capture", reqBody, idempotencyKey)
	return err
}

// RefundPayment refunds a payment by payment_id
func (c *HTTPPaymentClient) RefundPayment(ctx context.Context, paymentID uuid.UUID, _ int) error {
	reqBody := map[string]interface{}{
		"payment_id": paymentID.String(),
	}

	idempotencyKey := "payments.refund:" + paymentID.String()
	_, err := c.doRequest(ctx, "POST", "/api/v1/payments/refund", reqBody, idempotencyKey)
	return err
}

// VoidPayment calls payments void endpoint (idempotent).
func (c *HTTPPaymentClient) VoidPayment(ctx context.Context, paymentID uuid.UUID) error {
	reqBody := map[string]interface{}{
		"payment_id": paymentID.String(),
	}
	idempotencyKey := "payments.void:" + paymentID.String()
	_, err := c.doRequest(ctx, "POST", "/api/v1/payments/void", reqBody, idempotencyKey)
	return err
}

func (c *HTTPPaymentClient) doRequest(ctx context.Context, method, path string, body interface{}, idempotencyKey string) ([]byte, error) {
	requestURL := c.baseURL.ResolveReference(&url.URL{Path: path})

	var reqBody []byte
	var err error
	if body != nil {
		reqBody, err = json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal request body: %w", err)
		}
	}

	//nolint:gosec // The downstream base URL comes from trusted service configuration and is validated in mustParseBaseURL.
	req, err := http.NewRequestWithContext(ctx, method, requestURL.String(), bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}

	//nolint:gosec // The request target is restricted to a validated internal service base URL.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			c.logger.Warn("failed to close payment response body", zap.Error(closeErr))
		}
	}()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &HTTPStatusError{StatusCode: resp.StatusCode, Body: respBody}
	}

	return respBody, nil
}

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
