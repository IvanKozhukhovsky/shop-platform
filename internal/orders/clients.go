package orders

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

// HTTPPaymentClient implements PaymentClient using HTTP
type HTTPPaymentClient struct {
	baseURL    string
	httpClient *http.Client
	logger     *zap.Logger
}

// HTTPStatusError represents a non-2xx HTTP response from a downstream service.
// It is used to distinguish retryable (5xx, network) errors from non-retryable (4xx) errors.
type HTTPStatusError struct {
	StatusCode int
	Body       []byte
}

func (e *HTTPStatusError) Error() string {
	if len(e.Body) == 0 {
		return fmt.Sprintf("unexpected status code: %d", e.StatusCode)
	}
	// Avoid exploding logs with huge bodies.
	const max = 200
	body := e.Body
	if len(body) > max {
		body = append(append([]byte(nil), body[:max]...), []byte("...")...)
	}
	return fmt.Sprintf("unexpected status code: %d, body: %s", e.StatusCode, string(body))
}

// NewHTTPPaymentClient creates a new HTTP payment client
func NewHTTPPaymentClient(baseURL string, logger *zap.Logger) *HTTPPaymentClient {
	return &HTTPPaymentClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		logger: logger,
	}
}

// AuthorizePayment authorizes a payment and returns payment_id for capture/refund
func (c *HTTPPaymentClient) AuthorizePayment(ctx context.Context, orderID uuid.UUID, amountCents int) (uuid.UUID, error) {
	reqBody := map[string]interface{}{
		"order_id":     orderID.String(),
		"amount_cents": amountCents,
		"currency":     "USD",
	}

	body, err := c.doRequest(ctx, "POST", "/api/v1/payments/authorize", reqBody)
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
func (c *HTTPPaymentClient) CapturePayment(ctx context.Context, paymentID uuid.UUID, amountCents int) error {
	reqBody := map[string]interface{}{
		"payment_id": paymentID.String(),
	}

	_, err := c.doRequest(ctx, "POST", "/api/v1/payments/capture", reqBody)
	return err
}

// RefundPayment refunds a payment by payment_id
func (c *HTTPPaymentClient) RefundPayment(ctx context.Context, paymentID uuid.UUID, amountCents int) error {
	reqBody := map[string]interface{}{
		"payment_id": paymentID.String(),
	}

	_, err := c.doRequest(ctx, "POST", "/api/v1/payments/refund", reqBody)
	return err
}

func (c *HTTPPaymentClient) doRequest(ctx context.Context, method, path string, body interface{}) ([]byte, error) {
	url := c.baseURL + path

	var reqBody []byte
	var err error
	if body != nil {
		reqBody, err = json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal request body: %w", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &HTTPStatusError{StatusCode: resp.StatusCode, Body: respBody}
	}

	return respBody, nil
}

// HTTPCatalogClient implements CatalogClient using HTTP
type HTTPCatalogClient struct {
	baseURL    string
	httpClient *http.Client
	logger     *zap.Logger
}

// NewHTTPCatalogClient creates a new HTTP catalog client
func NewHTTPCatalogClient(baseURL string, logger *zap.Logger) *HTTPCatalogClient {
	return &HTTPCatalogClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		logger: logger,
	}
}

// GetProductPrice gets product price
func (c *HTTPCatalogClient) GetProductPrice(ctx context.Context, productID uuid.UUID) (int, error) {
	url := c.baseURL + "/api/v1/products/" + productID.String()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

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

