package orders

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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

// AuthorizePayment authorizes a payment
func (c *HTTPPaymentClient) AuthorizePayment(ctx context.Context, orderID uuid.UUID, amountCents int) error {
	reqBody := map[string]interface{}{
		"order_id":     orderID.String(),
		"amount_cents": amountCents,
		"currency":     "USD",
	}

	return c.makeRequest(ctx, "POST", "/api/v1/payments/authorize", reqBody)
}

// CapturePayment captures a payment
func (c *HTTPPaymentClient) CapturePayment(ctx context.Context, orderID uuid.UUID, amountCents int) error {
	reqBody := map[string]interface{}{
		"order_id":     orderID.String(),
		"amount_cents": amountCents,
	}

	return c.makeRequest(ctx, "POST", "/api/v1/payments/capture", reqBody)
}

// RefundPayment refunds a payment
func (c *HTTPPaymentClient) RefundPayment(ctx context.Context, orderID uuid.UUID, amountCents int) error {
	reqBody := map[string]interface{}{
		"order_id":     orderID.String(),
		"amount_cents": amountCents,
	}

	return c.makeRequest(ctx, "POST", "/api/v1/payments/refund", reqBody)
}

func (c *HTTPPaymentClient) makeRequest(ctx context.Context, method, path string, body interface{}) error {
	url := c.baseURL + path

	var reqBody []byte
	var err error
	if body != nil {
		reqBody, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("failed to marshal request body: %w", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(reqBody))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	return nil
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

