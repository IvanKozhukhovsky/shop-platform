package orders

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

const (
	authorize = "authorize"
	capture   = "capture"
	refund    = "refund"
	void      = "void"
)

// PaymentClient executes a persisted command for a single payment attempt.
type PaymentClient interface {
	Execute(ctx context.Context, order *Order) (paymentResult, error)
}

type paymentResult struct {
	snapshot           *paymentv2.Payment
	PaymentID          uuid.UUID `json:"payment_id"`
	OrderID            uuid.UUID `json:"order_id"`
	AmountCents        int       `json:"amount_cents"`
	Currency           string    `json:"currency"`
	Status             string    `json:"status"`
	ClientSecret       string    `json:"client_secret"`
	NextActionURL      string    `json:"next_action_url"`
	OperationKeySHA256 string    `json:"operation_key_sha256"`
	accepted           bool
	declined           bool
}

// HTTPPaymentClient talks only to the configured internal payments API.
type HTTPPaymentClient struct {
	policy     *scope.Policy
	baseURL    *url.URL
	httpClient *http.Client
	logger     *zap.Logger
	token      string
}

func NewHTTPPaymentClient(baseURL, token string, logger *zap.Logger) *HTTPPaymentClient {
	return &HTTPPaymentClient{
		baseURL: mustParseBaseURL(baseURL), token: token, logger: logger,
		httpClient: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (o *Order) paymentKey(op string) string {
	if op == authorize {
		if o.Valid() && o.attemptNo > 1 {
			return "payments.create:" + o.LatestPaymentID.String()
		}
		return "payments.authorize:" + o.ID.String()
	}
	key := "payments." + op + ":" + o.LatestPaymentID.String()
	// Only an explicit new cancellation after a definitive decline gets a new key.
	if (op == void || op == refund) && o.cancellationAttempt > 1 {
		key += ":" + strconv.Itoa(o.cancellationAttempt)
	}
	return key
}

func (c *HTTPPaymentClient) Execute(ctx context.Context, order *Order) (paymentResult, error) {
	if c.policy != nil || order.Valid() {
		return c.executeV2(ctx, order)
	}
	var result paymentResult
	payload := map[string]interface{}{"payment_id": order.LatestPaymentID}
	if order.command == authorize {
		payload["order_id"] = order.ID
		payload["amount_cents"] = order.TotalCents
		payload["currency"] = order.Currency
		if order.paymentMethod != "" {
			payload["payment_method"] = order.paymentMethod
		}
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return result, err
	}
	switch order.command {
	case authorize, capture, refund, void:
	default:
		return result, errors.New("unexpected payment command")
	}
	endpoint := c.baseURL.ResolveReference(&url.URL{Path: "/api/v1/payments/" + order.command})
	//nolint:gosec // Internal base URL with an allowlisted operation name. Redirects are disabled.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return result, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", order.paymentKey(order.command))
	if c.token == "" {
		return paymentResult{}, errors.New("payments service token required")
	}
	req.Header.Set("X-Service-Token", c.token)

	//nolint:gosec // Validated internal base URL, fixed operations and redirects disabled.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return result, fmt.Errorf("payments request: %w", err)
	}
	defer common.CloseAndLog(resp.Body, c.logger, "payment response")

	// Never log raw responses. They can contain client secrets.
	switch resp.StatusCode {
	case http.StatusPaymentRequired:
		result.declined = true
		return result, nil
	case http.StatusBadRequest:
		if order.command == authorize {
			result.declined = true
			return result, nil
		}
	case http.StatusConflict:
		// Capture won a race against cancellation. A refund is now required.
		if order.command == void {
			var conflict struct {
				Status string `json:"status"`
			}
			if json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(&conflict) == nil && conflict.Status == "captured" {
				result.Status = "captured"
				return result, nil
			}
		}
	case http.StatusOK, http.StatusAccepted:
		if err := json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(&result); err != nil {
			return paymentResult{}, errors.New("invalid payments response")
		}
		if !result.matches(order) {
			return paymentResult{}, errors.New("payments response does not match the order")
		}
		result.accepted = resp.StatusCode == http.StatusAccepted
		return result, nil
	}
	return paymentResult{}, fmt.Errorf("payments returned HTTP %d", resp.StatusCode)
}

func (r paymentResult) matches(o *Order) bool {
	return r.PaymentID == o.LatestPaymentID && r.OrderID == o.ID &&
		r.AmountCents == o.TotalCents && r.Currency == o.Currency
}
