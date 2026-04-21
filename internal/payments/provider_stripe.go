package payments

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// StripeProvider calls Stripe REST API (PaymentIntents with manual capture).
// Expects PAYMENT_STRIPE_SECRET_KEY and optional PAYMENT_STRIPE_API_BASE (default https://api.stripe.com).
type StripeProvider struct {
	secretKey string
	apiBase   string
	client    *http.Client
}

func NewStripeProvider(secretKey, apiBase string) *StripeProvider {
	if apiBase == "" {
		apiBase = "https://api.stripe.com"
	}
	return &StripeProvider{
		secretKey: strings.TrimSpace(secretKey),
		apiBase:   strings.TrimRight(apiBase, "/"),
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (s *StripeProvider) Name() ProviderName { return ProviderStripe }

func (s *StripeProvider) Authorize(ctx context.Context, in *ProviderAuthorizeInput) (*ProviderAuthorizeResult, error) {
	if strings.TrimSpace(in.PaymentMethod) == "" {
		return nil, fmt.Errorf("stripe: payment_method is required (Stripe PaymentMethod id)")
	}
	form := url.Values{}
	form.Set("amount", fmt.Sprintf("%d", in.AmountCents))
	form.Set("currency", strings.ToLower(strings.TrimSpace(in.Currency)))
	form.Set("capture_method", "manual")
	form.Set("payment_method", strings.TrimSpace(in.PaymentMethod))
	form.Set("confirm", "true")
	form.Set("metadata[internal_payment_id]", in.InternalPaymentID.String())
	form.Set("metadata[order_id]", in.OrderID.String())

	code, body, err := s.postForm(ctx, "/v1/payment_intents", form)
	if err != nil {
		return nil, err
	}
	var pi stripePaymentIntent
	if err := json.Unmarshal(body, &pi); err != nil {
		return nil, fmt.Errorf("stripe: decode payment_intent: %w", err)
	}
	if pi.Error != nil {
		return nil, ErrPaymentAuthorizationFailed
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("stripe: authorize HTTP %d", code)
	}
	switch pi.Status {
	case "requires_capture", "succeeded":
		return &ProviderAuthorizeResult{ProviderPaymentID: pi.ID}, nil
	case "requires_action", "processing":
		return nil, fmt.Errorf("stripe: payment_intent %s requires client completion (status=%s)", pi.ID, pi.Status)
	default:
		return nil, ErrPaymentAuthorizationFailed
	}
}

func (s *StripeProvider) Capture(ctx context.Context, in *ProviderCaptureInput) error {
	if strings.TrimSpace(in.ProviderPaymentID) == "" {
		return fmt.Errorf("stripe: missing provider payment id")
	}
	form := url.Values{}
	code, body, err := s.postForm(ctx, "/v1/payment_intents/"+url.PathEscape(in.ProviderPaymentID)+"/capture", form)
	if err != nil {
		return err
	}
	var pi stripePaymentIntent
	if err := json.Unmarshal(body, &pi); err != nil {
		return fmt.Errorf("stripe: decode capture: %w", err)
	}
	if pi.Error != nil {
		return ErrPaymentCaptureFailed
	}
	if code != http.StatusOK || pi.Status != "succeeded" {
		return ErrPaymentCaptureFailed
	}
	return nil
}

func (s *StripeProvider) Refund(ctx context.Context, in *ProviderRefundInput) error {
	if strings.TrimSpace(in.ProviderPaymentID) == "" {
		return fmt.Errorf("stripe: missing provider payment id")
	}
	form := url.Values{}
	form.Set("payment_intent", strings.TrimSpace(in.ProviderPaymentID))
	code, body, err := s.postForm(ctx, "/v1/refunds", form)
	if err != nil {
		return err
	}
	var ref struct {
		Error  *stripeErr `json:"error"`
		Status string     `json:"status"`
	}
	if err := json.Unmarshal(body, &ref); err != nil {
		return fmt.Errorf("stripe: decode refund: %w", err)
	}
	if ref.Error != nil {
		return ErrPaymentRefundFailed
	}
	if code != http.StatusOK {
		return ErrPaymentRefundFailed
	}
	return nil
}

func (s *StripeProvider) Void(ctx context.Context, in *ProviderVoidInput) error {
	if strings.TrimSpace(in.ProviderPaymentID) == "" {
		return fmt.Errorf("stripe: missing provider payment id")
	}
	form := url.Values{}
	code, body, err := s.postForm(ctx, "/v1/payment_intents/"+url.PathEscape(in.ProviderPaymentID)+"/cancel", form)
	if err != nil {
		return err
	}
	var pi stripePaymentIntent
	if err := json.Unmarshal(body, &pi); err != nil {
		return fmt.Errorf("stripe: decode cancel: %w", err)
	}
	if pi.Error != nil {
		return fmt.Errorf("stripe: cancel failed: %s", pi.Error.Message)
	}
	if code != http.StatusOK {
		return fmt.Errorf("stripe: cancel HTTP %d", code)
	}
	return nil
}

func (s *StripeProvider) postForm(ctx context.Context, path string, form url.Values) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.apiBase+path, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(s.secretKey, "")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("stripe: request: %w", err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, nil, err
	}
	if err := resp.Body.Close(); err != nil {
		return 0, nil, fmt.Errorf("stripe: close response body: %w", err)
	}
	return resp.StatusCode, body, nil
}

type stripePaymentIntent struct {
	ID     string     `json:"id"`
	Status string     `json:"status"`
	Error  *stripeErr `json:"error"`
}

type stripeErr struct {
	Type        string `json:"type"`
	Code        string `json:"code"`
	Message     string `json:"message"`
	DeclineCode string `json:"decline_code"`
}

var _ PaymentProvider = (*StripeProvider)(nil)
