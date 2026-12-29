package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common"
)

type StripeProvider struct {
	secretKey string
	apiBase   string
	returnURL string
	useSDK    bool
	client    *http.Client
}

func NewStripeProvider(secretKey, apiBase string) *StripeProvider {
	if apiBase == "" {
		apiBase = "https://api.stripe.com"
	}
	return &StripeProvider{secretKey: strings.TrimSpace(secretKey), apiBase: strings.TrimRight(apiBase, "/"),
		client: &http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (*StripeProvider) Name() ProviderName { return ProviderStripe }

func (*StripeProvider) ValidateInstrument(method, mode, token string) bool {
	return method == "card" && mode == "manual" && validCardToken(token)
}

// Stripe explicitly returns customer:null after a detach. A truncated
// response with no customer field is not proof that the link is gone.
type stripeCustomer struct {
	id       string
	detached bool
}

func (c *stripeCustomer) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		*c = stripeCustomer{detached: true}
		return nil
	}
	var id string
	if err := json.Unmarshal(raw, &id); err != nil {
		return err
	}
	*c = stripeCustomer{id: id}
	return nil
}

type stripeObject struct {
	Customer         stripeCustomer `json:"customer"`
	PaymentMethod    string         `json:"payment_method"`
	Live             *bool          `json:"livemode"`
	Usage            string         `json:"usage"`
	Type             string         `json:"type"`
	Card             stripeCard     `json:"card"`
	ID               string         `json:"id"`
	PaymentIntent    string         `json:"payment_intent"`
	Status           string         `json:"status"`
	Amount           int            `json:"amount"`
	AmountReceived   int            `json:"amount_received"`
	AmountCapturable int            `json:"amount_capturable"`
	Currency         string         `json:"currency"`
	ClientSecret     string         `json:"client_secret"`
	Metadata         struct {
		InternalSetupID   string `json:"internal_setup_id"`
		InternalPaymentID string `json:"internal_payment_id"`
		OrderID           string `json:"order_id"`
	} `json:"metadata"`
	NextAction struct {
		Redirect struct {
			URL string `json:"url"`
		} `json:"redirect_to_url"`
	} `json:"next_action"`
}

// The same invariants apply to direct responses, polling and signed events.
// In particular, a partial capture cannot settle an entire order.
func (obj *stripeObject) matches(ref string, amount int, currency string, refund bool) bool {
	if obj.ID == "" || obj.Amount != amount || !strings.EqualFold(obj.Currency, currency) {
		return false
	}
	if refund {
		return ref != "" && obj.PaymentIntent == ref
	}
	if ref != "" && obj.ID != ref {
		return false
	}
	switch obj.Status {
	case "succeeded":
		return obj.AmountReceived == amount
	case "requires_capture":
		return obj.AmountCapturable == amount
	}
	return true
}

var (
	errStripeRejected = errors.New("stripe: request rejected")
	errStripeMismatch = errors.New("stripe: response does not match payment")
)

func (obj *stripeObject) intentResult() (*ProviderResult, error) {
	result := &ProviderResult{ProviderPaymentID: obj.ID}
	switch obj.Status {
	case "requires_capture":
		result.Status = PaymentStatusAuthorized
	case "succeeded":
		result.Status = PaymentStatusCaptured
	case "requires_action":
		result.Status = PaymentStatusRequiresAction
		result.ClientSecret = obj.ClientSecret
		result.NextActionURL = obj.NextAction.Redirect.URL
	case "processing":
		result.Status = PaymentStatusProcessing
	case "canceled":
		result.Status = PaymentStatusVoided
	case "requires_payment_method":
		result.Status = PaymentStatusFailed
	default:
		return nil, fmt.Errorf("stripe: unsupported intent status %q", obj.Status)
	}
	return result, nil
}

func (obj *stripeObject) refundResult() (*ProviderResult, error) {
	result := &ProviderResult{RefundID: obj.ID}
	switch obj.Status {
	case "succeeded":
		result.Status = PaymentStatusRefunded
	case "pending", "requires_action":
		result.Status = PaymentStatusRefundPending
	case "failed", "canceled":
		return nil, ErrPaymentRefundFailed
	default:
		return nil, fmt.Errorf("stripe: unsupported refund status %q", obj.Status)
	}
	return result, nil
}

func (s *StripeProvider) Authorize(ctx context.Context, in *ProviderAuthorizeInput) (*ProviderResult, error) {
	scoped := in.MethodID != "" || in.CaptureMode != ""
	if scoped && !s.ValidateInstrument(in.MethodID, in.CaptureMode, in.PaymentMethod) || !stripeMethod.MatchString(in.PaymentMethod) {
		return nil, ErrPaymentMethodRequired
	}
	form := url.Values{
		"amount": {strconv.Itoa(in.AmountCents)}, "currency": {strings.ToLower(in.Currency)},
		"capture_method": {"manual"}, "payment_method": {in.PaymentMethod}, "confirm": {"true"},
		"metadata[internal_payment_id]": {in.InternalPaymentID.String()}, "metadata[order_id]": {in.OrderID.String()},
	}
	if s.useSDK {
		form.Set("use_stripe_sdk", "true")
	}
	if s.returnURL != "" {
		form.Set("return_url", s.returnURL)
	} else if !scoped || in.legacyMethodForm {
		form.Set("automatic_payment_methods[enabled]", "true")
		form.Set("automatic_payment_methods[allow_redirects]", "never")
	}
	if in.customer != "" {
		form.Set("customer", in.customer)
		form.Set("allowed_payment_method_types[]", "card")
	} else if scoped && !in.legacyMethodForm {
		form.Set("payment_method_types[]", "card")
	}
	obj, err := s.request(ctx, "/v1/payment_intents", form, in.OperationID, ErrPaymentAuthorizationFailed)
	if err != nil {
		return nil, err
	}
	if !obj.matches("", in.AmountCents, in.Currency, false) ||
		(in.customer != "" && (obj.Customer.id != in.customer || obj.PaymentMethod != in.PaymentMethod)) {
		return nil, errStripeMismatch
	}
	if obj.Status == "requires_payment_method" {
		return nil, ErrPaymentAuthorizationFailed
	}
	result, err := obj.intentResult()
	if scoped && err == nil && result.NextActionURL != "" {
		// Stripe may include a client secret alongside the redirect. Publish
		// just the redirect to v2 clients, preserving the legacy v1 response.
		result.ClientSecret = ""
	}
	return result, err
}

func (s *StripeProvider) changeIntent(ctx context.Context, in *ProviderInput, action string, decline error) (*stripeObject, error) {
	if in.ProviderPaymentID == "" {
		return nil, errStripeMismatch
	}
	path := "/v1/payment_intents/" + url.PathEscape(in.ProviderPaymentID)
	obj, err := s.request(ctx, path+"/"+action, url.Values{}, in.OperationID, decline)
	if errors.Is(err, errStripeRejected) {
		// A concurrent confirmation or expiry can win a race with cancel/capture.
		// Resolve against that exact intent before deciding what happened.
		obj, err = s.request(ctx, path, nil, uuid.Nil, nil)
	}
	if err != nil {
		return nil, err
	}
	if !obj.matches(in.ProviderPaymentID, in.AmountCents, in.Currency, false) {
		return nil, errStripeMismatch
	}
	return obj, nil
}

func (s *StripeProvider) Capture(ctx context.Context, in *ProviderCaptureInput) (*ProviderResult, error) {
	if in.CaptureMode != "" && in.CaptureMode != "manual" {
		return nil, errInvalidRequest
	}
	obj, err := s.changeIntent(ctx, in, "capture", ErrPaymentCaptureFailed)
	if err != nil {
		return nil, err
	}
	if obj.Status == "requires_payment_method" || obj.Status == "canceled" {
		return nil, ErrPaymentCaptureFailed
	}
	if obj.Status != "succeeded" && obj.Status != "processing" {
		return nil, fmt.Errorf("stripe: unexpected capture status %q", obj.Status)
	}
	return obj.intentResult()
}

func (s *StripeProvider) Refund(ctx context.Context, in *ProviderRefundInput) (*ProviderResult, error) {
	form := url.Values{"payment_intent": {in.ProviderPaymentID}, "metadata[internal_payment_id]": {in.InternalPaymentID.String()}}
	// Preserve the exact historical form on full refund replays.
	if in.explicitRefundAmount {
		form.Set("amount", strconv.Itoa(in.AmountCents))
		form.Set("metadata[operation_id]", in.OperationID.String())
	}
	obj, err := s.request(ctx, "/v1/refunds", form, in.OperationID, ErrPaymentRefundFailed)
	if err != nil {
		return nil, err
	}
	if !obj.matches(in.ProviderPaymentID, in.AmountCents, in.Currency, true) {
		return nil, errStripeMismatch
	}
	result, err := obj.refundResult()
	if errors.Is(err, ErrPaymentRefundFailed) {
		return &ProviderResult{RefundID: obj.ID, Status: PaymentStatusCaptured}, err
	}
	return result, err
}

func (s *StripeProvider) Void(ctx context.Context, in *ProviderVoidInput) (*ProviderResult, error) {
	obj, err := s.changeIntent(ctx, in, "cancel", nil)
	if err != nil {
		return nil, err
	}
	// If the money was already captured, Orders must request a refund.
	if obj.Status != "canceled" && obj.Status != "succeeded" {
		return nil, fmt.Errorf("stripe: unexpected cancellation status %q", obj.Status)
	}
	return obj.intentResult()
}

func (s *StripeProvider) request(ctx context.Context, path string, form url.Values, operationID uuid.UUID, decline error) (*stripeObject, error) {
	method := http.MethodGet
	if form != nil {
		if operationID == uuid.Nil {
			return nil, errors.New("stripe: missing operation ID")
		}
		method = http.MethodPost
	}
	//nolint:gosec // Operator-configured origin, fixed API paths and escaped provider IDs. Redirects are disabled.
	req, err := http.NewRequestWithContext(ctx, method, s.apiBase+path, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Idempotency-Key", operationID.String())
	}
	// Pin the new card-saving flow to the API version that supports its
	// allowlist. Keep the existing wire format for ordinary payment retries.
	if path == "/v1/customers" || strings.HasPrefix(path, "/v1/setup_intents") ||
		strings.HasPrefix(path, "/v1/payment_methods/") || form.Has("allowed_payment_method_types[]") {
		req.Header.Set("Stripe-Version", "2026-12-16.endive")
	}
	req.SetBasicAuth(s.secretKey, "")
	//nolint:gosec // The base URL is operator configuration, IDs are escaped and redirects are disabled.
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("stripe: request: %w", err)
	}
	defer common.CloseAndLog(resp.Body, nil, "stripe response")
	if resp.StatusCode != http.StatusOK {
		// Transport issues, rate limits and 5xx do not prove a decline.
		if decline != nil && (resp.StatusCode == http.StatusPaymentRequired || resp.StatusCode == http.StatusBadRequest && path == "/v1/payment_intents") {
			return nil, decline
		}
		if resp.StatusCode == http.StatusBadRequest {
			return nil, errStripeRejected
		}
		return nil, fmt.Errorf("stripe: HTTP %d", resp.StatusCode)
	}
	var obj stripeObject
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&obj); err != nil {
		return nil, err
	}
	if obj.ID == "" {
		return nil, errors.New("stripe: missing response ID")
	}
	return &obj, nil
}
