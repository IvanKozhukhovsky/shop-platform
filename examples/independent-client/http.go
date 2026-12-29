package independent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"

	contract "shop-platform/docs/contracts/payments"
)

var errMissing = errors.New("payment not found")

// Do not expose transport diagnostics or rejected response bodies to callers.
// Either may contain private merchant or customer data.
func (c *Client) request(ctx context.Context, path, key string, input any) (int, []byte, error) {
	method := http.MethodGet
	var body io.Reader
	if input != nil {
		method = http.MethodPost
		data, err := json.Marshal(input)
		if err != nil {
			return 0, nil, ErrInvalid
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return 0, nil, ErrInvalid
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	// #nosec G704 -- validated merchant origin, internal suffixes use only UUIDs, no redirects.
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, ErrUnavailable
	}
	const limit = 64 << 10
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil || len(raw) > limit {
		return 0, nil, ErrUnavailable
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusAccepted, http.StatusPaymentRequired:
		return resp.StatusCode, raw, nil
	case http.StatusNotFound:
		return 0, nil, errMissing
	case http.StatusConflict:
		return 0, nil, ErrConflict
	case http.StatusBadRequest:
		return 0, nil, ErrInvalid
	default:
		return 0, nil, ErrUnavailable
	}
}

func strict(raw []byte, target any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(target) == nil && d.Decode(new(any)) == io.EOF
}

func (c *Client) checkMethod(ctx context.Context, q Checkout) (string, error) {
	input := map[string]any{"amount_minor": q.AmountMinor, "currency": q.Currency, "method_id": q.MethodID}
	if q.InstrumentToken != "" {
		input["instrument_token"] = q.InstrumentToken
	}
	code, raw, err := c.request(ctx, "/methods", "", input)
	if err != nil {
		return "", err
	}
	var result struct {
		ApplicationID uuid.UUID `json:"application_id"`
		ShopID        uuid.UUID `json:"shop_id"`
		AmountMinor   int       `json:"amount_minor"`
		Currency      string    `json:"currency"`
		Methods       []struct {
			MethodID           string `json:"method_id"`
			CaptureMode        string `json:"capture_mode"`
			InstrumentRequired *bool  `json:"instrument_required"`
		} `json:"methods"`
	}
	if code != http.StatusOK || !strict(raw, &result) || result.ApplicationID != c.state.ApplicationID ||
		result.ShopID != c.state.ShopID || result.AmountMinor != q.AmountMinor || result.Currency != q.Currency || len(result.Methods) != 1 {
		return "", ErrContract
	}
	m := result.Methods[0]
	if m.MethodID != q.MethodID || m.InstrumentRequired == nil || (*m.InstrumentRequired && q.InstrumentToken == "") ||
		(m.CaptureMode != "manual" && m.CaptureMode != "automatic") {
		return "", ErrContract
	}
	return m.CaptureMode, nil
}

func validAction(a *NextAction) bool {
	if a == nil || !a.ExpiresAt.After(time.Now()) {
		return false
	}
	nonempty := func(s string, n int) bool {
		return len(s) <= n && strings.TrimSpace(s) != "" && strings.IndexFunc(s, unicode.IsControl) < 0
	}
	switch a.Type {
	case "qr":
		return nonempty(a.Payload, 2953) && a.URL == "" && a.ClientSecret == ""
	case "sdk":
		return nonempty(a.ClientSecret, 4096) && a.URL == "" && a.Payload == ""
	case "redirect":
		u, err := url.Parse(a.URL)
		return a.ClientSecret == "" && a.Payload == "" && nonempty(a.URL, 8192) && !strings.ContainsAny(a.URL, "\\ ") &&
			err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil
	}
	return false
}

func (c *Client) read(ctx context.Context, e entry) (Order, error) {
	o, err := c.payment(ctx, "/"+e.Order.PaymentID.String(), "", "", nil)
	if err == nil && !sameOrder(e.Order, o) {
		return Order{}, ErrContract
	}
	return o, err
}

func (c *Client) payment(ctx context.Context, path, key, op string, body any) (Order, error) {
	code, raw, err := c.request(ctx, path, key, body)
	if err != nil {
		return Order{}, err
	}
	var envelope struct {
		Data   json.RawMessage `json:"data"`
		Action json.RawMessage `json:"next_action"`
	}
	var o Order
	if !strict(raw, &envelope) || !contract.ValidDataV2(envelope.Data) || !strict(envelope.Data, &o) {
		return Order{}, ErrContract
	}
	if o.Status == "requires_action" {
		var fields map[string]json.RawMessage
		if json.Unmarshal(envelope.Action, &fields) != nil || len(fields) != 3 || !strict(envelope.Action, &o.NextAction) || !validAction(o.NextAction) {
			return Order{}, ErrContract
		}
	} else if len(envelope.Action) != 0 {
		return Order{}, ErrContract
	}
	if op == "" {
		if code != http.StatusOK {
			return Order{}, ErrContract
		}
	} else {
		want := map[int]string{http.StatusOK: "succeeded", http.StatusAccepted: "pending", http.StatusPaymentRequired: "declined"}
		if o.Operation != op || o.OperationStatus != want[code] {
			return Order{}, ErrContract
		}
	}
	return o, nil
}
