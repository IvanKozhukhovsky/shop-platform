package orders

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

const create = "create"

func NewScopedPaymentClient(baseURL string, policy *scope.Policy, log *zap.Logger) *HTTPPaymentClient {
	client := NewHTTPPaymentClient(baseURL, "", log)
	client.policy = policy
	return client
}

func matchesSnapshot(o *Order, d paymentv2.Data) bool {
	return d.Valid() && d.Pair == o.Pair && d.ExternalOrderID == o.ID.String() &&
		d.PaymentID != uuid.Nil && d.PaymentID == o.LatestPaymentID &&
		d.AmountMinor == o.TotalCents && d.Currency == o.Currency &&
		d.CaptureMode == "manual" && d.MethodID == "card" && d.PaymentVersion > 0 && d.OperationID != uuid.Nil
}

// Consult the provider-independent API for gaps, for races with cancellation,
// and to obtain actions over authenticated HTTP, never from events.
func (s *Service) readPayment(ctx context.Context, o *Order) (paymentv2.Payment, error) {
	reader, ok := s.paymentClient.(interface {
		Read(context.Context, *Order) (paymentv2.Payment, error)
	})
	if !ok {
		return paymentv2.Payment{}, ErrPaymentUnavailable
	}
	return reader.Read(ctx, o)
}

func (c *HTTPPaymentClient) Read(ctx context.Context, o *Order) (paymentv2.Payment, error) {
	p, _, err := c.requestV2(ctx, o, "read", nil)
	return p, err
}

func (c *HTTPPaymentClient) executeV2(ctx context.Context, o *Order) (paymentResult, error) {
	operation := o.command
	var request any
	switch operation {
	case authorize:
		operation = create
		request = paymentv2.Create{ExternalOrderID: o.ID.String(), PaymentID: o.LatestPaymentID,
			AmountMinor: o.TotalCents, Currency: o.Currency, MethodID: "card", CaptureMode: "manual",
			InstrumentToken: o.paymentMethod}
	case capture, void, refund:
		request = map[string]string{"operation": operation}
	default:
		return paymentResult{}, errors.New("unexpected payment command")
	}
	p, code, err := c.requestV2(ctx, o, operation, request)
	if err != nil {
		// Commands that lost a race can be compensated only after the
		// original attempt has been verified in this exact scope.
		if operation == void && code == http.StatusConflict {
			actual, readErr := c.Read(ctx, o)
			if readErr == nil && actual.Data.Status == "captured" {
				return paymentResult{snapshot: &actual}, nil
			}
		}
		if operation == create && code == http.StatusBadRequest {
			return paymentResult{declined: true}, nil
		}
		return paymentResult{}, err
	}
	return paymentResult{snapshot: &p}, nil
}

func (c *HTTPPaymentClient) requestV2(ctx context.Context, o *Order, op string, payload any) (paymentv2.Payment, int, error) {
	var p paymentv2.Payment
	token, ok := c.policy.Token(o.Pair, "payments."+op)
	if !ok || !o.Valid() || scope.FromContext(ctx) != o.Pair || o.LatestPaymentID == uuid.Nil {
		return p, 0, errors.New("no service grant for this payment")
	}
	path := o.Path() + "/payments"
	if op != create {
		path += "/" + o.LatestPaymentID.String()
	}
	method := http.MethodGet
	var body io.Reader
	if op != "read" {
		method = http.MethodPost
		if op != create {
			path += "/operations"
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return p, 0, err
		}
		body = bytes.NewReader(data)
	}
	endpoint := c.baseURL.ResolveReference(&url.URL{Path: path})
	//nolint:gosec // Service configuration plus UUIDs and fixed path components. Redirects are disabled.
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return p, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", o.paymentKey(o.command))
	}
	//nolint:gosec // Internal payment service with a validated base URL.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return p, 0, err
	}
	defer common.CloseAndLog(resp.Body, c.logger, "payments v2")
	code := resp.StatusCode
	switch code {
	case http.StatusOK, http.StatusAccepted, http.StatusPaymentRequired:
	default:
		return p, code, fmt.Errorf("payments returned HTTP %d", code)
	}
	d := json.NewDecoder(io.LimitReader(resp.Body, 65536))
	d.DisallowUnknownFields()
	if d.Decode(&p) != nil || d.Decode(&struct{}{}) != io.EOF || !matchesSnapshot(o, p.Data) ||
		(p.Data.Status == "requires_action") != (p.NextAction != nil) {
		return paymentv2.Payment{}, code, errors.New("invalid payment snapshot")
	}
	payloadJSON, err := json.Marshal(p.Data)
	if err != nil || !paymentscontract.ValidDataV2(payloadJSON) {
		return paymentv2.Payment{}, code, errors.New("unexpected payment data")
	}
	if p.NextAction != nil && !validCardAction(p.NextAction) {
		return paymentv2.Payment{}, code, errors.New("invalid payment action")
	}
	if op == "read" {
		if code != http.StatusOK {
			return paymentv2.Payment{}, code, errors.New("unexpected status for payment lookup")
		}
	} else {
		expected := map[int]string{http.StatusOK: "succeeded", http.StatusAccepted: "pending", http.StatusPaymentRequired: "declined"}
		if p.Data.Operation != op || p.Data.OperationStatus != expected[code] {
			return paymentv2.Payment{}, code, errors.New("unexpected payment operation result")
		}
	}
	return p, code, nil
}

func validCardAction(a *paymentv2.NextAction) bool {
	if a.ExpiresAt.IsZero() || a.Payload != "" {
		return false
	}
	if a.Type == "sdk" {
		return a.ClientSecret != "" && a.URL == ""
	}
	u, err := url.Parse(a.URL)
	return a.Type == "redirect" && a.ClientSecret == "" && err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil
}

// A single version counter covers both channels. Pending responses retain
// the operation identity until the corresponding final result arrives.
func (o *Order) applySnapshot(d paymentv2.Data) error {
	if !matchesSnapshot(o, d) {
		return errors.New("payment does not match order")
	}
	if d.PaymentVersion <= o.paymentVersion || o.Status == OrderStatusFailed || o.Status == OrderStatusCancelled {
		return nil
	}
	if o.operationID != uuid.Nil && o.operationID != d.OperationID && o.operation == d.Operation {
		switch o.PaymentStatus {
		case "processing", "capturing", "requires_action", "void_pending", "refund_pending":
			return errors.New("pending payment operation mismatch")
		}
	}
	if o.operationID == d.OperationID && o.operation != d.Operation {
		return errors.New("payment operation changed")
	}
	switch d.Operation {
	case create:
		if o.Status != OrderStatusPending || (o.command != authorize && o.PaymentStatus != "processing" && o.PaymentStatus != "requires_action") {
			return errors.New("unexpected create result")
		}
	case capture:
		if o.Status != OrderStatusPending || (o.command != capture && o.PaymentStatus != "capturing" && !o.CancellationPending) {
			return errors.New("unexpected capture result")
		}
	case void, refund:
		pending := d.Operation + "_pending"
		if !o.CancellationPending || (o.command != d.Operation && o.PaymentStatus != pending) {
			return errors.New("unexpected cancellation result")
		}
	default:
		return errors.New("unknown payment operation")
	}
	switch d.OperationStatus {
	case "pending":
		if d.Operation == create {
			o.paymentMethod, o.command, o.PaymentStatus = "", "", d.Status
			if o.CancellationPending {
				o.command = void
			}
		} else if o.command == d.Operation {
			o.command = ""
			o.PaymentStatus = map[string]string{capture: "capturing", refund: "refund_pending", void: "void_pending"}[d.Operation]
		}
	case "succeeded", "declined":
		switch {
		case d.Operation == refund && d.OperationStatus == "declined":
			o.declineCancellation()
		case d.Operation == void && d.Status == "authorized":
			o.declineCancellation()
			o.PaymentStatus = "authorized"
		default:
			o.applyPaymentStatus(d.Status)
		}
	default:
		return errors.New("unknown payment outcome")
	}
	o.paymentVersion, o.operationID, o.operation = d.PaymentVersion, d.OperationID, d.Operation
	return nil
}

func (s *Service) handlePaymentV2(ctx context.Context, e *kafka.Event) error {
	var data paymentv2.Data
	if err := json.Unmarshal(e.Data, &data); err != nil {
		return err
	}
	if !data.Valid() || !slices.Contains(s.repo.pairs, data.Pair) || e.Topic != data.Topic("payments.events") ||
		data.PaymentID == uuid.Nil || e.AggregateID != data.PaymentID.String() {
		return nil
	}
	// A different application may use arbitrary external order numbers.
	id, err := uuid.Parse(data.ExternalOrderID)
	if err != nil {
		return nil
	}
	eventID, err := uuid.Parse(e.EventID)
	if err != nil || eventID == uuid.Nil {
		return errors.New("invalid event ID")
	}
	raw, err := json.Marshal(e)
	if err != nil || !paymentscontract.ValidEventV2(raw) {
		return errors.New("invalid payment event")
	}
	ctx = scope.WithContext(ctx, data.Pair)
	o, err := scanOrder(s.repo.pool.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE
        id=$1 AND application_id=$2 AND shop_id=$3 AND latest_payment_id=$4`, id, data.ApplicationID, data.ShopID, data.PaymentID))
	if errors.Is(err, ErrOrderNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !matchesSnapshot(o, data) {
		return errors.New("payment event and order disagree")
	}
	receipt := paymentReceipt{id: eventID, digest: sha256.Sum256(raw)}
	if data.PaymentVersion > o.paymentVersion+1 {
		actual, err := s.readPayment(ctx, o)
		if err != nil {
			return err
		}
		if actual.Data.PaymentVersion < data.PaymentVersion {
			return errors.New("payment snapshot behind event")
		}
		data = actual.Data
	}
	var dispatch bool
	_, err = s.updateWithReceipt(ctx, id, &receipt, func(current *Order) error {
		before := current.command
		if err := current.applySnapshot(data); err != nil {
			return err
		}
		dispatch = current.command != "" && current.command != before
		return nil
	})
	if err == nil && dispatch {
		if runErr := s.dispatch(ctx, id); runErr != nil {
			s.logger.Warn("payment command pending retry", zap.Error(runErr))
		}
	}
	return err
}

// No v2 action is persisted in Orders. Only the authenticated owner GET
// looks up the current action after checking the order's scope and buyer.
func (s *Service) ownerAction(ctx context.Context, o *Order) error {
	if !o.Valid() || o.Status != OrderStatusPending || o.PaymentStatus != "requires_action" || o.CancellationPending {
		return nil
	}
	p, err := s.readPayment(ctx, o)
	if err != nil {
		return err
	}
	if p.Data.PaymentVersion == o.paymentVersion && p.NextAction != nil && p.NextAction.ExpiresAt.After(time.Now()) {
		o.nextAction = p.NextAction
	}
	return nil
}
