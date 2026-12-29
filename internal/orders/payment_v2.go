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

	"github.com/google/uuid"
	"go.uber.org/zap"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

const create = "create"
const instrumentUse = "payments.instruments.use"

var errPaymentRejected = errors.New("payment request not accepted")

func NewScopedPaymentClient(baseURL string, policy *scope.Policy, log *zap.Logger) *HTTPPaymentClient {
	client := NewHTTPPaymentClient(baseURL, "", log)
	client.policy = policy
	return client
}

func matchesSnapshot(o *Order, d paymentv2.Data) bool {
	return d.Valid() && d.Pair == o.Pair && d.ExternalOrderID == o.ID.String() &&
		d.PaymentID != uuid.Nil && d.PaymentID == o.LatestPaymentID &&
		d.AmountMinor == o.TotalCents && d.Currency == o.Currency &&
		d.CaptureMode == o.CaptureMode && d.MethodID == o.MethodID && d.PaymentVersion > 0 && d.OperationID != uuid.Nil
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
	p, code, err := c.requestV2(ctx, o, "read", nil)
	if code == http.StatusNotFound {
		return paymentv2.Payment{}, errPaymentMissing
	}
	return p, err
}

func (c *HTTPPaymentClient) executeV2(ctx context.Context, o *Order) (paymentResult, error) {
	operation := o.command
	var request any
	switch operation {
	case authorize:
		operation = create
		in := paymentv2.Create{ExternalOrderID: o.ID.String(), PaymentID: o.LatestPaymentID,
			AmountMinor: o.TotalCents, Currency: o.Currency, MethodID: o.MethodID, CaptureMode: o.CaptureMode,
			InstrumentToken: o.paymentMethod, SavedInstrumentID: o.savedInstrumentID}
		if in.SavedInstrumentID != uuid.Nil {
			in.OwnerID = o.UserID
		}
		request = in
	case capture, void, refund:
		if operation == capture && o.CaptureMode != "manual" {
			return paymentResult{}, errors.New("capture requires a manual payment")
		}
		request = map[string]string{"operation": operation}
	default:
		return paymentResult{}, errors.New("unexpected payment command")
	}
	p, code, err := c.requestV2(ctx, o, operation, request)
	if err != nil {
		// Commands that lost a race can be compensated only after the
		// original attempt has been verified in this exact scope.
		if (operation == void || operation == refund) && code == http.StatusConflict {
			actual, readErr := c.Read(ctx, o)
			if readErr == nil && actual.Data.PaymentVersion > o.paymentVersion {
				return paymentResult{snapshot: &actual}, nil
			}
		}
		if operation == create && errors.Is(err, errPaymentRejected) && o.commandTries <= 1 {
			return paymentResult{declined: true}, nil
		}
		return paymentResult{}, err
	}
	return paymentResult{snapshot: &p}, nil
}

// The method lookup is a read-only POST. Only money-moving commands
// carry the persisted operation key, never the basket discovery request.
func (c *HTTPPaymentClient) doV2(ctx context.Context, pair scope.Pair, op, suffix, key string, payload, dst any) (int, error) {
	if c.policy == nil || !pair.Valid() || scope.FromContext(ctx) != pair {
		return 0, errors.New("invalid payment scope")
	}
	token, ok := c.policy.Token(pair, "payments."+op)
	var saved uuid.UUID
	switch in := payload.(type) {
	case paymentv2.Create:
		saved = in.SavedInstrumentID
	case paymentv2.MethodQuery:
		saved = in.SavedInstrumentID
	}
	if saved != uuid.Nil {
		token, ok = c.policy.TokenWith(pair, "payments."+op, instrumentUse)
	}
	if !ok {
		return 0, errors.New("no service grant for this payment")
	}
	path := pair.Path() + "/payments" + suffix
	method := http.MethodGet
	var body io.Reader
	if payload != nil {
		method = http.MethodPost
		data, err := json.Marshal(payload)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(data)
	}
	endpoint := c.baseURL.ResolveReference(&url.URL{Path: path})
	//nolint:gosec // Service configuration plus UUIDs and fixed path components. Redirects are disabled.
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
	}
	//nolint:gosec // Internal payment service with a validated base URL.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer common.CloseAndLog(resp.Body, c.logger, "payments v2")
	code := resp.StatusCode
	switch code {
	case http.StatusOK, http.StatusAccepted, http.StatusPaymentRequired:
	case http.StatusBadRequest:
		// An arbitrary proxy error cannot prove that no payment was created.
		var rejection struct {
			Code string `json:"code"`
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
		if err == nil && len(body) <= 4096 && json.Unmarshal(body, &rejection) == nil && rejection.Code == "invalid_request" {
			return code, errPaymentRejected
		}
		return code, errors.New("unverified payment rejection")
	default:
		return code, fmt.Errorf("payments returned HTTP %d", code)
	}
	const limit = 65536
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(raw) > limit {
		return code, errors.New("invalid payment response")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(&struct{}{}) != io.EOF {
		return code, errors.New("invalid payment response")
	}
	return code, nil
}

func (c *HTTPPaymentClient) requestV2(ctx context.Context, o *Order, op string, payload any) (paymentv2.Payment, int, error) {
	var p paymentv2.Payment
	if o.LatestPaymentID == uuid.Nil {
		return p, 0, errors.New("missing payment identity")
	}
	var suffix, key string
	if op != create {
		suffix = "/" + o.LatestPaymentID.String()
		if op != "read" {
			suffix += "/operations"
		}
	}
	if op != "read" {
		key = o.paymentKey(o.command)
	}
	code, err := c.doV2(ctx, o.Pair, op, suffix, key, payload, &p)
	if err != nil {
		return paymentv2.Payment{}, code, err
	}
	if !matchesSnapshot(o, p.Data) || (p.Data.Status == "requires_action") != (p.NextAction != nil) {
		return paymentv2.Payment{}, code, errors.New("invalid payment snapshot")
	}
	payloadJSON, err := json.Marshal(p.Data)
	if err != nil || !paymentscontract.ValidDataV2(payloadJSON) {
		return paymentv2.Payment{}, code, errors.New("unexpected payment data")
	}
	if p.NextAction != nil && !paymentv2.ValidAction(p.NextAction) {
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

// A single version counter covers both channels. Pending responses retain
// the operation identity until the corresponding final result arrives.
func (o *Order) applySnapshot(d paymentv2.Data) error {
	if !matchesSnapshot(o, d) || (o.CaptureMode != "manual" && (d.Operation == capture || d.Status == "authorized")) {
		return errors.New("payment does not match order")
	}
	if d.PaymentVersion <= o.paymentVersion || o.Status == OrderStatusFailed || o.Status == OrderStatusCancelled || o.PaymentStatus == "failed" || o.PaymentStatus == "voided" {
		return nil
	}
	if d.Operation == refund {
		return o.applyRefund(d)
	}
	if d.RefundAmountMinor != 0 || d.RefundedAmountMinor != 0 || o.operation == refund {
		return errRefundSnapshot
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
	case void:
		pending := d.Operation + "_pending"
		if !o.CancellationPending || (o.command != d.Operation && o.PaymentStatus != pending) {
			return errors.New("unexpected cancellation result")
		}
	default:
		return errors.New("unknown payment operation")
	}
	// Check the deadline while the order is locked, including when the
	// expiry worker has not yet run. A late capture always needs a refund.
	if o.Status == OrderStatusPending && o.expired() && !o.CancellationPending {
		o.CancellationPending = true
		o.cancellationAttempt++
	}
	o.needsReview = false
	switch d.OperationStatus {
	case "pending":
		if d.Operation == create {
			o.paymentMethod, o.command, o.PaymentStatus = "", "", d.Status
			if o.CancellationPending && d.Status == "requires_action" {
				o.command = void
			}
		} else if o.command == d.Operation || (o.CancellationPending && d.Operation == capture) {
			o.command = ""
			o.PaymentStatus = map[string]string{capture: "capturing", void: "void_pending"}[d.Operation]
		}
	case "succeeded", "declined":
		switch {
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
		if current.LatestPaymentID != data.PaymentID {
			return nil
		}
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
	if !o.Valid() || o.Status != OrderStatusPending || o.PaymentStatus != "requires_action" || o.CancellationPending || o.expired() {
		return nil
	}
	p, readErr := s.readPayment(ctx, o)
	// Cancellation, a webhook or a replacement attempt may have won while
	// Payments was responding. Never hold an order lock across the HTTP call.
	current, err := s.repo.getOwnedOrder(ctx, o.ID, o.UserID)
	if err != nil {
		return err
	}
	*o = *current
	if o.Status != OrderStatusPending || o.PaymentStatus != "requires_action" || o.CancellationPending || o.expired() {
		return nil
	}
	if readErr != nil {
		return readErr
	}
	if matchesSnapshot(o, p.Data) && p.Data.PaymentVersion == o.paymentVersion &&
		p.Data.OperationID == o.operationID && p.Data.Status == "requires_action" && paymentv2.ValidAction(p.NextAction) {
		o.nextAction = p.NextAction
	}
	return nil
}
