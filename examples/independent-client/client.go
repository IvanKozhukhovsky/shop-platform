package independent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	create  = "create"
	capture = "capture"
	refund  = "refund"
)

type Checkout struct {
	ExternalOrderID string `json:"external_order_id"`
	Key             string `json:"-"`
	MethodID        string `json:"method_id"`
	InstrumentToken string `json:"instrument_token,omitempty"`
	AmountMinor     int    `json:"amount_minor"`
	Currency        string `json:"currency"`
}

// Order stores a projection of the public data object. NextAction is a
// short-lived HTTP-only result. Lookup and Kafka never return a challenge.
type Order struct {
	ApplicationID       uuid.UUID   `json:"application_id"`
	ShopID              uuid.UUID   `json:"shop_id"`
	ExternalOrderID     string      `json:"external_order_id"`
	PaymentID           uuid.UUID   `json:"payment_id"`
	PaymentVersion      int64       `json:"payment_version"`
	OperationID         uuid.UUID   `json:"operation_id"`
	Operation           string      `json:"operation"`
	OperationStatus     string      `json:"operation_status"`
	Status              string      `json:"status"`
	MethodID            string      `json:"method_id"`
	CaptureMode         string      `json:"capture_mode"`
	AmountMinor         int         `json:"amount_minor"`
	Currency            string      `json:"currency"`
	RefundAmountMinor   int         `json:"refund_amount_minor,omitempty"`
	RefundedAmountMinor int         `json:"refunded_amount_minor,omitempty"`
	Reason              string      `json:"reason,omitempty"`
	NextAction          *NextAction `json:"-"`
}

type NextAction struct {
	Type         string    `json:"type"`
	ExpiresAt    time.Time `json:"expires_at"`
	ClientSecret string    `json:"client_secret,omitempty"`
	URL          string    `json:"url,omitempty"`
	Payload      string    `json:"payload,omitempty"`
}

func digest(b []byte) string {
	hash := sha256.Sum256(b)
	return hex.EncodeToString(hash[:])
}

func sameOrder(a, b Order) bool {
	return a.ApplicationID == b.ApplicationID && a.ShopID == b.ShopID && a.PaymentID == b.PaymentID &&
		a.ExternalOrderID == b.ExternalOrderID && a.AmountMinor == b.AmountMinor && a.Currency == b.Currency &&
		a.MethodID == b.MethodID && a.CaptureMode == b.CaptureMode
}

func validCheckout(q Checkout) bool {
	if strings.TrimSpace(q.ExternalOrderID) == "" || utf8.RuneCountInString(q.ExternalOrderID) > 128 ||
		!utf8.ValidString(q.ExternalOrderID) || strings.ContainsRune(q.ExternalOrderID, 0) ||
		q.AmountMinor < 1 || q.AmountMinor > 9007199254740991 || len(q.Currency) != 3 || q.MethodID == "" ||
		len(q.Key) < 1 || len(q.Key) > 255 || strings.IndexFunc(q.Key, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return false
	}
	token := q.InstrumentToken
	return token == "" || len(token) <= 1024 && utf8.ValidString(token) && strings.IndexFunc(token, unicode.IsLetter) >= 0 &&
		strings.IndexFunc(token, unicode.IsSpace) < 0 && strings.IndexFunc(token, unicode.IsControl) < 0
}

// Create checks the method against the merchant's own amount, then persists
// the attempt before sending its first monetary command. A declined payment
// is an observed result, whereas an error may require Resume.
func (c *Client) Create(ctx context.Context, q Checkout) (Order, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file == nil || c.broken {
		return Order{}, ErrClosed
	}
	if !validCheckout(q) {
		return Order{}, ErrInvalid
	}
	tokenHash := digest([]byte(q.InstrumentToken))
	if e, ok := c.state.Orders[q.ExternalOrderID]; ok {
		if e.CreateKey != q.Key || e.InstrumentHash != tokenHash || e.Order.AmountMinor != q.AmountMinor ||
			e.Order.Currency != q.Currency || e.Order.MethodID != q.MethodID {
			return Order{}, ErrConflict
		}
		if e.Pending == create {
			return c.resume(ctx, e, q.InstrumentToken)
		}
		return e.Order, nil
	}
	for _, old := range c.state.Orders {
		if old.CreateKey == q.Key || old.key(capture) == q.Key || old.key(refund) == q.Key {
			return Order{}, ErrConflict
		}
	}
	mode, err := c.checkMethod(ctx, q)
	if err != nil {
		return Order{}, err
	}
	e := entry{CreateKey: q.Key, InstrumentHash: tokenHash, Order: Order{
		ApplicationID: c.state.ApplicationID, ShopID: c.state.ShopID, ExternalOrderID: q.ExternalOrderID,
		PaymentID: uuid.New(), AmountMinor: q.AmountMinor, Currency: q.Currency, MethodID: q.MethodID, CaptureMode: mode, Status: "pending",
	}}
	return c.begin(ctx, e, create, q.InstrumentToken)
}

func (e entry) key(op string) string {
	if op == create {
		return e.CreateKey
	}
	return op + ":" + e.Order.PaymentID.String()
}

func (c *Client) begin(ctx context.Context, e entry, op, token string) (Order, error) {
	e.Pending, e.PendingSince = op, time.Now().UTC()
	c.state.Orders[e.Order.ExternalOrderID] = e
	if err := c.persist(); err != nil {
		return Order{}, err
	}
	return c.send(ctx, e, token)
}

func (c *Client) send(ctx context.Context, e entry, token string) (Order, error) {
	if e.Pending == create && e.InstrumentHash != digest([]byte(token)) {
		return Order{}, ErrConflict
	}
	var body any
	var path string
	if e.Pending == create {
		body = struct {
			Checkout
			PaymentID   uuid.UUID `json:"payment_id"`
			CaptureMode string    `json:"capture_mode"`
		}{Checkout{ExternalOrderID: e.Order.ExternalOrderID, MethodID: e.Order.MethodID, InstrumentToken: token,
			AmountMinor: e.Order.AmountMinor, Currency: e.Order.Currency}, e.Order.PaymentID, e.Order.CaptureMode}
	} else {
		path = "/" + e.Order.PaymentID.String() + "/operations"
		body = map[string]string{"operation": e.Pending}
	}
	actual, err := c.payment(ctx, path, e.key(e.Pending), e.Pending, body)
	if err != nil {
		return e.Order, err
	}
	return c.commit(e, actual)
}

func (c *Client) Capture(ctx context.Context, id string) (Order, error) {
	return c.command(ctx, id, capture)
}

func (c *Client) Refund(ctx context.Context, id string) (Order, error) {
	return c.command(ctx, id, refund)
}

func (c *Client) command(ctx context.Context, id, op string) (Order, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.existing(id)
	if err != nil {
		return Order{}, err
	}
	if e.Pending == op {
		return c.resume(ctx, e, "")
	}
	if e.Pending != "" {
		return Order{}, ErrConflict
	}
	// A confirmed partial refund observed via GET or Kafka still leaves
	// a balance for this client's implicit refund command.
	partial := op == refund && e.Order.Status == "captured" && e.Order.OperationStatus == "succeeded" && e.Order.RefundedAmountMinor > 0
	if op == e.Order.Operation && !partial {
		return e.Order, nil
	}
	switch op {
	case capture:
		if e.Order.CaptureMode != "manual" || e.Order.Status != "authorized" {
			return Order{}, ErrInvalid
		}
	case refund:
		if e.Order.Status != "captured" {
			return Order{}, ErrInvalid
		}
	default:
		return Order{}, ErrInvalid
	}
	return c.begin(ctx, e, op, "")
}

// Get queries the original scoped payment. It never issues a monetary command.
func (c *Client) Get(ctx context.Context, id string) (Order, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.existing(id)
	if err != nil {
		return Order{}, err
	}
	actual, err := c.read(ctx, e)
	if err != nil {
		return e.Order, err
	}
	return c.commit(e, actual)
}

// Resume consults GET before replaying a lost POST. The caller only needs
// the original instrument if the first create never reached Payments.
func (c *Client) Resume(ctx context.Context, id, instrumentToken string) (Order, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.existing(id)
	if err != nil {
		return Order{}, err
	}
	return c.resume(ctx, e, instrumentToken)
}

func (c *Client) resume(ctx context.Context, e entry, token string) (Order, error) {
	actual, err := c.read(ctx, e)
	if err == nil {
		if actual.PaymentVersion < e.Order.PaymentVersion {
			return e.Order, ErrUnavailable
		}
		if e.Pending == "" || actual.PaymentVersion > e.Order.PaymentVersion {
			return c.commit(e, actual)
		}
		// Only an unchanged previous result can permit an operation replay.
		if actual != e.Order {
			return e.Order, ErrConflict
		}
	} else if !errors.Is(err, errMissing) || e.Pending != create {
		return e.Order, err
	}
	if time.Since(e.PendingSince) >= 23*time.Hour {
		return e.Order, ErrUnavailable
	}
	return c.send(ctx, e, token)
}

func (e *entry) apply(actual Order) error {
	if !sameOrder(e.Order, actual) {
		return ErrContract
	}
	actual.NextAction = nil
	previous := e.Order
	if actual.PaymentVersion == previous.PaymentVersion {
		if actual != previous {
			return ErrConflict
		}
		return nil
	}
	if actual.PaymentVersion < previous.PaymentVersion {
		return ErrConflict
	}
	if previous.Status == "failed" || previous.Status == "refunded" || previous.Status == "voided" {
		return ErrConflict
	}
	if e.Pending != "" && actual.Operation != e.Pending {
		return ErrConflict
	}
	if actual.RefundedAmountMinor < previous.RefundedAmountMinor {
		return ErrConflict
	}
	// Merchant-initiated refunds have their own operation IDs. They may
	// follow a capture or settle a previously observed reservation.
	merchantRefund := previous.Status == "captured" && actual.Operation == refund
	if e.Pending == "" && !merchantRefund && (previous.OperationStatus != "pending" || previous.OperationID != actual.OperationID || previous.Operation != actual.Operation) {
		return ErrConflict
	}
	e.Order = actual
	e.Pending, e.PendingSince = "", time.Time{}
	return nil
}

func (c *Client) commit(e entry, actual Order) (Order, error) {
	if err := e.apply(actual); err != nil {
		return Order{}, err
	}
	c.state.Orders[actual.ExternalOrderID] = e
	if err := c.persist(); err != nil {
		return Order{}, err
	}
	return actual, nil
}
