package independent

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
)

// Only the public wire protocol is used by this local stand-in. It can lose
// a request before acceptance, lose an answer, or advance ahead of Kafka.
type fixture struct {
	mu                               sync.Mutex
	t                                *testing.T
	cfg                              Config
	order                            Order
	creates, gets, captures, refunds int
	lose                             string
	firstID                          uuid.UUID
}

const instrument = "session_private"
const qrPayload = "qr_private"
const key = "same-checkout"
const orderID = "00042"

func setup(t *testing.T, loss string) *fixture {
	t.Helper()
	f := &fixture{t: t, lose: loss, cfg: Config{ApplicationID: uuid.New(), ShopID: uuid.New(), Token: uuid.NewString(),
		JournalPath: filepath.Join(t.TempDir(), "merchant.json")}}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	f.cfg.BaseURL = server.URL
	return f
}

func (f *fixture) open() *Client {
	f.t.Helper()
	c, err := Open(f.cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() {
		if err := c.Close(); err != nil {
			f.t.Error(err)
		}
	})
	return c
}

func (f *fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	base := "/api/v2/applications/" + f.cfg.ApplicationID.String() + "/shops/" + f.cfg.ShopID.String() + "/payments"
	if r.Header.Get("Authorization") != "Bearer "+f.cfg.Token {
		f.t.Error("missing service authentication")
		w.WriteHeader(403)
		return
	}
	mode := func(method string) string {
		if method == "card" {
			return "manual"
		}
		return "automatic"
	}
	switch {
	case r.Method == "POST" && r.URL.Path == base+"/methods":
		var q Checkout
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.ExternalOrderID != "" || r.Header.Get("Idempotency-Key") != "" {
			f.t.Error("invalid preflight")
		}
		json.NewEncoder(w).Encode(map[string]any{"application_id": f.cfg.ApplicationID, "shop_id": f.cfg.ShopID, "amount_minor": q.AmountMinor,
			"currency": q.Currency, "methods": []map[string]any{{"method_id": q.MethodID, "capture_mode": mode(q.MethodID), "instrument_required": q.MethodID == "card"}}})
		return
	case r.Method == "POST" && r.URL.Path == base:
		var q struct {
			Checkout
			PaymentID   uuid.UUID `json:"payment_id"`
			CaptureMode string    `json:"capture_mode"`
		}
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.PaymentID == uuid.Nil || q.CaptureMode != mode(q.MethodID) || r.Header.Get("Idempotency-Key") != key {
			f.t.Error("invalid create")
		}
		f.creates++
		if f.firstID == uuid.Nil {
			f.firstID = q.PaymentID
		}
		if f.firstID != q.PaymentID || f.order.PaymentID != uuid.Nil {
			f.t.Error("second payment created")
		}
		if f.lose == "request" {
			f.lose = ""
			w.WriteHeader(503)
			return
		}
		f.order = Order{ApplicationID: f.cfg.ApplicationID, ShopID: f.cfg.ShopID, ExternalOrderID: q.ExternalOrderID, PaymentID: q.PaymentID,
			PaymentVersion: 1, OperationID: uuid.New(), Operation: "create", MethodID: q.MethodID, CaptureMode: q.CaptureMode,
			AmountMinor: q.AmountMinor, Currency: q.Currency, Status: "authorized", OperationStatus: "succeeded"}
		if q.MethodID == "qr" {
			f.order.Status, f.order.OperationStatus = "requires_action", "pending"
		}
		if f.lose == "response" {
			f.lose = ""
			w.WriteHeader(503)
			return
		}
	case r.Method == "GET":
		f.gets++
		if r.URL.Path != base+"/"+f.firstID.String() {
			f.t.Error("read a different attempt")
		}
		if f.order.PaymentID == uuid.Nil {
			w.WriteHeader(404)
			return
		}
	case r.Method == "POST" && r.URL.Path == base+"/"+f.order.PaymentID.String()+"/operations":
		var body map[string]string
		if json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 1 || r.Header.Get("Idempotency-Key") == "" {
			f.t.Error("invalid command")
		}
		f.order.PaymentVersion++
		f.order.Operation, f.order.OperationID = body["operation"], uuid.New()
		switch f.order.Operation {
		case "capture":
			f.captures++
			f.order.Status = "captured"
		case "refund":
			f.refunds++
			if f.order.RefundedAmountMinor != 0 {
				f.order.RefundAmountMinor = f.order.AmountMinor - f.order.RefundedAmountMinor
				f.order.RefundedAmountMinor = f.order.AmountMinor
			}
			f.order.Status = "refunded"
		default:
			f.t.Error("unexpected operation")
		}
	default:
		f.t.Error("unexpected path")
		w.WriteHeader(404)
		return
	}
	response := map[string]any{"data": f.order}
	if f.order.Status == "requires_action" {
		response["next_action"] = NextAction{Type: "qr", Payload: qrPayload, ExpiresAt: time.Now().Add(time.Minute)}
		if r.Method == "POST" {
			w.WriteHeader(202)
		}
	}
	json.NewEncoder(w).Encode(response)
}

func (f *fixture) privateJournal() {
	f.t.Helper()
	info, err := os.Stat(f.cfg.JournalPath)
	if err != nil || info.Mode().Perm() != 0600 {
		f.t.Fatal("insecure journal", err)
	}
	raw, err := os.ReadFile(f.cfg.JournalPath)
	if err != nil {
		f.t.Fatal(err)
	}
	for _, secret := range []string{f.cfg.Token, instrument, qrPayload, "next_action", "client_secret"} {
		if bytes.Contains(raw, []byte(secret)) {
			f.t.Fatal("journal leaked credentials or a challenge")
		}
	}
}

func TestRecoverCard(t *testing.T) {
	for _, loss := range []string{"response", "request"} {
		t.Run(loss, func(t *testing.T) {
			ctx := t.Context()
			f := setup(t, loss)
			c := f.open()
			if _, err := Open(f.cfg); err == nil {
				t.Fatal("second writer acquired the journal")
			}
			q := Checkout{ExternalOrderID: orderID, Key: key, MethodID: "card", AmountMinor: 1950, Currency: "EUR", InstrumentToken: instrument}
			if _, err := c.Create(ctx, q); !errors.Is(err, ErrUnavailable) {
				t.Fatal("missing ambiguous response", err)
			}
			first, ok := c.Lookup(orderID)
			if !ok || first.PaymentID == uuid.Nil || first.PaymentVersion != 0 {
				t.Fatal("missing durable attempt")
			}
			f.privateJournal()
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			other := f.cfg
			other.ApplicationID = uuid.New()
			if _, err := Open(other); !errors.Is(err, ErrConflict) {
				t.Fatal("journal crossed application boundary")
			}
			c = f.open()
			token := ""
			if loss == "request" {
				if _, err := c.Resume(ctx, orderID, "another"); !errors.Is(err, ErrConflict) {
					t.Fatal("replayed different instrument", err)
				}
				token = instrument
			}
			o, err := c.Resume(ctx, orderID, token)
			if err != nil || o.PaymentID != first.PaymentID || o.Status != "authorized" {
				t.Fatal("recovery failed", err)
			}
			for range 2 {
				if o, err = c.Capture(ctx, orderID); err != nil || o.Status != "captured" {
					t.Fatal("capture failed", err)
				}
			}
			for range 2 {
				if o, err = c.Refund(ctx, orderID); err != nil || o.Status != "refunded" {
					t.Fatal("refund failed", err)
				}
			}
			q.AmountMinor++
			if _, err := c.Create(ctx, q); !errors.Is(err, ErrConflict) {
				t.Fatal("changed checkout key accepted", err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			want := 1
			if loss == "request" {
				want = 2
			}
			if f.creates != want || f.captures != 1 || f.refunds != 1 {
				t.Fatal("duplicate monetary request")
			}
			f.privateJournal()
		})
	}
}

func TestReadMerchantRefundAndReturnBalance(t *testing.T) {
	ctx := t.Context()
	f := setup(t, "")
	c := f.open()
	if _, err := c.Create(ctx, Checkout{ExternalOrderID: orderID, Key: key, MethodID: "card", AmountMinor: 2500, Currency: "EUR", InstrumentToken: instrument}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Capture(ctx, orderID); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.order.Operation, f.order.OperationID = refund, uuid.New()
	f.order.PaymentVersion++
	f.order.RefundedAmountMinor, f.order.RefundAmountMinor = 1000, 1000
	f.mu.Unlock()
	if o, err := c.Get(ctx, orderID); err != nil || o.Status != "captured" || o.RefundedAmountMinor != 1000 {
		t.Fatal("missing partial refund", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = f.open()
	for range 2 {
		if o, err := c.Refund(ctx, orderID); err != nil || o.Status != "refunded" || o.RefundAmountMinor != 1500 || o.RefundedAmountMinor != 2500 {
			t.Fatal("incorrect balance", err)
		}
	}
	if f.refunds != 1 {
		t.Fatal("repeated final refund")
	}
}

func TestQRAndKafka(t *testing.T) {
	ctx := t.Context()
	f := setup(t, "")
	c := f.open()
	q := Checkout{ExternalOrderID: orderID, Key: key, MethodID: "qr", AmountMinor: 3000, Currency: "SGD"}
	o, err := c.Create(ctx, q)
	if err != nil || o.NextAction == nil || o.NextAction.Payload != qrPayload {
		t.Fatal("missing QR", err)
	}
	f.privateJournal()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = f.open()
	if cached, ok := c.Lookup(orderID); !ok || cached.NextAction != nil {
		t.Fatal("persisted challenge")
	}
	o, err = c.Get(ctx, orderID)
	if err != nil || o.NextAction == nil {
		t.Fatal("cannot refresh action", err)
	}
	if _, err := c.Capture(ctx, orderID); !errors.Is(err, ErrInvalid) {
		t.Fatal("automatic capture sent twice")
	}
	f.mu.Lock()
	f.order.Status, f.order.OperationStatus, f.order.PaymentVersion = "captured", "succeeded", 3
	settled := f.order
	f.mu.Unlock()
	envelope := map[string]any{"schema_version": 2, "event_type": "payment.captured", "event_id": uuid.New(), "aggregate_id": o.PaymentID,
		"occurred_at": time.Now().UTC(), "data": settled}
	raw, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	msg := sarama.ConsumerMessage{Topic: c.Topic(), Key: []byte(o.PaymentID.String()), Value: raw}
	for _, bad := range []sarama.ConsumerMessage{{Topic: "payments.events", Key: msg.Key, Value: raw}, {Topic: msg.Topic, Value: raw}} {
		if _, err := c.ApplyEvent(ctx, &bad); !errors.Is(err, ErrContract) {
			t.Fatal("wrong record accepted", err)
		}
	}
	if advanced, err := c.ApplyEvent(ctx, &msg); err != nil || !advanced {
		t.Fatal("version gap not reconciled", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = f.open()
	if advanced, err := c.ApplyEvent(ctx, &msg); err != nil || advanced {
		t.Fatal("event receipt did not survive restart", err)
	}
	envelope["trace_id"] = "different"
	msg.Value, _ = json.Marshal(envelope)
	if _, err := c.ApplyEvent(ctx, &msg); !errors.Is(err, ErrConflict) {
		t.Fatal("conflicting event identity", err)
	}
	if o, err = c.Refund(ctx, orderID); err != nil || o.Status != "refunded" {
		t.Fatal("QR refund failed", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gets != 2 || f.captures != 0 || f.refunds != 1 {
		t.Fatal("wrong automatic capture or reconciliation count")
	}
	f.privateJournal()
}

func TestMerchantIsolation(t *testing.T) {
	ctx := t.Context()
	a, b := setup(t, ""), setup(t, "")
	card, qr := a.open(), b.open()
	if card.Topic() == qr.Topic() {
		t.Fatal("shared event topic")
	}
	req := Checkout{ExternalOrderID: orderID, Key: key, MethodID: "card", InstrumentToken: instrument, Currency: "EUR", AmountMinor: 410}
	other := req
	other.MethodID, other.InstrumentToken, other.Currency = "qr", "", "SGD"
	start := make(chan struct{})
	errs := make(chan error, 2)
	for client, input := range map[*Client]Checkout{card: req, qr: other} {
		go func() {
			<-start
			_, err := client.Create(ctx, input)
			errs <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	first, ok := card.Lookup(orderID)
	if !ok || first.ApplicationID != a.cfg.ApplicationID || first.Status != "authorized" {
		t.Fatal("missing first merchant order")
	}
	second, ok := qr.Lookup(orderID)
	if !ok || second.ApplicationID != b.cfg.ApplicationID || second.Status != "requires_action" || first.PaymentID == second.PaymentID {
		t.Fatal("merchant order collision")
	}
	// Even relabelling the broker topic cannot import another shop's event.
	raw, err := json.Marshal(map[string]any{"schema_version": 2, "event_type": "payment.authorized", "event_id": uuid.New(),
		"aggregate_id": first.PaymentID, "occurred_at": time.Now().UTC(), "data": first})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := qr.ApplyEvent(ctx, &sarama.ConsumerMessage{Topic: qr.Topic(), Key: []byte(first.PaymentID.String()), Value: raw}); !errors.Is(err, ErrContract) {
		t.Fatal("accepted relabelled event", err)
	}
	after, _ := qr.Lookup(orderID)
	if after != second {
		t.Fatal("foreign event modified the second order")
	}
}
