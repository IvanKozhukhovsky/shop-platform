//go:build integration

package payments

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	independent "shop-platform/examples/independent-client"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/qrsim"
	"shop-platform/internal/testutil"
)

// Block an already committed create response until the other merchant has
// received its QR code, then lose the reply before the client can persist it.
type lostMerchantReply struct {
	ready   chan struct{}
	release chan struct{}
}

func (l *lostMerchantReply) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || req.Method != "POST" || !strings.HasSuffix(req.URL.Path, "/payments") {
		return resp, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("create returned %d", resp.StatusCode)
	}
	close(l.ready)
	select {
	case <-req.Context().Done():
		return nil, req.Context().Err()
	case <-l.release:
		return nil, io.ErrUnexpectedEOF
	}
}

// This harness owns infrastructure and failure injection. Neither merchant
// imports service internals, reads a platform table or receives PSP keys.
func TestIndependentMerchants(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	brokers := testutil.Kafka(t)
	repo := NewRepository(db, log)
	card := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	qr := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	pairs := []scope.Pair{card, qr}
	save := func(value string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "credential")
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	tokens := map[scope.Pair]string{}
	var grants []map[string]any
	for _, p := range pairs {
		tokens[p] = uuid.NewString()
		grants = append(grants, map[string]any{"application_id": p.ApplicationID, "shop_id": p.ShopID,
			"tokens": []string{tokens[p]}, "permissions": []string{"payments.methods", "payments.create", "payments.read", "payments.capture", "payments.refund"}})
	}
	raw, err := json.Marshal(grants)
	if err != nil {
		t.Fatal(err)
	}
	access, err := scope.Load(save(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	router := chi.NewRouter()
	api := httptest.NewUnstartedServer(router)
	cfg := qrFixture(t, "http://"+api.Listener.Addr().String())
	sim, err := qrsim.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bank := httptest.NewServer(sim)
	defer bank.Close()
	m := qrManifest(t, cfg, bank.URL, qr)
	key := "sk_test_" + uuid.NewString()
	const account = "acct_pilot"
	m.Connections = append(m.Connections, connectionConfig{connectionInfo: connectionInfo{
		Pair: card, ID: uuid.New(), Account: account, Provider: ProviderStripe, Mode: "test", Enabled: true,
		Capabilities: []capability{{Method: "card", Mode: "manual", Minimum: 1, Maximum: 10000, Currencies: []string{"EUR"}}}},
		KeyFile: save(key), WebhookFiles: []string{save("whsec_" + uuid.NewString())}})
	var mu sync.Mutex
	posted := map[string]string{}
	stripe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k, _, _ := r.BasicAuth()
		if k != key {
			w.WriteHeader(403)
			return
		}
		if r.Method == "GET" && r.URL.Path == "/v1/account" {
			_, _ = fmt.Fprintf(w, `{"id":%q}`, account)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		path := r.URL.Path
		if r.Method == "POST" {
			id := r.Header.Get("Idempotency-Key")
			if id == "" || posted[path] != "" {
				t.Error("missing key or duplicate card operation")
				w.WriteHeader(409)
				return
			}
			posted[path] = id
		}
		switch path {
		case "/v1/payment_intents":
			if r.PostFormValue("amount") != "1250" || r.PostFormValue("payment_method") != "pm_card_visa" {
				t.Error("wrong instrument or amount")
			}
			_, _ = io.WriteString(w, `{"id":"pi_store","status":"requires_capture","amount":1250,"amount_capturable":1250,"currency":"eur"}`)
		case "/v1/payment_intents/pi_store/capture":
			_, _ = io.WriteString(w, `{"id":"pi_store","status":"succeeded","amount":1250,"amount_received":1250,"currency":"eur"}`)
		case "/v1/refunds", "/v1/refunds/re_store":
			_, _ = io.WriteString(w, `{"id":"re_store","payment_intent":"pi_store","status":"succeeded","amount":1250,"currency":"eur"}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer stripe.Close()
	registry, manifest, hash, err := loadConnections(ctx, qrConfigFile(t, m), pairs, stripe.URL)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.applyConnections(ctx, manifest, hash, registry); err != nil {
		t.Fatal(err)
	}
	service := NewService(repo, log, testMetrics(), time.Hour, registry)
	NewHandler(service, log, "", "").RegisterScopedRoutes(router, access)
	api.Start()
	defer api.Close()
	delay := lostMerchantReply{ready: make(chan struct{}), release: make(chan struct{})}
	merchant := func(p scope.Pair) independent.Config {
		return independent.Config{BaseURL: api.URL, ApplicationID: p.ApplicationID, ShopID: p.ShopID, Token: tokens[p], JournalPath: filepath.Join(t.TempDir(), "orders.json")}
	}
	open := func(config independent.Config) *independent.Client {
		t.Helper()
		client, err := independent.Open(config)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	first, second := merchant(card), merchant(qr)
	first.HTTPClient = &http.Client{Transport: &delay}
	a, b := open(first), open(second)
	defer b.Close()
	const externalID = "POS-000017"
	x := independent.Checkout{ExternalOrderID: externalID, Key: "checkout-17", MethodID: "card", AmountMinor: 1250, Currency: "EUR", InstrumentToken: "pm_card_visa"}
	y := independent.Checkout{ExternalOrderID: externalID, Key: x.Key, MethodID: "qr", AmountMinor: 1980, Currency: "SGD"}
	done := make(chan error, 1)
	go func() { _, err := a.Create(ctx, x); done <- err }()
	select {
	case <-delay.ready:
	case err := <-done:
		t.Fatalf("card request ended prematurely: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("card request stalled")
	}
	invoice, invoiceErr := b.Create(ctx, y)
	close(delay.release)
	if err := <-done; err == nil {
		t.Fatal("accepted a lost response")
	}
	interrupted, ok := a.Lookup(externalID)
	if !ok || interrupted.PaymentID == uuid.Nil || interrupted.PaymentVersion != 0 {
		t.Fatal("missing durable attempt")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if invoiceErr != nil || invoice.NextAction == nil || invoice.Status != "requires_action" || invoice.PaymentID == interrupted.PaymentID {
		t.Fatalf("invalid QR checkout: %v", invoiceErr)
	}
	for _, check := range []struct {
		pair scope.Pair
		want int
	}{{qr, http.StatusForbidden}, {card, http.StatusNotFound}} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, api.URL+check.pair.Path()+"/payments/"+invoice.PaymentID.String(), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tokens[card])
		res, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != check.want {
			t.Fatalf("cross-store HTTP got %d want %d", res.StatusCode, check.want)
		}
	}
	first.HTTPClient = nil
	a = open(first)
	defer a.Close()
	auth, err := a.Resume(ctx, externalID, x.InstrumentToken)
	if err != nil || auth.PaymentID != interrupted.PaymentID || auth.Status != "authorized" {
		t.Fatalf("recovery: %s %v", auth.Status, err)
	}
	replay, err := a.Create(ctx, x)
	if err != nil || replay != auth {
		t.Fatal("card replay", err)
	}
	settled, err := a.Capture(ctx, externalID)
	if err != nil || settled.Status != "captured" {
		t.Fatal("capture", err)
	}
	if _, err := b.Capture(ctx, externalID); err == nil {
		t.Fatal("automatic method accepted manual capture")
	}
	parts := strings.Split(invoice.NextAction.Payload, ":")
	if len(parts) != 5 || parts[3] != "SGD" || parts[4] != "1980" {
		t.Fatal("wrong QR invoice")
	}
	endpoint := bank.URL + "/v1/payments/" + parts[2]
	paid := qrControl(t, endpoint, cfg.APIKey, "pay?notify=off", 200)
	if paid.Status != qrsim.Paid || paid.PaymentID != invoice.PaymentID {
		t.Fatal("simulator did not settle")
	}
	waiting, err := b.Get(ctx, externalID)
	if err != nil || waiting.Status != "requires_action" {
		t.Fatal("missing callback interpreted as success", err)
	}
	if _, err := db.Exec(ctx, `UPDATE payments.payments SET next_check_at=now() WHERE id=$1`, invoice.PaymentID); err != nil {
		t.Fatal(err)
	}
	if err := service.checkPending(ctx); err != nil {
		t.Fatal(err)
	}
	qrControl(t, endpoint, cfg.APIKey, "notify", 200)
	producer, err := kafka.NewProducer(brokers, log)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	outbox := NewOutboxWorker(repo, producer, "payments.events", log, time.Second, 20)
	defer outbox.Stop()
	// A pass claims only the earliest unsent event per attempt.
	for range 2 {
		outbox.processEvents()
	}
	consumer, err := sarama.NewConsumer(brokers, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	listen := func(c *independent.Client) sarama.PartitionConsumer {
		t.Helper()
		p, err := consumer.ConsumePartition(c.Topic(), 0, sarama.OffsetOldest)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	ac, bc := listen(a), listen(b)
	defer ac.Close()
	defer bc.Close()
	receive := func(stream sarama.PartitionConsumer, c, other *independent.Client, wantAdvance bool) {
		t.Helper()
		select {
		case msg := <-stream.Messages():
			if msg == nil {
				t.Fatal("subscription closed")
			}
			if _, err := other.ApplyEvent(ctx, msg); !errors.Is(err, independent.ErrContract) {
				t.Fatal("foreign topic accepted", err)
			}
			forged := *msg
			forged.Topic = other.Topic()
			if _, err := other.ApplyEvent(ctx, &forged); !errors.Is(err, independent.ErrContract) {
				t.Fatal("foreign event accepted", err)
			}
			advanced, err := c.ApplyEvent(ctx, msg)
			if err != nil || advanced != wantAdvance {
				t.Fatalf("event %d applied %v: %v", msg.Offset, advanced, err)
			}
			if changed, err := c.ApplyEvent(ctx, msg); err != nil || changed {
				t.Fatal("duplicate event", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("payment event not delivered")
		}
	}
	for range 2 {
		receive(ac, a, b, false)
	}
	receive(bc, b, a, false)
	receive(bc, b, a, true)
	if before, ok := b.Lookup(externalID); !ok || before.Status != "captured" || before.PaymentVersion != 2 || before.PaymentID != invoice.PaymentID {
		t.Fatal("QR sale not applied once")
	}
	for i, c := range []*independent.Client{a, b} {
		p := pairs[i]
		o, err := c.Refund(ctx, externalID)
		if err != nil || o.Status != "refunded" || o.PaymentVersion != 3 || o.ShopID != p.ShopID {
			t.Fatalf("refund %d: %s %v", i, o.Status, err)
		}
		if duplicate, err := c.Refund(ctx, externalID); err != nil || duplicate != o {
			t.Fatal("refund replay", err)
		}
		if current, err := c.Get(ctx, externalID); err != nil || current != o {
			t.Fatal("client and Payments disagree", err)
		}
		var operations, events int
		err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM payments.idempotency_keys WHERE payment_id=$1 AND response_status=200),
          (SELECT count(*) FROM payments.outbox WHERE aggregate_id=$1 AND application_id=$2 AND shop_id=$3)`, o.PaymentID, p.ApplicationID, p.ShopID).Scan(&operations, &events)
		if err != nil || operations != 3-i || events != 3 {
			t.Fatalf("merchant %d: operations %d events %d %v", i, operations, events, err)
		}
		report, err := service.supportReport(ctx, p, uuid.New(), "", o.PaymentID, uuid.Nil)
		if err != nil || len(report.Cases) != 1 || report.Cases[0].Finding != "matched" {
			t.Fatalf("merchant %d: provider ledger mismatch %v", i, err)
		}
	}
	outbox.processEvents()
	receive(ac, a, b, false)
	receive(bc, b, a, false)
	for i, client := range []*independent.Client{a, b} {
		persisted, ok := client.Lookup(externalID)
		if !ok || persisted.Status != "refunded" || persisted.PaymentVersion != 3 {
			t.Fatal("missing local refund")
		}
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
		restarted := open([]independent.Config{first, second}[i])
		if current, found := restarted.Lookup(externalID); !found || current != persisted {
			t.Fatal("journal lost a completed operation across restart")
		}
		if err := restarted.Close(); err != nil {
			t.Fatal(err)
		}
	}
	remote := qrControl(t, endpoint, cfg.APIKey, "notify", 200)
	if remote.Status != qrsim.Refunded || remote.RefundID == uuid.Nil {
		t.Fatal("missing QR refund")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(posted) != 3 {
		t.Fatal("unexpected number of card operations")
	}
}
