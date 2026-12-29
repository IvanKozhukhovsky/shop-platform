//go:build integration

package orders

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/testutil"
)

type mockPaymentClient struct {
	mu     sync.Mutex
	calls  []Order
	result paymentResult
	err    error
}

func (m *mockPaymentClient) Execute(_ context.Context, order *Order) (paymentResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, *order)
	return m.result, m.err
}

type fixedCatalog struct{}

func (fixedCatalog) GetProductPrice(context.Context, uuid.UUID) (int, error) { return 125, nil }

func TestOrderPaymentFlow(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	ctx := t.Context()
	log := zaptest.NewLogger(t)
	repo := NewRepository(pool, log)
	metrics := NewMetrics()
	userID := uuid.New()
	for _, testcase := range []struct {
		status          OrderStatus
		command, result string
	}{
		{OrderStatusPending, void, "voided"},
		{OrderStatusConfirmed, refund, "refunded"},
	} {
		t.Run("cancel_"+string(testcase.status), func(t *testing.T) {
			id, paymentID := uuid.New(), uuid.New()
			_, err := pool.Exec(ctx, `INSERT INTO orders.orders (id,user_id,status,total_cents,latest_payment_id) VALUES ($1,$2,$3,100,$4)`,
				id, userID, testcase.status, paymentID)
			if err != nil {
				t.Fatal(err)
			}
			client := &mockPaymentClient{result: paymentResult{Status: testcase.result}}
			svc := NewService(repo, log, metrics, client, nil, "USD")
			if err := svc.CancelOrder(ctx, id, uuid.New()); !errors.Is(err, ErrOrderNotFound) {
				t.Fatalf("foreign cancellation: %v", err)
			}
			for range 2 {
				if err := svc.CancelOrder(ctx, id, userID); err != nil {
					t.Fatal(err)
				}
			}
			if len(client.calls) != 1 || client.calls[0].command != testcase.command || client.calls[0].LatestPaymentID != paymentID {
				t.Fatalf("expected one %s for %s", testcase.command, paymentID)
			}
			order, err := svc.GetOrder(ctx, id, userID)
			if err != nil || order.Status != OrderStatusCancelled {
				t.Fatalf("not cancelled: %v", err)
			}
		})
	}

	client := &mockPaymentClient{err: errors.New("timeout")}
	svc := NewService(repo, log, metrics, client, fixedCatalog{}, "EUR")
	req := &CreateOrderRequest{
		Items:    []OrderItemRequest{{ProductID: uuid.New(), Qty: 2}},
		Currency: "EUR", PaymentMethod: "pm_test",
	}
	order, err := svc.CreateOrder(ctx, userID, req)
	if err != nil {
		t.Fatal(err)
	}
	id := order.ID
	if _, err := svc.GetOrder(ctx, id, uuid.New()); !errors.Is(err, ErrOrderNotFound) {
		t.Fatalf("foreign read: %v", err)
	}

	records, err := repo.GetUnprocessedOutboxRecords(ctx, 10)
	if err != nil || len(records) == 0 || records[len(records)-1].EventID == uuid.Nil {
		t.Fatalf("unexpected outbox: %v", err)
	}
	if records[len(records)-1].EventType != "order.created" || strings.Contains(string(records[len(records)-1].Payload), "pm_test") {
		t.Fatal("token leaked in outbox")
	}
	reserved, err := kafka.NewEvent("inventory.reserved", id.String(), map[string]any{"order_id": id, "reservations": req.Items}, "")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := svc.HandleEvent(ctx, reserved); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if len(client.calls) != 1 {
		t.Fatalf("authorize requested %d times", len(client.calls))
	}
	sent := client.calls[0]
	if sent.command != authorize || sent.paymentMethod != "pm_test" || sent.TotalCents != 250 || sent.Currency != "EUR" || sent.LatestPaymentID == uuid.Nil {
		t.Fatal("invalid authorization request")
	}
	paymentID := sent.LatestPaymentID
	// Recover the command left by a lost reply as a restarted worker would.
	if _, err := pool.Exec(ctx, `UPDATE orders SET command_at=now() WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	due, err := repo.dueCommands(ctx)
	if err != nil || len(due) != 1 || due[0] != id {
		t.Fatalf("expected retry: %v", err)
	}
	client.err = nil
	client.result = paymentResult{accepted: true, Status: "requires_action", ClientSecret: "private", NextActionURL: "https://example.org/action"}
	if err := svc.dispatch(ctx, id); err != nil {
		t.Fatal(err)
	}
	if len(client.calls) != 2 || client.calls[1].LatestPaymentID != paymentID {
		t.Fatal("payment changed on retry")
	}
	order, err = svc.GetOrder(ctx, id, userID)
	if err != nil || order.paymentMethod != "" || order.ToResponse().ClientSecret != "private" {
		t.Fatalf("incomplete challenge: %v", err)
	}

	send := func(kind string, data paymentResult) {
		t.Helper()
		event, err := kafka.NewEvent("payment."+kind, data.PaymentID.String(), data, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.HandleEvent(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	payload := paymentResult{PaymentID: paymentID, OrderID: id, AmountCents: 250, Currency: "EUR", Status: "authorized"}
	for _, mutate := range []func(*paymentResult){
		func(d *paymentResult) { d.OrderID = uuid.New() },
		func(d *paymentResult) { d.PaymentID = uuid.New() },
		func(d *paymentResult) { d.Currency = "USD" },
		func(d *paymentResult) { d.AmountCents = 1 },
		func(d *paymentResult) { d.Status = "captured" },
	} {
		foreign := payload
		mutate(&foreign)
		send("authorized", foreign)
	}
	if len(client.calls) != 2 {
		t.Fatal("foreign event triggered payment")
	}

	client.result = paymentResult{Status: "processing", accepted: true}
	send("authorized", payload)
	send("authorized", payload)
	if len(client.calls) != 3 || client.calls[2].command != capture {
		t.Fatal("expected exactly one capture")
	}
	payload.Status = "captured"
	send("captured", payload)
	send("captured", payload)
	payload.Status = "failed"
	send("failed", payload)
	order, err = svc.GetOrder(ctx, id, userID)
	if err != nil || order.Status != OrderStatusConfirmed || order.clientSecret != "" {
		t.Fatalf("confirmation failed: %v", err)
	}
	var data []byte
	if err := pool.QueryRow(ctx, `SELECT payload FROM orders.outbox WHERE event_type='order.confirmed' AND payload->>'order_id'=$1`, id.String()).Scan(&data); err != nil {
		t.Fatal(err)
	}
	var confirmed struct {
		Total    int    `json:"total_cents"`
		Currency string `json:"currency"`
	}
	if err := json.Unmarshal(data, &confirmed); err != nil || confirmed.Total != 250 || confirmed.Currency != "EUR" || strings.Contains(string(data), "private") {
		t.Fatalf("invalid confirmation: %v", err)
	}
	// A refund failure can arrive on Kafka before its HTTP acknowledgement.
	attempt, err := svc.update(ctx, id, func(o *Order) error { return o.requestCancellation() })
	if err != nil {
		t.Fatal(err)
	}
	payload.Status = "captured"
	payload.OperationKeySHA256 = idempotency.HashKey(attempt.paymentKey(refund))
	send("refund_failed", payload)
	client.result = paymentResult{accepted: true, Status: "refund_pending"}
	after, err := svc.update(ctx, id, func(o *Order) error { return o.applyResponse(attempt, client.result) })
	if err != nil || after.CancellationPending || after.Status != OrderStatusConfirmed || after.command != "" {
		t.Fatalf("early refund failure lost: %v", err)
	}
	if err := svc.CancelOrder(ctx, id, userID); !errors.Is(err, ErrCancellationPending) {
		t.Fatalf("unexpected cancel result: %v", err)
	}
	payload.Status = "captured"
	payload.OperationKeySHA256 = idempotency.HashKey(client.calls[3].paymentKey(refund))
	send("refund_failed", payload)
	order, err = svc.GetOrder(ctx, id, userID)
	if err != nil || order.CancellationPending || order.Status != OrderStatusConfirmed {
		t.Fatalf("refund failure lost: %v", err)
	}
	if err := svc.CancelOrder(ctx, id, userID); !errors.Is(err, ErrCancellationPending) {
		t.Fatalf("unexpected retry: %v", err)
	}
	send("refund_failed", payload) // stale outcome of the preceding refund
	payload.Status = "refunded"
	payload.OperationKeySHA256 = idempotency.HashKey(client.calls[4].paymentKey(refund))
	send("refunded", payload)
	payload.Status = "captured"
	send("captured", payload)
	order, err = svc.GetOrder(ctx, id, userID)
	if err != nil || order.Status != OrderStatusCancelled {
		t.Fatalf("refund failed: %v", err)
	}
	var events int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM orders.outbox WHERE payload->>'order_id'=$1`, id.String()).Scan(&events); err != nil || events != 3 {
		t.Fatalf("expected created, confirmed, cancelled, got %d: %v", events, err)
	}
	t.Run("checkout_idempotency", func(t *testing.T) {
		router := chi.NewRouter()
		NewHandler(svc, log, metrics).RegisterRoutes(router, "gateway")
		key := "checkout-secret-key"
		request := func(owner uuid.UUID, key string, req *CreateOrderRequest, want int) uuid.UUID {
			body, err := json.Marshal(req)
			if err != nil {
				t.Error(err)
				return uuid.Nil
			}
			r := httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(string(body)))
			r.Header.Set("X-User-ID", owner.String())
			r.Header.Set("X-Service-Token", "gateway")
			if key != "" {
				r.Header.Set("Idempotency-Key", key)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			if w.Code != want {
				t.Errorf("checkout status %d, want %d", w.Code, want)
			}
			if strings.Contains(w.Body.String(), "pm_test") || strings.Contains(w.Body.String(), "private") {
				t.Error("sensitive checkout response")
			}
			if w.Code != http.StatusCreated {
				return uuid.Nil
			}
			var out OrderResponse
			if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
				t.Error(err)
			}
			return out.ID
		}
		start := make(chan struct{})
		ids := make(chan uuid.UUID, 6)
		for range cap(ids) {
			go func() { <-start; ids <- request(userID, key, req, http.StatusCreated) }()
		}
		close(start)
		checkoutID := <-ids
		for i := 1; i < cap(ids); i++ {
			if <-ids != checkoutID {
				t.Error("concurrent request created another order")
			}
		}
		if checkoutID == uuid.Nil {
			t.Fatal("missing checkout")
		}
		var count int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM orders.outbox WHERE payload->>'order_id'=$1 AND event_type='order.created'`, checkoutID.String()).Scan(&count); err != nil || count != 1 {
			t.Fatalf("order.created count %d: %v", count, err)
		}
		if _, err := pool.Exec(ctx, `UPDATE orders SET payment_status='requires_action', client_secret='private', next_action_url='https://example.org/private' WHERE id=$1`, checkoutID); err != nil {
			t.Fatal(err)
		}
		equivalent := *req
		equivalent.Currency = ""
		if got := request(userID, key, &equivalent, http.StatusCreated); got != checkoutID {
			t.Fatal("retry lost the order")
		}
		for _, change := range []func(*CreateOrderRequest){
			func(r *CreateOrderRequest) { r.Currency = "USD" },
			func(r *CreateOrderRequest) { r.PaymentMethod = "pm_other" },
			func(r *CreateOrderRequest) { r.Items = []OrderItemRequest{{ProductID: req.Items[0].ProductID, Qty: 3}} },
		} {
			next := *req
			change(&next)
			request(userID, key, &next, http.StatusConflict)
		}
		if request(uuid.New(), key, req, http.StatusCreated) == checkoutID {
			t.Fatal("key crossed owner boundary")
		}
		first := request(userID, "", req, http.StatusCreated)
		if first == request(userID, "", req, http.StatusCreated) {
			t.Fatal("unkeyed orders must stay distinct")
		}
	})
}
