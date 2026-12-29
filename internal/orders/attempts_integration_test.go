//go:build integration

package orders

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

type attemptClient struct {
	selection func()
	execute   func(*Order) (paymentResult, error)
	read      func(*Order) (paymentv2.Payment, error)
}

func (c *attemptClient) Methods(ctx context.Context, q paymentv2.MethodQuery) (paymentv2.Methods, error) {
	if c.selection != nil {
		c.selection()
	}
	if q.MethodID == "" {
		q.MethodID = "wallet"
	}
	return paymentv2.Methods{Pair: scope.FromContext(ctx), Currency: q.Currency, AmountMinor: q.AmountMinor,
		Methods: []paymentv2.Method{{MethodID: q.MethodID, CaptureMode: "automatic"}}}, nil
}

func (c *attemptClient) Execute(_ context.Context, o *Order) (paymentResult, error) {
	return c.execute(o)
}
func (c *attemptClient) Read(_ context.Context, o *Order) (paymentv2.Payment, error) {
	return c.read(o)
}

func attemptResult(o *Order, op, status, outcome string) paymentResult {
	operationID := uuid.New()
	if o.operation == op && (o.PaymentStatus == "requires_action" || o.PaymentStatus == "processing") {
		operationID = o.operationID
	}
	d := paymentv2.Data{Pair: o.Pair, ExternalOrderID: o.ID.String(), PaymentID: o.LatestPaymentID,
		PaymentVersion: o.paymentVersion + 1, OperationID: operationID, Operation: op, Status: status, OperationStatus: outcome,
		MethodID: o.MethodID, CaptureMode: o.CaptureMode, AmountMinor: o.TotalCents, Currency: o.Currency}
	if outcome == "declined" {
		d.Reason = "provider_declined"
	}
	return paymentResult{snapshot: &paymentv2.Payment{Data: d}}
}

func TestAttemptLifecycle(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), p)
	log := zap.NewNop()
	repo := NewScopedRepository(pool, log, []scope.Pair{p})
	product, user := uuid.New(), uuid.New()
	catalog := &storeCatalog{eurProduct: product, price: 20}
	counter := func() prometheus.Counter { return prometheus.NewCounter(prometheus.CounterOpts{Name: "test"}) }
	metrics := &Metrics{ordersCreatedTotal: counter(), ordersFailedTotal: counter(), ordersConfirmedTotal: counter(), ordersCancelledTotal: counter()}
	newService := func(client *attemptClient) *Service {
		s := NewService(repo, log, metrics, client, catalog, "EUR")
		s.SetReservationTTL(10 * time.Minute)
		return s
	}
	load := func(id uuid.UUID) *Order {
		t.Helper()
		o, err := repo.getOwnedOrder(ctx, id, user)
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	reserve := func(s *Service, when time.Time) *Order {
		t.Helper()
		req := &CreateOrderRequest{Items: []OrderItemRequest{{ProductID: product, Qty: 2}}, MethodID: "qr"}
		o, err := s.CreateOrder(ctx, user, req)
		if err != nil {
			t.Fatal(err)
		}
		e, err := kafka.NewEvent("inventory.reserved", o.ID.String(), map[string]any{
			"application_id": p.ApplicationID, "shop_id": p.ShopID, "order_id": o.ID, "reservations": req.Items}, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic = "inventory.events"
		e.OccurredAt = when
		for range 2 {
			if err := s.HandleEvent(ctx, e); err != nil {
				t.Fatal(err)
			}
			e.OccurredAt = time.Now()
		}
		return load(o.ID)
	}
	expire := func(id uuid.UUID) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE orders.orders SET reservation_expires_at=now()-interval '1 second',
			expiry_check_at=now() WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
	}
	checkEvents := func(id uuid.UUID, want int) {
		t.Helper()
		var released, confirmed int
		err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE event_type IN ('order.cancelled','order.failed')),
			count(*) FILTER (WHERE event_type='order.confirmed') FROM orders.outbox WHERE payload->>'order_id'=$1`, id.String()).Scan(&released, &confirmed)
		if err != nil || released != want || confirmed != 0 {
			t.Fatalf("releases %d, confirmations %d, error %v", released, confirmed, err)
		}
	}
	t.Run("concurrent replacement and abandonment", func(t *testing.T) {
		client := &attemptClient{}
		var commands []string
		var mu sync.Mutex
		client.execute = func(o *Order) (paymentResult, error) {
			mu.Lock()
			defer mu.Unlock()
			commands = append(commands, o.paymentKey(o.command))
			switch o.command {
			case authorize:
				if o.attemptNo == 1 {
					return attemptResult(o, create, "failed", "declined"), nil
				}
				return attemptResult(o, create, "requires_action", "pending"), nil
			case void:
				return attemptResult(o, void, "voided", "succeeded"), nil
			default:
				t.Error("unexpected payment command")
				return paymentResult{}, ErrPaymentUnavailable
			}
		}
		s := newService(client)
		when := time.Now().Add(-2 * time.Minute).Truncate(time.Microsecond)
		o := reserve(s, when)
		if !o.ToResponse().CanRetry || !o.ReservationExpiresAt.Equal(when.Add(10*time.Minute)) {
			t.Fatal("wrong retry window")
		}
		checkEvents(o.ID, 0)
		req := PaymentAttemptRequest{MethodID: "wallet", InstrumentToken: "wallet_ref", IdempotencyKey: "next"}
		if _, err := s.RetryPayment(ctx, o.ID, uuid.New(), &req); !errors.Is(err, ErrOrderNotFound) {
			t.Fatal("foreign owner reached retry", err)
		}
		quote, err := s.PaymentMethods(context.WithValue(ctx, ownerKey{}, user), &PaymentMethodsRequest{OrderID: o.ID})
		if err != nil || quote.AmountMinor != o.TotalCents {
			t.Fatal("retry lost existing basket", err)
		}
		var barrier sync.WaitGroup
		barrier.Add(2)
		client.selection = func() { barrier.Done(); barrier.Wait() }
		type result struct {
			req PaymentAttemptRequest
			err error
		}
		results := make(chan result, 2)
		for _, key := range []string{"first", "second"} {
			input := req
			input.IdempotencyKey = key
			go func() {
				_, err := s.RetryPayment(ctx, o.ID, user, &input)
				results <- result{input, err}
			}()
		}
		winner, loser := <-results, <-results
		if winner.err != nil {
			winner, loser = loser, winner
		}
		if winner.err != nil || !errors.Is(loser.err, ErrAttemptConflict) {
			t.Fatalf("winner %v loser %v", winner.err, loser.err)
		}
		client.selection = nil
		current, err := s.RetryPayment(ctx, o.ID, user, &winner.req)
		if err != nil || current.LatestPaymentID == o.LatestPaymentID || current.canRetry() ||
			!current.ReservationExpiresAt.Equal(o.ReservationExpiresAt) || len(commands) != 2 || commands[0] == commands[1] {
			t.Fatal("replay changed attempt or deadline", err)
		}
		winner.req.InstrumentToken = "other_ref"
		if _, err := s.RetryPayment(ctx, o.ID, user, &winner.req); !errors.Is(err, ErrAttemptConflict) {
			t.Fatal("accepted changed retry body", err)
		}
		var count, active int
		err = pool.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE active) FROM orders.payment_attempts WHERE order_id=$1`, o.ID).Scan(&count, &active)
		if err != nil || count != 2 || active != 1 {
			t.Fatalf("attempts %d active %d err %v", count, active, err)
		}
		late := attemptResult(o, create, "captured", "succeeded").snapshot.Data
		e, err := kafka.NewEvent("payment.captured", o.LatestPaymentID.String(), late, "")
		if err != nil {
			t.Fatal(err)
		}
		e.SchemaVersion, e.Topic = 2, p.Topic("payments.events")
		if err := s.HandleEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
		if got := load(o.ID); got.LatestPaymentID != current.LatestPaymentID || got.PaymentStatus != "requires_action" {
			t.Fatal("old result changed active attempt")
		}
		expire(o.ID)
		for range 2 {
			if err := newService(client).ProcessDuePayments(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if len(commands) != 3 || load(o.ID).Status != OrderStatusCancelled {
			t.Fatal("abandoned payment not voided exactly once")
		}
		checkEvents(o.ID, 1)
	})
	t.Run("expired inventory delivery", func(t *testing.T) {
		s := newService(&attemptClient{})
		o := reserve(s, time.Now().Add(-time.Hour))
		if o.LatestPaymentID != uuid.Nil || o.Status != OrderStatusCancelled {
			t.Fatal("late reservation initiated payment")
		}
		checkEvents(o.ID, 1)
	})
	t.Run("lost response and late success", func(t *testing.T) {
		calls, reads := 0, 0
		client := &attemptClient{}
		client.execute = func(o *Order) (paymentResult, error) {
			calls++
			if o.command == authorize {
				return paymentResult{}, ErrPaymentUnavailable
			}
			if o.command != refund {
				t.Fatal("late settlement must only be refunded")
			}
			if calls == 2 {
				return attemptResult(o, refund, "captured", "declined"), nil
			}
			return attemptResult(o, refund, "refunded", "succeeded"), nil
		}
		client.read = func(o *Order) (paymentv2.Payment, error) {
			reads++
			if reads == 1 {
				return paymentv2.Payment{}, ErrPaymentUnavailable
			}
			return *attemptResult(o, create, "captured", "succeeded").snapshot, nil
		}
		s := newService(client)
		o := reserve(s, time.Now())
		if o.canRetry() || o.command != authorize {
			t.Fatal("timeout opened another attempt")
		}
		expire(o.ID)
		if err := s.ProcessDuePayments(ctx); err == nil || !load(o.ID).needsReview {
			t.Fatal("ambiguous payment not marked for review")
		}
		checkEvents(o.ID, 0)
		expire(o.ID)
		if err := newService(client).ProcessDuePayments(ctx); err != nil {
			t.Fatal(err)
		}
		o = load(o.ID)
		if !o.needsReview || o.Status != OrderStatusPending || o.PaymentStatus != "captured" || calls != 2 {
			t.Fatal("lost failed compensation")
		}
		checkEvents(o.ID, 0)
		if err := s.CancelOrder(ctx, o.ID, user); err != nil {
			t.Fatal(err)
		}
		if calls != 3 || reads != 2 || load(o.ID).needsReview {
			t.Fatal("compensation was not resolved")
		}
		checkEvents(o.ID, 1)
	})
	t.Run("restart polls before repeating a lost command", func(t *testing.T) {
		calls, reads := 0, 0
		client := &attemptClient{}
		client.execute = func(o *Order) (paymentResult, error) {
			calls++
			return paymentResult{}, ErrPaymentUnavailable
		}
		client.read = func(o *Order) (paymentv2.Payment, error) {
			reads++
			return *attemptResult(o, create, "failed", "declined").snapshot, nil
		}
		s := newService(client)
		o := reserve(s, time.Now())
		if o.canRetry() {
			t.Fatal("retry before reconciliation")
		}
		if _, err := pool.Exec(ctx, `UPDATE orders.orders SET command_at=now() WHERE id=$1`, o.ID); err != nil {
			t.Fatal(err)
		}
		if err := newService(client).ProcessDuePayments(ctx); err != nil {
			t.Fatal(err)
		}
		if !load(o.ID).canRetry() || calls != 1 || reads != 1 {
			t.Fatal("worker resent instead of reconciling")
		}
		checkEvents(o.ID, 0)
		expire(o.ID)
		if err := s.ProcessDuePayments(ctx); err != nil {
			t.Fatal(err)
		}
		checkEvents(o.ID, 1)
	})
	t.Run("deadline wins before HTTP reply", func(t *testing.T) {
		client := &attemptClient{}
		client.execute = func(o *Order) (paymentResult, error) {
			if o.command == authorize {
				expire(o.ID)
				return attemptResult(o, create, "captured", "succeeded"), nil
			}
			if o.command != refund {
				t.Fatal("unexpected monetary action")
			}
			return attemptResult(o, refund, "refunded", "succeeded"), nil
		}
		o := reserve(newService(client), time.Now())
		if o.Status != OrderStatusCancelled || o.PaymentStatus != "refunded" {
			t.Fatal("late success confirmed order")
		}
		checkEvents(o.ID, 1)
	})
	rollback, err := os.ReadFile("../../infra/sql/orders/007_reservation_attempts.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(rollback)); err == nil {
		t.Fatal("dropped retry history")
	}
}
