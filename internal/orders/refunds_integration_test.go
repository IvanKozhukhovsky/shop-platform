//go:build integration

package orders

import (
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestOrderRefunds(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), p)
	log := zap.NewNop()
	repo := NewScopedRepository(pool, log, []scope.Pair{p})
	user := uuid.New()
	counter := func() prometheus.Counter { return prometheus.NewCounter(prometheus.CounterOpts{Name: "test"}) }
	metrics := &Metrics{ordersConfirmedTotal: counter(), ordersCancelledTotal: counter()}
	client := &attemptClient{}
	s := NewService(repo, log, metrics, client, nil, "EUR")
	load := func(t *testing.T, id uuid.UUID) *Order {
		t.Helper()
		o, err := repo.getOwnedOrder(ctx, id, user)
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	sale := func(t *testing.T) *Order {
		t.Helper()
		id := uuid.New()
		_, err := pool.Exec(ctx, `INSERT INTO orders.orders
			(id,user_id,application_id,shop_id,total_cents,currency,status,payment_status,
			latest_payment_id,payment_version,payment_operation_id,payment_operation,sale_confirmed_at)
			VALUES ($1,$2,$3,$4,2500,'EUR','confirmed','captured',gen_random_uuid(),2,gen_random_uuid(),'capture',now())`,
			id, user, p.ApplicationID, p.ShopID)
		if err != nil {
			t.Fatal(err)
		}
		*client = attemptClient{} // No calls to Payments unless a test explicitly expects one.
		return load(t, id)
	}
	snapshot := func(o *Order, operation uuid.UUID, version int64, outcome string, part, settled int) paymentv2.Payment {
		status := "captured"
		switch {
		case outcome == "pending":
			status = "refund_pending"
		case outcome == "succeeded" && (settled == o.TotalCents || part == 0):
			status = "refunded"
		}
		result := attemptResult(o, refund, status, outcome).snapshot
		result.Data.OperationID, result.Data.PaymentVersion = operation, version
		result.Data.RefundAmountMinor, result.Data.RefundedAmountMinor = part, settled
		return *result
	}
	event := func(t *testing.T, v paymentv2.Payment) *kafka.Event {
		t.Helper()
		kind := "payment." + v.Data.Status
		if v.Data.Status == "captured" {
			kind = "payment.partially_refunded"
			if v.Data.OperationStatus == "declined" {
				kind = "payment.refund_failed"
			}
		}
		e, err := kafka.NewEvent(kind, v.Data.PaymentID.String(), v.Data, "")
		if err != nil {
			t.Fatal(err)
		}
		e.SchemaVersion, e.Topic = 2, p.Topic("payments.events")
		return e
	}
	apply := func(t *testing.T, v paymentv2.Payment) {
		t.Helper()
		e := event(t, v)
		for range 2 {
			if err := s.HandleEvent(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(t *testing.T, id uuid.UUID, status OrderStatus, settled, held, available int) {
		t.Helper()
		o := load(t, id).ToResponse()
		if o.Status != string(status) || o.RefundedAmountMinor != settled || o.PendingRefundAmountMinor != held ||
			o.RefundableAmountMinor != available || o.TotalCents != 2500 || o.Currency != "EUR" {
			t.Fatalf("unexpected order balance %+v", o)
		}
	}
	outbox := func(t *testing.T, o *Order, kind string, version, refunded, count int) {
		t.Helper()
		var total, matching int
		err := pool.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE
			payload->>'payment_id'=$3 AND (payload->>'payment_version')::bigint=$4
			AND (payload->>'refunded_amount_minor')::int=$5 AND payload->>'currency'='EUR'
			AND payload->>'total_cents'='2500' AND payload->>'confirmed_at' IS NOT NULL)
			FROM orders.outbox WHERE payload->>'order_id'=$1 AND event_type=$2`,
			o.ID.String(), kind, o.LatestPaymentID.String(), version, refunded).Scan(&total, &matching)
		if err != nil || total != count || matching != count {
			t.Fatalf("%s: %d events, %d matching, want %d: %v", kind, total, matching, count, err)
		}
	}

	t.Run("only successful operations reduce the sale", func(t *testing.T) {
		o := sale(t)
		op := uuid.New()
		apply(t, snapshot(o, op, 3, "pending", 1000, 0))
		check(t, o.ID, OrderStatusConfirmed, 0, 1000, 1500)
		// Adjacent events have to complete this operation with its original amount.
		for _, v := range []paymentv2.Payment{
			snapshot(o, uuid.New(), 4, "succeeded", 1000, 1000),
			snapshot(o, op, 4, "succeeded", 1001, 1001),
			snapshot(o, op, 4, "succeeded", 1000, 1100),
		} {
			if err := s.HandleEvent(ctx, event(t, v)); !errors.Is(err, errRefundSnapshot) {
				t.Fatalf("inconsistent snapshot: %v", err)
			}
		}
		apply(t, snapshot(o, op, 4, "declined", 1000, 0))
		check(t, o.ID, OrderStatusConfirmed, 0, 0, 2500)
		outbox(t, o, "order.partially_refunded", 0, 0, 0)

		success := snapshot(o, uuid.New(), 5, "succeeded", 1000, 1000)
		apply(t, success)
		apply(t, success) // Same financial result under a different event ID.
		apply(t, snapshot(o, op, 3, "pending", 1000, 0))
		check(t, o.ID, OrderStatusConfirmed, 1000, 0, 1500)
		outbox(t, o, "order.partially_refunded", 5, 1000, 1)
		apply(t, snapshot(o, uuid.New(), 6, "succeeded", 1500, 2500))
		check(t, o.ID, OrderStatusConfirmed, 2500, 0, 0)
		outbox(t, o, "order.refunded", 6, 2500, 1)
		outbox(t, o, "order.cancelled", 0, 0, 0)
		if err := s.CancelOrder(ctx, o.ID, user); err != nil {
			t.Fatal(err)
		}
		outbox(t, o, "order.cancelled", 6, 2500, 1)
	})

	t.Run("pending partial races cancellation and misses its final notification", func(t *testing.T) {
		o := sale(t)
		op := uuid.New()
		apply(t, snapshot(o, op, 3, "pending", 1000, 0))
		if err := s.CancelOrder(ctx, o.ID, user); !errors.Is(err, ErrCancellationPending) {
			t.Fatal(err)
		}
		client.read = func(current *Order) (paymentv2.Payment, error) {
			if current.ID != o.ID || current.operationID != op {
				t.Fatal("wrong operation read")
			}
			return snapshot(o, op, 4, "succeeded", 1000, 1000), nil
		}
		calls := 0
		client.execute = func(sent *Order) (paymentResult, error) {
			calls++
			if sent.command != refund || sent.ID != o.ID || sent.ToResponse().RefundableAmountMinor != 1500 {
				t.Fatal("attempted to refund more than the available remainder")
			}
			v := snapshot(o, uuid.New(), 5, "succeeded", 1500, 2500)
			return paymentResult{snapshot: &v}, nil
		}
		for range 2 {
			if err := s.ProcessDuePayments(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 1 {
			t.Fatalf("%d refund commands", calls)
		}
		check(t, o.ID, OrderStatusCancelled, 2500, 0, 0)
		outbox(t, o, "order.partially_refunded", 4, 1000, 1)
		outbox(t, o, "order.cancelled", 5, 2500, 1)
	})

	t.Run("authenticated gap recovers a missed capture", func(t *testing.T) {
		o := sale(t)
		if _, err := pool.Exec(ctx, `UPDATE orders.orders SET status='pending',payment_version=1,
			payment_operation='create',payment_status='authorized',payment_command='capture',sale_confirmed_at=NULL
			WHERE id=$1`, o.ID); err != nil {
			t.Fatal(err)
		}
		v := snapshot(o, uuid.New(), 3, "succeeded", 1000, 1000)
		reads := 0
		client.read = func(*Order) (paymentv2.Payment, error) {
			reads++
			return snapshot(o, uuid.New(), 5, "declined", 500, 1000), nil
		}
		apply(t, v)
		if reads != 1 {
			t.Fatalf("%d reads", reads)
		}
		check(t, o.ID, OrderStatusConfirmed, 1000, 0, 1500)
		outbox(t, o, "order.confirmed", 5, 1000, 1)
		outbox(t, o, "order.partially_refunded", 0, 0, 0)
	})

	t.Run("HTTP final arrives after Kafka pending and decline allows a new cancellation", func(t *testing.T) {
		o := sale(t)
		apply(t, snapshot(o, uuid.New(), 3, "succeeded", 1000, 1000))
		op := uuid.New()
		var key string
		client.execute = func(sent *Order) (paymentResult, error) {
			key = sent.paymentKey(refund)
			apply(t, snapshot(o, op, 4, "pending", 1500, 1000))
			v := snapshot(o, op, 5, "declined", 1500, 1000)
			return paymentResult{snapshot: &v}, nil
		}
		if err := s.CancelOrder(ctx, o.ID, user); !errors.Is(err, ErrCancellationDeclined) {
			t.Fatal(err)
		}
		check(t, o.ID, OrderStatusConfirmed, 1000, 0, 1500)
		client.execute = func(sent *Order) (paymentResult, error) {
			if key == "" || key == sent.paymentKey(refund) {
				t.Fatal("reused declined command")
			}
			v := snapshot(o, uuid.New(), 6, "succeeded", 1500, 2500)
			return paymentResult{snapshot: &v}, nil
		}
		if err := s.CancelOrder(ctx, o.ID, user); err != nil {
			t.Fatal(err)
		}
		check(t, o.ID, OrderStatusCancelled, 2500, 0, 0)
	})

	t.Run("legacy full refund has no explicit amount", func(t *testing.T) {
		o := sale(t)
		apply(t, snapshot(o, uuid.New(), 3, "succeeded", 0, 0))
		check(t, o.ID, OrderStatusConfirmed, 2500, 0, 0)
		outbox(t, o, "order.refunded", 3, 2500, 1)
	})
}

func TestOrderRefundProjectionMigration(t *testing.T) {
	ctx := t.Context()
	pool := testutil.EmptyPostgres(t, "orders")
	testutil.Migrate(t, pool, "orders", 0, 8)
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id := uuid.New()
	_, err := pool.Exec(ctx, `INSERT INTO orders.orders(id,user_id,application_id,shop_id,status,total_cents,
		payment_status,cancellation_pending,latest_payment_id,payment_operation,payment_operation_id,payment_version)
		VALUES($1,gen_random_uuid(),$2,$3,'confirmed',2500,'refund_pending',true,gen_random_uuid(),'refund',gen_random_uuid(),3)`,
		id, p.ApplicationID, p.ShopID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO orders.outbox(application_id,shop_id,aggregate,event_type,payload,created_at)
		SELECT application_id,shop_id,id::text,'order.confirmed',
		jsonb_build_object('application_id',application_id,'shop_id',shop_id,'order_id',id),'2025-04-01 00:00:00Z'
		FROM orders.orders WHERE id=$1`, id)
	if err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "orders", 8, 9)
	o, err := scanOrder(pool.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders.orders WHERE id=$1`, id))
	if err != nil || !o.pendingRefundOwned || o.PendingRefundAmountMinor != 2500 || o.ToResponse().RefundableAmountMinor != 0 ||
		o.saleConfirmedAt.UTC().Format("2006-01-02") != "2025-04-01" {
		t.Fatal("lost historical full refund or confirmation date", err)
	}
	down, err := os.ReadFile("../../infra/sql/orders/009_refund_projection.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("removed a live pending refund")
	}
	if _, err := pool.Exec(ctx, `UPDATE orders.orders SET status='cancelled',payment_status='refunded',cancellation_pending=false,
		pending_refund_amount_minor=0,refunded_amount_minor=2500,pending_refund_owned=false WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "orders", 8, 9)
	o, err = scanOrder(pool.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders.orders WHERE id=$1`, id))
	if err != nil || o.RefundedAmountMinor != 2500 || o.PendingRefundAmountMinor != 0 {
		t.Fatal("lost historical completed refund", err)
	}
}
