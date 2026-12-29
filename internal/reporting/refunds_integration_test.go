//go:build integration

package reporting

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestRefundedSales(t *testing.T) {
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	log := zap.NewNop()
	pool := testutil.Postgres(t, "reporting")
	s := NewService(NewScopedRepository(pool, log, []scope.Pair{p}), log)
	ctx := scope.WithContext(t.Context(), p)
	day := time.Date(2026, 1, 10, 23, 59, 0, 0, time.UTC)
	order, payment := uuid.New(), uuid.New()
	event := func(kind, currency string, id uuid.UUID, version, refunded int) *kafka.Event {
		t.Helper()
		e, err := kafka.NewEvent("order."+kind, order.String(), map[string]any{
			"order_id": order, "payment_id": id, "payment_version": version, "total_cents": 2500, "currency": currency,
			"confirmed_at": day, "refunded_amount_minor": refunded, "application_id": p.ApplicationID, "shop_id": p.ShopID,
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic, e.OccurredAt = "orders.events", day.Add(48*time.Hour)
		return e
	}
	apply := func(kind string, version, refunded int) {
		t.Helper()
		e := event(kind, "EUR", payment, version, refunded)
		for range 2 {
			if err := s.HandleEvent(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(amount int64, count int) {
		t.Helper()
		got, err := s.GetSalesReport(ctx, day, day.Add(72*time.Hour), "EUR")
		if err != nil || got.TotalAmount != amount || got.TotalOrders != count || len(got.DailySales) != 1 ||
			!got.DailySales[0].Date.Equal(day.Truncate(24*time.Hour)) {
			t.Fatalf("unexpected sales %+v, want %d/%d: %v", got, amount, count, err)
		}
		var n int
		var sum int64
		err = pool.QueryRow(ctx, `SELECT count,total_amount_cents FROM reporting.orders_by_status
			WHERE application_id=$1 AND shop_id=$2 AND currency='EUR' AND status='confirmed'`, p.ApplicationID, p.ShopID).Scan(&n, &sum)
		if err != nil || n != count || sum != amount {
			t.Fatalf("confirmed %d/%d: %v", n, sum, err)
		}
	}
	apply("confirmed", 2, 0)
	check(2500, 1)
	if err := s.HandleEvent(ctx, event("cancelled", "EUR", payment, 3, 0)); err == nil {
		t.Fatal("accepted cancellation of a sale without a confirmed refund")
	}
	apply("partially_refunded", 4, 1000)
	apply("partially_refunded", 4, 1000)
	apply("confirmed", 2, 0)
	check(1500, 1)
	down, err := os.ReadFile("../../infra/sql/reporting/004_refund_projection.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("removed active net balances")
	}
	for _, e := range []*kafka.Event{
		event("partially_refunded", "EUR", payment, 5, 999),
		event("partially_refunded", "EUR", uuid.New(), 5, 1200),
		event("partially_refunded", "USD", payment, 5, 1200),
		event("partially_refunded", "EUR", payment, 5, 2500),
		event("refunded", "EUR", payment, 5, 1000),
		event("partially_refunded", "EUR", payment, 4, 1200),
	} {
		if err := s.HandleEvent(ctx, e); err == nil {
			t.Fatalf("accepted malformed refund %s", e.Data)
		}
	}
	check(1500, 1)

	// A second sale was already partially refunded when its first event
	// arrived. Its late original confirmation cannot double-count the sale.
	first, firstPayment := order, payment
	order, payment = uuid.New(), uuid.New()
	apply("partially_refunded", 7, 500)
	apply("confirmed", 2, 0)
	check(3500, 2)
	apply("refunded", 9, 2500)
	check(1500, 2)
	apply("cancelled", 9, 2500)
	check(1500, 1)
	order, payment = first, firstPayment
	apply("cancelled", 6, 2500)
	apply("partially_refunded", 5, 1200)
	check(0, 0)
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "reporting", 3, 4)
	check(0, 0)
}
