//go:build integration

package inventory

import (
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestConfirmedOrdersReserveOnceAndCancelOnce(t *testing.T) {
	ctx, log := t.Context(), zap.NewNop()
	db := testutil.Postgres(t, "inventory")
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	c := scope.Pair{ApplicationID: uuid.New(), ShopID: a.ShopID}
	repo := NewScopedRepository(db, log, []scope.Pair{a, b, c})
	svc := NewService(repo, log, testMetrics(), nil)
	product, id := uuid.New(), uuid.New()
	items := []ReservationItemRequest{{ProductID: product, Qty: 3}}
	for _, p := range []scope.Pair{a, b, c} {
		if _, err := svc.AdjustStock(scope.WithContext(ctx, p), &AdjustStockRequest{ProductID: product, Delta: 10}, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	event := func(p scope.Pair, id uuid.UUID, kind string) *kafka.Event {
		t.Helper()
		data := OrderCreatedEventData{Pair: p, OrderID: id}
		if kind == "order.created" {
			data.Items = items
		}
		e, err := kafka.NewEvent(kind, id.String(), data, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic = "orders.events"
		return e
	}
	race := func(p scope.Pair, id uuid.UUID, kinds ...string) {
		t.Helper()
		var wg sync.WaitGroup
		for range 4 {
			for _, kind := range kinds {
				e := event(p, id, kind)
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := svc.HandleOrderEvent(ctx, e); err != nil {
						t.Error(err)
					}
				}()
			}
		}
		wg.Wait()
	}
	check := func(p scope.Pair, id uuid.UUID, outcome string, qty, committed, released int) {
		t.Helper()
		stock, err := repo.GetStock(scope.WithContext(ctx, p), product)
		if err != nil || stock.Qty != qty {
			t.Fatalf("stock=%v want=%d err=%v", stock, qty, err)
		}
		var actual string
		var mismatches, commits, releases int
		err = db.QueryRow(ctx, `SELECT outcome,
   (SELECT count(*) FROM inventory.reservations WHERE order_id=$1 AND source='orders' AND application_id=$2 AND shop_id=$3 AND status<>outcome),
   (SELECT count(*) FROM inventory.outbox WHERE aggregate_id=$1 AND application_id=$2 AND shop_id=$3 AND event_type='inventory.committed'),
   (SELECT count(*) FROM inventory.outbox WHERE aggregate_id=$1 AND application_id=$2 AND shop_id=$3 AND event_type='inventory.released')
   FROM inventory.reservation_orders WHERE order_id=$1 AND source='orders' AND application_id=$2 AND shop_id=$3`,
			id, p.ApplicationID, p.ShopID).Scan(&actual, &mismatches, &commits, &releases)
		if err != nil || actual != outcome || mismatches != 0 || commits != committed || releases != released {
			t.Fatalf("outcome=%s mismatches=%d commits=%d releases=%d err=%v", actual, mismatches, commits, releases, err)
		}
	}
	// Same order and product in multiple scopes, plus a separate manual hold.
	if _, err := svc.CreateReservation(scope.WithContext(ctx, a), &CreateReservationRequest{OrderID: id, Items: items}, "", ""); err != nil {
		t.Fatal(err)
	}
	race(a, id, "order.created")
	race(b, id, "order.created")
	race(c, id, "order.created")
	race(a, id, "order.confirmed", "order.created")
	race(a, id, "order.failed")
	check(a, id, "committed", 4, 1, 0)
	check(b, id, "reserved", 7, 0, 0)
	check(c, id, "reserved", 7, 0, 0)
	if !errors.Is(svc.HandleOrderEvent(scope.WithContext(ctx, a), event(b, id, "order.confirmed")), errScope) {
		t.Fatal("accepted foreign confirmation")
	}
	race(a, id, "order.cancelled", "order.confirmed", "order.created")
	check(a, id, "released", 7, 1, 1)
	check(b, id, "reserved", 7, 0, 0)
	// Cancellation always wins the race. A late confirmation cannot re-deduct stock.
	race(b, id, "order.confirmed", "order.cancelled")
	var commits int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM inventory.outbox WHERE aggregate_id=$1 AND shop_id=$2 AND event_type='inventory.committed'`, id, b.ShopID).Scan(&commits); err != nil || commits > 1 {
		t.Fatal("duplicate sale", err)
	}
	check(b, id, "released", 10, commits, 1)

	early := uuid.New()
	race(b, early, "order.confirmed")
	check(b, early, "awaiting_items", 10, 0, 0)
	race(b, early, "order.created", "order.confirmed")
	check(b, early, "committed", 7, 1, 0)
	race(b, early, "order.cancelled")
	check(b, early, "released", 10, 1, 1)
	cancelled := uuid.New()
	race(b, cancelled, "order.cancelled")
	race(b, cancelled, "order.confirmed", "order.created")
	check(b, cancelled, "released", 10, 0, 1)
	// A failed outbox insert rolls the decision and every line back.
	if _, err := db.Exec(ctx, `ALTER TABLE inventory.outbox ADD CONSTRAINT stop_sale CHECK(event_type<>'inventory.committed') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleOrderEvent(ctx, event(c, id, "order.confirmed")); err == nil {
		t.Fatal("missing outbox failure")
	}
	check(c, id, "reserved", 7, 0, 0)
}
