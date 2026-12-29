//go:build integration

package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestStockAndReservationsByStore(t *testing.T) {
	ctx, log := t.Context(), zap.NewNop()
	pool := testutil.Postgres(t, "inventory")
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	c := scope.Pair{ApplicationID: uuid.New(), ShopID: a.ShopID}
	repo := NewScopedRepository(pool, log, []scope.Pair{a, b, c})
	publisher := &testPublisher{}
	svc := NewService(repo, log, testMetrics(), publisher)
	shop := func(p scope.Pair) context.Context { return scope.WithContext(ctx, p) }
	product, order := uuid.New(), uuid.New()
	check := func(pair scope.Pair, want int) {
		t.Helper()
		stock, err := repo.GetStock(shop(pair), product)
		if err != nil || stock.Qty != want {
			t.Fatalf("stock %v, want %d, err %v", stock, want, err)
		}
	}
	for p, qty := range map[scope.Pair]int{a: 8, b: 9, c: 1} {
		for range 2 {
			if _, err := svc.AdjustStock(shop(p), &AdjustStockRequest{ProductID: product, Delta: qty}, "same", ""); err != nil {
				t.Fatal(err)
			}
		}
		check(p, qty)
	}
	if repo.ValidateScopes(ctx) != nil || NewRepository(pool, log).ValidateScopes(ctx) == nil {
		t.Fatal("database scope mismatch")
	}
	if _, err := svc.AdjustStock(ctx, &AdjustStockRequest{ProductID: product, Delta: 1}, "", ""); !errors.Is(err, errScope) {
		t.Fatal("accepted missing shop")
	}
	event := func(p scope.Pair, kind string) *kafka.Event {
		t.Helper()
		e, err := kafka.NewEvent(kind, order.String(), OrderCreatedEventData{Pair: p, OrderID: order, Items: []ReservationItemRequest{{ProductID: product, Qty: 3}}}, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic = "orders.events"
		return e
	}
	deliver := func(p scope.Pair, kind string) {
		t.Helper()
		e := event(p, kind)
		for range 2 {
			if err := svc.HandleOrderEvent(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, p := range []scope.Pair{a, b, c} {
		deliver(p, "order.created")
	}
	check(a, 5)
	check(b, 6)
	check(c, 1)
	wrongTopic, wrongID := event(a, "order.failed"), event(a, "order.failed")
	wrongTopic.Topic = "inventory.events"
	wrongID.AggregateID = uuid.NewString()
	for _, bad := range []*kafka.Event{wrongTopic, wrongID, event(scope.Pair{}, "order.failed"), event(scope.Pair{ApplicationID: uuid.New(), ShopID: a.ShopID}, "order.cancelled")} {
		if svc.HandleOrderEvent(ctx, bad) == nil {
			t.Fatal("accepted invalid order event")
		}
	}
	check(a, 5)
	deliver(a, "order.cancelled")
	deliver(a, "order.created")
	check(a, 8)
	check(b, 6)
	check(c, 1)
	req := &CreateReservationRequest{OrderID: order, Items: []ReservationItemRequest{{ProductID: product, Qty: 1}}}
	manual, err := svc.CreateReservation(shop(a), req, "manual", "")
	if err != nil || len(manual) != 1 {
		t.Fatalf("manual reservation: %v", err)
	}
	if _, err := svc.CreateReservation(shop(b), req, "manual", ""); err != nil {
		t.Fatal(err)
	}
	if err := svc.ReleaseReservation(shop(b), manual[0].ID, ""); !errors.Is(err, ErrReservationNotFound) {
		t.Fatal("released another store's reservation")
	}
	check(a, 7)
	for range 2 {
		if err := svc.ReleaseReservation(shop(a), manual[0].ID, ""); err != nil {
			t.Fatal(err)
		}
	}
	check(a, 8)
	check(b, 5)
	for p, want := range map[scope.Pair]int{a: 4, b: 2, c: 2} {
		for range want {
			if err := svc.publishNext(shop(p)); err != nil {
				t.Fatal(err)
			}
			e := publisher.events[len(publisher.events)-1]
			var data scope.Pair
			if json.Unmarshal(e.Data, &data) != nil || data != p {
				t.Fatal("event crossed store boundary")
			}
		}
		if err := svc.publishNext(shop(p)); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("unexpected duplicate: %v", err)
		}
	}
}

func TestAdoptInventory(t *testing.T) {
	ctx, log := t.Context(), zap.NewNop()
	pool := testutil.Postgres(t, "inventory")
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	old := NewRepository(pool, log)
	migrated := NewScopedRepository(pool, log, []scope.Pair{p})
	svc := NewService(old, log, testMetrics(), nil)
	product, order := uuid.New(), uuid.New()
	raw, err := os.ReadFile("../../infra/preflight/adopt_inventory.sql")
	if err != nil {
		t.Fatal(err)
	}
	script := strings.NewReplacer(":'application_id'", "'"+p.ApplicationID.String()+"'", ":'shop_id'", "'"+p.ShopID.String()+"'").Replace(string(raw))
	rollback, err := os.ReadFile("../../infra/sql/inventory/003_store_scope.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(rollback)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "inventory", 2, 3)
	adj := &AdjustStockRequest{ProductID: product, Delta: 8}
	if _, err := svc.AdjustStock(ctx, adj, "once", ""); err != nil {
		t.Fatal(err)
	}
	created := &OrderCreatedEventData{OrderID: order, Items: []ReservationItemRequest{{ProductID: product, Qty: 2}}}
	if err := svc.HandleOrderCreated(ctx, created, ""); err != nil {
		t.Fatal(err)
	}
	if old.ValidateScopes(ctx) != nil || migrated.ValidateScopes(ctx) == nil {
		t.Fatal("legacy data exposed to v2")
	}
	if _, err := pool.Exec(ctx, script); err == nil {
		t.Fatal("adopted pending events")
	}
	if _, err := pool.Exec(ctx, `UPDATE inventory.outbox SET processed_at=now()`); err != nil {
		t.Fatal(err)
	}
	// Pre-003 shared stock may already have outstanding reservations in a different shop.
	stamp := func(id uuid.UUID) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE inventory.outbox SET payload=jsonb_set(payload,'{data}',(payload->'data') ||
			jsonb_build_object('application_id',$1::uuid,'shop_id',$2::uuid)) WHERE event_type='inventory.reserved'`, p.ApplicationID, id); err != nil {
			t.Fatal(err)
		}
	}
	stamp(uuid.New())
	if _, err := pool.Exec(ctx, script); err == nil {
		t.Fatal("adopted unrelated reservations")
	}
	if old.ValidateScopes(ctx) == nil {
		t.Fatal("exposed scoped history to legacy mode")
	}
	stamp(p.ShopID)
	if _, err := pool.Exec(ctx, script); err != nil {
		t.Fatal(err)
	}
	if old.ValidateScopes(ctx) == nil || migrated.ValidateScopes(ctx) != nil {
		t.Fatal("wrong deployment after adoption")
	}
	if _, err := pool.Exec(ctx, script); err == nil {
		t.Fatal("adopted twice")
	}
	if _, err := pool.Exec(ctx, string(rollback)); err == nil {
		t.Fatal("removed isolation from scoped data")
	}
	scoped := scope.WithContext(ctx, p)
	svc = NewService(migrated, log, testMetrics(), nil)
	if _, err := svc.AdjustStock(scoped, adj, "once", ""); err != nil {
		t.Fatal(err)
	}
	created.Pair = p
	if err := svc.HandleOrderCreated(scoped, created, ""); err != nil {
		t.Fatal(err)
	}
	stock, err := migrated.GetStock(scoped, product)
	if err != nil || stock.Qty != 6 {
		t.Fatal("replayed stock or reservation after adoption", err)
	}
	if err := svc.publishNext(scoped); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("republished historical event")
	}
	if err := svc.HandleOrderTerminal(scoped, order, "order.cancelled", ""); err != nil {
		t.Fatal(err)
	}
	stock, err = migrated.GetStock(scoped, product)
	if err != nil || stock.Qty != 8 {
		t.Fatal("adopted reservation not released", err)
	}
}
