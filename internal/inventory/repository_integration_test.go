//go:build integration

package inventory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/testutil"
)

var testMetrics = sync.OnceValue(NewMetrics)

type testPublisher struct {
	events []kafka.Event
	err    error
}

func (p *testPublisher) PublishEvent(_ context.Context, _ string, event *kafka.Event) error {
	p.events = append(p.events, *event)
	return p.err
}

func TestReservationSaga(t *testing.T) {
	ctx := t.Context()
	pool := testutil.Postgres(t, "inventory")
	repo := NewRepository(pool, zap.NewNop())
	publisher := &testPublisher{}
	service := NewService(repo, zap.NewNop(), testMetrics(), publisher)
	first, last := uuid.UUID{1}, uuid.UUID{2}
	adjustment := &AdjustStockRequest{ProductID: first, Delta: 10}

	many := func(f func() error) {
		t.Helper()
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := f(); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
	}
	checkQty := func(expected int) {
		t.Helper()
		stock, err := repo.GetStock(ctx, first)
		if err != nil || stock.Qty != expected {
			t.Fatalf("stock = %+v, err %v, want %d", stock, err, expected)
		}
	}
	many(func() error {
		_, err := service.AdjustStock(ctx, adjustment, "once", "trace")
		return err
	})
	checkQty(10)
	if _, err := service.AdjustStock(ctx, &AdjustStockRequest{ProductID: first, Delta: 20}, "once", "trace"); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("mismatched key: %v", err)
	}

	order := OrderCreatedEventData{OrderID: uuid.New(), Items: []ReservationItemRequest{{first, 2}, {first, 3}}}
	many(func() error { return service.HandleOrderCreated(ctx, &order, "trace") })
	checkQty(5)
	var count int
	err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM inventory.outbox WHERE event_type = 'inventory.reserved'`).Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("reserved events %d, err %v", count, err)
	}
	many(func() error { return service.HandleOrderTerminal(ctx, order.OrderID, "order.failed", "trace") })
	checkQty(10)

	missing := OrderCreatedEventData{OrderID: uuid.New(), Items: []ReservationItemRequest{{first, 3}, {last, 2}}}
	if err := service.HandleOrderCreated(ctx, &missing, "trace"); err != nil {
		t.Fatal(err)
	}
	checkQty(10)
	if _, err := service.AdjustStock(ctx, &AdjustStockRequest{ProductID: last, Delta: 3}, "", "trace"); err != nil {
		t.Fatal(err)
	}
	if err := service.HandleOrderCreated(ctx, &missing, "trace"); err != nil {
		t.Fatal(err)
	}
	checkQty(10)
	missing.OrderID = uuid.New()
	if err := service.HandleOrderCreated(ctx, &missing, "trace"); err != nil {
		t.Fatal(err)
	}
	checkQty(7)
	many(func() error { return service.HandleOrderTerminal(ctx, missing.OrderID, "order.cancelled", "trace") })
	if err := service.HandleOrderCreated(ctx, &missing, "trace"); err != nil {
		t.Fatal(err)
	}
	checkQty(10)
	other, err := repo.GetStock(ctx, last)
	if err != nil || other.Qty != 3 {
		t.Fatalf("second item = %+v, err %v", other, err)
	}
	publisher.err = errors.New("broker unavailable")
	if err := service.publishNext(ctx); !errors.Is(err, publisher.err) {
		t.Fatalf("expected broker error, got %v", err)
	}
	publisher.err = nil
	for {
		err := service.publishNext(ctx)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	events := publisher.events
	if len(events) != 8 || events[0].EventID == "" || events[0].EventID != events[1].EventID || events[1].TraceID != "trace" {
		t.Fatalf("unexpected published envelopes %+v", events)
	}
}

func TestManualReservationIsolation(t *testing.T) {
	ctx := t.Context()
	pool := testutil.Postgres(t, "inventory")
	repo := NewRepository(pool, zap.NewNop())
	service := NewService(repo, zap.NewNop(), testMetrics(), nil)
	router := chi.NewRouter()
	NewHandler(service, zap.NewNop()).RegisterRoutes(router)
	product := uuid.New()
	if _, err := service.AdjustStock(ctx, &AdjustStockRequest{ProductID: product, Delta: 10}, "", ""); err != nil {
		t.Fatal(err)
	}
	manual := func(orderID uuid.UUID, qty, want int) uuid.UUID {
		t.Helper()
		body, err := json.Marshal(CreateReservationRequest{OrderID: orderID, Items: []ReservationItemRequest{{product, qty}}})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/reservations", bytes.NewReader(body)))
		if w.Code != want {
			t.Fatalf("POST: %d, want %d, body %s", w.Code, want, w.Body)
		}
		if want != http.StatusCreated {
			return uuid.Nil
		}
		var reservations []ReservationResponse
		if err := json.Unmarshal(w.Body.Bytes(), &reservations); err != nil || len(reservations) != 1 {
			t.Fatalf("unexpected manual response %s", w.Body)
		}
		return reservations[0].ID
	}
	releaseManual := func(id uuid.UUID, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v1/reservations/"+id.String(), nil))
		if w.Code != want {
			t.Fatalf("DELETE: %d, want %d", w.Code, want)
		}
	}

	// A manual rejection must neither fail the order nor preempt its reservation.
	order := OrderCreatedEventData{OrderID: uuid.New(), Items: []ReservationItemRequest{{product, 2}}}
	manual(order.OrderID, 11, http.StatusConflict)
	if err := service.HandleOrderCreated(ctx, &order, ""); err != nil {
		t.Fatal(err)
	}
	// Race both sources using the exact same ID, product and quantity.
	order.OrderID = uuid.New()
	done := make(chan error, 1)
	go func() { done <- service.HandleOrderCreated(ctx, &order, "") }()
	id := manual(order.OrderID, 2, http.StatusCreated)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var managed uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT id FROM inventory.reservations WHERE order_id=$1 AND source='orders'`,
		order.OrderID).Scan(&managed); err != nil {
		t.Fatal(err)
	}
	if managed == id || manual(order.OrderID, 2, http.StatusCreated) != id {
		t.Fatal("HTTP replay returned the managed reservation")
	}
	releaseManual(managed, http.StatusNotFound)
	if stock, err := repo.GetStock(ctx, product); err != nil || stock.Qty != 4 {
		t.Fatalf("unexpected available stock: %+v, %v", stock, err)
	}
	if err := service.HandleOrderTerminal(ctx, order.OrderID, "order.cancelled", ""); err != nil {
		t.Fatal(err)
	}
	if stock, err := repo.GetStock(ctx, product); err != nil || stock.Qty != 6 {
		t.Fatalf("cancellation affected manual reservation: %+v, %v", stock, err)
	}
	releaseManual(id, http.StatusNoContent)
	releaseManual(id, http.StatusNoContent)
	if stock, err := repo.GetStock(ctx, product); err != nil || stock.Qty != 8 {
		t.Fatalf("manual release: %+v, %v", stock, err)
	}
	var accepted, rejected int
	err := pool.QueryRow(ctx, `SELECT COUNT(*) FILTER (WHERE event_type='inventory.reserved'),
		COUNT(*) FILTER (WHERE event_type='inventory.insufficient') FROM inventory.outbox`).Scan(&accepted, &rejected)
	if err != nil || accepted != 2 || rejected != 0 {
		t.Fatalf("unexpected events for Orders: reserved=%d insufficient=%d err=%v", accepted, rejected, err)
	}
}
