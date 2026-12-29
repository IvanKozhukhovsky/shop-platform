//go:build integration

package reporting

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/testutil"
)

func TestOrderReporting(t *testing.T) {
	pool := testutil.Postgres(t, "reporting")
	log := zap.NewNop()
	svc := NewService(NewRepository(pool, log), log)
	ctx := t.Context()
	day := time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC)
	makeEvent := func(id, kind, currency string, amount int) *kafka.Event {
		t.Helper()
		event, err := kafka.NewEvent(kind, id, map[string]any{
			"order_id": id, "currency": currency, "total_cents": amount,
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		event.OccurredAt = day
		return event
	}
	apply := func(event *kafka.Event) {
		t.Helper()
		if err := svc.HandleEvent(ctx, event); err != nil {
			t.Fatalf("%s: %v", event.EventType, err)
		}
	}
	checkSales := func(currency string, orders int, cents int64) {
		t.Helper()
		report, err := svc.GetSalesReport(ctx, day, day, currency)
		if err != nil {
			t.Fatal(err)
		}
		if report.Currency != currency || report.TotalAmount != cents || report.TotalOrders != orders {
			t.Fatalf("expected %s %d orders for %d, got %+v", currency, orders, cents, report)
		}
	}

	id := uuid.New().String()
	apply(makeEvent(id, "order.created", "USD", 500))
	bad := makeEvent(id, "order.confirmed", "USD", 499)
	if err := svc.HandleEvent(ctx, bad); err == nil {
		t.Fatal("inconsistent amount must roll back the event")
	}
	confirmed := makeEvent(id, "order.confirmed", "USD", 500)
	confirmed.EventID = bad.EventID
	errs := make(chan error, 4)
	for i := range cap(errs) {
		event := confirmed
		if i%2 == 1 {
			event = makeEvent(id, "order.confirmed", "USD", 500)
		}
		go func() { errs <- svc.HandleEvent(ctx, event) }()
	}
	for range cap(errs) {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	apply(makeEvent(uuid.New().String(), "order.confirmed", "EUR", 700))
	checkSales("USD", 1, 500)
	checkSales("EUR", 1, 700)

	// The order cancellation, and only that event, reverses the sale.
	apply(makeEvent(id, "payment.refunded", "USD", 500))
	checkSales("USD", 1, 500)
	cancelled := makeEvent(id, "order.cancelled", "USD", 500)
	cancelled.OccurredAt = day.Add(48 * time.Hour)
	apply(cancelled)
	apply(cancelled)
	apply(makeEvent(id, "order.confirmed", "USD", 500))
	checkSales("USD", 0, 0)
	checkSales("EUR", 1, 700)

	failedID := uuid.New().String()
	apply(makeEvent(failedID, "order.created", "USD", 123))
	apply(makeEvent(failedID, "order.failed", "USD", 123))
	statuses, err := svc.GetOrdersByStatus(ctx, "USD")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{"cancelled": 500, "failed": 123}
	for _, status := range statuses.OrdersByStatus {
		cents, exists := want[status.Status]
		if status.TotalAmountCents != cents || (exists && status.Count != 1) || (!exists && status.Count != 0) {
			t.Fatalf("unexpected status totals: %+v", status)
		}
		delete(want, status.Status)
	}
	if len(want) != 0 {
		t.Fatalf("missing status totals: %+v", want)
	}

	legacyID := uuid.New().String()
	apply(makeEvent(legacyID, "order.created", "", 250))
	legacy, err := kafka.NewEvent("order.confirmed", legacyID, map[string]string{"order_id": legacyID}, "")
	if err != nil {
		t.Fatal(err)
	}
	legacy.OccurredAt = day
	apply(legacy)
	checkSales("USD", 1, 250)
}
