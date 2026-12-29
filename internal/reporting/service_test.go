package reporting

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
)

func TestOrderTransitions(t *testing.T) {
	for _, test := range []struct {
		from, to string
		want     bool
	}{
		{"pending", "confirmed", true}, {"pending", "cancelled", true}, {"pending", "failed", true},
		{"confirmed", "cancelled", true}, {"confirmed", "pending", false}, {"confirmed", "confirmed", false},
		{"confirmed", "failed", false}, {"cancelled", "confirmed", false}, {"failed", "confirmed", false},
	} {
		if canTransition(test.from, test.to) != test.want {
			t.Errorf("unexpected transition result for %s to %s", test.from, test.to)
		}
	}
}

func TestEventValidation(t *testing.T) {
	svc := NewService(nil, zap.NewNop())
	orderID := uuid.New().String()
	for _, payload := range []map[string]any{
		{"order_id": orderID, "currency": "EU", "total_cents": 1},
		{"order_id": orderID, "currency": "USD", "total_cents": -1},
		{"order_id": uuid.New().String(), "currency": "USD", "total_cents": 10},
	} {
		event, err := kafka.NewEvent("order.confirmed", orderID, payload, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.HandleEvent(t.Context(), event); err == nil {
			t.Errorf("unexpectedly accepted %+v", payload)
		}
	}
	for _, typ := range []string{"payment.captured", "payment.refunded"} {
		if err := svc.HandleEvent(t.Context(), &kafka.Event{EventType: typ}); err != nil {
			t.Errorf("should ignore %s: %v", typ, err)
		}
	}
}

func TestReportCurrency(t *testing.T) {
	t.Setenv("ORDERS_CURRENCY", "eur")
	handler := NewHandler(nil, zap.NewNop())
	for path, want := range map[string]string{"/": "EUR", "/?currency=usd": "USD"} {
		if got := handler.currency(httptest.NewRequest(http.MethodGet, path, nil)); got != want {
			t.Errorf("%s: got %q, want %q", path, got, want)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/?currency=bad-code&from=2025-01-01&to=2025-01-02", nil)
	for _, serve := range []http.HandlerFunc{handler.GetOrdersByStatus, handler.GetSalesReport} {
		recorder := httptest.NewRecorder()
		serve(recorder, req)
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("invalid currency: got %d, want 400", recorder.Code)
		}
	}
}
