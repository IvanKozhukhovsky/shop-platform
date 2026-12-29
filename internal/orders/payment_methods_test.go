package orders

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

func TestCardCompatibility(t *testing.T) {
	req := CreateOrderRequest{IdempotencyKey: "key", Currency: "USD", PaymentMethod: "pm_demo", Items: []OrderItemRequest{{ProductID: uuid.New(), Qty: 1}}}
	previous, err := checkoutFingerprint(req)
	if err != nil {
		t.Fatal(err)
	}
	req.MethodID, req.InstrumentToken, req.PaymentMethod = "card", req.PaymentMethod, ""
	got, err := checkoutFingerprint(req)
	if err != nil || got != previous {
		t.Fatal("card alias lost the original checkout")
	}
	req.MethodID = "wallet"
	got, err = checkoutFingerprint(req)
	if err != nil || got == previous {
		t.Fatal("method omitted from checkout identity")
	}
}

type methodStub struct {
	PaymentClient
	result paymentv2.Methods
}

func (m methodStub) Methods(context.Context, paymentv2.MethodQuery) (paymentv2.Methods, error) {
	return m.result, nil
}

func TestSelectedMethodMustMatchBasket(t *testing.T) {
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), p)
	q := paymentv2.MethodQuery{AmountMinor: 500, Currency: "SGD", MethodID: "qr"}
	method := paymentv2.Method{MethodID: "qr", CaptureMode: "automatic"}
	for _, tc := range []struct {
		name   string
		mutate func(*paymentv2.Methods)
		want   error
	}{
		{"ok", func(*paymentv2.Methods) {}, nil},
		{"app", func(m *paymentv2.Methods) { m.ApplicationID = uuid.New() }, ErrPaymentUnavailable},
		{"shop", func(m *paymentv2.Methods) { m.ShopID = uuid.New() }, ErrPaymentUnavailable},
		{"amount", func(m *paymentv2.Methods) { m.AmountMinor++ }, ErrPaymentUnavailable},
		{"currency", func(m *paymentv2.Methods) { m.Currency = "USD" }, ErrPaymentUnavailable},
		{"mode", func(m *paymentv2.Methods) { m.Methods[0].CaptureMode = "other" }, ErrPaymentUnavailable},
		{"duplicate", func(m *paymentv2.Methods) { m.Methods = append(m.Methods, method) }, ErrPaymentUnavailable},
		{"substitution", func(m *paymentv2.Methods) { m.Methods[0].MethodID = "card" }, ErrInvalidOrder},
		{"ambiguous", func(m *paymentv2.Methods) {
			m.Methods = append(m.Methods, paymentv2.Method{MethodID: "card", CaptureMode: "manual"})
		}, ErrInvalidOrder},
		{"missing", func(m *paymentv2.Methods) { m.Methods = []paymentv2.Method{} }, ErrInvalidOrder},
		{"instrument", func(m *paymentv2.Methods) { m.Methods[0].InstrumentRequired = true }, ErrInvalidOrder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := paymentv2.Methods{Pair: p, AmountMinor: q.AmountMinor, Currency: q.Currency, Methods: []paymentv2.Method{method}}
			tc.mutate(&result)
			svc := &Service{paymentClient: methodStub{result: result}}
			if _, err := svc.methods(ctx, q); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestSavedInstrumentSelection(t *testing.T) {
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), p)
	o := &Order{Pair: p, UserID: uuid.New(), TotalCents: 300, Currency: "EUR"}
	id := uuid.New()
	if q := o.selection("card", "pm_once", uuid.Nil); q.OwnerID != uuid.Nil || q.SavedInstrumentID != uuid.Nil {
		t.Fatal("one-time payment leaked the owner")
	}
	q := o.selection("card", "", id)
	if q.OwnerID != o.UserID || q.SavedInstrumentID != id || q.InstrumentToken != "" {
		t.Fatal("incorrect saved selection")
	}
	result := paymentv2.Methods{Pair: p, AmountMinor: o.TotalCents, Currency: o.Currency, Methods: []paymentv2.Method{{MethodID: "card", CaptureMode: "manual", InstrumentRequired: true}}}
	svc := &Service{paymentClient: methodStub{result: result}}
	if _, err := svc.methods(ctx, q); err != nil {
		t.Fatal(err)
	}
	result.Methods[0].CaptureMode = "automatic"
	if _, err := svc.methods(ctx, q); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("saved card accepted automatic capture", err)
	}
	for _, req := range []CreateOrderRequest{
		{SavedInstrumentID: id},
		{SavedInstrumentID: id, MethodID: "qr"},
		{SavedInstrumentID: id, MethodID: "card", InstrumentToken: "pm_once"},
		{SavedInstrumentID: id, MethodID: "card", PaymentMethod: "pm_once"},
	} {
		if _, err := svc.CreateOrder(ctx, o.UserID, &req); !errors.Is(err, ErrInvalidOrder) {
			t.Fatal("ambiguous instrument accepted", err)
		}
	}
	if _, err := svc.CreateOrder(t.Context(), o.UserID, &CreateOrderRequest{SavedInstrumentID: id}); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("saved card accepted without a store", err)
	}
}

func TestAutomaticCapture(t *testing.T) {
	o := pendingOrder()
	o.Pair = scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	o.MethodID, o.CaptureMode = "qr", "automatic"
	data := paymentv2.Data{Pair: o.Pair, PaymentID: o.LatestPaymentID, ExternalOrderID: o.ID.String(), AmountMinor: o.TotalCents, Currency: o.Currency,
		MethodID: o.MethodID, CaptureMode: o.CaptureMode, PaymentVersion: 1, Operation: create, OperationID: uuid.New(), OperationStatus: "pending", Status: "requires_action"}
	if err := o.applySnapshot(data); err != nil || o.command != "" || o.paymentMethod != "" {
		t.Fatal("automatic payment did not wait for action", err)
	}
	data.PaymentVersion++
	data.OperationStatus = "succeeded"
	data.Status = "authorized"
	if o.applySnapshot(data) == nil || o.command != "" {
		t.Fatal("automatic method scheduled capture")
	}
	data.Status = "captured"
	for range 2 {
		if err := o.applySnapshot(data); err != nil || o.Status != OrderStatusConfirmed || o.command != "" {
			t.Fatal("automatic payment should confirm once, without capture", err)
		}
	}
}
