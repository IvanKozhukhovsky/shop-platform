package orders

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

func TestOrderRefundRecovery(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id, payment := uuid.New(), uuid.New()
	newOrder := func() *Order {
		return &Order{Pair: pair, ID: id, TotalCents: 2500, Currency: "EUR", MethodID: "card", CaptureMode: "manual",
			orderState: orderState{Status: OrderStatusConfirmed, PaymentStatus: "captured", LatestPaymentID: payment,
				paymentVersion: 2, operation: capture, operationID: uuid.New()}}
	}
	partial := paymentv2.Data{Pair: pair, PaymentID: payment, ExternalOrderID: id.String(), MethodID: "card", CaptureMode: "manual",
		AmountMinor: 2500, Currency: "EUR", PaymentVersion: 4, Operation: refund, OperationID: uuid.New(), OperationStatus: "succeeded",
		Status: "captured", RefundAmountMinor: 1000, RefundedAmountMinor: 1000}

	t.Run("an expired missed capture is compensated without a sale", func(t *testing.T) {
		o := newOrder()
		o.Status, o.PaymentStatus, o.command = OrderStatusPending, "authorized", capture
		o.ReservationExpiresAt = time.Now().Add(-time.Minute)
		if err := o.applySnapshot(partial); err != nil {
			t.Fatal(err)
		}
		if !o.CancellationPending || o.command != refund || o.Status != OrderStatusPending || o.ToResponse().RefundableAmountMinor != 1500 {
			t.Fatal("late payment was confirmed or its remainder was lost")
		}
	})

	t.Run("older declined replay retires the same command without rolling back", func(t *testing.T) {
		o := newOrder()
		if err := o.requestCancellation(); err != nil {
			t.Fatal(err)
		}
		o.commandTries = 1
		// The response and event for v3 were lost. Another service then
		// successfully refunded 1000, visible during recovery via GET.
		if err := o.applySnapshot(partial); err != nil {
			t.Fatal(err)
		}
		o.commandTries++
		sent := *o
		declined := partial
		declined.OperationID, declined.PaymentVersion, declined.OperationStatus = uuid.New(), 3, "declined"
		declined.RefundAmountMinor, declined.RefundedAmountMinor = 0, 0
		reply := paymentResult{snapshot: &paymentv2.Payment{Data: declined}}
		if err := o.applyResponse(&sent, reply); err != nil {
			t.Fatal(err)
		}
		if o.CancellationPending || o.command != "" || o.paymentVersion != 4 || o.RefundedAmountMinor != 1000 {
			t.Fatal("decline lost or newer balance overwritten")
		}
		if err := o.requestCancellation(); err != nil {
			t.Fatal(err)
		}
		if err := o.applyResponse(&sent, reply); err != nil || !o.CancellationPending || o.command != refund {
			t.Fatal("old response superseded a new cancellation", err)
		}
	})
}
