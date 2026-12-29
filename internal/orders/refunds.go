package orders

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

var errRefundSnapshot = errors.New("inconsistent payment refund snapshot")

// Verify the arithmetic as well as the wire schema. Adjacent versions have
// exactly one delta. Across a gap GET may also include older settled refunds.
func (o *Order) refundAmounts(d paymentv2.Data) (int, int, error) {
	amount, settled := d.RefundAmountMinor, d.RefundedAmountMinor
	if amount == 0 && settled == 0 {
		// The original implicit full-refund contract had neither amount.
		amount = o.TotalCents
		if d.OperationStatus == "succeeded" {
			settled = o.TotalCents
		}
	}
	if amount <= 0 || amount > o.TotalCents || settled < o.RefundedAmountMinor || settled > o.TotalCents {
		return 0, 0, errRefundSnapshot
	}
	before := settled
	switch d.OperationStatus {
	case "succeeded":
		if settled < amount || (d.Status == "refunded") != (settled == o.TotalCents) || (d.Status != "captured" && d.Status != "refunded") {
			return 0, 0, errRefundSnapshot
		}
		before -= amount
	case "pending", "declined":
		if amount > o.TotalCents-settled || (d.OperationStatus == "pending" && d.Status != "refund_pending") ||
			(d.OperationStatus == "declined" && d.Status != "captured") {
			return 0, 0, errRefundSnapshot
		}
	default:
		return 0, 0, errRefundSnapshot
	}
	same := o.operationID == d.OperationID
	adjacent := d.PaymentVersion == o.paymentVersion+1
	if before < o.RefundedAmountMinor || ((adjacent || same) && before != o.RefundedAmountMinor) ||
		(same && amount != o.PendingRefundAmountMinor) ||
		(!same && adjacent && o.PendingRefundAmountMinor > 0) {
		return 0, 0, errRefundSnapshot
	}
	return amount, settled, nil
}

// A monetary refund does not decide which goods were returned. An explicit
// cancellation is the only path from a confirmed sale to order.cancelled.
func (o *Order) applyRefund(d paymentv2.Data) error {
	amount, settled, err := o.refundAmounts(d)
	if err != nil {
		return err
	}
	requested := o.command == refund && o.commandTries > 0 && o.CancellationPending
	missedCapture := o.PaymentStatus != "captured" && o.PaymentStatus != "refund_pending"
	if missedCapture && (o.Status != OrderStatusPending || d.PaymentVersion <= o.paymentVersion+1) {
		return errRefundSnapshot
	}
	if o.Status == OrderStatusPending && o.expired() && !o.CancellationPending {
		o.CancellationPending = true
		o.cancellationAttempt++
	}
	if missedCapture {
		// The authenticated snapshot across a version gap proves capture.
		// Never reissue a missed capture or confirm a sale after its deadline.
		o.applyPaymentStatus("captured")
	}
	// An Orders command refunds the entire available remainder. A smaller
	// operation belongs to another service, even when /cancel raced it.
	owned := o.pendingRefundOwned && o.operationID == d.OperationID ||
		(requested && amount == o.TotalCents-settled)
	o.RefundedAmountMinor = settled
	o.PendingRefundAmountMinor, o.pendingRefundOwned = 0, false
	o.PaymentStatus = d.Status
	o.paymentVersion, o.operationID, o.operation = d.PaymentVersion, d.OperationID, refund
	o.needsReview = false
	switch {
	case d.OperationStatus == "pending":
		o.PendingRefundAmountMinor, o.pendingRefundOwned = amount, owned
		o.command = ""
	case !o.CancellationPending:
		o.command = ""
	case d.Status == "refunded":
		o.finish(OrderStatusCancelled, o.cancellationReason())
	case d.OperationStatus == "declined" && owned:
		o.declineCancellation()
	default:
		// A separate partial operation completed (or failed) while the
		// buyer was cancelling. Payments computes the remaining balance.
		o.command = refund
	}
	return nil
}

// Recover pending refunds even on confirmed orders, which are not covered by
// the reservation deadline worker. A lost notification must not stall /cancel.
func (s *Service) reconcileRefunds(ctx context.Context) error {
	p := scope.FromContext(ctx)
	rows, err := s.repo.pool.Query(ctx, `WITH due AS (
		SELECT id AS target_id FROM orders WHERE application_id=$1 AND shop_id=$2 AND status='confirmed'
		AND pending_refund_amount_minor>0 AND expiry_check_at<=now()
		ORDER BY expiry_check_at LIMIT 32 FOR UPDATE SKIP LOCKED
	)
	UPDATE orders o SET expiry_check_at=now()+interval '30 seconds' FROM due
	WHERE o.id=due.target_id AND o.application_id=$1 AND o.shop_id=$2 RETURNING `+orderColumns,
		p.ApplicationID, p.ShopID)
	if err != nil {
		return err
	}
	targets, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Order, error) { return scanOrder(row) })
	if err != nil {
		return err
	}
	var failures []error
	for _, o := range targets {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		actual, err := s.readPayment(ctx, o)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		_, err = s.update(ctx, o.ID, func(current *Order) error {
			if current.LatestPaymentID != o.LatestPaymentID {
				return nil
			}
			return current.applySnapshot(actual.Data)
		})
		if err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
