package orders

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

// finish and the corresponding outbox insert are committed in the same transaction.
func (o *Order) finish(status OrderStatus, reason string) {
	o.Status, o.reason = status, reason
	o.paymentMethod, o.clientSecret, o.nextActionURL = "", "", ""
	o.CancellationPending, o.command = false, ""
}

func (o *Order) requestCancellation() error {
	if o.Status == OrderStatusCancelled || o.CancellationPending {
		return nil
	}
	if o.Status == OrderStatusFailed || (o.Status == OrderStatusConfirmed && o.LatestPaymentID == uuid.Nil) {
		return ErrCancellationDeclined
	}
	if o.LatestPaymentID == uuid.Nil {
		o.finish(OrderStatusCancelled, "user_cancelled")
		return nil
	}
	o.CancellationPending = true
	o.cancellationAttempt++
	switch {
	case o.command == authorize:
		// Reconcile the same attempt first, even when the HTTP response was lost.
	case o.Status == OrderStatusConfirmed || o.PaymentStatus == "captured":
		o.command = refund
	default:
		o.command = void
	}
	return nil
}

func (o *Order) declineCancellation() {
	if o.command == refund || o.PaymentStatus == "refund_pending" {
		o.PaymentStatus = "captured"
	}
	o.CancellationPending, o.command = false, ""
}

// applyPaymentStatus handles both HTTP finals and Kafka. Duplicates and
// out-of-order notifications cannot advance a different or terminal order.
func (o *Order) applyPaymentStatus(status string) {
	if o.Status == OrderStatusFailed || o.Status == OrderStatusCancelled {
		return
	}
	if status == "refunded" {
		if o.CancellationPending && (o.command == refund || o.PaymentStatus == "refund_pending") {
			o.PaymentStatus = status
			o.finish(OrderStatusCancelled, "user_cancelled")
		}
		return
	}
	if o.Status != OrderStatusPending || o.PaymentStatus == "captured" || o.PaymentStatus == "refund_pending" {
		return
	}

	switch status {
	case "authorized":
		if o.PaymentStatus == "authorized" || o.PaymentStatus == "capturing" || o.PaymentStatus == "void_pending" {
			return
		}
		o.paymentMethod, o.clientSecret, o.nextActionURL = "", "", ""
		o.PaymentStatus, o.command = status, capture
		if o.CancellationPending {
			o.command = void
		}
	case "captured":
		o.paymentMethod, o.clientSecret, o.nextActionURL = "", "", ""
		o.PaymentStatus = status
		if o.CancellationPending {
			o.command = refund
		} else {
			o.finish(OrderStatusConfirmed, "")
		}
	case "failed", "voided":
		o.PaymentStatus = status
		if o.CancellationPending {
			o.finish(OrderStatusCancelled, "user_cancelled")
		} else {
			o.finish(OrderStatusFailed, "payment_"+status)
		}
	}
}

func (o *Order) applyResponse(sent *Order, result paymentResult) error {
	// Kafka or a concurrent cancellation may already have superseded this command.
	if o.LatestPaymentID != sent.LatestPaymentID || o.command != sent.command ||
		o.paymentKey(o.command) != sent.paymentKey(sent.command) {
		return nil
	}
	if result.snapshot != nil {
		return o.applySnapshot(result.snapshot.Data)
	}
	if result.declined {
		if o.command == refund || o.command == void {
			o.declineCancellation()
		} else {
			o.applyPaymentStatus("failed")
		}
		return nil
	}
	if o.command == authorize {
		switch result.Status {
		case "requires_action", "processing":
			o.paymentMethod, o.command = "", ""
			o.PaymentStatus = result.Status
			if o.CancellationPending {
				o.command = void
			} else if result.Status == "requires_action" {
				o.clientSecret, o.nextActionURL = result.ClientSecret, result.NextActionURL
			}
		case "authorized", "captured":
			o.applyPaymentStatus(result.Status)
		default:
			return errors.New("unexpected authorization status")
		}
		return nil
	}
	if result.accepted {
		// A 202 acknowledges receipt only. The final event determines the outcome.
		switch o.command {
		case capture:
			o.PaymentStatus = "capturing"
		case refund:
			o.PaymentStatus = "refund_pending"
		case void:
			o.PaymentStatus = "void_pending"
		}
		o.command = ""
		return nil
	}
	if (o.command == capture && result.Status == "captured") ||
		(o.command == void && (result.Status == "voided" || result.Status == "captured")) ||
		(o.command == refund && result.Status == "refunded") {
		o.applyPaymentStatus(result.Status)
		return nil
	}
	return errors.New("unexpected payment operation status")
}

func (s *Service) dispatch(ctx context.Context, id uuid.UUID) error {
	for {
		sent, err := s.repo.claimCommand(ctx, id)
		if errors.Is(err, ErrOrderNotFound) {
			return nil // another worker owns the lease, or there is no pending work
		}
		if err != nil {
			return err
		}
		response, err := s.paymentClient.Execute(ctx, sent)
		if err != nil {
			return fmt.Errorf("%s payment: %w", sent.command, err)
		}
		current, err := s.update(ctx, id, func(o *Order) error {
			return o.applyResponse(sent, response)
		})
		if err != nil {
			return err
		}
		if current.command == "" {
			return nil
		}
	}
}

// RetryPayments recovers commands left behind by transient errors and restarts.
func (s *Service) RetryPayments(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, pair := range s.repo.pairs {
				ctx := scope.WithContext(ctx, pair)
				ids, err := s.repo.dueCommands(ctx)
				if err != nil {
					s.logger.Error("load payment commands", zap.Error(err))
					continue
				}
				for _, id := range ids {
					if ctx.Err() != nil {
						return
					}
					if err := s.dispatch(ctx, id); err != nil {
						s.logger.Warn("retry payment command", zap.String("order_id", id.String()), zap.Error(err))
					}
				}
			}
		}
	}
}
