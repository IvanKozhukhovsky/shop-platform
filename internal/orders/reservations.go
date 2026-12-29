package orders

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/scope"
)

var errPaymentMissing = errors.New("payment not registered")

// Lease due deadlines separately from payment commands. A crashed worker
// cannot permanently suppress an expiry, nor can one unresolved order
// monopolize every batch.
func (r *Repository) claimExpired(ctx context.Context) ([]uuid.UUID, error) {
	p := scope.FromContext(ctx)
	rows, err := r.pool.Query(ctx, `WITH due AS (
		SELECT id FROM orders WHERE application_id=$1 AND shop_id=$2 AND status='pending'
		AND reservation_expires_at<=now() AND expiry_check_at<=now()
		AND (NOT needs_review OR cancellation_pending)
		ORDER BY expiry_check_at,reservation_expires_at LIMIT 32 FOR UPDATE SKIP LOCKED
	)
	UPDATE orders o SET expiry_check_at=now()+interval '30 seconds' FROM due
	WHERE o.id=due.id AND o.application_id=$1 AND o.shop_id=$2 RETURNING o.id`,
		p.ApplicationID, p.ShopID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// ProcessDuePayments runs one recovery pass. All network requests are made
// after committing the short order transaction.
func (s *Service) ProcessDuePayments(ctx context.Context) error {
	var failures []error
	for _, pair := range s.repo.pairs {
		ctx := scope.WithContext(ctx, pair)
		if pair.Valid() {
			if err := s.reconcileRefunds(ctx); err != nil {
				failures = append(failures, err)
			}
			ids, err := s.repo.claimExpired(ctx)
			if err != nil {
				failures = append(failures, err)
			}
			for _, id := range ids {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := s.expireReservation(ctx, id); err != nil {
					failures = append(failures, err)
				}
			}
		}
		ids, err := s.repo.dueCommands(ctx)
		if err != nil {
			failures = append(failures, err)
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := s.dispatch(ctx, id); err != nil {
				failures = append(failures, err)
			}
		}
	}
	return errors.Join(failures...)
}

func (s *Service) expireReservation(ctx context.Context, id uuid.UUID) error {
	o, err := s.update(ctx, id, func(o *Order) error {
		if o.Status != OrderStatusPending || !o.expired() || o.needsReview {
			return nil
		}
		return o.requestCancellation()
	})
	if err != nil {
		return err
	}
	if o.Status != OrderStatusPending || !o.expired() || !o.CancellationPending {
		return nil
	}
	if o.command == void || o.command == refund {
		// A new cancellation command must proceed even if its original
		// requires_action has expired and GET cannot return the challenge.
		if err := s.dispatch(ctx, id); err != nil {
			return s.reviewUnknown(ctx, o, err)
		}
		return nil
	}
	// An in-flight create, capture, void or refund cannot be inferred from
	// the local deadline. Query the same payment; never start a new one.
	p, err := s.readPayment(ctx, o)
	if err != nil {
		return s.reviewUnknown(ctx, o, err)
	}
	if !matchesSnapshot(o, p.Data) || p.Data.PaymentVersion <= o.paymentVersion {
		return s.reviewUnknown(ctx, o, ErrPaymentUnavailable)
	}
	_, err = s.update(ctx, id, func(current *Order) error {
		if current.LatestPaymentID != o.LatestPaymentID {
			return nil
		}
		return current.applySnapshot(p.Data)
	})
	return err
}

func (s *Service) reviewUnknown(ctx context.Context, sent *Order, cause error) error {
	_, err := s.update(ctx, sent.ID, func(o *Order) error {
		if o.Status == OrderStatusPending && o.expired() && o.CancellationPending &&
			o.LatestPaymentID == sent.LatestPaymentID && o.paymentVersion == sent.paymentVersion {
			o.needsReview = true
		}
		return nil
	})
	return errors.Join(cause, err)
}

// A lease expiry leaves an ambiguous result. Before replaying a command,
// read the exact attempt and absorb newer evidence under the order lock.
func (s *Service) recoverCommand(ctx context.Context, sent *Order) (bool, error) {
	charge := sent.command == authorize || sent.command == capture
	if charge && sent.commandTries == 1 && sent.expired() {
		// This worker claimed the first send but has not made the request.
		_, err := s.update(ctx, sent.ID, func(o *Order) error {
			if o.LatestPaymentID != sent.LatestPaymentID || o.command != sent.command || o.commandTries != 1 {
				return nil
			}
			if o.command == authorize {
				o.finish(OrderStatusCancelled, "reservation_expired")
				return nil
			}
			return o.requestCancellation()
		})
		return true, err
	}
	p, err := s.readPayment(ctx, sent)
	if err != nil {
		if sent.command == authorize && errors.Is(err, errPaymentMissing) && !sent.expired() && !sent.CancellationPending {
			return false, nil // Payments has no attempt. Reuse the same immutable key.
		}
		if sent.command == void || sent.command == refund {
			// Cancellation is safe to repeat with its original key. An expired
			// challenge may make GET temporarily unavailable.
			return false, nil
		}
		return true, err
	}
	if !matchesSnapshot(sent, p.Data) || p.Data.PaymentVersion < sent.paymentVersion {
		return true, ErrPaymentUnavailable
	}
	if p.Data.PaymentVersion > sent.paymentVersion {
		_, err = s.update(ctx, sent.ID, func(o *Order) error {
			if o.LatestPaymentID != sent.LatestPaymentID {
				return nil
			}
			return o.applySnapshot(p.Data)
		})
		return true, err
	}
	if charge && (sent.expired() || sent.CancellationPending) {
		_, err = s.update(ctx, sent.ID, func(o *Order) error {
			if o.LatestPaymentID != sent.LatestPaymentID {
				return nil
			}
			return o.requestCancellation()
		})
		return true, err
	}
	return false, nil
}
