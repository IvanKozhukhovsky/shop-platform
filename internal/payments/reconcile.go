package payments

import (
	"context"
	"errors"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

// Reconcile replays interrupted POSTs under their original PSP key and checks
// delayed completions even if a webhook never arrives. The jobs use separate
// tickers so a slow provider cannot block backlog monitoring.
func (s *Service) Reconcile(ctx context.Context) {
	if s.registry.connections != nil {
		go s.periodic(ctx, 30*time.Second, s.revokeInstruments)
	}
	go s.periodic(ctx, 30*time.Second, s.collectBacklogMetrics)
	go s.periodic(ctx, 10*time.Second, s.resumeOperations)
	go s.periodic(ctx, 10*time.Second, s.processCompensations)
	s.periodic(ctx, 30*time.Second, s.checkPending)
}

func (s *Service) periodic(ctx context.Context, interval time.Duration, job func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := job(ctx); err != nil && ctx.Err() == nil {
			s.logger.Error("reconciliation failed", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) resumeOperations(ctx context.Context) error {
	// Never recreate an unknown operation after Stripe's idempotency retention window.
	rows, err := s.repo.db.Query(ctx, `SELECT key,operation,request_hash,application_id,shop_id FROM payments.idempotency_keys
        WHERE response_status=0 AND retry_at<=now() AND created_at>now()-interval '23 hours'
        ORDER BY retry_at LIMIT 20`)
	if err != nil {
		return err
	}
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (operation, error) {
		var op operation
		err := row.Scan(&op.Key, &op.Kind, &op.Hash, &op.ApplicationID, &op.ShopID)
		return op, err
	})
	if err != nil {
		return err
	}
	for _, op := range jobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := s.reserve(ctx, &op, nil, true)
		if err == nil && op.Code == 0 {
			err = s.run(ctx, &op)
		}
		if err != nil && !errors.Is(err, errBusy) {
			s.logger.Warn("payment recovery pending", zap.String("payment_id", op.PaymentID.String()), zap.Error(err))
		}
	}
	return nil
}

// readStripe always uses the original connection, even after the default
// routing changes. A response for another object must not select a payment.
func (s *Service) readStripe(ctx context.Context, pair scope.Pair, id uuid.UUID, account, ref string, refund bool) (*stripeObject, error) {
	provider, ok := s.registry.resolve(pair, id, account, ProviderStripe)
	stripe, isStripe := provider.(*StripeProvider)
	if !ok || !isStripe || ref == "" || ref == "." || ref == ".." {
		return nil, errConnection
	}
	path := "/v1/payment_intents/"
	if refund {
		path = "/v1/refunds/"
	}
	obj, err := stripe.request(ctx, path+url.PathEscape(ref), nil, uuid.Nil, nil)
	if err != nil {
		return nil, err
	}
	if obj.ID != ref {
		return nil, errStripeMismatch
	}
	return obj, nil
}

func (s *Service) checkPending(ctx context.Context) error {
	legacy := s.registry.connections == nil
	if legacy {
		if _, ok := s.registry.ByName(ProviderStripe); !ok {
			return nil
		}
	}
	// An older replica must not claim a poll slot after credential rotation.
	rows, err := s.repo.db.Query(ctx, `UPDATE payments.payments SET next_check_at=CASE
        WHEN status NOT IN ('failed','voided') THEN now()+interval '2 minutes'
        WHEN updated_at>now()-interval '24 hours' THEN now()+interval '2 hours' END
        WHERE id IN (SELECT id FROM payments.payments p WHERE provider_name IN ('stripe','qr_simulator') AND next_check_at<=now()
        AND (($1 AND connection_id IS NULL) OR (NOT $1 AND EXISTS (
            SELECT FROM payments.connections c WHERE c.id=p.connection_id AND c.revision=$2)))
        ORDER BY next_check_at LIMIT 20 FOR UPDATE SKIP LOCKED)
        RETURNING `+paymentColumns, legacy, s.registry.revision)
	if err != nil {
		return err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Payment, error) { return scanPayment(row) })
	if err != nil {
		return err
	}
	for _, p := range items {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ref := p.TransactionID
		if p.ProviderName == ProviderQRSimulator {
			if err := s.reconcileQR(ctx, s.registry.connections[p.ConnectionID], ref); err != nil {
				s.logger.Warn("pending QR simulator status", zap.String("payment_id", p.ID.String()), zap.Error(err))
			}
			continue
		}
		isRefund := p.Status == PaymentStatusRefundPending
		if isRefund {
			ref = p.RefundID
		}
		obj, err := s.readStripe(ctx, p.Pair, p.ConnectionID, p.AccountID, ref, isRefund)
		if err == nil && isRefund && obj.PaymentIntent != p.TransactionID {
			err = errStripeMismatch
		}
		if err == nil {
			if legacy {
				err = s.applyStripe(ctx, obj, isRefund)
			} else {
				err = s.applyStripeFor(ctx, s.registry.connections[p.ConnectionID], obj, isRefund)
			}
		}
		if err != nil {
			s.logger.Warn("pending Stripe status", zap.String("payment_id", p.ID.String()), zap.Error(err))
		}
	}
	return nil
}
