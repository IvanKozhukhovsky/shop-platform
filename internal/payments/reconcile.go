package payments

import (
	"context"
	"errors"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

// Reconcile replays interrupted POSTs under their original PSP key and checks
// delayed completions even if a webhook never arrives. The jobs use separate
// tickers so a slow provider cannot block backlog monitoring.
func (s *Service) Reconcile(ctx context.Context) {
	go s.periodic(ctx, 30*time.Second, s.collectBacklogMetrics)
	go s.periodic(ctx, 10*time.Second, s.resumeOperations)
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

func (s *Service) checkPending(ctx context.Context) error {
	prov, ok := s.registry.ByName(ProviderStripe)
	if !ok {
		return nil
	}
	stripe, ok := prov.(*StripeProvider)
	if !ok {
		return nil
	}
	rows, err := s.repo.db.Query(ctx, `UPDATE payments.payments SET next_check_at=now()+interval '2 minutes'
        WHERE id IN (SELECT id FROM payments.payments WHERE provider_name='stripe' AND next_check_at<=now()
        ORDER BY next_check_at LIMIT 20 FOR UPDATE SKIP LOCKED)
        RETURNING `+paymentColumns)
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
		path := "/v1/payment_intents/" + url.PathEscape(p.TransactionID)
		isRefund := p.Status == PaymentStatusRefundPending
		if isRefund {
			path = "/v1/refunds/" + url.PathEscape(p.RefundID)
		}
		obj, err := stripe.request(ctx, path, nil, uuid.Nil, nil)
		if err == nil {
			err = s.applyStripe(ctx, obj, isRefund)
		}
		if err != nil {
			s.logger.Warn("pending Stripe status", zap.String("payment_id", p.ID.String()), zap.Error(err))
		}
	}
	return nil
}
