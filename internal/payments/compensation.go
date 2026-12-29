package payments

import (
	"context"
	"errors"
	"net/url"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Verification must use the pinned account, object ID, original payment ID,
// full amount and currency. An event alone cannot authorize a refund.
type lateVerifier interface {
	VerifyLate(ctx context.Context, in *ProviderInput, refundID string) (PaymentStatus, error)
}

func (stripe *StripeProvider) VerifyLate(ctx context.Context, in *ProviderInput, refundID string) (PaymentStatus, error) {
	path, ref := "/v1/payment_intents/", in.ProviderPaymentID
	if refundID != "" {
		path, ref = "/v1/refunds/", refundID
	}
	if ref == "" || ref == "." || ref == ".." {
		return "", errStripeMismatch
	}
	obj, err := stripe.request(ctx, path+url.PathEscape(ref), nil, uuid.Nil, nil)
	if err != nil {
		return "", err
	}
	if obj.ID != ref || obj.Metadata.InternalPaymentID != in.InternalPaymentID.String() ||
		!obj.matches(in.ProviderPaymentID, in.AmountCents, in.Currency, refundID != "") {
		return "", errStripeMismatch
	}
	if refundID == "" {
		if obj.Metadata.OrderID != "" && obj.Metadata.OrderID != in.OrderID.String() {
			return "", errStripeMismatch
		}
		result, err := obj.intentResult()
		if err != nil {
			return "", err
		}
		return result.Status, nil
	}
	result, err := obj.refundResult()
	if err != nil {
		return "", err
	}
	return result.Status, nil
}

func terminalAttempt(status PaymentStatus) bool {
	return status == PaymentStatusFailed || status == PaymentStatusVoided
}

// Caller holds the payment lock and has validated the settlement reference.
// This side ledger deliberately cannot make a terminal order active again.
func (s *Service) queueCompensation(ctx context.Context, tx pgx.Tx, p *Payment) error {
	if !p.Valid() || !terminalAttempt(p.Status) || p.TransactionID == "" || p.ConnectionID == uuid.Nil || p.RefundID != "" {
		return errInvalidRequest
	}
	tag, err := tx.Exec(ctx, `INSERT INTO payments.late_settlements(payment_id) VALUES($1) ON CONFLICT DO NOTHING`, p.ID)
	if err == nil && tag.RowsAffected() == 1 {
		s.metrics.RecordDiscrepancy("mismatch")
		_, err = tx.Exec(ctx, `UPDATE payments.payments SET next_check_at=NULL WHERE id=$1`, p.ID)
	}
	return err
}

type lateSettlement struct {
	id, operation, lease uuid.UUID
	refund               string
}

func (s *Service) processCompensations(ctx context.Context) error {
	if s.registry.connections == nil {
		return nil
	}
	for range 10 {
		// Claim one job at a time. A slow network call cannot outlive the
		// leases of other jobs in this batch. Recovery always reuses the key.
		var job lateSettlement
		var expired bool
		err := s.repo.db.QueryRow(ctx, `UPDATE payments.late_settlements SET lease_id=gen_random_uuid(),
            next_check_at=now()+interval '1 minute'
            WHERE payment_id=(SELECT payment_id FROM payments.late_settlements
                WHERE state IN ('queued','pending') AND next_check_at<=now()
                ORDER BY next_check_at LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING payment_id,operation_id,lease_id,COALESCE(refund_id,''),created_at <= now()-interval '23 hours'`).
			Scan(&job.id, &job.operation, &job.lease, &job.refund, &expired)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		state := "review"
		if !expired {
			state, err = s.compensate(ctx, &job)
			if err != nil {
				// A transport failure says nothing about the debit or refund.
				// The lease will expire without losing the original PSP key.
				s.metrics.RecordDiscrepancy("unavailable")
				continue
			}
		}
		if state == "review" {
			s.metrics.RecordDiscrepancy("unknown")
		}
		_, err = s.repo.db.Exec(ctx, `UPDATE payments.late_settlements SET state=$3,refund_id=NULLIF($4,''),
          lease_id=NULL,updated_at=now(),next_check_at=now()+interval '30 seconds'
          WHERE payment_id=$1 AND lease_id=$2`, job.id, job.lease, state, job.refund)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) compensate(ctx context.Context, job *lateSettlement) (string, error) {
	p, err := scanPayment(s.repo.db.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments.payments
        WHERE id=$1 AND connection_id IN (SELECT id FROM payments.connections WHERE revision=$2)
        AND NOT EXISTS(SELECT FROM payments.idempotency_keys WHERE payment_id=$1 AND response_status=0)`, job.id, s.registry.revision))
	if err != nil {
		return "", err
	}
	provider, ok := s.registry.resolve(p.Pair, p.ConnectionID, p.AccountID, p.ProviderName)
	verifier, supported := provider.(lateVerifier)
	if !ok || !supported || !terminalAttempt(p.Status) || p.RefundID != "" || p.TransactionID == "" {
		return "review", nil
	}
	in := &ProviderInput{OperationID: job.operation, InternalPaymentID: p.ID, OrderID: p.OrderID, AmountCents: p.AmountCents,
		Currency: p.Currency, ProviderPaymentID: p.TransactionID, MethodID: p.MethodID, CaptureMode: p.CaptureMode}
	status, err := verifier.VerifyLate(ctx, in, job.refund)
	if errors.Is(err, ErrPaymentRefundFailed) || errors.Is(err, errStripeMismatch) || errors.Is(err, errQRMismatch) {
		return "review", nil
	}
	if err != nil {
		return "", err
	}
	if job.refund == "" {
		if status != PaymentStatusCaptured {
			return "review", nil
		}
		result, err := provider.Refund(ctx, in)
		if errors.Is(err, ErrPaymentRefundFailed) || errors.Is(err, errStripeMismatch) || errors.Is(err, errQRMismatch) {
			return "review", nil
		}
		if err != nil {
			return "", err
		}
		if result == nil || result.RefundID == "" {
			return "review", nil
		}
		job.refund, status = result.RefundID, result.Status
	}
	switch status {
	case PaymentStatusRefunded:
		return "refunded", nil
	case PaymentStatusRefundPending:
		return "pending", nil
	default:
		return "review", nil
	}
}
