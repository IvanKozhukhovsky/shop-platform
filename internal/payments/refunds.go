package payments

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

var errRefundBalance = errors.New("insufficient refundable balance")

type refundRequest struct {
	Amount   int    `json:"amount_minor"`
	Currency string `json:"currency"`
}

// The caller holds the payment row lock. Serializing the entire decision
// keeps recovery, provider callbacks and regular requests on one balance.
func (s *Service) reserveRefund(ctx context.Context, tx pgx.Tx, p *Payment, op *operation, fresh bool) error {
	if !fresh {
		// The original amount and request format must survive timeouts and
		// changes in account configuration. Never recalculate on a retry.
		return tx.QueryRow(ctx, `SELECT amount_minor,explicit_amount FROM payments.refunds
            WHERE operation_id=$1 AND payment_id=$2 AND currency=$3 AND state='processing'
            AND charge_reference IS NOT DISTINCT FROM NULLIF($4,'')
            AND connection_id IS NOT DISTINCT FROM NULLIF($5::uuid,'00000000-0000-0000-0000-000000000000')`,
			op.ID, p.ID, p.Currency, p.TransactionID, p.ConnectionID).Scan(&op.refundAmount, &op.explicitRefund)
	}
	var success, held int
	err := tx.QueryRow(ctx, `SELECT COALESCE(sum(amount_minor) FILTER (WHERE state='succeeded'),0),
        COALESCE(sum(amount_minor) FILTER (WHERE state IN ('processing','pending')),0)
        FROM payments.refunds WHERE payment_id=$1`, p.ID).Scan(&success, &held)
	if err != nil {
		return err
	}
	available := p.AmountCents - success - held
	if held != 0 || available <= 0 {
		return errRefundBalance
	}

	op.refundAmount = available
	op.explicitRefund = op.requested != nil || success > 0
	if op.requested != nil {
		if !validAmount(op.requested.Amount, op.requested.Currency) || op.requested.Currency != p.Currency {
			return errInvalidRequest
		}
		if op.requested.Amount > available {
			return errRefundBalance
		}
		op.refundAmount = op.requested.Amount
	}
	if op.explicitRefund {
		// A disabled connection still owns its past captures. Never grant
		// partial-refund rights based on the shop's current default route.
		c := s.registry.connections[p.ConnectionID]
		if c == nil || c.Pair != p.Pair || c.Account != p.AccountID || c.Provider != p.ProviderName || !c.PartialRefunds ||
			(c.Provider != ProviderStripe && c.Provider != ProviderMock) {
			return errInvalidRequest
		}
		var revision int64
		if err := tx.QueryRow(ctx, `SELECT revision FROM payments.connections WHERE id=$1 FOR SHARE`, c.ID).Scan(&revision); err != nil || revision != s.registry.revision {
			return errConnection
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO payments.refunds(operation_id,payment_id,connection_id,charge_reference,currency,amount_minor,explicit_amount,state)
        SELECT $1,id,connection_id,transaction_id,currency,$3,$4,'processing' FROM payments.payments WHERE id=$2`,
		op.ID, p.ID, op.refundAmount, op.explicitRefund)
	return err
}

// Keep the single compatibility pointer on payments for polling the current
// operation. The immutable per-operation reference is retained in this ledger.
func recordRefund(ctx context.Context, tx pgx.Tx, p *Payment, d *paymentv2.Data) error {
	var amount int
	var explicit bool
	err := tx.QueryRow(ctx, `UPDATE payments.refunds SET state=$3,provider_ref=NULLIF($4,''),updated_at=now()
        WHERE operation_id=$1 AND payment_id=$2 AND currency=$5
        AND (state='processing' OR (state='pending' AND provider_ref=$4 AND $3<>'pending'))
        RETURNING amount_minor,explicit_amount`, d.OperationID, p.ID, d.OperationStatus, p.RefundID, p.Currency).Scan(&amount, &explicit)
	if err != nil {
		return err
	}
	if !explicit {
		return nil // Keep the original full-refund wire format.
	}
	d.RefundAmountMinor = amount
	if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(amount_minor),0) FROM payments.refunds
        WHERE payment_id=$1 AND state='succeeded'`, p.ID).Scan(&d.RefundedAmountMinor); err != nil {
		return err
	}
	if d.RefundedAmountMinor > p.AmountCents {
		return errRefundBalance
	}
	return nil
}

type refundSummary struct {
	scope.Pair
	PaymentID uuid.UUID       `json:"payment_id"`
	Amount    int             `json:"amount_minor"`
	Currency  string          `json:"currency"`
	Refunded  int             `json:"refunded_amount_minor"`
	Reserved  int             `json:"pending_refund_amount_minor"`
	Available int             `json:"refundable_amount_minor"`
	Refunds   json.RawMessage `json:"refunds"`
}

// One consistent snapshot includes the command whose POST may have timed
// out before a provider reference was received. The public view has no PSP IDs.
func (r *Repository) refundSummary(ctx context.Context, pair scope.Pair, id uuid.UUID) (refundSummary, error) {
	v := refundSummary{Pair: pair, PaymentID: id}
	var status PaymentStatus
	err := r.db.QueryRow(ctx, `SELECT p.amount_cents,p.currency,p.status,
        COALESCE(sum(amount_minor) FILTER (WHERE state='succeeded'),0),
        COALESCE(sum(amount_minor) FILTER (WHERE state IN ('processing','pending')),0),
        COALESCE(jsonb_agg(jsonb_build_object('operation_id',r.operation_id,'amount_minor',r.amount_minor,
          'state',r.state) ORDER BY r.created_at DESC,r.operation_id)
          FILTER (WHERE r.operation_id IS NOT NULL AND r.n<=50),'[]'::jsonb)
        FROM payments.payments p LEFT JOIN LATERAL (
          SELECT *,row_number() OVER (ORDER BY created_at DESC,operation_id) n
          FROM payments.refunds WHERE payment_id=p.id
        ) r ON true WHERE p.application_id=$1 AND p.shop_id=$2 AND p.id=$3 GROUP BY p.id`,
		pair.ApplicationID, pair.ShopID, id).Scan(&v.Amount, &v.Currency, &status, &v.Refunded, &v.Reserved, &v.Refunds)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, ErrPaymentNotFound
	}
	if err != nil {
		return v, err
	}
	switch status {
	case PaymentStatusCaptured, PaymentStatusRefundPending:
		v.Available = v.Amount - v.Refunded - v.Reserved
	case PaymentStatusRefunded:
		v.Refunded = v.Amount // includes adopted, already-refunded legacy charges
	}
	return v, nil
}
