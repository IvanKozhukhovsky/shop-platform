package payments

import (
	"context"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/scope"
)

// The pre-connection schema did not store the merchant account. Only settled
// attempts can be adopted. xmin also detects changes that leave the visible
// status unchanged while the provider is being queried.
type adoptionRow struct {
	scope.Pair
	id, orderID              uuid.UUID
	provider                 ProviderName
	status                   PaymentStatus
	amount                   int
	currency, intent, refund string
	rowVersion, opVersion    string
}

type adoptionReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func adoptionSnapshot(ctx context.Context, db adoptionReader) ([]adoptionRow, error) {
	rows, err := db.Query(ctx, `
		SELECT p.application_id, p.shop_id, p.id, p.order_id, p.provider_name,
		       p.status, p.amount_cents, p.currency, COALESCE(p.transaction_id,''), COALESCE(p.refund_id,''),
		       p.xmin::text, COALESCE(current_op.xmin::text,''),
		       p.payment_method IS NOT NULL OR p.next_check_at IS NOT NULL OR
		       EXISTS (SELECT FROM payments.idempotency_keys WHERE response_status=0 OR lease_id IS NOT NULL) OR
		       current_op.response_status IS NOT DISTINCT FROM 202 OR
		       (p.last_operation_id IS NULL AND EXISTS (SELECT FROM payments.idempotency_keys k
		           WHERE k.payment_id=p.id AND k.response_status=202))
		FROM payments.payments p
		LEFT JOIN payments.idempotency_keys current_op ON current_op.operation_id=p.last_operation_id
		WHERE p.connection_id IS NULL
		ORDER BY p.id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (adoptionRow, error) {
		var a adoptionRow
		var busy bool
		err := row.Scan(&a.ApplicationID, &a.ShopID, &a.id, &a.orderID, &a.provider, &a.status, &a.amount,
			&a.currency, &a.intent, &a.refund, &a.rowVersion, &a.opVersion, &busy)
		if err != nil {
			return a, err
		}
		if !a.Valid() || busy {
			return a, errConnection
		}
		switch a.status {
		case PaymentStatusCaptured, PaymentStatusRefunded, PaymentStatusVoided, PaymentStatusFailed:
			return a, nil
		default:
			return a, errConnection
		}
	})
}

func (r *ProviderRegistry) verifyAdoption(ctx context.Context, rows []adoptionRow) error {
	for _, row := range rows {
		var target *connection
		for _, c := range r.connections {
			if c.Adopt && c.Pair == row.Pair && c.Provider == row.provider {
				if target != nil {
					return errConnection
				}
				target = c
			}
		}
		if target == nil {
			return errConnection
		}
		switch row.provider {
		case ProviderMock:
			// The mock provider has no external ledger.
		case ProviderStripe:
			if err := row.verifyStripe(ctx, r, target); err != nil {
				return err
			}
		default:
			return errConnection
		}
	}
	return nil
}

func (a adoptionRow) verifyStripe(ctx context.Context, reg *ProviderRegistry, c *connection) error {
	// Declined authorizations can have no Stripe reference. Failed attempts
	// are terminal and cannot be captured, voided or refunded.
	if a.status == PaymentStatusFailed && a.intent == "" && a.refund == "" {
		return nil
	}
	s := Service{registry: reg}
	intent, err := s.readStripe(ctx, a.Pair, c.ID, c.Account, a.intent, false)
	if err != nil || !intent.matches(a.intent, a.amount, a.currency, false) ||
		intent.Metadata.InternalPaymentID != a.id.String() ||
		(intent.Metadata.OrderID != "" && intent.Metadata.OrderID != a.orderID.String()) {
		return errConnection
	}
	switch a.status {
	case PaymentStatusVoided:
		if intent.Status != "canceled" || a.refund != "" {
			return errConnection
		}
	case PaymentStatusFailed:
		if (intent.Status != "requires_payment_method" && intent.Status != "canceled") || a.refund != "" {
			return errConnection
		}
	case PaymentStatusCaptured, PaymentStatusRefunded:
		if intent.Status != "succeeded" {
			return errConnection
		}
		if a.status == PaymentStatusCaptured && a.refund == "" {
			return nil
		}
		// A failed refund can leave its reference on a captured payment.
		refund, err := s.readStripe(ctx, a.Pair, c.ID, c.Account, a.refund, true)
		if err != nil || !refund.matches(a.intent, a.amount, a.currency, true) || refund.Metadata.InternalPaymentID != a.id.String() {
			return errConnection
		}
		if (a.status == PaymentStatusRefunded && refund.Status != "succeeded") ||
			(a.status == PaymentStatusCaptured && refund.Status != "failed" && refund.Status != "canceled") {
			return errConnection
		}
	default:
		return errConnection
	}
	return nil
}

// Only the short commit phase blocks legacy writes. No SQL connection is
// held across Stripe calls. Recheck the entire set to catch inserts as well
// as changes to already verified rows or their outstanding operations.
func confirmAdoption(ctx context.Context, tx pgx.Tx, snapshot []adoptionRow) error {
	if _, err := tx.Exec(ctx, `LOCK TABLE payments.idempotency_keys, payments.payments IN SHARE ROW EXCLUSIVE MODE NOWAIT`); err != nil {
		return err
	}
	current, err := adoptionSnapshot(ctx, tx)
	if err != nil {
		return err
	}
	if !slices.Equal(current, snapshot) {
		return errConnection
	}
	return nil
}
