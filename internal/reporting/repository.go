package reporting

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
)

type Repository struct {
	pool  *pgxpool.Pool
	pairs []scope.Pair
}

func NewRepository(pool *pgxpool.Pool, log *zap.Logger) *Repository {
	return NewScopedRepository(pool, log, []scope.Pair{{}})
}

func NewScopedRepository(pool *pgxpool.Pool, _ *zap.Logger, pairs []scope.Pair) *Repository {
	return &Repository{pool: pool, pairs: slices.Clone(pairs)}
}

var errScope = errors.New("reporting scope does not match deployment")

// ValidateScopes rejects accidental mode changes. Migration 001 seeds four
// empty status counters under the legacy pair even for an empty installation.
func (r *Repository) ValidateScopes(ctx context.Context) error {
	if len(r.pairs) == 0 {
		return errScope
	}
	for _, pair := range r.pairs {
		if !pair.Valid() && (pair != (scope.Pair{}) || len(r.pairs) != 1) {
			return errScope
		}
	}
	rows, err := r.pool.Query(ctx, `SELECT application_id,shop_id FROM reporting.order_states
		UNION SELECT application_id,shop_id FROM reporting.processed_events
		UNION SELECT application_id,shop_id FROM reporting.daily_sales
		UNION SELECT application_id,shop_id FROM reporting.orders_by_status WHERE count<>0 OR total_amount_cents<>0`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var p scope.Pair
		if err := rows.Scan(&p.ApplicationID, &p.ShopID); err != nil {
			return err
		}
		if !slices.Contains(r.pairs, p) {
			return errScope
		}
	}
	return rows.Err()
}

// An older snapshot or a second event for the same transition cannot undo a
// cancellation or add a second sale, even when it has a different event_id.
func canTransition(from, to string) bool {
	switch from {
	case "pending":
		return to == "confirmed" || to == "cancelled" || to == "failed"
	case "confirmed":
		return to == "cancelled"
	default:
		return false
	}
}

// The inbox, per-order state, status counts and sales balances commit together.
func (r *Repository) applyOrderEvent(ctx context.Context, event *kafka.Event, status string, data orderEvent) (bool, bool, error) {
	p := scope.FromContext(ctx)
	var changed, salesChanged bool
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, `INSERT INTO reporting.processed_events
			(event_id, event_type, aggregate_id, occurred_at, application_id, shop_id)
			VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (application_id,shop_id,event_id) DO NOTHING`,
			event.EventID, event.EventType, event.AggregateID, event.OccurredAt, p.ApplicationID, p.ShopID)
		if err != nil || result.RowsAffected() == 0 {
			return err
		}

		var saleDate *time.Time
		if status == "confirmed" {
			confirmedAt := data.ConfirmedAt
			if confirmedAt.IsZero() {
				confirmedAt = event.OccurredAt
			}
			date := confirmedAt.UTC().Truncate(24 * time.Hour)
			saleDate = &date
		}

		var paymentID *uuid.UUID
		if data.PaymentID != uuid.Nil {
			paymentID = &data.PaymentID
		}
		// ON CONFLICT serializes contenders for a previously unseen order.
		result, err = tx.Exec(ctx, `INSERT INTO reporting.order_states
			(order_id, status, currency, total_cents, sale_date, application_id, shop_id,
			 payment_id,payment_version,refunded_amount_minor)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (order_id) DO NOTHING`,
			data.OrderID, status, data.Currency, data.TotalCents, saleDate, p.ApplicationID, p.ShopID,
			paymentID, data.PaymentVersion, data.RefundedAmountMinor)
		if err != nil {
			return err
		}

		var previous string
		var previousSale *time.Time
		var previousRefund int64
		if result.RowsAffected() == 0 {
			var currency string
			var total *int64
			var previousPayment *uuid.UUID
			var previousVersion int64
			err = tx.QueryRow(ctx, `SELECT status, currency, total_cents, sale_date,
				payment_id,payment_version,refunded_amount_minor
				FROM reporting.order_states WHERE order_id = $1 AND application_id=$2 AND shop_id=$3 FOR UPDATE`,
				data.OrderID, p.ApplicationID, p.ShopID).
				Scan(&previous, &currency, &total, &previousSale, &previousPayment, &previousVersion, &previousRefund)
			sameSale := previous == "confirmed" && status == "confirmed"
			if err != nil || !sameSale && !canTransition(previous, status) {
				return err
			}
			if previous == "confirmed" {
				if data.PaymentVersion < previousVersion {
					return nil
				}
				changedPayment := previousPayment != nil && data.PaymentID != uuid.Nil && *previousPayment != data.PaymentID
				unpaidCancellation := status == "cancelled" && data.PaymentVersion > 0 && data.RefundedAmountMinor == 0
				conflictingVersion := data.PaymentVersion == previousVersion && data.RefundedAmountMinor != previousRefund
				if changedPayment || unpaidCancellation || conflictingVersion || data.RefundedAmountMinor < previousRefund {
					return fmt.Errorf("inconsistent payment for order %s", data.OrderID)
				}
				if sameSale {
					if data.PaymentVersion == previousVersion {
						return nil
					}
					// An existing sale always stays on its original accounting day.
					saleDate = previousSale
				}
			}
			if data.TotalCents == nil {
				data.TotalCents = total
			}
			if currency != data.Currency || total != nil && *data.TotalCents != *total {
				return fmt.Errorf("order amount or currency changed for %s", data.OrderID)
			}
			_, err = tx.Exec(ctx, `UPDATE reporting.order_states
				SET status = $2, total_cents = $3, sale_date = $4,
				    payment_id=$7, payment_version=$8, refunded_amount_minor=$9
				WHERE order_id = $1 AND application_id=$5 AND shop_id=$6`,
				data.OrderID, status, data.TotalCents, saleDate, p.ApplicationID, p.ShopID,
				paymentID, data.PaymentVersion, data.RefundedAmountMinor)
			if err != nil {
				return err
			}
		}

		if data.TotalCents == nil {
			return fmt.Errorf("missing order total for %s", data.OrderID)
		}
		amount := *data.TotalCents
		previousAmount := amount - previousRefund
		if status == "confirmed" {
			amount -= data.RefundedAmountMinor
		}
		if previous != "" {
			_, err = tx.Exec(ctx, `UPDATE reporting.orders_by_status
				SET count = GREATEST(0, count - 1),
				    total_amount_cents = GREATEST(0, total_amount_cents - $3), updated_at = now()
				WHERE currency = $1 AND status = $2 AND application_id=$4 AND shop_id=$5`,
				data.Currency, previous, previousAmount, p.ApplicationID, p.ShopID)
			if err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO reporting.orders_by_status
			(currency, status, count, total_amount_cents, application_id, shop_id) VALUES ($1, $2, 1, $3, $4, $5)
			ON CONFLICT (application_id, shop_id, currency, status) DO UPDATE SET
			count = reporting.orders_by_status.count + 1,
			total_amount_cents = reporting.orders_by_status.total_amount_cents + EXCLUDED.total_amount_cents,
			updated_at = now()`, data.Currency, status, amount, p.ApplicationID, p.ShopID)
		if err != nil {
			return err
		}

		changed = true
		salesChanged = saleDate != nil || previousSale != nil
		switch {
		case saleDate != nil && previousSale != nil:
			// Count the sale once. Cumulative snapshots cover missed events.
			_, err = tx.Exec(ctx, `UPDATE reporting.daily_sales
				SET amount_cents = amount_cents - $3
				WHERE currency = $1 AND date = $2 AND application_id=$4 AND shop_id=$5`,
				data.Currency, previousSale, previousAmount-amount, p.ApplicationID, p.ShopID)
		case saleDate != nil:
			_, err = tx.Exec(ctx, `INSERT INTO reporting.daily_sales
				(currency, date, amount_cents, order_count, application_id, shop_id) VALUES ($1, $2, $3, 1, $4, $5)
				ON CONFLICT (application_id, shop_id, currency, date) DO UPDATE SET
				amount_cents = reporting.daily_sales.amount_cents + EXCLUDED.amount_cents,
				order_count = reporting.daily_sales.order_count + 1`, data.Currency, saleDate, amount, p.ApplicationID, p.ShopID)
		case previousSale != nil:
			// Reverse a previously confirmed sale on the day it was counted.
			_, err = tx.Exec(ctx, `UPDATE reporting.daily_sales
				SET amount_cents = GREATEST(0, amount_cents - $3),
				    order_count = GREATEST(0, order_count - 1)
				WHERE currency = $1 AND date = $2 AND application_id=$4 AND shop_id=$5`,
				data.Currency, previousSale, previousAmount, p.ApplicationID, p.ShopID)
		}
		return err
	})
	return changed, salesChanged, err
}

func (r *Repository) GetDailySales(ctx context.Context, from, to time.Time, currency string) ([]DailySales, error) {
	p := scope.FromContext(ctx)
	if !slices.Contains(r.pairs, p) {
		return nil, errScope
	}
	rows, err := r.pool.Query(ctx,
		`SELECT date, amount_cents, order_count
		 FROM reporting.daily_sales
		 WHERE date >= $1 AND date <= $2 AND currency = $3 AND application_id=$4 AND shop_id=$5
		 ORDER BY date ASC`,
		from.UTC().Truncate(24*time.Hour), to.UTC().Truncate(24*time.Hour), currency, p.ApplicationID, p.ShopID,
	)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[DailySales])
}

func (r *Repository) GetOrdersByStatus(ctx context.Context, currency string) ([]OrdersByStatus, error) {
	p := scope.FromContext(ctx)
	if !slices.Contains(r.pairs, p) {
		return nil, errScope
	}
	rows, err := r.pool.Query(ctx,
		`SELECT status, count, total_amount_cents, updated_at
		 FROM reporting.orders_by_status
		 WHERE currency = $1 AND application_id=$2 AND shop_id=$3 ORDER BY status ASC`, currency, p.ApplicationID, p.ShopID,
	)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[OrdersByStatus])
}
