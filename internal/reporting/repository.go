package reporting

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool, _ *zap.Logger) *Repository {
	return &Repository{pool: pool}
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
	var changed, salesChanged bool
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, `INSERT INTO reporting.processed_events
			(event_id, event_type, aggregate_id, occurred_at)
			VALUES ($1, $2, $3, $4) ON CONFLICT (event_id) DO NOTHING`,
			event.EventID, event.EventType, event.AggregateID, event.OccurredAt)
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

		// ON CONFLICT serializes contenders for a previously unseen order.
		result, err = tx.Exec(ctx, `INSERT INTO reporting.order_states
			(order_id, status, currency, total_cents, sale_date)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT (order_id) DO NOTHING`,
			data.OrderID, status, data.Currency, data.TotalCents, saleDate)
		if err != nil {
			return err
		}

		var previous string
		var previousSale *time.Time
		if result.RowsAffected() == 0 {
			var currency string
			var total *int64
			err = tx.QueryRow(ctx, `SELECT status, currency, total_cents, sale_date
				FROM reporting.order_states WHERE order_id = $1 FOR UPDATE`, data.OrderID).
				Scan(&previous, &currency, &total, &previousSale)
			if err != nil || !canTransition(previous, status) {
				return err
			}
			if data.TotalCents == nil {
				data.TotalCents = total
			}
			if currency != data.Currency || total != nil && *data.TotalCents != *total {
				return fmt.Errorf("order amount or currency changed for %s", data.OrderID)
			}
			_, err = tx.Exec(ctx, `UPDATE reporting.order_states
				SET status = $2, total_cents = $3, sale_date = $4 WHERE order_id = $1`,
				data.OrderID, status, data.TotalCents, saleDate)
			if err != nil {
				return err
			}
		}

		if data.TotalCents == nil {
			return fmt.Errorf("missing order total for %s", data.OrderID)
		}
		amount := *data.TotalCents
		if previous != "" {
			_, err = tx.Exec(ctx, `UPDATE reporting.orders_by_status
				SET count = GREATEST(0, count - 1),
				    total_amount_cents = GREATEST(0, total_amount_cents - $3), updated_at = now()
				WHERE currency = $1 AND status = $2`, data.Currency, previous, amount)
			if err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO reporting.orders_by_status
			(currency, status, count, total_amount_cents) VALUES ($1, $2, 1, $3)
			ON CONFLICT (currency, status) DO UPDATE SET
			count = reporting.orders_by_status.count + 1,
			total_amount_cents = reporting.orders_by_status.total_amount_cents + EXCLUDED.total_amount_cents,
			updated_at = now()`, data.Currency, status, amount)
		if err != nil {
			return err
		}

		changed = true
		salesChanged = saleDate != nil || previousSale != nil
		switch {
		case saleDate != nil:
			_, err = tx.Exec(ctx, `INSERT INTO reporting.daily_sales
				(currency, date, amount_cents, order_count) VALUES ($1, $2, $3, 1)
				ON CONFLICT (currency, date) DO UPDATE SET
				amount_cents = reporting.daily_sales.amount_cents + EXCLUDED.amount_cents,
				order_count = reporting.daily_sales.order_count + 1`, data.Currency, saleDate, amount)
		case previousSale != nil:
			// Reverse a previously confirmed sale on the day it was counted.
			_, err = tx.Exec(ctx, `UPDATE reporting.daily_sales
				SET amount_cents = GREATEST(0, amount_cents - $3),
				    order_count = GREATEST(0, order_count - 1)
				WHERE currency = $1 AND date = $2`, data.Currency, previousSale, amount)
		}
		return err
	})
	return changed, salesChanged, err
}

func (r *Repository) GetDailySales(ctx context.Context, from, to time.Time, currency string) ([]DailySales, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT date, amount_cents, order_count
		 FROM reporting.daily_sales
		 WHERE date >= $1 AND date <= $2 AND currency = $3
		 ORDER BY date ASC`,
		from.UTC().Truncate(24*time.Hour), to.UTC().Truncate(24*time.Hour), currency,
	)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[DailySales])
}

func (r *Repository) GetOrdersByStatus(ctx context.Context, currency string) ([]OrdersByStatus, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT status, count, total_amount_cents, updated_at
		 FROM reporting.orders_by_status
		 WHERE currency = $1 ORDER BY status ASC`, currency,
	)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[OrdersByStatus])
}
