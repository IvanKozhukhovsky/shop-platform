package reporting

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// Repository handles database operations for reporting
type Repository struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// NewRepository creates a new reporting repository
func NewRepository(pool *pgxpool.Pool, logger *zap.Logger) *Repository {
	return &Repository{
		pool:   pool,
		logger: logger,
	}
}

// IsEventProcessed checks if an event was already processed (idempotency)
func (r *Repository) IsEventProcessed(ctx context.Context, eventID string) (bool, error) {
	var count int
	err := r.pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM reporting.processed_events WHERE event_id = $1`,
		eventID,
	).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// MarkEventProcessed marks an event as processed
func (r *Repository) MarkEventProcessed(ctx context.Context, eventID, eventType, aggregateID string, occurredAt time.Time) error {
	_, err := r.pool.Exec(ctx,
		`INSERT INTO reporting.processed_events (event_id, event_type, aggregate_id, occurred_at)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (event_id) DO NOTHING`,
		eventID, eventType, aggregateID, occurredAt,
	)
	return err
}

// IncrementDailySales increments daily sales for a given date
func (r *Repository) IncrementDailySales(ctx context.Context, date time.Time, amountCents int64) error {
	_, err := r.pool.Exec(ctx,
		`INSERT INTO reporting.daily_sales (date, amount_cents, order_count)
		 VALUES ($1, $2, 1)
		 ON CONFLICT (date) 
		 DO UPDATE SET 
		   amount_cents = reporting.daily_sales.amount_cents + EXCLUDED.amount_cents,
		   order_count = reporting.daily_sales.order_count + 1`,
		date.UTC().Truncate(24*time.Hour), amountCents,
	)
	return err
}

// DecrementDailySales decrements daily sales (for cancellations/refunds)
func (r *Repository) DecrementDailySales(ctx context.Context, date time.Time, amountCents int64) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE reporting.daily_sales
		 SET amount_cents = GREATEST(0, amount_cents - $2),
		     order_count = GREATEST(0, order_count - 1)
		 WHERE date = $1`,
		date.UTC().Truncate(24*time.Hour), amountCents,
	)
	return err
}

// UpdateOrderStatus increments or decrements order count by status
func (r *Repository) UpdateOrderStatus(ctx context.Context, status string, amountCents int64, increment bool) error {
	if increment {
		_, err := r.pool.Exec(ctx,
			`INSERT INTO reporting.orders_by_status (status, count, total_amount_cents)
			 VALUES ($1, 1, $2)
			 ON CONFLICT (status)
			 DO UPDATE SET
			   count = reporting.orders_by_status.count + 1,
			   total_amount_cents = reporting.orders_by_status.total_amount_cents + EXCLUDED.total_amount_cents,
			   updated_at = NOW()`,
			status, amountCents,
		)
		return err
	}

	_, err := r.pool.Exec(ctx,
		`UPDATE reporting.orders_by_status
		 SET count = GREATEST(0, count - 1),
		     total_amount_cents = GREATEST(0, total_amount_cents - $2),
		     updated_at = NOW()
		 WHERE status = $1`,
		status, amountCents,
	)
	return err
}

// GetDailySales returns daily sales for a date range
func (r *Repository) GetDailySales(ctx context.Context, from, to time.Time) ([]DailySales, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT date, amount_cents, order_count
		 FROM reporting.daily_sales
		 WHERE date >= $1 AND date <= $2
		 ORDER BY date ASC`,
		from.UTC().Truncate(24*time.Hour), to.UTC().Truncate(24*time.Hour),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var sales []DailySales
	for rows.Next() {
		var s DailySales
		if err := rows.Scan(&s.Date, &s.AmountCents, &s.OrderCount); err != nil {
			return nil, err
		}
		sales = append(sales, s)
	}

	return sales, rows.Err()
}

// GetOrdersByStatus returns orders aggregated by status
func (r *Repository) GetOrdersByStatus(ctx context.Context) ([]OrdersByStatus, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT status, count, total_amount_cents, updated_at
		 FROM reporting.orders_by_status
		 ORDER BY status ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []OrdersByStatus
	for rows.Next() {
		var o OrdersByStatus
		if err := rows.Scan(&o.Status, &o.Count, &o.TotalAmountCents, &o.UpdatedAt); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}

	return orders, rows.Err()
}

