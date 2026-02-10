package orders

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	ErrOrderNotFound = sql.ErrNoRows
)

// Repository handles database operations for orders
type Repository struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// NewRepository creates a new orders repository
func NewRepository(pool *pgxpool.Pool, logger *zap.Logger) *Repository {
	return &Repository{
		pool:   pool,
		logger: logger,
	}
}

// CreateOrderWithOutbox creates an order with items and writes an event to outbox in a transaction
func (r *Repository) CreateOrderWithOutbox(ctx context.Context, order *Order, eventType string, eventData map[string]interface{}) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		// Insert order
		_, err := tx.Exec(ctx,
			`INSERT INTO orders (id, user_id, status, total_cents, latest_payment_id, created_at, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			order.ID, order.UserID, order.Status, order.TotalCents, nullUUID(order.LatestPaymentID), order.CreatedAt, order.UpdatedAt,
		)
		if err != nil {
			return err
		}

		// Insert order items
		for _, item := range order.Items {
			_, err := tx.Exec(ctx,
				`INSERT INTO order_items (order_id, product_id, qty, price_cents)
				 VALUES ($1, $2, $3, $4)`,
				item.OrderID, item.ProductID, item.Qty, item.PriceCents,
			)
			if err != nil {
				return err
			}
		}

		// Insert into outbox
		payloadJSON, err := json.Marshal(eventData)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx,
			`INSERT INTO outbox (aggregate, event_type, payload, created_at)
			 VALUES ($1, $2, $3, $4)`,
			"order", eventType, payloadJSON, time.Now(),
		)
		if err != nil {
			return err
		}

		return nil
	})
}

func nullUUID(u uuid.UUID) interface{} {
	if u == uuid.Nil {
		return nil
	}
	return u
}

// GetOrderByID retrieves an order by ID with all items
func (r *Repository) GetOrderByID(ctx context.Context, orderID uuid.UUID) (*Order, error) {
	var order Order
	var latestPaymentID pgtype.UUID
	err := r.pool.QueryRow(ctx,
		`SELECT id, user_id, status, total_cents, latest_payment_id, created_at, updated_at
		 FROM orders WHERE id = $1`,
		orderID,
	).Scan(
		&order.ID, &order.UserID, &order.Status, &order.TotalCents,
		&latestPaymentID, &order.CreatedAt, &order.UpdatedAt,
	)
	if err == nil && latestPaymentID.Valid {
		order.LatestPaymentID = uuid.UUID(latestPaymentID.Bytes)
	}
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, ErrOrderNotFound
		}
		return nil, err
	}

	// Load items
	rows, err := r.pool.Query(ctx,
		`SELECT order_id, product_id, qty, price_cents
		 FROM order_items WHERE order_id = $1`,
		orderID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []OrderItem
	for rows.Next() {
		var item OrderItem
		if err := rows.Scan(&item.OrderID, &item.ProductID, &item.Qty, &item.PriceCents); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	order.Items = items

	return &order, rows.Err()
}

// UpdateOrderStatus updates order status
func (r *Repository) UpdateOrderStatus(ctx context.Context, orderID uuid.UUID, status OrderStatus) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE orders SET status = $1, updated_at = NOW() WHERE id = $2`,
		status, orderID,
	)
	return err
}

// UpdateOrderStatusWithOutbox updates order status and writes event to outbox in a transaction
func (r *Repository) UpdateOrderStatusWithOutbox(ctx context.Context, orderID uuid.UUID, status OrderStatus, eventType string, eventData map[string]interface{}) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		// Update order
		_, err := tx.Exec(ctx,
			`UPDATE orders SET status = $1, updated_at = NOW() WHERE id = $2`,
			status, orderID,
		)
		if err != nil {
			return err
		}

		// Insert into outbox
		payloadJSON, err := json.Marshal(eventData)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx,
			`INSERT INTO outbox (aggregate, event_type, payload, created_at)
			 VALUES ($1, $2, $3, $4)`,
			"order", eventType, payloadJSON, time.Now(),
		)
		if err != nil {
			return err
		}

		return nil
	})
}

// GetUnprocessedOutboxRecords retrieves unprocessed outbox records
func (r *Repository) GetUnprocessedOutboxRecords(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, aggregate, event_type, payload, created_at, processed_at
		 FROM outbox
		 WHERE processed_at IS NULL
		 ORDER BY created_at ASC
		 LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var record OutboxRecord
		if err := rows.Scan(
			&record.ID, &record.Aggregate, &record.EventType,
			&record.Payload, &record.CreatedAt, &record.ProcessedAt,
		); err != nil {
			return nil, err
		}
		records = append(records, record)
	}

	return records, rows.Err()
}

// SetOrderPaymentID sets latest_payment_id for an order (after authorize)
func (r *Repository) SetOrderPaymentID(ctx context.Context, orderID, paymentID uuid.UUID) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE orders SET latest_payment_id = $1, updated_at = NOW() WHERE id = $2`,
		paymentID, orderID,
	)
	return err
}

// MarkOutboxRecordProcessed marks an outbox record as processed
func (r *Repository) MarkOutboxRecordProcessed(ctx context.Context, id int64) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE outbox SET processed_at = NOW() WHERE id = $1`,
		id,
	)
	return err
}

