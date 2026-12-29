package orders

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	ErrOrderNotFound  = sql.ErrNoRows
	errCheckoutExists = errors.New("checkout already created")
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

func (r *Repository) checkoutOrder(ctx context.Context, userID uuid.UUID, fingerprint checkout) (*Order, error) {
	var id uuid.UUID
	var same bool
	err := r.pool.QueryRow(ctx, `SELECT id, checkout_request_hash=$3 FROM orders
        WHERE user_id=$1 AND checkout_key_hash=$2`, userID, fingerprint.keyHash, fingerprint.requestHash).Scan(&id, &same)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrOrderNotFound
	}
	if err != nil {
		return nil, err
	}
	if !same {
		return nil, ErrCheckoutConflict
	}
	order, err := r.getOwnedOrder(ctx, id, userID)
	if err != nil {
		return nil, err
	}
	// Challenges are only returned by the owner-only GET endpoint.
	order.paymentMethod, order.clientSecret, order.nextActionURL = "", "", ""
	return order, nil
}

// CreateOrderWithOutbox creates an order with items and writes an event to outbox in a transaction
func (r *Repository) CreateOrderWithOutbox(ctx context.Context, order *Order, fingerprint checkout, eventData map[string]interface{}) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		// Insert order
		tag, err := tx.Exec(ctx,
			`INSERT INTO orders (id, user_id, status, total_cents, currency, payment_method, created_at, updated_at,
             checkout_key_hash, checkout_request_hash)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9,''), NULLIF($10,''))
             ON CONFLICT (user_id,checkout_key_hash) DO NOTHING`,
			order.ID, order.UserID, order.Status, order.TotalCents, order.Currency, order.paymentMethod, order.CreatedAt, order.UpdatedAt,
			fingerprint.keyHash, fingerprint.requestHash,
		)
		if err != nil {
			return err
		}

		if tag.RowsAffected() == 0 {
			return errCheckoutExists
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

		return addEvent(ctx, tx, "order.created", eventData)
	})
}

func addEvent(ctx context.Context, tx pgx.Tx, eventType string, data map[string]interface{}) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (aggregate, event_type, payload) VALUES ('order',$1,$2)`, eventType, payload)
	return err
}

func nullUUID(u uuid.UUID) interface{} {
	if u == uuid.Nil {
		return nil
	}
	return u
}

const orderColumns = `id, user_id, status, total_cents, currency, latest_payment_id,
    payment_status, payment_method, client_secret, next_action_url, cancellation_pending,
    cancellation_attempt, payment_command, created_at, updated_at`

func scanOrder(row pgx.Row) (*Order, error) {
	var order Order
	var paymentID pgtype.UUID
	err := row.Scan(&order.ID, &order.UserID, &order.Status, &order.TotalCents, &order.Currency, &paymentID,
		&order.PaymentStatus, &order.paymentMethod, &order.clientSecret, &order.nextActionURL,
		&order.CancellationPending, &order.cancellationAttempt, &order.command, &order.CreatedAt, &order.UpdatedAt)
	if err == pgx.ErrNoRows {
		return nil, ErrOrderNotFound
	}
	if err != nil {
		return nil, err
	}
	if paymentID.Valid {
		order.LatestPaymentID = uuid.UUID(paymentID.Bytes)
	}
	return &order, nil
}

func (r *Repository) getOwnedOrder(ctx context.Context, orderID, userID uuid.UUID) (*Order, error) {
	order, err := scanOrder(r.pool.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE id=$1 AND user_id=$2`, orderID, userID))
	if err != nil {
		return nil, err
	}

	order.Items, err = r.items(ctx, orderID)
	return order, err
}

func (r *Repository) matchesItems(ctx context.Context, id uuid.UUID, items []OrderItemRequest) (bool, error) {
	if len(items) == 0 {
		return false, nil
	}
	lines, err := r.items(ctx, id)
	if err != nil || len(lines) != len(items) {
		return false, err
	}
	quantities := make(map[uuid.UUID]int, len(items))
	for _, line := range lines {
		quantities[line.ProductID] = line.Qty
	}
	for _, item := range items {
		if item.Qty <= 0 || quantities[item.ProductID] != item.Qty {
			return false, nil
		}
		delete(quantities, item.ProductID)
	}
	return true, nil
}

func (r *Repository) items(ctx context.Context, orderID uuid.UUID) ([]OrderItem, error) {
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
	return items, rows.Err()
}

// transition serializes HTTP cancellation, payment responses and Kafka events.
// The callback only changes local state. Never hold a DB lock during a network call.
func (r *Repository) transition(ctx context.Context, id uuid.UUID, apply func(*Order) error) (*Order, OrderStatus, error) {
	var order *Order
	var previous OrderStatus
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var err error
		order, err = scanOrder(tx.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE id=$1 FOR UPDATE`, id))
		if err != nil {
			return err
		}
		before := order.orderState
		previous = before.Status
		if err := apply(order); err != nil {
			return err
		}
		if order.orderState == before {
			return nil
		}
		_, err = tx.Exec(ctx, `UPDATE orders SET status=$2, latest_payment_id=$3, payment_status=$4,
            payment_method=$5, client_secret=$6, next_action_url=$7, cancellation_pending=$8,
            cancellation_attempt=$9, payment_command=$10,
            command_at=CASE WHEN payment_command <> $10 THEN now() ELSE command_at END,
            updated_at=now() WHERE id=$1`,
			id, order.Status, nullUUID(order.LatestPaymentID), order.PaymentStatus, order.paymentMethod,
			order.clientSecret, order.nextActionURL, order.CancellationPending, order.cancellationAttempt, order.command)
		if err != nil || order.Status == previous {
			return err
		}
		payload := map[string]interface{}{
			"order_id": id, "user_id": order.UserID, "total_cents": order.TotalCents,
			"currency": order.Currency, "previous_status": previous,
		}
		if order.reason != "" {
			payload["reason"] = order.reason
		}
		if order.LatestPaymentID != uuid.Nil {
			payload["payment_id"] = order.LatestPaymentID
		}
		return addEvent(ctx, tx, "order."+string(order.Status), payload)
	})
	return order, previous, err
}

// Lease one persisted command. A crash or timeout makes the same idempotent
// operation eligible for another worker after the lease expires.
func (r *Repository) claimCommand(ctx context.Context, id uuid.UUID) (*Order, error) {
	return scanOrder(r.pool.QueryRow(ctx, `UPDATE orders SET command_at=now()+interval '30 seconds'
        WHERE id=$1 AND payment_command <> '' AND command_at <= now() RETURNING `+orderColumns, id))
}

func (r *Repository) dueCommands(ctx context.Context) ([]uuid.UUID, error) {
	rows, err := r.pool.Query(ctx, `SELECT id FROM orders WHERE payment_command <> '' AND command_at <= now()
        ORDER BY command_at LIMIT 32`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// GetUnprocessedOutboxRecords retrieves unprocessed outbox records
func (r *Repository) GetUnprocessedOutboxRecords(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, event_id, aggregate, event_type, payload, created_at, processed_at
         FROM outbox o
         WHERE processed_at IS NULL AND NOT EXISTS (
             SELECT FROM outbox p WHERE p.processed_at IS NULL AND p.id < o.id
             AND p.payload->>'order_id' = o.payload->>'order_id'
         )
         ORDER BY id ASC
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
			&record.ID, &record.EventID, &record.Aggregate, &record.EventType,
			&record.Payload, &record.CreatedAt, &record.ProcessedAt,
		); err != nil {
			return nil, err
		}
		records = append(records, record)
	}

	return records, rows.Err()
}

// MarkOutboxRecordProcessed marks an outbox record as processed
func (r *Repository) MarkOutboxRecordProcessed(ctx context.Context, id int64) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE outbox SET processed_at = NOW() WHERE id = $1`,
		id,
	)
	return err
}
