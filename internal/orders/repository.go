package orders

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

var (
	ErrOrderNotFound  = sql.ErrNoRows
	errCheckoutExists = errors.New("checkout already created")
)

// Repository handles database operations for orders
type Repository struct {
	pairs  []scope.Pair
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// NewRepository creates a new orders repository
func NewRepository(pool *pgxpool.Pool, logger *zap.Logger) *Repository {
	return NewScopedRepository(pool, logger, []scope.Pair{{}})
}

func NewScopedRepository(pool *pgxpool.Pool, logger *zap.Logger, pairs []scope.Pair) *Repository {
	return &Repository{pool: pool, logger: logger, pairs: slices.Clone(pairs)}
}

// ValidateScopes prevents either deployment from consuming work left by the other.
func (r *Repository) ValidateScopes(ctx context.Context) error {
	legacy := slices.Contains(r.pairs, scope.Pair{})
	if len(r.pairs) == 0 || (legacy && len(r.pairs) != 1) {
		return errors.New("invalid Orders deployment scopes")
	}
	rows, err := r.pool.Query(ctx, `SELECT application_id,shop_id FROM orders.orders
        UNION SELECT application_id,shop_id FROM orders.outbox
        UNION SELECT application_id,shop_id FROM orders.payment_inbox
        UNION SELECT application_id,shop_id FROM orders.payment_attempts`)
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
			return errors.New("orders deployment scope does not match stored data")
		}
	}
	return rows.Err()
}

func (r *Repository) checkoutOrder(ctx context.Context, userID uuid.UUID, fingerprint checkout) (*Order, error) {
	var id uuid.UUID
	var same bool
	pair := scope.FromContext(ctx)
	err := r.pool.QueryRow(ctx, `SELECT id, checkout_request_hash=$3 FROM orders
        WHERE user_id=$1 AND checkout_key_hash=$2 AND application_id=$4 AND shop_id=$5`,
		userID, fingerprint.keyHash, fingerprint.requestHash, pair.ApplicationID, pair.ShopID).Scan(&id, &same)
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
	order.savedInstrumentID = uuid.Nil
	return order, nil
}

// CreateOrderWithOutbox creates an order with items and writes an event to outbox in a transaction
func (r *Repository) CreateOrderWithOutbox(ctx context.Context, order *Order, fingerprint checkout, eventData map[string]interface{}) error {
	if order.Pair != scope.FromContext(ctx) || !slices.Contains(r.pairs, order.Pair) {
		return ErrInvalidOrder
	}
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		// Insert order
		tag, err := tx.Exec(ctx,
			`INSERT INTO orders (id, user_id, status, total_cents, currency, payment_method, created_at, updated_at,
             checkout_key_hash, checkout_request_hash, application_id, shop_id, method_id, capture_mode, saved_instrument_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9,''), NULLIF($10,''),$11,$12,$13,$14,$15)
             ON CONFLICT ON CONSTRAINT orders_checkout_key DO NOTHING`,
			order.ID, order.UserID, order.Status, order.TotalCents, order.Currency, order.paymentMethod, order.CreatedAt, order.UpdatedAt,
			fingerprint.keyHash, fingerprint.requestHash, order.ApplicationID, order.ShopID, order.MethodID, order.CaptureMode, nullUUID(order.savedInstrumentID),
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
				`INSERT INTO order_items (order_id, product_id, qty, price_cents, currency)
				 VALUES ($1, $2, $3, $4, $5)`,
				item.OrderID, item.ProductID, item.Qty, item.PriceCents, item.Currency,
			)
			if err != nil {
				return err
			}
		}

		return addEvent(ctx, tx, "order.created", eventData)
	})
}

func addEvent(ctx context.Context, tx pgx.Tx, eventType string, data map[string]interface{}) error {
	pair := scope.FromContext(ctx)
	if pair.Valid() {
		data["application_id"] = pair.ApplicationID
		data["shop_id"] = pair.ShopID
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (aggregate, event_type, payload,application_id,shop_id) VALUES ('order',$1,$2,$3,$4)`,
		eventType, payload, pair.ApplicationID, pair.ShopID)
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
    cancellation_attempt, payment_command, created_at, updated_at, application_id, shop_id,
    payment_version, payment_operation_id, payment_operation, method_id, capture_mode,
    reservation_expires_at,attempt_no,command_tries,needs_review,saved_instrument_id,
    refunded_amount_minor,pending_refund_amount_minor,pending_refund_owned,sale_confirmed_at`

func scanOrder(row pgx.Row) (*Order, error) {
	var order Order
	var paymentID, operationID, savedID pgtype.UUID
	var expiry, confirmed *time.Time
	err := row.Scan(&order.ID, &order.UserID, &order.Status, &order.TotalCents, &order.Currency, &paymentID,
		&order.PaymentStatus, &order.paymentMethod, &order.clientSecret, &order.nextActionURL,
		&order.CancellationPending, &order.cancellationAttempt, &order.command, &order.CreatedAt, &order.UpdatedAt,
		&order.ApplicationID, &order.ShopID, &order.paymentVersion, &operationID, &order.operation, &order.MethodID, &order.CaptureMode,
		&expiry, &order.attemptNo, &order.commandTries, &order.needsReview, &savedID,
		&order.RefundedAmountMinor, &order.PendingRefundAmountMinor, &order.pendingRefundOwned, &confirmed)
	if err == pgx.ErrNoRows {
		return nil, ErrOrderNotFound
	}
	if err != nil {
		return nil, err
	}
	if confirmed != nil {
		order.saleConfirmedAt = *confirmed
	}
	if expiry != nil {
		order.ReservationExpiresAt = *expiry
	}
	if operationID.Valid {
		order.operationID = uuid.UUID(operationID.Bytes)
	}
	if savedID.Valid {
		order.savedInstrumentID = uuid.UUID(savedID.Bytes)
	}
	if paymentID.Valid {
		order.LatestPaymentID = uuid.UUID(paymentID.Bytes)
	}
	return &order, nil
}

func (r *Repository) getOwnedOrder(ctx context.Context, orderID, userID uuid.UUID) (*Order, error) {
	pair := scope.FromContext(ctx)
	order, err := scanOrder(r.pool.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders
        WHERE id=$1 AND user_id=$2 AND application_id=$3 AND shop_id=$4`, orderID, userID, pair.ApplicationID, pair.ShopID))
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
	pair := scope.FromContext(ctx)
	rows, err := r.pool.Query(ctx,
		`SELECT i.order_id, i.product_id, i.qty, i.price_cents, i.currency
         FROM order_items i JOIN orders o ON o.id=i.order_id
         WHERE i.order_id=$1 AND o.application_id=$2 AND o.shop_id=$3`,
		orderID, pair.ApplicationID, pair.ShopID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []OrderItem
	for rows.Next() {
		var item OrderItem
		if err := rows.Scan(&item.OrderID, &item.ProductID, &item.Qty, &item.PriceCents, &item.Currency); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

type paymentReceipt struct {
	id     uuid.UUID
	digest [32]byte
}

// The receipt and order projection commit in the same transaction, even
// when an HTTP response has already applied this revision.
func (e *paymentReceipt) record(ctx context.Context, tx pgx.Tx, pair scope.Pair) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO orders.payment_inbox(application_id,shop_id,event_id,digest)
        VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, pair.ApplicationID, pair.ShopID, e.id, e.digest[:])
	if err != nil || tag.RowsAffected() == 1 {
		return err == nil, err
	}
	var digest []byte
	err = tx.QueryRow(ctx, `SELECT digest FROM orders.payment_inbox WHERE application_id=$1 AND shop_id=$2 AND event_id=$3`, pair.ApplicationID, pair.ShopID, e.id).Scan(&digest)
	if err == nil && !bytes.Equal(digest, e.digest[:]) {
		err = errors.New("conflicting payment event ID")
	}
	return false, err
}

// transition serializes HTTP cancellation, payment responses and Kafka events.
// The callback only changes local state. Never hold a DB lock during a network call.
func (r *Repository) transition(ctx context.Context, id uuid.UUID, receipt *paymentReceipt, apply func(*Order) error) (*Order, OrderStatus, error) {
	pair := scope.FromContext(ctx)
	var order *Order
	var previous OrderStatus
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var err error
		order, err = scanOrder(tx.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE id=$1 AND application_id=$2 AND shop_id=$3 FOR UPDATE`, id, pair.ApplicationID, pair.ShopID))
		if err != nil {
			return err
		}
		before := order.orderState
		previous = before.Status
		if receipt != nil {
			if fresh, err := receipt.record(ctx, tx, pair); !fresh || err != nil {
				return err
			}
		}
		if err := apply(order); err != nil {
			return err
		}
		// Retain the opaque reference only while waiting for inventory or
		// retrying an uncertain authorization. Refunds use the payment ID.
		if order.Status != OrderStatusPending || (order.LatestPaymentID != uuid.Nil && order.command != authorize) {
			order.savedInstrumentID = uuid.Nil
		}
		if order.orderState == before {
			return nil
		}
		if order.Valid() && order.LatestPaymentID != uuid.Nil {
			if err := saveAttempt(ctx, tx, order); err != nil {
				return err
			}
		}
		var expiry, confirmed *time.Time
		if !order.ReservationExpiresAt.IsZero() {
			expiry = &order.ReservationExpiresAt
		}
		if order.Status == OrderStatusConfirmed && order.saleConfirmedAt.IsZero() {
			order.saleConfirmedAt = time.Now().UTC().Truncate(time.Microsecond)
		}
		if !order.saleConfirmedAt.IsZero() {
			confirmed = &order.saleConfirmedAt
		}
		_, err = tx.Exec(ctx, `UPDATE orders SET status=$2, latest_payment_id=$3, payment_status=$4,
            payment_method=$5, client_secret=$6, next_action_url=$7, cancellation_pending=$8,
            cancellation_attempt=$9, payment_command=$10,
            command_at=CASE WHEN payment_command <> $10 THEN now() ELSE command_at END,
            payment_version=$11,payment_operation_id=$12,payment_operation=$13,
            reservation_expires_at=$16,attempt_no=$17,method_id=$18,capture_mode=$19,needs_review=$20,saved_instrument_id=$21,
            command_tries=CASE WHEN payment_command <> $10 THEN 0 ELSE command_tries END,
            refunded_amount_minor=$22,pending_refund_amount_minor=$23,pending_refund_owned=$24,sale_confirmed_at=$25,
            updated_at=now() WHERE id=$1 AND application_id=$14 AND shop_id=$15`,
			id, order.Status, nullUUID(order.LatestPaymentID), order.PaymentStatus, order.paymentMethod,
			order.clientSecret, order.nextActionURL, order.CancellationPending, order.cancellationAttempt, order.command,
			order.paymentVersion, nullUUID(order.operationID), order.operation, pair.ApplicationID, pair.ShopID, expiry, order.attemptNo, order.MethodID, order.CaptureMode, order.needsReview, nullUUID(order.savedInstrumentID),
			order.RefundedAmountMinor, order.PendingRefundAmountMinor, order.pendingRefundOwned, confirmed)
		if err != nil {
			return err
		}
		eventType := "order." + string(order.Status)
		if order.Status == previous {
			// A cancellation can compensate a late charge on an order that
			// never sold. Such a refund must not create a sale in Reporting.
			if order.Status != OrderStatusConfirmed || order.RefundedAmountMinor <= before.RefundedAmountMinor {
				return nil
			}
			eventType = "order.partially_refunded"
			if order.RefundedAmountMinor == order.TotalCents {
				eventType = "order.refunded"
			}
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
		if order.Valid() && order.paymentVersion > 0 {
			payload["payment_version"] = order.paymentVersion
			payload["refunded_amount_minor"] = order.RefundedAmountMinor
			if confirmed != nil {
				payload["confirmed_at"] = *confirmed
			}
		}
		return addEvent(ctx, tx, eventType, payload)
	})
	return order, previous, err
}

// Lease one persisted command. A crash or timeout makes the same idempotent
// operation eligible for another worker after the lease expires.
func (r *Repository) claimCommand(ctx context.Context, id uuid.UUID) (*Order, error) {
	pair := scope.FromContext(ctx)
	return scanOrder(r.pool.QueryRow(ctx, `UPDATE orders SET command_at=now()+interval '30 seconds',command_tries=command_tries+1
        WHERE id=$1 AND application_id=$2 AND shop_id=$3 AND payment_command <> '' AND command_at <= now() RETURNING `+orderColumns, id, pair.ApplicationID, pair.ShopID))
}

func (r *Repository) dueCommands(ctx context.Context) ([]uuid.UUID, error) {
	pair := scope.FromContext(ctx)
	rows, err := r.pool.Query(ctx, `SELECT id FROM orders WHERE application_id=$1 AND shop_id=$2 AND payment_command <> '' AND command_at <= now()
        ORDER BY command_at LIMIT 32`, pair.ApplicationID, pair.ShopID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// GetUnprocessedOutboxRecords retrieves unprocessed outbox records
func (r *Repository) GetUnprocessedOutboxRecords(ctx context.Context, limit int) ([]OutboxRecord, error) {
	pair := scope.FromContext(ctx)
	rows, err := r.pool.Query(ctx,
		`SELECT id, event_id, aggregate, event_type, payload, created_at, processed_at
         FROM outbox o
         WHERE o.application_id=$2 AND o.shop_id=$3 AND processed_at IS NULL AND NOT EXISTS (
             SELECT FROM outbox p WHERE p.processed_at IS NULL AND p.id < o.id
             AND p.application_id=o.application_id AND p.shop_id=o.shop_id
             AND p.payload->>'order_id' = o.payload->>'order_id'
         )
         ORDER BY id ASC
		 LIMIT $1`,
		limit, pair.ApplicationID, pair.ShopID,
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
	pair := scope.FromContext(ctx)
	_, err := r.pool.Exec(ctx,
		`UPDATE outbox SET processed_at = NOW() WHERE id = $1 AND application_id=$2 AND shop_id=$3`,
		id, pair.ApplicationID, pair.ShopID,
	)
	return err
}
