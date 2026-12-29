package payments

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

var (
	ErrPaymentNotFound = errors.New("payment not found")
)

type Repository struct {
	db     *pgxpool.Pool
	logger *zap.Logger
}

func NewRepository(db *pgxpool.Pool, logger *zap.Logger) *Repository {
	return &Repository{
		db:     db,
		logger: logger,
	}
}

// GetPendingOutboxEvents retrieves pending outbox events
func (r *Repository) GetPendingOutboxEvents(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.db.Query(
		ctx,
		`SELECT id, event_id, aggregate_id, event_type, payload, created_at, processed_at, application_id, shop_id
		 FROM payments.outbox o
         WHERE processed_at IS NULL AND NOT EXISTS (
             SELECT 1 FROM payments.outbox prev
             WHERE prev.aggregate_id=o.aggregate_id AND prev.id<o.id AND prev.processed_at IS NULL
         )
         ORDER BY id ASC
		 LIMIT $1`,
		limit,
	)

	if err != nil {
		return nil, fmt.Errorf("failed to get pending outbox events: %w", err)
	}
	defer rows.Close()

	var events []OutboxRecord
	for rows.Next() {
		var event OutboxRecord
		err := rows.Scan(&event.ID, &event.EventID, &event.AggregateID, &event.EventType, &event.Payload, &event.CreatedAt, &event.ProcessedAt, &event.ApplicationID, &event.ShopID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan outbox event: %w", err)
		}
		events = append(events, event)
	}

	return events, rows.Err()
}

// MarkOutboxEventProcessed marks an outbox event as processed
func (r *Repository) MarkOutboxEventProcessed(ctx context.Context, id int64) error {
	_, err := r.db.Exec(
		ctx,
		`UPDATE payments.outbox
		 SET processed_at = NOW()
		 WHERE id = $1`,
		id,
	)

	if err != nil {
		return fmt.Errorf("failed to mark outbox event as processed: %w", err)
	}

	return nil
}

// CleanupExpiredIdempotencyKeys removes expired idempotency keys
func (r *Repository) CleanupExpiredIdempotencyKeys(ctx context.Context) error {
	_, err := r.db.Exec(
		ctx,
		`DELETE FROM payments.idempotency_keys
		 WHERE response_status <> 0 AND expires_at < NOW() AND application_id='00000000-0000-0000-0000-000000000000'`,
	)

	if err != nil {
		return fmt.Errorf("failed to cleanup expired idempotency keys: %w", err)
	}

	return nil
}

const paymentColumns = `id, order_id, amount_cents, currency, status, provider_name,
    COALESCE(transaction_id,''),COALESCE(payment_method,''),COALESCE(refund_id,''),
    COALESCE(refund_key_hash,''),created_at,updated_at,application_id,shop_id,
    COALESCE(external_order_id,''), method_id,capture_mode,payment_version,
    COALESCE(last_operation_id,'00000000-0000-0000-0000-000000000000'),
    COALESCE(connection_id,'00000000-0000-0000-0000-000000000000'), COALESCE(account_id,'')`

func scanPayment(row pgx.Row) (*Payment, error) {
	var p Payment
	err := row.Scan(&p.ID, &p.OrderID, &p.AmountCents, &p.Currency, &p.Status, &p.ProviderName,
		&p.TransactionID, &p.PaymentMethod, &p.RefundID, &p.RefundKeyHash, &p.CreatedAt, &p.UpdatedAt, &p.ApplicationID, &p.ShopID, &p.ExternalOrderID, &p.MethodID, &p.CaptureMode, &p.Version, &p.LastOperationID,
		&p.ConnectionID, &p.AccountID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPaymentNotFound
	}
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func (r *Repository) GetPaymentByID(ctx context.Context, id uuid.UUID) (*Payment, error) {
	return scanPayment(r.db.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments.payments WHERE id=$1 AND external_order_id IS NULL`, id))
}

func (r *Repository) GetPaymentByOrderID(ctx context.Context, id uuid.UUID) (*Payment, error) {
	return scanPayment(r.db.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments.payments WHERE order_id=$1 AND external_order_id IS NULL ORDER BY created_at DESC LIMIT 1`, id))
}

func lockPayment(ctx context.Context, tx pgx.Tx, id uuid.UUID, pair scope.Pair) (*Payment, error) {
	return scanPayment(tx.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments.payments WHERE id=$1 AND application_id=$2 AND shop_id=$3 FOR UPDATE`, id, pair.ApplicationID, pair.ShopID))
}
