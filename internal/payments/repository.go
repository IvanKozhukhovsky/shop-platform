package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	ErrPaymentNotFound = errors.New("payment not found")
	ErrInvalidStatus   = errors.New("invalid payment status")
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

// CreatePayment creates a new payment record
func (r *Repository) CreatePayment(ctx context.Context, orderID uuid.UUID, amountCents int, currency string, providerName ProviderName, paymentMethod string) (*Payment, error) {
	var payment Payment
	pn := string(providerName)
	if pn == "" {
		pn = string(ProviderMock)
	}
	err := r.db.QueryRow(
		ctx,
		`INSERT INTO payments.payments (order_id, amount_cents, currency, status, provider_name, payment_method) 
		 VALUES ($1, $2, $3, $4, $5, NULLIF($6, '')) 
		 RETURNING id, order_id, amount_cents, currency, status, provider_name, COALESCE(transaction_id, ''), COALESCE(payment_method, ''), created_at, updated_at`,
		orderID, amountCents, currency, PaymentStatusPending, pn, paymentMethod,
	).Scan(&payment.ID, &payment.OrderID, &payment.AmountCents, &payment.Currency, &payment.Status, &payment.ProviderName, &payment.TransactionID, &payment.PaymentMethod, &payment.CreatedAt, &payment.UpdatedAt)

	if err != nil {
		return nil, fmt.Errorf("failed to create payment: %w", err)
	}

	return &payment, nil
}

// GetPaymentByID retrieves a payment by ID
func (r *Repository) GetPaymentByID(ctx context.Context, paymentID uuid.UUID) (*Payment, error) {
	var payment Payment
	err := r.db.QueryRow(
		ctx,
		`SELECT id, order_id, amount_cents, currency, status, provider_name, COALESCE(transaction_id, ''), COALESCE(payment_method, ''), created_at, updated_at 
		 FROM payments.payments 
		 WHERE id = $1`,
		paymentID,
	).Scan(&payment.ID, &payment.OrderID, &payment.AmountCents, &payment.Currency, &payment.Status, &payment.ProviderName, &payment.TransactionID, &payment.PaymentMethod, &payment.CreatedAt, &payment.UpdatedAt)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPaymentNotFound
		}
		return nil, fmt.Errorf("failed to get payment: %w", err)
	}

	return &payment, nil
}

// GetPaymentByOrderID retrieves a payment by order ID
func (r *Repository) GetPaymentByOrderID(ctx context.Context, orderID uuid.UUID) (*Payment, error) {
	var payment Payment
	err := r.db.QueryRow(
		ctx,
		`SELECT id, order_id, amount_cents, currency, status, provider_name, COALESCE(transaction_id, ''), COALESCE(payment_method, ''), created_at, updated_at 
		 FROM payments.payments 
		 WHERE order_id = $1 
		 ORDER BY created_at DESC 
		 LIMIT 1`,
		orderID,
	).Scan(&payment.ID, &payment.OrderID, &payment.AmountCents, &payment.Currency, &payment.Status, &payment.ProviderName, &payment.TransactionID, &payment.PaymentMethod, &payment.CreatedAt, &payment.UpdatedAt)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPaymentNotFound
		}
		return nil, fmt.Errorf("failed to get payment by order ID: %w", err)
	}

	return &payment, nil
}

// UpdatePaymentStatus updates payment status
func (r *Repository) UpdatePaymentStatus(ctx context.Context, paymentID uuid.UUID, status PaymentStatus) error {
	result, err := r.db.Exec(
		ctx,
		`UPDATE payments.payments 
		 SET status = $1, updated_at = NOW() 
		 WHERE id = $2`,
		status, paymentID,
	)

	if err != nil {
		return fmt.Errorf("failed to update payment status: %w", err)
	}

	if result.RowsAffected() == 0 {
		return ErrPaymentNotFound
	}

	return nil
}

// SetProviderTransactionID stores the PSP reference (e.g. Stripe PaymentIntent id) after authorize.
func (r *Repository) SetProviderTransactionID(ctx context.Context, paymentID uuid.UUID, transactionID string) error {
	result, err := r.db.Exec(
		ctx,
		`UPDATE payments.payments 
		 SET transaction_id = $1, updated_at = NOW() 
		 WHERE id = $2`,
		transactionID, paymentID,
	)
	if err != nil {
		return fmt.Errorf("failed to set transaction id: %w", err)
	}
	if result.RowsAffected() == 0 {
		return ErrPaymentNotFound
	}
	return nil
}

// SaveIdempotencyKey saves an idempotency key with response
func (r *Repository) SaveIdempotencyKey(ctx context.Context, key string, responseStatus int, responseBody interface{}, expiryDuration time.Duration) error {
	bodyBytes, err := json.Marshal(responseBody)
	if err != nil {
		return fmt.Errorf("failed to marshal response body: %w", err)
	}

	expiresAt := time.Now().Add(expiryDuration)

	_, err = r.db.Exec(
		ctx,
		`INSERT INTO payments.idempotency_keys (key, response_status, response_body, expires_at) 
		 VALUES ($1, $2, $3, $4) 
		 ON CONFLICT (key) DO NOTHING`,
		key, responseStatus, bodyBytes, expiresAt,
	)

	if err != nil {
		return fmt.Errorf("failed to save idempotency key: %w", err)
	}

	return nil
}

// GetIdempotencyKey retrieves an idempotency key record
func (r *Repository) GetIdempotencyKey(ctx context.Context, key string) (*IdempotencyRecord, error) {
	var record IdempotencyRecord
	err := r.db.QueryRow(
		ctx,
		`SELECT key, response_status, response_body, created_at, expires_at 
		 FROM payments.idempotency_keys 
		 WHERE key = $1 AND expires_at > NOW()`,
		key,
	).Scan(&record.Key, &record.ResponseStatus, &record.ResponseBody, &record.CreatedAt, &record.ExpiresAt)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get idempotency key: %w", err)
	}

	return &record, nil
}

// SaveOutboxEvent saves an event to outbox table
func (r *Repository) SaveOutboxEvent(ctx context.Context, aggregateID uuid.UUID, eventType string, payload interface{}) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	_, err = r.db.Exec(
		ctx,
		`INSERT INTO payments.outbox (aggregate_id, event_type, payload) 
		 VALUES ($1, $2, $3)`,
		aggregateID, eventType, payloadBytes,
	)

	if err != nil {
		return fmt.Errorf("failed to save outbox event: %w", err)
	}

	return nil
}

// GetPendingOutboxEvents retrieves pending outbox events
func (r *Repository) GetPendingOutboxEvents(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.db.Query(
		ctx,
		`SELECT id, aggregate_id, event_type, payload, created_at, processed_at 
		 FROM payments.outbox 
		 WHERE processed_at IS NULL 
		 ORDER BY created_at ASC 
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
		err := rows.Scan(&event.ID, &event.AggregateID, &event.EventType, &event.Payload, &event.CreatedAt, &event.ProcessedAt)
		if err != nil {
			return nil, fmt.Errorf("failed to scan outbox event: %w", err)
		}
		events = append(events, event)
	}

	return events, nil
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
		 WHERE expires_at < NOW()`,
	)

	if err != nil {
		return fmt.Errorf("failed to cleanup expired idempotency keys: %w", err)
	}

	return nil
}
