package notification

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	ErrDeliveryNotFound = sql.ErrNoRows
)

type Repository struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func NewRepository(pool *pgxpool.Pool, logger *zap.Logger) *Repository {
	return &Repository{
		pool:   pool,
		logger: logger,
	}
}

// CreateDelivery создает новую запись о доставке уведомления
func (r *Repository) CreateDelivery(ctx context.Context, delivery *Delivery) error {
	payloadJSON, err := json.Marshal(delivery.Payload)
	if err != nil {
		return err
	}

	query := `
		INSERT INTO notifications.deliveries (
			id, type, event_type, event_id, aggregate_id, payload,
			status, retry_count, last_error, webhook_url, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`

	_, err = r.pool.Exec(ctx, query,
		delivery.ID,
		string(delivery.Type),
		delivery.EventType,
		delivery.EventID,
		delivery.AggregateID,
		payloadJSON,
		string(delivery.Status),
		delivery.RetryCount,
		delivery.LastError,
		delivery.WebhookURL,
		delivery.CreatedAt,
		delivery.UpdatedAt,
	)

	if err != nil {
		r.logger.Error("failed to create delivery", zap.Error(err))
		return err
	}

	return nil
}

// UpdateDeliveryStatus обновляет статус доставки
func (r *Repository) UpdateDeliveryStatus(ctx context.Context, deliveryID uuid.UUID, status DeliveryStatus, lastError *string) error {
	now := time.Now()
	var sentAt *time.Time
	if status == DeliveryStatusSent {
		sentAt = &now
	}

	query := `
		UPDATE notifications.deliveries
		SET status = $1, last_error = $2, updated_at = $3, sent_at = $4
		WHERE id = $5
	`

	_, err := r.pool.Exec(ctx, query, string(status), lastError, now, sentAt, deliveryID)
	if err != nil {
		r.logger.Error("failed to update delivery status", zap.Error(err))
		return err
	}

	return nil
}

// IncrementRetryCount увеличивает счетчик попыток и обновляет ошибку
func (r *Repository) IncrementRetryCount(ctx context.Context, deliveryID uuid.UUID, lastError string) error {
	query := `
		UPDATE notifications.deliveries
		SET retry_count = retry_count + 1, last_error = $1, updated_at = $2
		WHERE id = $3
	`

	_, err := r.pool.Exec(ctx, query, lastError, time.Now(), deliveryID)
	if err != nil {
		r.logger.Error("failed to increment retry count", zap.Error(err))
		return err
	}

	return nil
}

// GetDeliveryByEventID получает доставку по event_id
func (r *Repository) GetDeliveryByEventID(ctx context.Context, eventID string) (*Delivery, error) {
	query := `
		SELECT id, type, event_type, event_id, aggregate_id, payload,
		       status, retry_count, last_error, webhook_url,
		       created_at, updated_at, sent_at
		FROM notifications.deliveries
		WHERE event_id = $1
	`

	var delivery Delivery
	var typeStr, statusStr string
	var payloadJSON []byte

	var aggregateIDStr string
	err := r.pool.QueryRow(ctx, query, eventID).Scan(
		&delivery.ID,
		&typeStr,
		&delivery.EventType,
		&delivery.EventID,
		&aggregateIDStr,
		&payloadJSON,
		&statusStr,
		&delivery.RetryCount,
		&delivery.LastError,
		&delivery.WebhookURL,
		&delivery.CreatedAt,
		&delivery.UpdatedAt,
		&delivery.SentAt,
	)

	if err != nil {
		if err == sql.ErrNoRows {
			return nil, ErrDeliveryNotFound
		}
		r.logger.Error("failed to get delivery by event_id", zap.Error(err))
		return nil, err
	}

	delivery.AggregateID, err = uuid.Parse(aggregateIDStr)
	if err != nil {
		r.logger.Error("failed to parse aggregate_id", zap.Error(err))
		return nil, err
	}

	delivery.Type = DeliveryType(typeStr)
	delivery.Status = DeliveryStatus(statusStr)

	if err := json.Unmarshal(payloadJSON, &delivery.Payload); err != nil {
		r.logger.Error("failed to unmarshal payload", zap.Error(err))
		return nil, err
	}

	return &delivery, nil
}

// GetPendingDeliveries получает доставки со статусом pending для повторной обработки
func (r *Repository) GetPendingDeliveries(ctx context.Context, limit int) ([]*Delivery, error) {
	query := `
		SELECT id, type, event_type, event_id, aggregate_id, payload,
		       status, retry_count, last_error, webhook_url,
		       created_at, updated_at, sent_at
		FROM notifications.deliveries
		WHERE status = 'pending' AND retry_count < 5
		ORDER BY created_at ASC
		LIMIT $1
	`

	rows, err := r.pool.Query(ctx, query, limit)
	if err != nil {
		r.logger.Error("failed to get pending deliveries", zap.Error(err))
		return nil, err
	}
	defer rows.Close()

	var deliveries []*Delivery
	for rows.Next() {
		var delivery Delivery
		var typeStr, statusStr string
		var payloadJSON []byte
		var aggregateIDStr string

		err := rows.Scan(
			&delivery.ID,
			&typeStr,
			&delivery.EventType,
			&delivery.EventID,
			&aggregateIDStr,
			&payloadJSON,
			&statusStr,
			&delivery.RetryCount,
			&delivery.LastError,
			&delivery.WebhookURL,
			&delivery.CreatedAt,
			&delivery.UpdatedAt,
			&delivery.SentAt,
		)

		if err != nil {
			r.logger.Error("failed to scan delivery", zap.Error(err))
			continue
		}

		delivery.AggregateID, err = uuid.Parse(aggregateIDStr)
		if err != nil {
			r.logger.Error("failed to parse aggregate_id", zap.Error(err))
			continue
		}

		delivery.Type = DeliveryType(typeStr)
		delivery.Status = DeliveryStatus(statusStr)

		if err := json.Unmarshal(payloadJSON, &delivery.Payload); err != nil {
			r.logger.Error("failed to unmarshal payload", zap.Error(err))
			continue
		}

		deliveries = append(deliveries, &delivery)
	}

	return deliveries, rows.Err()
}

// AddToDeadLetterQueue добавляет запись в dead-letter queue
func (r *Repository) AddToDeadLetterQueue(ctx context.Context, deliveryID uuid.UUID, originalPayload map[string]interface{}, errorMessage string, retryCount int) error {
	payloadJSON, err := json.Marshal(originalPayload)
	if err != nil {
		return err
	}

	query := `
		INSERT INTO notifications.dead_letter_queue (
			delivery_id, original_payload, error_message, retry_count, created_at
		) VALUES ($1, $2, $3, $4, $5)
	`

	_, err = r.pool.Exec(ctx, query, deliveryID, payloadJSON, errorMessage, retryCount, time.Now())
	if err != nil {
		r.logger.Error("failed to add to dead letter queue", zap.Error(err))
		return err
	}

	return nil
}

