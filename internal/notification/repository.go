package notification

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool, _ *zap.Logger) *Repository {
	return &Repository{pool: pool}
}

// Save the entire fan-out in one transaction before acknowledging Kafka.
// A repeated message or URL never resets an existing delivery or its retry count.
func (r *Repository) enqueue(ctx context.Context, eventType, eventID string, aggregateID uuid.UUID, payload map[string]any, urls []string) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO notifications.deliveries (type, event_type, event_id, aggregate_id, payload, webhook_url)
		SELECT 'email', $1, $2, $3::uuid, $4::jsonb, NULL
		UNION ALL
		SELECT 'webhook', $1, $2, $3::uuid, $4::jsonb, url FROM unnest($5::text[]) AS urls(url)
		WHERE url <> ''
		ON CONFLICT DO NOTHING`, eventType, eventID, aggregateID, payload, urls)
	return err
}

// A lease is longer than the webhook timeout. If the process exits during
// delivery, a worker can reclaim the row. claim_id fences out stale completions.
func (r *Repository) claim(ctx context.Context) (*Delivery, error) {
	var d Delivery
	err := r.pool.QueryRow(ctx, `
		UPDATE notifications.deliveries d
		SET next_attempt_at = NOW() + interval '1 minute', claim_id = gen_random_uuid()
		WHERE id = (
			SELECT id FROM notifications.deliveries
			WHERE status IN ('pending', 'failed') AND next_attempt_at <= NOW()
			ORDER BY next_attempt_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		RETURNING id, type, event_type, event_id, aggregate_id, payload,
		          status, retry_count, last_error, webhook_url, claim_id`).Scan(
		&d.ID, &d.Type, &d.EventType, &d.EventID, &d.AggregateID, &d.Payload,
		&d.Status, &d.RetryCount, &d.LastError, &d.WebhookURL, &d.claimID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &d, nil
}

func (r *Repository) complete(ctx context.Context, delivery *Delivery, status DeliveryStatus, lastError *string, delay time.Duration) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE notifications.deliveries
			SET status = $3, last_error = $4, updated_at = NOW(), retry_count = $5,
			    sent_at = CASE WHEN $3 = 'sent' THEN NOW() END,
			    next_attempt_at = NOW() + $6 * interval '1 second', claim_id = NULL
			WHERE id = $1 AND claim_id = $2`,
			delivery.ID, delivery.claimID, status, lastError, delivery.RetryCount, delay.Seconds())
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("notification delivery lease expired")
		}
		if status == DeliveryStatusDeadLetter {
			_, err = tx.Exec(ctx, `
				INSERT INTO notifications.dead_letter_queue (delivery_id, original_payload, error_message, retry_count)
				SELECT id, payload, last_error, retry_count FROM notifications.deliveries WHERE id = $1`,
				delivery.ID)
		}
		return err
	})
}
