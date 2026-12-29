package notification

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool, _ *zap.Logger) *Repository {
	return &Repository{pool: pool}
}

// A mode change must not replay old deliveries through a new set of URLs.
func (s *Service) ValidateScopes(ctx context.Context) error {
	rows, err := s.repo.pool.Query(ctx, `
		SELECT application_id,shop_id FROM notifications.deliveries WHERE status IN ('pending','failed')
		UNION SELECT application_id,shop_id FROM notifications.order_owners`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var p scope.Pair
		if err := rows.Scan(&p.ApplicationID, &p.ShopID); err != nil {
			return err
		}
		if !slices.Contains(s.pairs, p) {
			return errors.New("notification scope does not match stored data")
		}
	}
	return rows.Err()
}

// Bind the globally unique order UUID to its shop before accepting a status
// change. The foreign key on the inbox prevents a second shop claiming it.
func (r *Repository) enqueueScoped(ctx context.Context, p scope.Pair, eventType string, eventID, orderID uuid.UUID, payload []byte, urls []string) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO notifications.order_owners(application_id,shop_id,order_id)
			VALUES ($1,$2,$3) ON CONFLICT (order_id) DO NOTHING`, p.ApplicationID, p.ShopID, orderID)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO notifications.processed_events(application_id,shop_id,order_id,event_type,event_id)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, p.ApplicationID, p.ShopID, orderID, eventType, eventID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			// A repeated transition is harmless. Reusing an event identity for
			// another order must also roll back the speculative owner insert.
			var conflict bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM notifications.processed_events
				WHERE application_id=$1 AND shop_id=$2 AND event_id=$3 AND (order_id<>$4 OR event_type<>$5))`,
				p.ApplicationID, p.ShopID, eventID, orderID, eventType).Scan(&conflict); err != nil {
				return err
			}
			if conflict {
				return errors.New("notification event identity conflict")
			}
			return nil
		}
		if eventType == "order.created" || len(urls) == 0 {
			return nil
		}
		_, err = tx.Exec(ctx, `INSERT INTO notifications.deliveries
			(application_id,shop_id,type,event_type,event_id,aggregate_id,payload,webhook_url)
			SELECT $1,$2,'webhook',$3,$4,$5,$6::jsonb,url FROM unnest($7::text[]) AS urls(url)`,
			p.ApplicationID, p.ShopID, eventType, eventID.String(), orderID, payload, urls)
		return err
	})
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
func (r *Repository) claim(ctx context.Context, pairs ...scope.Pair) (*Delivery, error) {
	if len(pairs) == 0 {
		pairs = []scope.Pair{{}}
	}
	apps, shops := make([]uuid.UUID, len(pairs)), make([]uuid.UUID, len(pairs))
	for i, p := range pairs {
		apps[i], shops[i] = p.ApplicationID, p.ShopID
	}
	var d Delivery
	err := r.pool.QueryRow(ctx, `
		UPDATE notifications.deliveries d
		SET next_attempt_at = NOW() + interval '1 minute', claim_id = gen_random_uuid()
		WHERE id = (
			SELECT id FROM notifications.deliveries
			WHERE status IN ('pending', 'failed') AND next_attempt_at <= NOW()
			  AND (application_id,shop_id) IN (SELECT * FROM unnest($1::uuid[], $2::uuid[]))
			ORDER BY next_attempt_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		RETURNING id, type, event_type, event_id, aggregate_id, payload,
		          status, retry_count, last_error, webhook_url, claim_id, application_id, shop_id`, apps, shops).Scan(
		&d.ID, &d.Type, &d.EventType, &d.EventID, &d.AggregateID, &d.Payload,
		&d.Status, &d.RetryCount, &d.LastError, &d.WebhookURL, &d.claimID, &d.ApplicationID, &d.ShopID)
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
			WHERE id = $1 AND claim_id = $2 AND application_id=$7 AND shop_id=$8`,
			delivery.ID, delivery.claimID, status, lastError, delivery.RetryCount, delay.Seconds(), delivery.ApplicationID, delivery.ShopID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("notification delivery lease expired")
		}
		if status == DeliveryStatusDeadLetter {
			_, err = tx.Exec(ctx, `
				INSERT INTO notifications.dead_letter_queue (delivery_id, original_payload, error_message, retry_count, application_id, shop_id)
				SELECT id, payload, last_error, retry_count, application_id, shop_id FROM notifications.deliveries
				WHERE id = $1 AND application_id=$2 AND shop_id=$3`, delivery.ID, delivery.ApplicationID, delivery.ShopID)
		}
		return err
	})
}
