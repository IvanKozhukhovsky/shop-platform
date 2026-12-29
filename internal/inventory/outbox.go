package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
)

type EventPublisher interface {
	PublishEvent(ctx context.Context, topic string, event *kafka.Event) error
}

// Persist the entire envelope, so a crash between publish and commit reuses
// event_id, occurred_at and trace_id on the next attempt.
func enqueue(ctx context.Context, tx pgx.Tx, id uuid.UUID, eventType, traceID string, payload map[string]any) error {
	p := scope.FromContext(ctx)
	if p.Valid() {
		payload["application_id"] = p.ApplicationID
		payload["shop_id"] = p.ShopID
	}
	event, err := kafka.NewEvent(eventType, id.String(), payload, traceID)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO inventory.outbox (aggregate_id, event_type, payload,application_id,shop_id) VALUES ($1, $2, $3,$4,$5)`,
		id, eventType, event, p.ApplicationID, p.ShopID)
	return err
}

func (s *Service) RunOutbox(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, p := range s.repo.pairs {
				for range 100 {
					err := s.publishNext(scope.WithContext(ctx, p))
					if errors.Is(err, pgx.ErrNoRows) {
						break
					}
					if err != nil {
						s.logger.Error("inventory outbox publish failed", zap.Error(err))
						break
					}
				}
			}
		}
	}
}

func (s *Service) publishNext(ctx context.Context) error {
	p := scope.FromContext(ctx)
	if !slices.Contains(s.repo.pairs, p) {
		return errScope
	}
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		// Only claim the oldest unsent event per aggregate, even with multiple replicas.
		var id int64
		var event kafka.Event
		err := tx.QueryRow(ctx, `
			SELECT o.id, o.payload FROM inventory.outbox o
			WHERE o.application_id=$1 AND o.shop_id=$2 AND o.processed_at IS NULL AND NOT EXISTS (
				SELECT 1 FROM inventory.outbox prev
				WHERE prev.application_id=o.application_id AND prev.shop_id=o.shop_id
				AND prev.aggregate_id = o.aggregate_id AND prev.id < o.id AND prev.processed_at IS NULL
			)
			ORDER BY o.id LIMIT 1 FOR UPDATE SKIP LOCKED`, p.ApplicationID, p.ShopID).Scan(&id, &event)
		if err != nil {
			return err
		}
		var data scope.Pair
		if json.Unmarshal(event.Data, &data) != nil || data != p {
			return errScope
		}
		if err := s.publisher.PublishEvent(ctx, "inventory.events", &event); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE inventory.outbox SET processed_at = NOW() WHERE id = $1 AND application_id=$2 AND shop_id=$3`, id, p.ApplicationID, p.ShopID)
		return err
	})
}
