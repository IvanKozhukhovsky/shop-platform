package orders

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
)

// Producer interface for publishing events
type Producer interface {
	PublishEvent(ctx context.Context, topic string, event *kafka.Event) error
}

// OutboxWorker handles publishing outbox events to Kafka
type OutboxWorker struct {
	repo      *Repository
	producer  Producer
	logger    *zap.Logger
	topic     string
	batchSize int
	interval  time.Duration
	stopChan  chan struct{}
}

// NewOutboxWorker creates a new outbox worker
func NewOutboxWorker(
	repo *Repository,
	producer Producer,
	logger *zap.Logger,
	topic string,
	batchSize int,
	interval time.Duration,
) *OutboxWorker {
	return &OutboxWorker{
		repo:      repo,
		producer:  producer,
		logger:    logger,
		topic:     topic,
		batchSize: batchSize,
		interval:  interval,
		stopChan:  make(chan struct{}),
	}
}

// Start starts the outbox worker
func (w *OutboxWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	w.logger.Info("outbox worker started", zap.String("topic", w.topic))

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("outbox worker stopped (context cancelled)")
			return
		case <-w.stopChan:
			w.logger.Info("outbox worker stopped")
			return
		case <-ticker.C:
			for _, pair := range w.repo.pairs {
				if err := w.processBatch(scope.WithContext(ctx, pair)); err != nil {
					w.logger.Error("failed to process outbox batch", zap.Error(err))
				}
			}
		}
	}
}

// Stop stops the outbox worker
func (w *OutboxWorker) Stop() {
	close(w.stopChan)
}

// processBatch processes a batch of unprocessed outbox records
func (w *OutboxWorker) processBatch(ctx context.Context) error {
	records, err := w.repo.GetUnprocessedOutboxRecords(ctx, w.batchSize)
	if err != nil {
		return fmt.Errorf("failed to get unprocessed records: %w", err)
	}

	if len(records) == 0 {
		return nil
	}

	w.logger.Debug("processing outbox batch", zap.Int("count", len(records)))

	for _, record := range records {
		if err := w.processRecord(ctx, record); err != nil {
			w.logger.Error("failed to process outbox record",
				zap.Int64("id", record.ID),
				zap.String("event_type", record.EventType),
				zap.Error(err),
			)
			// Continue processing other records even if one fails
			continue
		}

		// Mark as processed after successful publish
		if err := w.repo.MarkOutboxRecordProcessed(ctx, record.ID); err != nil {
			w.logger.Error("failed to mark outbox record as processed",
				zap.Int64("id", record.ID),
				zap.Error(err),
			)
			// Don't return error, will retry on next batch
		}
	}

	return nil
}

// processRecord processes a single outbox record
func (w *OutboxWorker) processRecord(ctx context.Context, record OutboxRecord) error {
	// Parse payload to extract aggregate_id
	var eventData map[string]interface{}
	if err := json.Unmarshal(record.Payload, &eventData); err != nil {
		return fmt.Errorf("failed to unmarshal payload: %w", err)
	}

	// Extract aggregate_id from payload
	aggregateID, ok := eventData["order_id"].(string)
	if !ok {
		return fmt.Errorf("aggregate_id not found in payload")
	}

	// Preserve the original identity and occurrence time across retries.
	event := &kafka.Event{
		EventID: record.EventID.String(), EventType: record.EventType, AggregateID: aggregateID,
		Data: record.Payload, OccurredAt: record.CreatedAt, SchemaVersion: 1,
	}
	if err := w.producer.PublishEvent(ctx, w.topic, event); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}

	w.logger.Debug("published outbox event",
		zap.Int64("outbox_id", record.ID),
		zap.String("event_type", record.EventType),
		zap.String("aggregate_id", aggregateID),
	)

	return nil
}
