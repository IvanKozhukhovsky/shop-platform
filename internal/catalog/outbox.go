package catalog

import (
	"context"
	"time"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"

	"go.uber.org/zap"
)

// OutboxWorker periodically processes outbox events and publishes them to Kafka
type OutboxWorker struct {
	pairs         []scope.Pair
	repo          *Repository
	kafkaProducer *kafka.Producer
	topic         string
	logger        *zap.Logger
	pollInterval  time.Duration
	batchSize     int
	ctx           context.Context
	cancel        context.CancelFunc
}

// NewOutboxWorker creates a new outbox worker
func NewOutboxWorker(
	repo *Repository,
	kafkaProducer *kafka.Producer,
	topic string,
	logger *zap.Logger,
	pollInterval time.Duration,
	batchSize int,
	pairs ...scope.Pair,
) *OutboxWorker {
	ctx, cancel := context.WithCancel(context.Background())
	if len(pairs) == 0 {
		pairs = []scope.Pair{{}}
	}

	return &OutboxWorker{
		pairs:         pairs,
		repo:          repo,
		kafkaProducer: kafkaProducer,
		topic:         topic,
		logger:        logger,
		pollInterval:  pollInterval,
		batchSize:     batchSize,
		ctx:           ctx,
		cancel:        cancel,
	}
}

// Start starts the outbox worker
func (w *OutboxWorker) Start() {
	w.logger.Info("starting outbox worker",
		zap.String("topic", w.topic),
		zap.Duration("poll_interval", w.pollInterval),
		zap.Int("batch_size", w.batchSize),
	)

	go w.run()
}

// Stop stops the outbox worker
func (w *OutboxWorker) Stop() {
	w.logger.Info("stopping outbox worker")
	w.cancel()
}

// run processes outbox events in a loop
func (w *OutboxWorker) run() {
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	// Process immediately on start
	w.processEvents()

	for {
		select {
		case <-w.ctx.Done():
			w.logger.Info("outbox worker stopped")
			return
		case <-ticker.C:
			w.processEvents()
		}
	}
}

// processEvents processes a batch of pending outbox events
func (w *OutboxWorker) processEvents() {
	for _, pair := range w.pairs {
		if w.ctx.Err() != nil {
			return
		}
		w.processScope(pair)
	}
}

func (w *OutboxWorker) processScope(pair scope.Pair) {
	ctx, cancel := context.WithTimeout(scope.WithContext(w.ctx, pair), 30*time.Second)
	defer cancel()

	events, err := w.repo.GetPendingOutboxEvents(ctx, w.batchSize)
	if err != nil {
		w.logger.Error("failed to get pending outbox events", zap.Error(err))
		return
	}

	if len(events) == 0 {
		return
	}

	w.logger.Debug("processing outbox events", zap.Int("count", len(events)))

	for _, event := range events {
		if err := w.publishEvent(ctx, event); err != nil {
			w.logger.Error("failed to publish outbox event",
				zap.Int64("event_id", event.ID),
				zap.String("event_type", event.EventType),
				zap.Error(err),
			)
			// Continue processing other events even if one fails
			continue
		}

		// Mark event as processed
		if err := w.repo.MarkOutboxEventProcessed(ctx, event.ID); err != nil {
			w.logger.Error("failed to mark outbox event as processed",
				zap.Int64("event_id", event.ID),
				zap.Error(err),
			)
			// Event was published but marking failed - this will cause a duplicate
			// In production, we'd want to handle this more carefully (e.g., idempotent consumers)
		}
	}
}

// Preserve the event ID and timestamp on retries.
func (w *OutboxWorker) publishEvent(ctx context.Context, event OutboxRecord) error {
	topic := w.topic
	if event.Valid() {
		topic = event.Topic("catalog.events")
	}
	return w.kafkaProducer.PublishEvent(ctx, topic, &kafka.Event{
		EventID: event.EventID.String(), EventType: event.EventType, AggregateID: event.AggregateID.String(),
		Data: event.Payload, OccurredAt: event.CreatedAt, SchemaVersion: 1,
	})
}
