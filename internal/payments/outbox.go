package payments

import (
	"context"
	"encoding/json"
	"time"

	"shop-platform/internal/common/kafka"

	"go.uber.org/zap"
)

// OutboxWorker periodically processes outbox events and publishes them to Kafka
type OutboxWorker struct {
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
) *OutboxWorker {
	ctx, cancel := context.WithCancel(context.Background())

	return &OutboxWorker{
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
	ctx, cancel := context.WithTimeout(w.ctx, 30*time.Second)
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

// publishEvent publishes a single event to Kafka
func (w *OutboxWorker) publishEvent(ctx context.Context, event OutboxRecord) error {
	// Extract trace_id from payload if available
	var payloadMap map[string]interface{}
	if err := json.Unmarshal(event.Payload, &payloadMap); err != nil {
		w.logger.Warn("failed to unmarshal payload for trace_id extraction", zap.Error(err))
	}

	traceID := ""
	if traceIDVal, ok := payloadMap["trace_id"].(string); ok {
		traceID = traceIDVal
	}

	// Extract aggregate_id from payload if not available
	aggregateID := event.AggregateID.String()
	if aggregateIDVal, ok := payloadMap["payment_id"].(string); ok {
		aggregateID = aggregateIDVal
	} else if aggregateIDVal, ok := payloadMap["order_id"].(string); ok {
		aggregateID = aggregateIDVal
	}

	// Publish to Kafka
	err := w.kafkaProducer.Publish(
		ctx,
		w.topic,
		aggregateID,
		event.EventType,
		json.RawMessage(event.Payload),
		traceID,
	)

	if err != nil {
		return err
	}

	w.logger.Debug("published outbox event",
		zap.Int64("event_id", event.ID),
		zap.String("event_type", event.EventType),
		zap.String("aggregate_id", aggregateID),
	)

	return nil
}
