package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/zap"
)

// Producer wraps sarama sync producer
type Producer struct {
	producer sarama.SyncProducer
	client   sarama.Client
	logger   *zap.Logger
}

// NewProducer creates a new Kafka producer
func NewProducer(brokers []string, logger *zap.Logger) (*Producer, error) {
	config := sarama.NewConfig()
	if err := configureTLS(config); err != nil {
		return nil, err
	}
	config.Version = sarama.V2_8_0_0 // Use version compatible with Kafka 7.6.0 (broker auto-detects actual version)
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll // Wait for all replicas
	config.Producer.Idempotent = true                // Enable idempotent producer
	config.Net.MaxOpenRequests = 1                   // Required for idempotency
	config.Producer.Retry.Max = 10
	config.Producer.Retry.Backoff = 100 * time.Millisecond

	// Create client for metadata refresh
	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		return nil, err
	}

	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		if closeErr := client.Close(); closeErr != nil {
			logger.Warn("failed to close kafka client after producer creation error", zap.Error(closeErr))
		}
		return nil, err
	}

	return &Producer{
		producer: producer,
		client:   client,
		logger:   logger,
	}, nil
}

// Publish publishes an event to Kafka topic
func (p *Producer) Publish(ctx context.Context, topic, aggregateID, eventType string, data json.RawMessage, traceID string) error {
	event, err := NewEvent(eventType, aggregateID, data, traceID)
	if err != nil {
		return err
	}

	return p.PublishEvent(ctx, topic, event)
}

// PublishEvent preserves the identity and timestamp of a durable outbox event across retries.
func (p *Producer) PublishEvent(ctx context.Context, topic string, event *Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	eventType, aggregateID, traceID := event.EventType, event.AggregateID, event.TraceID
	eventBytes, err := event.ToJSON()
	if err != nil {
		return err
	}
	if !validPublication(topic, eventBytes, event) {
		return errors.New("event does not match Kafka topic, key or schema")
	}

	// Inject trace context into headers
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	headers := make([]sarama.RecordHeader, 0, len(carrier)+3)
	for k, v := range carrier {
		headers = append(headers, sarama.RecordHeader{
			Key:   []byte(k),
			Value: []byte(v),
		})
	}

	// Add business headers
	headers = append(headers,
		sarama.RecordHeader{Key: []byte("event_type"), Value: []byte(eventType)},
		sarama.RecordHeader{Key: []byte("event_id"), Value: []byte(event.EventID)},
		sarama.RecordHeader{Key: []byte("aggregate_id"), Value: []byte(aggregateID)},
	)

	// Keep trace_id for backward compatibility if provided
	if traceID != "" {
		headers = append(headers, sarama.RecordHeader{
			Key:   []byte("trace_id"),
			Value: []byte(traceID),
		})
	}

	message := &sarama.ProducerMessage{
		Topic:   topic,
		Key:     sarama.StringEncoder(aggregateID),
		Value:   sarama.ByteEncoder(eventBytes),
		Headers: headers,
	}

	partition, offset, err := p.producer.SendMessage(message)
	if err != nil {
		p.logger.Error("failed to publish event",
			zap.String("topic", topic),
			zap.String("event_type", eventType),
			zap.String("aggregate_id", aggregateID),
			zap.Error(err),
		)
		return err
	}

	p.logger.Debug("event published",
		zap.String("topic", topic),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
		zap.String("event_type", eventType),
		zap.String("event_id", event.EventID),
		zap.String("aggregate_id", aggregateID),
	)

	return nil
}

// Ping checks if Kafka broker is reachable by refreshing metadata
func (p *Producer) Ping() error {
	if p.client == nil {
		return nil // No client available, assume OK for backward compatibility
	}
	return p.client.RefreshMetadata()
}

// Close closes the producer
func (p *Producer) Close() error {
	err := p.producer.Close()
	if p.client != nil {
		if closeErr := p.client.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
	return err
}
