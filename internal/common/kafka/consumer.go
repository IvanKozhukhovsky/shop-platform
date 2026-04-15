package kafka

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// ConsumerGroupHandler handles Kafka consumer group messages
type ConsumerGroupHandler struct {
	eventHandler func(ctx context.Context, event *Event) error
	logger       *zap.Logger
}

// NewConsumerGroupHandler creates a new consumer group handler
func NewConsumerGroupHandler(eventHandler func(ctx context.Context, event *Event) error, logger *zap.Logger) *ConsumerGroupHandler {
	return &ConsumerGroupHandler{
		eventHandler: eventHandler,
		logger:       logger,
	}
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (h *ConsumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (h *ConsumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages()
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	tracer := otel.Tracer("kafka")
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				return nil
			}

			var event Event
			if err := json.Unmarshal(message.Value, &event); err != nil {
				h.logger.Error("failed to unmarshal event",
					zap.Error(err),
					zap.String("topic", message.Topic),
					zap.Int32("partition", message.Partition),
					zap.Int64("offset", message.Offset),
				)
				// Do not mark — let broker retry or DLQ handle
				continue
			}

			// Extract trace context from headers
			carrier := propagation.MapCarrier{}
			for _, header := range message.Headers {
				carrier[string(header.Key)] = string(header.Value)
			}

			ctx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)

			// Create span for Kafka consumption
			ctx, span := tracer.Start(ctx, "kafka.consume",
				trace.WithAttributes(
					attribute.String("messaging.system", "kafka"),
					attribute.String("messaging.destination", message.Topic),
					attribute.String("messaging.destination_kind", "topic"),
					attribute.Int("messaging.kafka.partition", int(message.Partition)),
					attribute.Int64("messaging.kafka.offset", message.Offset),
					attribute.String("messaging.kafka.message_key", string(message.Key)),
				),
			)

			if err := h.eventHandler(ctx, &event); err != nil {
				span.RecordError(err)
				h.logger.Error("failed to handle event",
					zap.Error(err),
					zap.String("event_type", event.EventType),
					zap.String("event_id", event.EventID),
					zap.String("aggregate_id", event.AggregateID),
					zap.String("topic", message.Topic),
				)
				// Do not mark — event will be retried; add DLQ + retry limit in production
			} else {
				h.logger.Debug("event processed successfully",
					zap.String("event_type", event.EventType),
					zap.String("event_id", event.EventID),
					zap.String("topic", message.Topic),
				)
				session.MarkMessage(message, "")
			}

			span.End()

		case <-session.Context().Done():
			return nil
		}
	}
}

// Consumer wraps sarama consumer group
type Consumer struct {
	consumerGroup sarama.ConsumerGroup
	logger        *zap.Logger
	wg            sync.WaitGroup
}

// NewConsumer creates a new Kafka consumer
func NewConsumer(brokers []string, groupID string, logger *zap.Logger) (*Consumer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0                                                                             // Use version compatible with Kafka 7.6.0 (broker auto-detects actual version)
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()} // Range strategy for better distribution
	config.Consumer.Offsets.Initial = sarama.OffsetNewest                                                        // Start from newest for new consumers
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	consumerGroup, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		consumerGroup: consumerGroup,
		logger:        logger,
	}, nil
}

// Consume starts consuming from topics with the given handler
func (c *Consumer) Consume(ctx context.Context, topics []string, handler *ConsumerGroupHandler) error {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				if err := c.consumerGroup.Consume(ctx, topics, handler); err != nil {
					c.logger.Error("error from consumer",
						zap.Error(err),
						zap.Strings("topics", topics),
					)
				}
			}
		}
	}()

	// Monitor errors
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case err := <-c.consumerGroup.Errors():
				if err != nil {
					c.logger.Error("consumer group error",
						zap.Error(err),
					)
				}
			}
		}
	}()

	return nil
}

// Close closes the consumer
func (c *Consumer) Close() error {
	c.wg.Wait()
	return c.consumerGroup.Close()
}
