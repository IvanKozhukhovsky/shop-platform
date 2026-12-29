package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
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
	deadLetter   func(*sarama.ConsumerMessage) error
	eventHandler func(ctx context.Context, event *Event) error
	logger       *zap.Logger
}

// Route by the broker's topic, not by an untrusted field in the payload.
// A publisher of inventory updates must not be able to confirm a payment.
func validEnvelope(topic string, event *Event) bool {
	var prefix string
	switch topic {
	case "orders.events":
		prefix = "order."
	case "inventory.events":
		prefix = "inventory."
	case "payments.events":
		prefix = "payment."
	default:
		return true
	}
	return event.SchemaVersion == 1 && event.EventID != "" && event.AggregateID != "" &&
		!event.OccurredAt.IsZero() && strings.HasPrefix(event.EventType, prefix)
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
			if err := json.Unmarshal(message.Value, &event); err != nil || !validEnvelope(message.Topic, &event) {
				h.logger.Error("invalid event or source topic",
					zap.Error(err),
					zap.String("topic", message.Topic),
					zap.Int32("partition", message.Partition),
					zap.Int64("offset", message.Offset),
				)
				if err := h.quarantine(session, message); err != nil {
					return err
				}
				continue
			}

			// Extract trace context from headers
			carrier := propagation.MapCarrier{}
			for _, header := range message.Headers {
				carrier[string(header.Key)] = string(header.Value)
			}

			ctx := otel.GetTextMapPropagator().Extract(session.Context(), carrier)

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

			// Do not advance the partition past a failed message. Commit only after
			// processing succeeds or the original has been durably quarantined.
			err := h.process(ctx, &event)
			span.End()
			if err != nil {
				if session.Context().Err() != nil {
					return nil
				}
				if err := h.quarantine(session, message); err != nil {
					return err
				}
			} else {
				session.MarkMessage(message, "")
			}

		case <-session.Context().Done():
			return nil
		}
	}
}

func (h *ConsumerGroupHandler) process(ctx context.Context, event *Event) error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second << (attempt - 1)):
			}
		}
		err = h.eventHandler(ctx, event)
		if err == nil {
			return nil
		}
		trace.SpanFromContext(ctx).RecordError(err)
		h.logger.Error("failed to handle event", zap.Error(err), zap.String("event_id", event.EventID), zap.Int("attempt", attempt+1))
	}
	return err
}

func (h *ConsumerGroupHandler) quarantine(session sarama.ConsumerGroupSession, message *sarama.ConsumerMessage) error {
	if h.deadLetter == nil {
		return fmt.Errorf("no dead-letter producer for %s", message.Topic)
	}
	for session.Context().Err() == nil {
		if err := h.deadLetter(message); err == nil {
			h.logger.Error("quarantined kafka message", zap.String("topic", message.Topic), zap.Int64("offset", message.Offset))
			session.MarkMessage(message, "quarantined")
			return nil
		} else {
			h.logger.Error("dead-letter delivery failed", zap.Error(err))
		}
		select {
		case <-session.Context().Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
	return nil
}

// Consumer wraps sarama consumer group
type Consumer struct {
	deadLetters   sarama.SyncProducer
	groupID       string
	consumerGroup sarama.ConsumerGroup
	logger        *zap.Logger
	wg            sync.WaitGroup
}

// NewConsumer creates a new Kafka consumer
func NewConsumer(brokers []string, groupID string, logger *zap.Logger) (*Consumer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0                                                                             // Use version compatible with Kafka 7.6.0 (broker auto-detects actual version)
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()} // Range strategy for better distribution
	config.Consumer.Offsets.Initial = sarama.OffsetOldest                                                        // Include events produced before first startup
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	consumerGroup, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, err
	}

	producerConfig := sarama.NewConfig()
	producerConfig.Version = config.Version
	producerConfig.Producer.RequiredAcks = sarama.WaitForAll
	producerConfig.Producer.Return.Successes = true
	deadLetters, err := sarama.NewSyncProducer(brokers, producerConfig)
	if err != nil {
		if closeErr := consumerGroup.Close(); closeErr != nil {
			logger.Warn("consumer close failed", zap.Error(closeErr))
		}
		return nil, err
	}
	return &Consumer{
		deadLetters: deadLetters, groupID: groupID,
		consumerGroup: consumerGroup,
		logger:        logger,
	}, nil
}

// Consume starts consuming from topics with the given handler
func (c *Consumer) Consume(ctx context.Context, topics []string, handler *ConsumerGroupHandler) error {
	handler.deadLetter = func(msg *sarama.ConsumerMessage) error {
		_, _, err := c.deadLetters.SendMessage(&sarama.ProducerMessage{
			Topic: msg.Topic + "." + c.groupID + ".dlq",
			Key:   sarama.ByteEncoder(msg.Key), Value: sarama.ByteEncoder(msg.Value),
			Headers: []sarama.RecordHeader{{Key: []byte("source_offset"), Value: []byte(fmt.Sprintf("%d:%d", msg.Partition, msg.Offset))}},
		})
		return err
	}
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
			case err, ok := <-c.consumerGroup.Errors():
				if !ok {
					return
				}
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
	err := c.consumerGroup.Close()
	if closeErr := c.deadLetters.Close(); err == nil {
		err = closeErr
	}
	return err
}
