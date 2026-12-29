//go:build integration

package kafka

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/testutil"
)

// Kafka returns the advertised endpoint in its metadata. Give this disposable
// broker its own loopback port without touching the development cluster.
func testBroker(t *testing.T) []string {
	t.Helper()
	testutil.SkipWithoutDocker(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	broker, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "apache/kafka-native:3.9.1",
			ExposedPorts: []string{addr + ":9092/tcp"},
			Env: map[string]string{
				"KAFKA_NODE_ID":                          "1",
				"KAFKA_PROCESS_ROLES":                    "broker,controller",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@127.0.0.1:9093",
				"KAFKA_CONTROLLER_LISTENER_NAMES":        "CONTROLLER",
				"KAFKA_INTER_BROKER_LISTENER_NAME":       "INTERNAL",
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":   "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT",
				"KAFKA_LISTENERS":                        "CONTROLLER://:9093,INTERNAL://:29092,EXTERNAL://:9092",
				"KAFKA_ADVERTISED_LISTENERS":             "INTERNAL://127.0.0.1:29092,EXTERNAL://" + addr,
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
			},
			WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(time.Minute),
		},
	})
	if broker != nil {
		t.Cleanup(func() {
			if err := broker.Terminate(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	return []string{addr}
}

func TestKafkaDelivery(t *testing.T) {
	brokers, log := testBroker(t), zaptest.NewLogger(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	producer, err := NewProducer(brokers, log)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	const topic, group = "orders.events", "inventory"
	first, err := NewEvent("order.created", "order-id", nil, "trace")
	if err != nil {
		t.Fatal(err)
	}
	next, err := NewEvent("order.cancelled", first.AggregateID, nil, first.TraceID)
	if err != nil {
		t.Fatal(err)
	}
	// Publish a genuine outbox replay before the consumer group exists.
	for range 2 {
		if err := producer.PublishEvent(ctx, topic, first); err != nil {
			t.Fatal(err)
		}
	}
	_, _, err = producer.producer.SendMessage(&sarama.ProducerMessage{
		Topic: topic, Key: sarama.StringEncoder(first.AggregateID), Value: sarama.StringEncoder("bad-json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := producer.PublishEvent(ctx, topic, next); err != nil {
		t.Fatal(err)
	}
	consumer, err := NewConsumer(brokers, group, log)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	defer cancel() // stop Consume before waiting for the group to close
	received := make(chan Event, 8)
	var attempts atomic.Int32
	handler := NewConsumerGroupHandler(func(ctx context.Context, event *Event) error {
		select {
		case received <- *event:
		case <-ctx.Done():
			return ctx.Err()
		}
		if attempts.Add(1) == 1 {
			return errors.New("transient error")
		}
		return nil
	}, log)
	if err := consumer.Consume(ctx, []string{topic}, handler); err != nil {
		t.Fatal(err)
	}
	for i, want := range []*Event{first, first, first, next} {
		select {
		case got := <-received:
			if got.EventID != want.EventID || !got.OccurredAt.Equal(want.OccurredAt) || got.TraceID != want.TraceID {
				t.Fatalf("attempt %d received %+v, expected %+v", i+1, got, want)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for attempt %d: %v", i+1, ctx.Err())
		}
	}

	reader, err := sarama.NewConsumerFromClient(producer.client)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	dlq, err := reader.ConsumePartition(topic+"."+group+".dlq", 0, sarama.OffsetOldest)
	if err != nil {
		t.Fatal(err)
	}
	defer dlq.Close()
	select {
	case msg := <-dlq.Messages():
		if msg == nil || string(msg.Value) != "bad-json" || string(msg.Key) != first.AggregateID {
			t.Fatalf("unexpected dead letter: %+v", msg)
		}
	case <-ctx.Done():
		t.Fatal("missing dead letter")
	}
}

func TestScopedPaymentDelivery(t *testing.T) {
	brokers, log := testBroker(t), zaptest.NewLogger(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	events, err := NewProducer(brokers, log)
	if err != nil {
		t.Fatal(err)
	}
	defer events.Close()
	paid := paymentExample(t)
	foreign, err := paid.ToJSON()
	if err != nil {
		t.Fatal(err)
	}
	const group = "orders-store-a"
	// Bypass application-side validation to simulate a producer publishing
	// another shop's event on this shop's topic.
	foreign = bytes.Replace(foreign, []byte(`"shop_id":"00000002`), []byte(`"shop_id":"00000008`), 1)
	_, _, err = events.producer.SendMessage(&sarama.ProducerMessage{
		Topic: cardTopic, Key: sarama.StringEncoder(paid.AggregateID), Value: sarama.ByteEncoder(foreign),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := events.PublishEvent(ctx, cardTopic, &paid); err != nil {
		t.Fatal(err)
	}
	reader, err := NewConsumer(brokers, group, log)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer cancel()
	received := make(chan Event, 2)
	handler := NewConsumerGroupHandler(func(_ context.Context, event *Event) error {
		received <- *event
		return nil
	}, log)
	if err := reader.Consume(ctx, []string{cardTopic}, handler); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		if got.Topic != cardTopic || got.EventID != paid.EventID || !bytes.Equal(got.Data, paid.Data) {
			t.Fatal("wrong source or cross-shop message delivered")
		}
	case <-ctx.Done():
		t.Fatal("valid payment was not delivered")
	}
}
