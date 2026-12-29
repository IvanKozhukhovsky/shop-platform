//go:build integration

package testutil

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Kafka returns the advertised endpoint in its metadata. Give this disposable
// broker its own loopback port without touching the development cluster.
func Kafka(t *testing.T) []string {
	t.Helper()
	SkipWithoutDocker(t)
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
