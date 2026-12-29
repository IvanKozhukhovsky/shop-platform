package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

type dlqSession struct {
	sarama.ConsumerGroupSession
	ctx    context.Context
	marked bool
}

func (s *dlqSession) Context() context.Context { return s.ctx }
func (s *dlqSession) MarkMessage(*sarama.ConsumerMessage, string) {
	s.marked = true
}

func TestDLQMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(dlqMessages, dlqErrors)
	read := func() (float64, float64) {
		t.Helper()
		families, err := reg.Gather()
		if err != nil || len(families) != 2 {
			t.Fatalf("gather DLQ metrics: %v", err)
		}
		values := map[string]float64{}
		for _, family := range families {
			if len(family.Metric) != 1 || len(family.Metric[0].Label) != 0 {
				t.Fatal("DLQ metrics must not include topic or consumer labels")
			}
			values[family.GetName()] = family.Metric[0].GetCounter().GetValue()
		}
		return values["kafka_dlq_messages_total"], values["kafka_dlq_delivery_errors_total"]
	}
	before, failures := read()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := &dlqSession{ctx: ctx}
	msg := &sarama.ConsumerMessage{Topic: "untrusted"}
	handler := NewConsumerGroupHandler(nil, zap.NewNop())
	handler.deadLetter = func(*sarama.ConsumerMessage) error {
		cancel()
		return errors.New("broker unavailable")
	}
	if err := handler.quarantine(session, msg); err != nil {
		t.Fatal(err)
	}
	if sent, failed := read(); session.marked || sent != before || failed != failures+1 {
		t.Fatal("failed DLQ delivery counted as published or committed")
	}
	session.ctx = t.Context()
	handler.deadLetter = func(*sarama.ConsumerMessage) error { return nil }
	if err := handler.quarantine(session, msg); err != nil {
		t.Fatal(err)
	}
	if sent, failed := read(); !session.marked || sent != before+1 || failed != failures+1 {
		t.Fatal("successful DLQ delivery not counted exactly once")
	}
}
