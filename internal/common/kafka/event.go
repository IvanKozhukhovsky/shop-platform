package kafka

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Event представляет событие в формате платформы
type Event struct {
	// Topic is the broker-supplied source. A JSON field cannot set it.
	Topic         string          `json:"-"`
	EventType     string          `json:"event_type"`
	EventID       string          `json:"event_id"`
	AggregateID   string          `json:"aggregate_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Data          json.RawMessage `json:"data"`
	TraceID       string          `json:"trace_id,omitempty"`
	SchemaVersion int             `json:"schema_version"`
}

// NewEvent создает новое событие
func NewEvent(eventType, aggregateID string, data interface{}, traceID string) (*Event, error) {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}

	return &Event{
		EventType:     eventType,
		EventID:       uuid.New().String(),
		AggregateID:   aggregateID,
		OccurredAt:    time.Now(),
		Data:          dataBytes,
		TraceID:       traceID,
		SchemaVersion: 1,
	}, nil
}

// ToJSON преобразует событие в JSON
func (e *Event) ToJSON() ([]byte, error) {
	return json.Marshal(e)
}
