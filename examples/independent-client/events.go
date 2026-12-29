package independent

import (
	"context"
	"encoding/json"

	"github.com/IBM/sarama"
	"github.com/google/uuid"

	contract "shop-platform/docs/contracts/payments"
)

func (c *Client) Topic() string {
	return "payments.events.v2." + c.state.ApplicationID.String() + "." + c.state.ShopID.String()
}

// ApplyEvent returns true only if it advanced the local payment projection.
// A duplicate event ID with different content is never acknowledged as a replay.
func (c *Client) ApplyEvent(ctx context.Context, m *sarama.ConsumerMessage) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file == nil || c.broken {
		return false, ErrClosed
	}
	if m == nil || m.Topic != c.Topic() || len(m.Value) > 64<<10 || !contract.ValidEventV2(m.Value) {
		return false, ErrContract
	}
	var event struct {
		ID          uuid.UUID `json:"event_id"`
		AggregateID string    `json:"aggregate_id"`
		Data        Order     `json:"data"`
	}
	if json.Unmarshal(m.Value, &event) != nil || event.AggregateID != event.Data.PaymentID.String() || string(m.Key) != event.AggregateID {
		return false, ErrContract
	}
	actual := event.Data
	e, ok := c.state.Orders[actual.ExternalOrderID]
	if !ok || !sameOrder(e.Order, actual) {
		return false, ErrContract
	}
	hash := digest(m.Value)
	if previous, seen := c.state.Receipts[event.ID]; seen {
		if hash != previous {
			return false, ErrConflict
		}
		return false, nil
	}
	advanced := actual.PaymentVersion > e.Order.PaymentVersion
	if actual.PaymentVersion > e.Order.PaymentVersion+1 {
		latest, err := c.read(ctx, e)
		if err != nil {
			return false, err
		}
		if latest.PaymentVersion < actual.PaymentVersion {
			return false, ErrUnavailable
		}
		if latest.PaymentVersion == actual.PaymentVersion {
			latest.NextAction = nil
			if latest != actual {
				return false, ErrConflict
			}
		}
		actual = latest
	}
	if actual.PaymentVersion >= e.Order.PaymentVersion {
		if err := e.apply(actual); err != nil {
			return false, err
		}
		c.state.Orders[actual.ExternalOrderID] = e
	}
	c.state.Receipts[event.ID] = hash
	if err := c.persist(); err != nil {
		return false, err
	}
	return advanced, nil
}

// Consume accepts an independently configured merchant consumer group. Its
// principal needs read access only to this application's shop topic and group.
func (c *Client) Consume(ctx context.Context, group sarama.ConsumerGroup) error {
	for ctx.Err() == nil {
		if err := group.Consume(ctx, []string{c.Topic()}, consumer{client: c}); err != nil {
			return err
		}
	}
	return ctx.Err()
}

type consumer struct{ client *Client }

func (consumer) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (consumer) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (h consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-session.Context().Done():
			return nil
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if _, err := h.client.ApplyEvent(session.Context(), message); err != nil {
				return err
			}
			session.MarkMessage(message, "")
		}
	}
}
