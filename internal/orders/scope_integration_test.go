//go:build integration

package orders

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestAdoptOrders(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	ctx := t.Context()
	old := NewRepository(pool, zap.NewNop())
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	migrated := NewScopedRepository(pool, zap.NewNop(), []scope.Pair{pair})
	raw, err := os.ReadFile("../../infra/preflight/adopt_orders.sql")
	if err != nil {
		t.Fatal(err)
	}
	script := strings.NewReplacer(":'application_id'", "'"+pair.ApplicationID.String()+"'", " :'shop_id'", " '"+pair.ShopID.String()+"'").Replace(string(raw))
	id, user := uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO orders.orders(id,user_id,total_cents)VALUES ($1,$2,2500)`, id, user); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orders.outbox(aggregate,event_type,payload,processed_at)VALUES
        ('order','order.created',jsonb_build_object('order_id',$1::uuid),now())`, id); err != nil {
		t.Fatal(err)
	}
	if old.ValidateScopes(ctx) != nil || migrated.ValidateScopes(ctx) == nil {
		t.Fatal("legacy row exposed to v2")
	}
	if _, err := pool.Exec(ctx, script); err == nil {
		t.Fatal("adopted unresolved order")
	}
	if _, err := pool.Exec(ctx, `UPDATE orders.orders SET status='confirmed',payment_status='captured',latest_payment_id=gen_random_uuid()`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, script); err != nil {
		t.Fatal(err)
	}
	if old.ValidateScopes(ctx) == nil || migrated.ValidateScopes(ctx) != nil {
		t.Fatal("scoped row exposed to v1")
	}
	if _, err := old.getOwnedOrder(ctx, id, user); !errors.Is(err, ErrOrderNotFound) {
		t.Fatal("v1 accessed migrated order")
	}
	o, err := migrated.getOwnedOrder(scope.WithContext(ctx, pair), id, user)
	if err != nil || o.paymentVersion != 1 || o.TotalCents != 2500 || o.Pair != pair {
		t.Fatalf("incorrect adopted order: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM orders.outbox WHERE application_id=$1 AND shop_id=$2 AND processed_at IS NOT NULL`,
		pair.ApplicationID, pair.ShopID).Scan(&n); err != nil || n != 1 {
		t.Fatal("old outbox was dropped or requeued")
	}
	if _, err := pool.Exec(ctx, script); err == nil {
		t.Fatal("reassigned migrated orders")
	}
}

type readClient struct {
	mockPaymentClient
	state paymentv2.Payment
	reads int
}

func (c *readClient) Read(_ context.Context, _ *Order) (paymentv2.Payment, error) {
	c.reads++
	return c.state, nil
}

func TestScopedEventReplay(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	log := zap.NewNop()
	first := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	other := scope.Pair{ApplicationID: first.ApplicationID, ShopID: uuid.New()}
	repo := NewScopedRepository(pool, log, []scope.Pair{first, other})
	ctx := scope.WithContext(t.Context(), first)
	user, id, payment := uuid.New(), uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO orders.orders(id,user_id,total_cents,application_id,shop_id,latest_payment_id,
        payment_status,payment_command,payment_method) VALUES ($1,$2,2500,$3,$4,$5,'pending','authorize','pm_demo')`,
		id, user, first.ApplicationID, first.ShopID, payment); err != nil {
		t.Fatal(err)
	}
	client := &readClient{}
	metrics := &Metrics{ordersConfirmedTotal: prometheus.NewCounter(prometheus.CounterOpts{Name: "confirmed"}),
		ordersCancelledTotal: prometheus.NewCounter(prometheus.CounterOpts{Name: "cancelled"})}
	svc := NewService(repo, log, metrics, client, nil, "USD")
	d := paymentv2.Data{Pair: first, ExternalOrderID: id.String(), PaymentID: payment, PaymentVersion: 1, OperationID: uuid.New(), Operation: create,
		OperationStatus: "pending", Status: "requires_action", MethodID: "card", CaptureMode: "manual", AmountMinor: 2500, Currency: "USD"}
	event := func(d paymentv2.Data) *kafka.Event {
		e, err := kafka.NewEvent("payment."+d.Status, d.PaymentID.String(), d, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic, e.SchemaVersion = d.Topic("payments.events"), 2
		return e
	}
	for _, mutate := range []func(*kafka.Event){
		func(e *kafka.Event) { e.Topic = "inventory.events" },
		func(e *kafka.Event) { e.Topic = other.Topic("payments.events") },
		func(e *kafka.Event) { e.SchemaVersion = 1 },
		func(e *kafka.Event) { o := d; o.Pair = other; *e = *event(o) },
		func(e *kafka.Event) { o := d; o.PaymentID = uuid.New(); *e = *event(o) },
	} {
		wrong := event(d)
		mutate(wrong)
		if err := svc.HandleEvent(ctx, wrong); err != nil {
			t.Fatal(err)
		}
	}
	initial, err := svc.GetOrder(ctx, id, user)
	if err != nil || initial.paymentVersion != 0 || initial.command != authorize {
		t.Fatal("foreign event changed order")
	}
	// Kafka arrives before the POST reply. The owner must still obtain the
	// active action via the authenticated GET, without storing it in Orders.
	challenge := event(d)
	client.state = paymentv2.Payment{Data: d, NextAction: &paymentv2.NextAction{Type: "sdk", ClientSecret: "synthetic", ExpiresAt: time.Now().Add(time.Minute)}}
	for range 2 {
		if err := svc.HandleEvent(ctx, challenge); err != nil {
			t.Fatal(err)
		}
	}
	updated, err := svc.update(ctx, id, func(o *Order) error { return o.applyResponse(initial, paymentResult{snapshot: &client.state}) })
	if err != nil || updated.paymentMethod != "" || updated.clientSecret != "" || updated.paymentVersion != 1 {
		t.Fatalf("incorrect persisted challenge state: %v", err)
	}
	if _, err := svc.GetOrder(ctx, id, uuid.New()); !errors.Is(err, ErrOrderNotFound) {
		t.Fatal("foreign user read action")
	}
	if _, err := svc.GetOrder(scope.WithContext(ctx, other), id, user); !errors.Is(err, ErrOrderNotFound) || client.reads != 0 {
		t.Fatal("foreign shop reached payment API")
	}
	o, err := svc.GetOrder(ctx, id, user)
	if err != nil || o.ToResponse().NextAction == nil || client.reads != 1 {
		t.Fatal("missing owner action")
	}
	d.Status, d.OperationStatus, d.PaymentVersion = "authorized", "succeeded", 2
	reused := event(d)
	reused.EventID = challenge.EventID
	if err := svc.HandleEvent(ctx, reused); err == nil || len(client.calls) != 0 {
		t.Fatal("reused event changed payment")
	}
	conflict := d
	conflict.OperationID = uuid.New()
	if err := svc.HandleEvent(ctx, event(conflict)); err == nil {
		t.Fatal("different create operation settled challenge")
	}
	captureData := d
	captureData.Operation, captureData.OperationID, captureData.PaymentVersion, captureData.Status = capture, uuid.New(), 3, "captured"
	client.result = paymentResult{snapshot: &paymentv2.Payment{Data: captureData}}
	for _, e := range []*kafka.Event{event(d), challenge, event(captureData)} {
		if err := svc.HandleEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	o, err = svc.GetOrder(ctx, id, user)
	if err != nil || o.Status != OrderStatusConfirmed || o.paymentVersion != 3 || len(client.calls) != 1 || client.reads != 1 {
		t.Fatal("expected one capture and no repeated action")
	}
	outbox, err := repo.GetUnprocessedOutboxRecords(ctx, 10)
	var actual scope.Pair
	if err != nil || len(outbox) != 1 || json.Unmarshal(outbox[0].Payload, &actual) != nil || actual != first {
		t.Fatal("missing scoped confirmation")
	}
	others, err := repo.GetUnprocessedOutboxRecords(scope.WithContext(ctx, other), 10)
	if err != nil || len(others) != 0 {
		t.Fatal("outbox crossed shop boundary")
	}
}

type storeCatalog struct {
	fixedCatalog
	eurProduct uuid.UUID
	price      int
}

func (c *storeCatalog) GetOffer(_ context.Context, id uuid.UUID) (int, string, error) {
	if id == c.eurProduct {
		return c.price, "EUR", nil
	}
	return c.price, "USD", nil
}

type cardClient struct{ mockPaymentClient }

func (*cardClient) Methods(ctx context.Context, q paymentv2.MethodQuery) (paymentv2.Methods, error) {
	return paymentv2.Methods{Pair: scope.FromContext(ctx), AmountMinor: q.AmountMinor, Currency: q.Currency,
		Methods: []paymentv2.Method{{MethodID: "card", CaptureMode: "manual"}}}, nil
}

func TestCheckoutOfferSnapshot(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	log := zap.NewNop()
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), pair)
	repo := NewScopedRepository(pool, log, []scope.Pair{pair})
	catalog := &storeCatalog{eurProduct: uuid.New(), price: 251}
	metrics := &Metrics{ordersCreatedTotal: prometheus.NewCounter(prometheus.CounterOpts{Name: "created"})}
	svc := NewService(repo, log, metrics, &cardClient{}, catalog, "USD")
	user := uuid.New()
	req := &CreateOrderRequest{IdempotencyKey: "same", Items: []OrderItemRequest{{ProductID: catalog.eurProduct, Qty: 2}, {ProductID: uuid.New(), Qty: 1}}}
	if _, err := svc.CreateOrder(ctx, user, req); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("mixed currency checkout", err)
	}
	req.Items = req.Items[:1]
	req.Currency = "USD"
	if _, err := svc.CreateOrder(ctx, user, req); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("relabeled offer currency", err)
	}
	if events, err := repo.GetUnprocessedOutboxRecords(ctx, 10); err != nil || len(events) != 0 {
		t.Fatal("invalid basket reached inventory", err)
	}
	req.Currency = ""
	order, err := svc.CreateOrder(ctx, user, req)
	if err != nil || order.TotalCents != 502 || order.Currency != "EUR" {
		t.Fatal("catalog currency or total ignored", err)
	}
	catalog.price = 1000
	replayed, err := svc.CreateOrder(ctx, user, req)
	if err != nil || replayed.ID != order.ID || replayed.TotalCents != 502 || len(replayed.Items) != 1 ||
		replayed.Items[0].Currency != "EUR" || replayed.Items[0].PriceCents != 251 {
		t.Fatal("replay repriced line", err)
	}
	events, err := repo.GetUnprocessedOutboxRecords(ctx, 10)
	var event struct {
		Items []OrderItemResponse `json:"items"`
	}
	if err != nil || len(events) != 1 || json.Unmarshal(events[0].Payload, &event) != nil || len(event.Items) != 1 || event.Items[0] != replayed.ToResponse().Items[0] {
		t.Fatal("wrong event item snapshot", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders.order_items SET currency='USD' WHERE order_id=$1`, order.ID); err == nil {
		t.Fatal("accepted foreign currency on saved order")
	}
	// Before this upgrade the fingerprint of an omitted currency used the
	// global default. A retry must still find that order at its original price.
	req.IdempotencyKey, req.Currency = "legacy", "USD"
	req.Items[0].ProductID = uuid.New()
	legacy, err := svc.CreateOrder(ctx, user, req)
	if err != nil {
		t.Fatal(err)
	}
	req.Currency = ""
	catalog.price = 10
	retry, err := svc.CreateOrder(ctx, user, req)
	if err != nil || retry.ID != legacy.ID || retry.TotalCents != legacy.TotalCents {
		t.Fatal("lost idempotency for pre-offer checkouts", err)
	}
	req.Items[0].Qty++
	if _, err := svc.CreateOrder(ctx, user, req); !errors.Is(err, ErrCheckoutConflict) {
		t.Fatal("accepted a changed legacy basket", err)
	}
	down, err := os.ReadFile("../../infra/sql/orders/005_order_item_currency.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "orders", 4, 5)
	items, err := repo.items(ctx, order.ID)
	if err != nil || len(items) != 1 || items[0] != replayed.Items[0] {
		t.Fatal("line snapshot changed in migration", err)
	}
}
