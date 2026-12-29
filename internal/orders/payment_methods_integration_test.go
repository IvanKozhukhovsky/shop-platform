//go:build integration

package orders

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

type walletClient struct {
	mockPaymentClient
	queries     []paymentv2.MethodQuery
	enabled     bool
	state       paymentv2.Payment
	beforeReply func()
}

func (c *walletClient) Methods(ctx context.Context, q paymentv2.MethodQuery) (paymentv2.Methods, error) {
	c.queries = append(c.queries, q)
	if !c.enabled {
		return paymentv2.Methods{}, ErrInvalidOrder
	}
	return paymentv2.Methods{Pair: scope.FromContext(ctx), AmountMinor: q.AmountMinor, Currency: q.Currency,
		Methods: []paymentv2.Method{{MethodID: "wallet", CaptureMode: "automatic", InstrumentRequired: true}}}, nil
}

func (c *walletClient) Read(_ context.Context, _ *Order) (paymentv2.Payment, error) {
	if c.beforeReply != nil {
		c.beforeReply()
	}
	return c.state, nil
}

func TestWalletPreflightAndOwnerAction(t *testing.T) {
	pool := testutil.Postgres(t, "orders")
	log := zap.NewNop()
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), pair)
	repo := NewScopedRepository(pool, log, []scope.Pair{pair})
	client := &walletClient{enabled: true}
	catalog := &storeCatalog{eurProduct: uuid.New(), price: 90}
	metrics := &Metrics{ordersCreatedTotal: prometheus.NewCounter(prometheus.CounterOpts{Name: "created"})}
	svc := NewService(repo, log, metrics, client, catalog, "USD")
	user := uuid.New()
	req := &CreateOrderRequest{Items: []OrderItemRequest{{ProductID: catalog.eurProduct, Qty: 3}}, MethodID: "wallet", InstrumentToken: "session_xyz", IdempotencyKey: "first"}
	quote, err := svc.PaymentMethods(ctx, &PaymentMethodsRequest{Items: req.Items})
	if err != nil || quote.AmountMinor != 270 || quote.Currency != "EUR" || len(client.queries) != 1 || client.queries[0].InstrumentToken != "" {
		t.Fatal("unexpected discovery", err)
	}
	catalog.price = 95
	client.enabled = false
	if _, err := svc.CreateOrder(ctx, user, req); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("disabled wallet accepted", err)
	}
	if len(client.queries) != 2 || client.queries[1] != (paymentv2.MethodQuery{AmountMinor: 285, Currency: "EUR", MethodID: req.MethodID, InstrumentToken: req.InstrumentToken}) {
		t.Fatal("did not reprice and recheck selection")
	}
	client.enabled = true
	invalid := *req
	invalid.PaymentMethod = "pm_demo"
	if _, err := svc.CreateOrder(ctx, user, &invalid); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("ambiguous instrument accepted", err)
	}
	invalid.InstrumentToken = ""
	if _, err := svc.CreateOrder(ctx, user, &invalid); !errors.Is(err, ErrInvalidOrder) {
		t.Fatal("card alias accepted for wallet", err)
	}
	if events, err := repo.GetUnprocessedOutboxRecords(ctx, 10); err != nil || len(events) > 0 {
		t.Fatal("failed validation created a reservation", err)
	}
	order, err := svc.CreateOrder(ctx, user, req)
	if err != nil {
		t.Fatal(err)
	}
	client.enabled = false
	replayed, err := svc.CreateOrder(ctx, user, req)
	if err != nil || replayed.ID != order.ID || replayed.MethodID != "wallet" || replayed.CaptureMode != "automatic" || len(client.queries) != 3 {
		t.Fatal("stale checkout revalidated", err)
	}
	events, err := repo.GetUnprocessedOutboxRecords(ctx, 10)
	if err != nil || len(events) != 1 || strings.Contains(string(events[0].Payload), req.InstrumentToken) {
		t.Fatal("unexpected outbox or secret disclosure")
	}
	userOrder, err := repo.getOwnedOrder(ctx, order.ID, user)
	if err != nil || userOrder.paymentMethod != req.InstrumentToken {
		t.Fatal("lost opaque instrument", err)
	}
	paymentID, operationID := uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `UPDATE orders.orders SET latest_payment_id=$2,payment_operation_id=$3,payment_version=1,
		payment_operation='create',payment_status='requires_action',payment_method='' WHERE id=$1`, order.ID, paymentID, operationID); err != nil {
		t.Fatal(err)
	}
	client.state = paymentv2.Payment{Data: paymentv2.Data{Pair: pair, ExternalOrderID: order.ID.String(), PaymentID: paymentID,
		PaymentVersion: 1, OperationID: operationID, Operation: "create", OperationStatus: "pending", Status: "requires_action", MethodID: "wallet",
		CaptureMode: "automatic", AmountMinor: 285, Currency: "EUR"}, NextAction: &paymentv2.NextAction{Type: "qr", Payload: "qr-example", ExpiresAt: time.Now().Add(time.Minute)}}
	got, err := svc.GetOrder(ctx, order.ID, user)
	if err != nil || got.ToResponse().NextAction == nil || got.ToResponse().NextAction.Payload != "qr-example" {
		t.Fatal("valid owner action missing", err)
	}
	// Model a cancellation committed while the GET to Payments was in flight.
	client.beforeReply = func() {
		if _, err := pool.Exec(ctx, `UPDATE orders.orders SET cancellation_pending=true WHERE id=$1`, order.ID); err != nil {
			t.Fatal(err)
		}
	}
	got, err = svc.GetOrder(ctx, order.ID, user)
	if err != nil || !got.CancellationPending || got.ToResponse().NextAction != nil {
		t.Fatal("returned stale action after cancellation", err)
	}
	rollback, err := os.ReadFile("../../infra/sql/orders/006_payment_methods.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(rollback)); err == nil {
		t.Fatal("downgrade would lose captured mode")
	}
}
