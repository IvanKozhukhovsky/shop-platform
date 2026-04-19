//go:build integration

package orders

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/testutil"
)

const ordersTestSchema = `
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE SCHEMA IF NOT EXISTS orders;

CREATE TABLE IF NOT EXISTS orders.orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    total_cents INTEGER NOT NULL DEFAULT 0,
    latest_payment_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders.order_items (
    order_id UUID NOT NULL REFERENCES orders.orders(id) ON DELETE CASCADE,
    product_id UUID NOT NULL,
    qty INTEGER NOT NULL CHECK (qty > 0),
    price_cents INTEGER NOT NULL CHECK (price_cents >= 0),
    PRIMARY KEY (order_id, product_id)
);

CREATE TABLE IF NOT EXISTS orders.outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);
`

type mockPaymentClient struct {
	voided   []uuid.UUID
	refunded []uuid.UUID
}

func (m *mockPaymentClient) AuthorizePayment(context.Context, uuid.UUID, int) (uuid.UUID, error) {
	return uuid.Nil, nil
}

func (m *mockPaymentClient) CapturePayment(context.Context, uuid.UUID, int) error { return nil }

func (m *mockPaymentClient) RefundPayment(_ context.Context, paymentID uuid.UUID, _ int) error {
	m.refunded = append(m.refunded, paymentID)
	return nil
}

func (m *mockPaymentClient) VoidPayment(_ context.Context, paymentID uuid.UUID) error {
	m.voided = append(m.voided, paymentID)
	return nil
}

func setupOrdersPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	testutil.SkipWithoutDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)

	pgC, err := postgres.Run(ctx,
		"postgres:16",
		postgres.WithDatabase("test"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(90*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	t.Cleanup(func() { _ = pgC.Terminate(context.Background()) })

	connStr, err := pgC.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	cfg.MaxConns = 4
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	// Repository SQL uses unqualified names (orders, order_items, outbox) as in migrations with search_path=orders.
	cfg.ConnConfig.RuntimeParams["search_path"] = "orders,public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	if _, err := pool.Exec(ctx, ordersTestSchema); err != nil {
		t.Fatalf("schema: %v", err)
	}
	return pool
}

var (
	integrationOrdersMetricsOnce sync.Once
	integrationOrdersMetrics     *Metrics
)

func testOrdersMetrics(t *testing.T) *Metrics {
	t.Helper()
	integrationOrdersMetricsOnce.Do(func() {
		integrationOrdersMetrics = NewMetrics()
	})
	return integrationOrdersMetrics
}

func TestCancelOrder_VoidsAuthorizedPaymentWhenPending(t *testing.T) {
	ctx := context.Background()
	pool := setupOrdersPool(t)
	defer pool.Close()

	orderID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	userID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	payID := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	_, err := pool.Exec(ctx, `INSERT INTO orders.orders (id, user_id, status, total_cents, latest_payment_id) VALUES ($1,$2,'pending',100,$3)`,
		orderID, userID, payID)
	if err != nil {
		t.Fatal(err)
	}

	log := zaptest.NewLogger(t)
	repo := NewRepository(pool, log)
	metrics := testOrdersMetrics(t)
	m := &mockPaymentClient{}
	svc := NewService(repo, log, metrics, m, nil)

	if err := svc.CancelOrder(ctx, orderID); err != nil {
		t.Fatalf("CancelOrder: %v", err)
	}

	if len(m.voided) != 1 || m.voided[0] != payID {
		t.Fatalf("expected void %s, got %#v", payID, m.voided)
	}
	if len(m.refunded) != 0 {
		t.Fatalf("unexpected refund: %#v", m.refunded)
	}

	var st string
	if err := pool.QueryRow(ctx, `SELECT status FROM orders.orders WHERE id=$1`, orderID).Scan(&st); err != nil {
		t.Fatal(err)
	}
	if st != string(OrderStatusCancelled) {
		t.Fatalf("status want cancelled got %q", st)
	}
}

func TestCancelOrder_RefundsWhenConfirmed(t *testing.T) {
	ctx := context.Background()
	pool := setupOrdersPool(t)
	defer pool.Close()

	orderID := uuid.MustParse("33333333-3333-3333-3333-333333333333")
	userID := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	payID := uuid.MustParse("44444444-4444-4444-4444-444444444444")
	_, err := pool.Exec(ctx, `INSERT INTO orders.orders (id, user_id, status, total_cents, latest_payment_id) VALUES ($1,$2,'confirmed',250,$3)`,
		orderID, userID, payID)
	if err != nil {
		t.Fatal(err)
	}

	log := zaptest.NewLogger(t)
	repo := NewRepository(pool, log)
	metrics := testOrdersMetrics(t)
	m := &mockPaymentClient{}
	svc := NewService(repo, log, metrics, m, nil)

	if err := svc.CancelOrder(ctx, orderID); err != nil {
		t.Fatalf("CancelOrder: %v", err)
	}

	if len(m.refunded) != 1 || m.refunded[0] != payID {
		t.Fatalf("expected refund %s, got %#v", payID, m.refunded)
	}
	if len(m.voided) != 0 {
		t.Fatalf("unexpected void: %#v", m.voided)
	}
}
