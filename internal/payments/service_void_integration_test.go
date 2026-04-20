//go:build integration

package payments

import (
	"context"
	"os"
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

func TestVoid_AuthorizedPayment(t *testing.T) {
	testutil.SkipWithoutDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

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
	defer func() { _ = pgC.Terminate(context.Background()) }()

	connStr, err := pgC.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	schema, err := os.ReadFile("../../infra/sql/payments/001_create_schema.up.sql")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if _, err := pool.Exec(ctx, string(schema)); err != nil {
		t.Fatalf("apply 001: %v", err)
	}
	voided, err := os.ReadFile("../../infra/sql/payments/002_payment_status_voided.up.sql")
	if err != nil {
		t.Fatalf("read 002: %v", err)
	}
	if _, err := pool.Exec(ctx, string(voided)); err != nil {
		t.Fatalf("apply 002: %v", err)
	}
	p004, err := os.ReadFile("../../infra/sql/payments/004_provider_name.up.sql")
	if err != nil {
		t.Fatalf("read 004: %v", err)
	}
	if _, err := pool.Exec(ctx, string(p004)); err != nil {
		t.Fatalf("apply 004: %v", err)
	}

	t.Setenv("PAYMENT_PROVIDER", "mock")

	log := zaptest.NewLogger(t)
	repo := NewRepository(pool, log)
	reg, err := NewProviderRegistry()
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log, NewMetrics(), 24*time.Hour, reg)

	orderID := uuid.New()
	paymentID := uuid.New()
	_, err = pool.Exec(ctx,
		`INSERT INTO payments.payments (id, order_id, amount_cents, currency, status, provider_name) VALUES ($1,$2,500,'USD','authorized','mock')`,
		paymentID, orderID,
	)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := svc.Void(ctx, &VoidRequest{PaymentID: paymentID}, "void-key-integration")
	if err != nil {
		t.Fatalf("void: %v", err)
	}
	if resp.Status != PaymentStatusVoided {
		t.Fatalf("status %s", resp.Status)
	}

	var st string
	if err := pool.QueryRow(ctx, `SELECT status FROM payments.payments WHERE id=$1`, paymentID).Scan(&st); err != nil {
		t.Fatal(err)
	}
	if st != string(PaymentStatusVoided) {
		t.Fatalf("db status %q", st)
	}
}
