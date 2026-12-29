//go:build integration

package payments

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/testutil"
)

var testMetrics = sync.OnceValue(NewMetrics)

func TestVoid_AuthorizedPayment(t *testing.T) {
	pool := testutil.Postgres(t, "payments")
	ctx := t.Context()
	t.Setenv("PAYMENT_PROVIDER", "mock")

	log := zaptest.NewLogger(t)
	repo := NewRepository(pool, log)
	reg, err := NewProviderRegistry()
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log, testMetrics(), 24*time.Hour, reg)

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
