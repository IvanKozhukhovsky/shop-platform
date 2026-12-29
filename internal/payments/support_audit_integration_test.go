//go:build integration

package payments

import (
	"bytes"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestSupportAudit(t *testing.T) {
	ctx := t.Context()
	db := testutil.EmptyPostgres(t, "payments")
	testutil.Migrate(t, db, "payments", 0, 6)
	testutil.Migrate(t, db, "payments", 6, 7)
	down, err := os.ReadFile("../../infra/sql/payments/007_support_audit.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, db, "payments", 6, 7)

	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	actor := uuid.New()
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		for _, bad := range []struct {
			pair            scope.Pair
			actor           uuid.UUID
			action, outcome string
		}{
			{scope.Pair{}, actor, "report", "listed"},
			{pair, uuid.Nil, "report", "listed"},
			{pair, actor, "free-form", "listed"},
			{pair, actor, "report", "free-form"},
		} {
			if !errors.Is(appendSupportAudit(ctx, tx, bad.pair, bad.actor, uuid.Nil, bad.action, bad.outcome), errInvalidRequest) {
				t.Fatal("invalid audit parameters accepted")
			}
		}
		return appendSupportAudit(ctx, tx, pair, actor, uuid.Nil, "report", "listed")
	})
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM payments.support_audit
        WHERE actor_id=$1 AND application_id=$2 AND shop_id=$3 AND payment_id IS NULL
        AND action='report' AND outcome='listed' AND created_at IS NOT NULL`, actor, pair.ApplicationID, pair.ShopID).Scan(&count); err != nil || count != 1 {
		t.Fatal("incomplete report audit", err)
	}
	for _, statement := range []string{
		`UPDATE payments.support_audit SET outcome='pending'`,
		`DELETE FROM payments.support_audit`,
		`TRUNCATE payments.support_audit`,
		`INSERT INTO payments.support_audit(actor_id,application_id,shop_id,action,outcome)
            VALUES(gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'report','arbitrary')`,
		string(down),
	} {
		if _, err := db.Exec(ctx, statement); err == nil {
			t.Fatal("support history can be overwritten or erased")
		}
	}
}

func TestSupportRedeliver(t *testing.T) {
	ctx := t.Context()
	db := testutil.Postgres(t, "payments")
	log := zaptest.NewLogger(t)
	spy := &observedProvider{MockProvider: MockProvider{AuthorizeSuccessRate: 1, CaptureSuccessRate: 1}}
	reg := &ProviderRegistry{defaultName: ProviderMock, providers: map[ProviderName]PaymentProvider{ProviderMock: spy}}
	repo := NewRepository(db, log)
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	actor, paymentID := uuid.New(), uuid.New()
	create := paymentv2.Create{PaymentID: paymentID, ExternalOrderID: "A-42", AmountMinor: 2500, Currency: "USD",
		MethodID: "card", CaptureMode: "manual", InstrumentToken: "pm_demo"}
	for _, op := range []*operation{
		{Pair: pair, Kind: authorize, Key: "create", PaymentID: paymentID, Create: &create},
		{Pair: pair, Kind: capture, Key: "capture", PaymentID: paymentID},
	} {
		if err := svc.executeV2(ctx, op); err != nil {
			t.Fatal(err)
		}
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE payments.outbox SET processed_at=now() WHERE event_type='payment.authorized'`)
	events, err := repo.GetPendingOutboxEvents(ctx, 5)
	if err != nil || len(events) != 1 || events[0].EventType != "payment.captured" {
		t.Fatal("missing capture", err)
	}
	original := events[0]
	if err := repo.MarkOutboxEventProcessed(ctx, original.ID); err != nil {
		t.Fatal(err)
	}
	foreign := scope.Pair{ApplicationID: pair.ApplicationID, ShopID: uuid.New()}
	if _, err := svc.supportRedeliver(ctx, foreign, actor, paymentID); !errors.Is(err, ErrPaymentNotFound) {
		t.Fatal("foreign payment accessible")
	}
	// A write error after reopening the outbox must leave it untouched.
	exec(`ALTER TABLE payments.support_audit ADD CONSTRAINT fail_audit CHECK (outcome<>'queued') NOT VALID`)
	if _, err := svc.supportRedeliver(ctx, pair, actor, paymentID); err == nil {
		t.Fatal("missing audit did not abort delivery")
	}
	exec(`ALTER TABLE payments.support_audit DROP CONSTRAINT fail_audit`)
	if events, err := repo.GetPendingOutboxEvents(ctx, 5); err != nil || len(events) != 0 {
		t.Fatal("outbox was changed before commit")
	}

	const n = 8
	var wg sync.WaitGroup
	results := make(chan string, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outcome, err := svc.supportRedeliver(ctx, pair, actor, paymentID)
			if err != nil {
				t.Error(err)
			}
			results <- outcome
		}()
	}
	wg.Wait()
	close(results)
	counts := map[string]int{}
	for result := range results {
		counts[result]++
	}
	if counts["queued"] != 1 || counts["pending"] != n-1 {
		t.Fatal("duplicate request queued the same event twice")
	}
	events, err = repo.GetPendingOutboxEvents(ctx, 5)
	if err != nil || len(events) != 1 {
		t.Fatal("missing replay", err)
	}
	replay := events[0]
	if replay.ID != original.ID || replay.EventID != original.EventID || replay.EventType != original.EventType ||
		replay.Pair != pair || replay.AggregateID != paymentID || !replay.CreatedAt.Equal(original.CreatedAt) || !bytes.Equal(replay.Payload, original.Payload) {
		t.Fatal("replay replaced the original event")
	}
	var queued, pendingCount, notFound int
	if err := db.QueryRow(ctx, `SELECT
        count(*) FILTER(WHERE outcome='queued' AND shop_id=$1),
        count(*) FILTER(WHERE outcome='pending' AND shop_id=$1),
        count(*) FILTER(WHERE outcome='not_found' AND shop_id=$2)
        FROM payments.support_audit WHERE action='redeliver' AND actor_id=$3 AND application_id=$4 AND payment_id=$5`,
		pair.ShopID, foreign.ShopID, actor, pair.ApplicationID, paymentID).Scan(&queued, &pendingCount, &notFound); err != nil ||
		queued != 1 || pendingCount != n-1 || notFound != 1 {
		t.Fatal("redelivery audit incomplete", err)
	}

	if err := repo.MarkOutboxEventProcessed(ctx, replay.ID); err != nil {
		t.Fatal(err)
	}
	reject := func() {
		t.Helper()
		if _, err := svc.supportRedeliver(ctx, pair, actor, paymentID); !errors.Is(err, errConflict) {
			t.Fatal("replayed invalid or stale event", err)
		}
		if events, err := repo.GetPendingOutboxEvents(ctx, 5); err != nil || len(events) != 0 {
			t.Fatal("corrupted event requeued")
		}
	}
	exec(`UPDATE payments.outbox SET event_type='payment.authorized' WHERE id=$1`, original.ID)
	reject()
	exec(`UPDATE payments.outbox SET event_type='payment.captured',payload=payload||'{"unexpected":1}'::jsonb WHERE id=$1`, original.ID)
	reject()
	exec(`UPDATE payments.outbox SET payload=payload-'unexpected' WHERE id=$1`, original.ID)
	exec(`UPDATE payments.payments SET amount_cents=100 WHERE id=$1`, paymentID)
	reject()
	exec(`UPDATE payments.payments SET amount_cents=2500 WHERE id=$1`, paymentID)
	exec(`DELETE FROM payments.outbox WHERE id=$1`, original.ID)
	reject() // only an earlier authorization remains
	exec(`DELETE FROM payments.outbox`)
	reject()
	if spy.calls.Load() != 2 {
		t.Fatal("redelivery called the payment provider")
	}
}
