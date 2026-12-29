//go:build integration

package payments

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/testutil"
)

func TestBacklogMetrics(t *testing.T) {
	pool := testutil.Postgres(t, "payments")
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	s := Service{repo: NewRepository(pool, zaptest.NewLogger(t)), metrics: newMetrics(reg)}
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	check := func(unresolved, pending, outbox float64) {
		t.Helper()
		if err := s.collectBacklogMetrics(ctx); err != nil {
			t.Fatal(err)
		}
		for _, m := range []struct {
			name, label string
			want        float64
		}{
			{"payments_oldest_unfinished_operation_seconds", "state=unresolved", unresolved},
			{"payments_oldest_unfinished_operation_seconds", "state=pending", pending},
			{"payments_oldest_unpublished_event_seconds", "", outbox},
		} {
			got := paymentMetricValue(t, reg, m.name, m.label)
			if got < m.want || got > m.want+30 || (m.want == 0 && got != 0) {
				t.Errorf("%s{%s}=%v, expected age %v", m.name, m.label, got, m.want)
			}
		}
	}
	check(0, 0, 0)
	exec(`
		INSERT INTO payments.payments (order_id, amount_cents, status, provider_name)
		VALUES (gen_random_uuid(),100,'refund_pending','mock'),(gen_random_uuid(),100,'captured','mock'),
		       (gen_random_uuid(),100,'pending','mock');
		INSERT INTO payments.idempotency_keys (key,payment_id,response_status,response_body,created_at)
		SELECT status,id,CASE WHEN status='pending' THEN 0 ELSE 202 END,'{}',now()-interval '1 hour' FROM payments.payments;
		INSERT INTO payments.idempotency_keys (key,payment_id,response_status,response_body,created_at)
		SELECT 'current refund',id,202,'{}',now()-interval '10 minutes' FROM payments.payments WHERE status='refund_pending';
		INSERT INTO payments.payments (order_id,amount_cents,status,provider_name,application_id,shop_id,external_order_id,last_operation_id)
		VALUES (gen_random_uuid(),100,'processing','mock',gen_random_uuid(),gen_random_uuid(),'order',gen_random_uuid());
		INSERT INTO payments.idempotency_keys (key,payment_id,response_status,response_body,created_at,operation_id,application_id,shop_id)
		SELECT 'active',id,202,'{}',now()-interval '20 minutes',last_operation_id,application_id,shop_id
		FROM payments.payments WHERE status='processing';
		INSERT INTO payments.idempotency_keys (key,payment_id,response_status,response_body,created_at,application_id,shop_id)
		SELECT 'superseded',id,202,'{}',now()-interval '5 minutes',application_id,shop_id
		FROM payments.payments WHERE status='processing';
		INSERT INTO payments.outbox (aggregate_id,event_type,payload,created_at,processed_at)
		VALUES (gen_random_uuid(),'payment.captured','{}',now()-interval '7 minutes',NULL),
		       (gen_random_uuid(),'payment.captured','{}',now()-interval '1 hour',now())`)
	check(3600, 1200, 420)
	const last = "payments_reconciliation_metrics_last_success_timestamp_seconds"
	before := paymentMetricValue(t, reg, last, "")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if s.collectBacklogMetrics(cancelled) == nil || before == 0 || before != paymentMetricValue(t, reg, last, "") {
		t.Fatal("failed collection updated snapshot timestamp")
	}
	if paymentMetricValue(t, reg, "payments_oldest_unpublished_event_seconds", "") < 420 {
		t.Fatal("failed collection cleared previous snapshot")
	}
	exec(`UPDATE payments.payments SET last_operation_id=gen_random_uuid() WHERE status='processing';
		UPDATE payments.idempotency_keys SET response_status=200 WHERE response_status=0;
		UPDATE payments.outbox SET processed_at=now()`)
	check(0, 600, 0)
	exec(`UPDATE payments.payments SET status='refunded' WHERE status='refund_pending'`)
	check(0, 0, 0)
}
