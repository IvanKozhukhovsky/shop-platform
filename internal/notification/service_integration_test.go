//go:build integration

package notification

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/testutil"
)

type transportFunc func(r *http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var testMetrics = sync.OnceValue(NewMetrics)

func TestRecipientRetryAndDeadLetter(t *testing.T) {
	ctx := t.Context()
	pool := testutil.Postgres(t, "notifications")
	repo := NewRepository(pool, zap.NewNop())
	urls := []string{"https://webhook.test/ok", "https://webhook.test/down", "https://webhook.test/ok", "https://webhook.test/retry"}
	svc := NewService(repo, zap.NewNop(), testMetrics(), urls)
	calls, ids := map[string]int{}, map[string]string{}
	orderID, eventID := uuid.New(), uuid.NewString()
	svc.httpClient.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		path, key := r.URL.Path, r.Header.Get("Idempotency-Key")
		if key == "" || (ids[path] != "" && key != ids[path]) || r.Header.Get("X-Event-ID") != eventID {
			t.Fatalf("delivery identity changed for %s", path)
		}
		ids[path] = key
		calls[path]++
		status := 200
		if path == "/down" || (path == "/retry" && calls[path] == 1) {
			status = 503
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	enqueue := func() {
		t.Helper()
		if err := svc.ProcessOrderEvent(ctx, "order.cancelled", eventID, orderID, map[string]any{"order_id": orderID}); err != nil {
			t.Fatal(err)
		}
	}
	enqueue()
	held, err := repo.claim(ctx)
	if err != nil || held == nil {
		t.Fatalf("claim = %+v, err %v", held, err)
	}
	if err := svc.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate expiration after a worker crash, then run all scheduled retries.
	for range maxRetries + 2 {
		enqueue()
		if _, err := pool.Exec(ctx, `UPDATE notifications.deliveries SET next_attempt_at = NOW()`); err != nil {
			t.Fatal(err)
		}
		if err := svc.RetryFailedDeliveries(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.complete(ctx, held, DeliveryStatusSent, nil, 0); err == nil {
		t.Fatal("stale worker overwrote current delivery")
	}
	if calls["/ok"] != 1 || calls["/down"] != maxRetries+1 || calls["/retry"] != 2 {
		t.Fatalf("unexpected webhook calls %v", calls)
	}
	var all, sent, dead, dlq int
	err = pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE status='sent'), count(*) FILTER (WHERE status='dead_letter'),
		       (SELECT count(*) FROM notifications.dead_letter_queue WHERE retry_count=$1)
		FROM notifications.deliveries`, maxRetries).Scan(&all, &sent, &dead, &dlq)
	if err != nil || all != 4 || sent != 3 || dead != 1 || dlq != 1 {
		t.Fatalf("all=%d sent=%d dead=%d dlq=%d err=%v", all, sent, dead, dlq, err)
	}
}
