//go:build integration

package notification

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestLegacyNotificationUpgrade(t *testing.T) {
	ctx := t.Context()
	pool := testutil.EmptyPostgres(t, "notifications")
	testutil.Migrate(t, pool, "notifications", 0, 2)
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO notifications.deliveries (type,event_type,event_id,aggregate_id,payload,webhook_url)
		VALUES ('webhook','order.confirmed','old',$1,
			jsonb_build_object('order_id',$1::uuid,'application_id',$2::uuid,'shop_id',$3::uuid),'https://old.example/notify')`,
		id, p.ApplicationID, p.ShopID); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "notifications", 2, 0)
	log := zap.NewNop()
	repo := NewRepository(pool, log)
	svc := NewScopedService(repo, log, testMetrics(), &Recipients{pairs: []scope.Pair{p}})
	if svc.ValidateScopes(ctx) == nil {
		t.Fatal("allowed cutover with unfinished legacy deliveries")
	}
	if err := svc.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	legacy := NewService(repo, log, testMetrics(), nil)
	legacy.httpClient.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("legacy worker forwarded a scoped payload to the global endpoint")
		return nil, nil
	})
	if err := legacy.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	if err := svc.ValidateScopes(ctx); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("../../infra/sql/notifications/003_store_scope.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT d.status FROM notifications.deliveries d
		JOIN notifications.dead_letter_queue q ON d.id=q.delivery_id WHERE d.event_id='old'`).Scan(&status); err != nil || status != "dead_letter" {
		t.Fatalf("lost legacy quarantine after rollback: %s %v", status, err)
	}
}

func TestShopNotificationTargetsAndRevocation(t *testing.T) {
	ctx := t.Context()
	pool := testutil.Postgres(t, "notifications")
	log := zap.NewNop()
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	idA, idB := uuid.NewString(), uuid.NewString()
	var mu sync.Mutex
	calls := map[string]int{}
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls[r.URL.Path]++
		want, id := a, idA
		if r.URL.Path == "/b" {
			want, id = b, idB
		}
		var data struct {
			scope.Pair
			OrderID string `json:"order_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&data); err != nil || data.Pair != want || data.OrderID != id ||
			r.Header.Get("X-Aggregate-ID") != id || r.Header.Get("Idempotency-Key") == "" {
			t.Error("recipient, payload or idempotency mismatch")
		}
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/b", http.StatusTemporaryRedirect)
		case "/revoked":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/a", "/b":
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Error("unexpected webhook recipient")
		}
	}))
	defer target.Close()
	repo := NewRepository(pool, log)
	build := func(urls ...string) *Service {
		t.Helper()
		raw, err := json.Marshal(urls)
		if err != nil {
			t.Fatal(err)
		}
		config := fmt.Sprintf(`[
			{"application_id":"%s","shop_id":"%s","webhook_urls":%s},
			{"application_id":"%s","shop_id":"%s","webhook_urls":["%s/b"]}
		]`, a.ApplicationID, a.ShopID, raw, b.ApplicationID, b.ShopID, target.URL)
		recipients, err := LoadRecipients(writeRecipients(t, config))
		if err != nil {
			t.Fatal(err)
		}
		svc := NewScopedService(repo, log, testMetrics(), recipients)
		svc.httpClient.Transport = target.Client().Transport
		return svc
	}
	svc := build(target.URL+"/a", target.URL+"/redirect", target.URL+"/revoked")
	if err := svc.ValidateScopes(ctx); err != nil {
		t.Fatal(err)
	}
	event := func(p scope.Pair, id, kind string) *kafka.Event {
		t.Helper()
		e, err := kafka.NewEvent("order."+kind, id, map[string]any{
			"application_id": p.ApplicationID, "shop_id": p.ShopID, "order_id": id, "currency": "EUR", "total_cents": 500,
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic = "orders.events"
		return e
	}
	queue := func(e *kafka.Event) {
		t.Helper()
		if err := svc.HandleEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	queue(event(a, idA, "created"))
	if err := svc.HandleEvent(ctx, event(b, idA, "confirmed")); err == nil {
		t.Fatal("forged order owner accepted")
	}
	confirmed := event(a, idA, "confirmed")
	other := event(b, idB, "confirmed")
	other.EventID = confirmed.EventID // Event identities are scoped independently.
	queue(confirmed)
	queue(confirmed)
	queue(event(a, idA, "confirmed"))
	queue(other)
	legacy := NewService(repo, log, testMetrics(), nil)
	if legacy.HandleEvent(ctx, confirmed) == nil || legacy.ValidateScopes(ctx) == nil {
		t.Fatal("legacy worker accepted scoped notification")
	}
	if err := legacy.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	if err := svc.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	// A replay must neither deliver past history to the new URL nor let the
	// original retry go to the revoked address.
	svc = build(target.URL+"/a", target.URL+"/new")
	queue(confirmed)
	if _, err := pool.Exec(ctx, `UPDATE notifications.deliveries SET next_attempt_at=now()`); err != nil {
		t.Fatal(err)
	}
	if err := svc.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	svc = build(target.URL + "/a")
	cancelled := event(a, idA, "cancelled")
	queue(cancelled)
	queue(cancelled)
	if err := svc.RetryFailedDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 4 || calls["/a"] != 2 || calls["/b"] != 1 || calls["/redirect"] != 1 || calls["/revoked"] != 1 {
		t.Fatalf("unexpected recipients or retries: %v", calls)
	}
	var delivered, dead int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='sent'),
		(SELECT count(*) FROM notifications.dead_letter_queue WHERE application_id=$1 AND shop_id=$2)
		FROM notifications.deliveries`, a.ApplicationID, a.ShopID).Scan(&delivered, &dead); err != nil || delivered != 3 || dead != 2 {
		t.Fatalf("sent %d, dead %d: %v", delivered, dead, err)
	}
}
