//go:build integration

package reporting

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestScopedReports(t *testing.T) {
	ctx := t.Context()
	pool := testutil.Postgres(t, "reporting")
	log := zap.NewNop()
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	c := scope.Pair{ApplicationID: uuid.New(), ShopID: a.ShopID}
	tokenA, tokenB, tokenC := uuid.NewString(), uuid.NewString(), uuid.NewString()
	access := fmt.Sprintf(`[
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["reports.read"]},
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["reports.read"]},
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["orders.read"]}
	]`, a.ApplicationID, a.ShopID, tokenA, b.ApplicationID, b.ShopID, tokenB, c.ApplicationID, c.ShopID, tokenC)
	path := filepath.Join(t.TempDir(), "access.json")
	if err := os.WriteFile(path, []byte(access), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	repo := NewScopedRepository(pool, log, policy.Pairs())
	if err := repo.ValidateScopes(ctx); err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log)
	router := chi.NewRouter()
	NewHandler(svc, log).RegisterScopedRoutes(router, policy)
	const sales = "/reports/sales?currency=EUR&from=2026-01-01&to=2026-01-01"
	const statuses = "/reports/orders/by-status?currency=EUR"
	request := func(path, token string, want int) []byte {
		t.Helper()
		q := httptest.NewRequest(http.MethodGet, path, nil)
		q.Header.Set("Authorization", "Bearer "+token)
		q.Header.Set("X-Shop-ID", b.ShopID.String())
		q.Header.Set("X-Application-ID", c.ApplicationID.String())
		w := httptest.NewRecorder()
		router.ServeHTTP(w, q)
		if w.Code != want {
			t.Fatalf("%s got %d want %d", path, w.Code, want)
		}
		return w.Body.Bytes()
	}
	for _, suffix := range []string{sales, statuses} {
		request("/api/v1"+suffix, tokenA, 404)
		request(a.Path()+suffix, uuid.NewString(), 401)
		request(b.Path()+suffix, tokenA, 403)
		request(c.Path()+suffix, tokenC, 403)
	}
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	event := func(p scope.Pair, id, kind, currency string, cents int) *kafka.Event {
		t.Helper()
		e, err := kafka.NewEvent("order."+kind, id, map[string]any{
			"order_id": id, "application_id": p.ApplicationID, "shop_id": p.ShopID, "currency": currency, "total_cents": cents,
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		e.Topic, e.OccurredAt = "orders.events", day
		return e
	}
	apply := func(e *kafka.Event) {
		t.Helper()
		if err := svc.HandleEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	idA, idB := uuid.NewString(), uuid.NewString()
	apply(event(a, idA, "created", "EUR", 10))
	if err := svc.HandleEvent(ctx, event(b, idA, "confirmed", "EUR", 10)); err == nil {
		t.Fatal("order owner changed")
	}
	for _, e := range []*kafka.Event{event(a, idA, "confirmed", "EUR", 10), event(b, idB, "confirmed", "EUR", 20),
		event(a, uuid.NewString(), "confirmed", "USD", 30), event(c, uuid.NewString(), "confirmed", "EUR", 40)} {
		apply(e)
		apply(e)
	}
	getSales := func(p scope.Pair, token string, want int64) {
		t.Helper()
		var report SalesReportResponse
		if err := json.Unmarshal(request(p.Path()+sales, token, 200), &report); err != nil || report.TotalAmount != want {
			t.Fatalf("sales %+v, want %d: %v", report, want, err)
		}
	}
	getSales(a, tokenA, 10)
	getSales(b, tokenB, 20)
	cancelled := event(a, idA, "cancelled", "EUR", 10)
	apply(cancelled)
	apply(cancelled)
	getSales(a, tokenA, 0)
	getSales(b, tokenB, 20)
	var counts OrdersByStatusResponse
	if err := json.Unmarshal(request(b.Path()+statuses, tokenB, 200), &counts); err != nil || len(counts.OrdersByStatus) != 1 ||
		counts.OrdersByStatus[0].Status != "confirmed" || counts.OrdersByStatus[0].TotalAmountCents != 20 || counts.OrdersByStatus[0].Count != 1 {
		t.Fatalf("unexpected order counts %+v, %v", counts, err)
	}
	if usd, err := svc.GetSalesReport(scope.WithContext(ctx, a), day, day, "USD"); err != nil || usd.TotalAmount != 30 {
		t.Fatalf("currency mix-up %+v: %v", usd, err)
	}
	if _, err := svc.GetOrdersByStatus(ctx, "EUR"); err == nil || NewRepository(pool, log).ValidateScopes(ctx) == nil {
		t.Fatal("legacy access to scoped deployment")
	}
}

func TestAdoptReporting(t *testing.T) {
	pool := testutil.EmptyPostgres(t, "reporting")
	testutil.Migrate(t, pool, "reporting", 0, 2)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `
		INSERT INTO reporting.order_states(order_id,status,currency,total_cents,sale_date)
		VALUES(gen_random_uuid(),'confirmed','USD',400,'2026-01-02');
		INSERT INTO reporting.daily_sales(currency,date,amount_cents,order_count) VALUES('USD','2026-01-02',400,1);
		UPDATE reporting.orders_by_status SET count=1,total_amount_cents=400 WHERE status='confirmed';
		INSERT INTO reporting.processed_events(event_id,event_type,aggregate_id,occurred_at)
		SELECT gen_random_uuid(),'order.confirmed',order_id,now() FROM reporting.order_states`); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "reporting", 2, 3)
	down, err := os.ReadFile("../../infra/sql/reporting/003_store_scope.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "reporting", 2, 0)
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	repo := NewScopedRepository(pool, zap.NewNop(), []scope.Pair{p})
	if repo.ValidateScopes(ctx) == nil {
		t.Fatal("legacy data made available without adoption")
	}
	raw, err := os.ReadFile("../../infra/preflight/adopt_reporting.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql := strings.NewReplacer(":'application_id'", "'"+p.ApplicationID.String()+"'", ":'shop_id'", "'"+p.ShopID.String()+"'").Replace(string(raw))
	if _, err := pool.Exec(ctx, sql); err != nil {
		t.Fatal(err)
	}
	if err := repo.ValidateScopes(ctx); err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	if got, err := repo.GetDailySales(scope.WithContext(ctx, p), day, day, "USD"); err != nil || len(got) != 1 || got[0].AmountCents != 400 {
		t.Fatalf("lost sales on adoption: %+v, %v", got, err)
	}
	if _, err := pool.Exec(ctx, sql); err == nil {
		t.Fatal("adopted a second time")
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("allowed destructive downgrade of scoped reports")
	}
}
