//go:build integration

package catalog

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func catalogPolicy(t *testing.T, pairs ...scope.Pair) (*scope.Policy, []string) {
	t.Helper()
	var grants []map[string]any
	var tokens []string
	for _, p := range pairs {
		token := uuid.NewString()
		tokens = append(tokens, token)
		grants = append(grants, map[string]any{"application_id": p.ApplicationID, "shop_id": p.ShopID,
			"tokens": []string{token}, "permissions": []string{"catalog.read", "catalog.write"}})
	}
	raw, err := json.Marshal(grants)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "grants.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return policy, tokens
}

func TestCatalogStoreScope(t *testing.T) {
	pool := testutil.Postgres(t, "catalog")
	log, ctx := zaptest.NewLogger(t), t.Context()
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	policy, tokens := catalogPolicy(t, a, b)
	repo := NewRepository(pool, log)
	testMetricsOnce.Do(func() { testMetrics = NewMetrics() })
	router := chi.NewRouter()
	NewHandler(NewService(repo, log, testMetrics), log, testMetrics).RegisterScopedRoutes(router, policy)
	request := func(pair scope.Pair, token, method, suffix, body string, status int, dst any) {
		t.Helper()
		req := httptest.NewRequest(method, pair.Path()+"/products"+suffix, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Shop-ID", a.ShopID.String())
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s got %d want %d", method, suffix, rec.Code, status)
		}
		if dst != nil {
			if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
				t.Fatal(err)
			}
		}
	}
	const first = `{"sku":"cup","name":"Cup","enabled":true,"price_cents":1200,"currency":"USD"}`
	const second = `{"sku":"cup","name":"Tasse","enabled":true,"price_cents":900,"currency":"EUR"}`
	var alpha, beta ProductResponse
	request(a, tokens[0], "POST", "", first, 201, &alpha)
	request(b, tokens[1], "POST", "", second, 201, &beta)
	if alpha.ID == beta.ID || alpha.Pair != a || alpha.Currency != "USD" || alpha.PriceCents != 1200 || beta.Pair != b || beta.Currency != "EUR" || beta.PriceCents != 900 {
		t.Fatal("incorrect shop, offer or currency")
	}
	request(a, tokens[0], "POST", "", first, 409, nil)
	request(a, tokens[1], "GET", "/"+alpha.ID.String(), "", 403, nil)
	request(b, tokens[1], "GET", "/"+alpha.ID.String(), "", 404, nil)
	request(b, tokens[1], "PUT", "/"+alpha.ID.String(), `{"price_cents":1}`, 404, nil)
	request(b, tokens[1], "DELETE", "/"+alpha.ID.String(), "", 404, nil)
	request(a, tokens[0], "PUT", "/"+alpha.ID.String(), `{"currency":"EUR"}`, 400, nil)
	request(a, tokens[0], "PUT", "/"+alpha.ID.String(), `{"price_cents":1400}`, 200, &alpha)
	var list ListProductsResponse
	request(b, tokens[1], "GET", "?enabled=true&search=cup&sort_by=price", "", 200, &list)
	if list.Total != 1 || len(list.Products) != 1 || list.Products[0] != beta || alpha.PriceCents != 1400 || alpha.Currency != "USD" {
		t.Fatal("bad list or update scope")
	}
	request(b, tokens[1], "DELETE", "/"+beta.ID.String(), "", 204, nil)
	request(a, tokens[0], "GET", "/"+alpha.ID.String(), "", 200, &alpha)

	ctxA, ctxB := scope.WithContext(ctx, a), scope.WithContext(ctx, b)
	eventsA, err := repo.GetPendingOutboxEvents(ctxA, 10)
	if err != nil || len(eventsA) != 2 {
		t.Fatalf("unexpected A event count %d: %v", len(eventsA), err)
	}
	if err := repo.MarkOutboxEventProcessed(ctxB, eventsA[0].ID); err != nil {
		t.Fatal(err)
	}
	again, err := repo.GetPendingOutboxEvents(ctxA, 10)
	if err != nil || len(again) != 2 || again[0].EventID != eventsA[0].EventID {
		t.Fatal("foreign tenant marked an event or changed its identity")
	}
	eventsB, err := repo.GetPendingOutboxEvents(ctxB, 10)
	if err != nil || len(eventsB) != 2 {
		t.Fatal("unexpected B event count")
	}
	for _, e := range eventsB {
		var data struct {
			scope.Pair
			Currency string
			ID       uuid.UUID `json:"product_id"`
		}
		if err := json.Unmarshal(e.Payload, &data); err != nil || data.Pair != b || data.Currency != "EUR" || data.ID != beta.ID {
			t.Fatal("foreign offer in outbox")
		}
	}
	if err := repo.ValidateScopes(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if repo.ValidateScopes(ctx, nil) == nil {
		t.Fatal("v1 may not adopt an existing scoped catalog")
	}
	// A failed outbox write must roll the price change back as well.
	if _, err := pool.Exec(ctx, `ALTER TABLE catalog.outbox ADD CONSTRAINT block_insert CHECK (false) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	request(a, tokens[0], "PUT", "/"+alpha.ID.String(), `{"price_cents":1500}`, 500, nil)
	request(a, tokens[0], "GET", "/"+alpha.ID.String(), "", 200, &alpha)
	if alpha.PriceCents != 1400 {
		t.Fatal("non-atomic catalog update")
	}
}

func TestAdoptCatalog(t *testing.T) {
	pool := testutil.Postgres(t, "catalog")
	ctx := t.Context()
	repo := NewRepository(pool, zaptest.NewLogger(t))
	product, err := repo.CreateProduct(ctx, &CreateProductRequest{SKU: "legacy", Name: "Cup", PriceCents: 1700, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	policy, _ := catalogPolicy(t, pair)
	if repo.ValidateScopes(ctx, policy) == nil {
		t.Fatal("accepted unmapped legacy records")
	}
	script, err := os.ReadFile("../../infra/preflight/adopt_catalog.sql")
	if err != nil {
		t.Fatal(err)
	}
	adopt := func(currency string) error {
		raw := strings.NewReplacer(":'application_id'", fmt.Sprintf("'%s'", pair.ApplicationID),
			":'shop_id'", fmt.Sprintf("'%s'", pair.ShopID), ":'currency'", "'"+currency+"'").Replace(string(script))
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, raw)
			return err
		})
	}
	if adopt("USD") == nil {
		t.Fatal("pending outbox allowed")
	}
	if _, err := pool.Exec(ctx, "UPDATE catalog.outbox SET processed_at=now()"); err != nil {
		t.Fatal(err)
	}
	if adopt("") == nil {
		t.Fatal("implicit legacy currency allowed")
	}
	if err := adopt("USD"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ValidateScopes(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if adopt("USD") == nil {
		t.Fatal("second adoption allowed")
	}
	got, err := repo.GetProductByID(scope.WithContext(ctx, pair), product.ID)
	if err != nil || got.Currency != "USD" || got.PriceCents != 1700 || got.Pair != pair {
		t.Fatal("inconsistent migrated offer")
	}
	if _, err := repo.GetProductByID(ctx, product.ID); err != ErrProductNotFound {
		t.Fatal("migrated offer accessible via v1")
	}
}
