package catalog

import (
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

func TestScopedCatalogRequiresValidOfferAndWritePermission(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	writer, reader := uuid.NewString(), uuid.NewString()
	raw := fmt.Sprintf(`[
		{"application_id":"%s","shop_id":"%s","permissions":["catalog.read"],"tokens":["%s"]},
		{"application_id":"%s","shop_id":"%s","permissions":["catalog.write"],"tokens":["%s"]}]`,
		pair.ApplicationID, pair.ShopID, reader, pair.ApplicationID, pair.ShopID, writer)
	path := filepath.Join(t.TempDir(), "access.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	setupTestHandler(t).RegisterScopedRoutes(r, policy)
	for _, tc := range []struct {
		token, body string
		code        int
	}{
		{"", "{}", 401}, {reader, "{}", 403},
		{writer, `{"sku":"a","name":"a","price_cents":100}`, 400},
		{writer, `{"sku":"a","name":"a","currency":"USD"}`, 400},
		{writer, `{"sku":"a","name":"a","currency":"usd","price_cents":100}`, 400},
		{writer, `{"sku":"a","name":"a","currency":"USD","price_cents":100,"shop_id":"other"}`, 400},
		{writer, `{"sku":"a","name":"a","currency":"USD","price_cents":100} {}`, 400},
		{writer, `{"sku":"a","name":"a","currency":"USD","price_cents":100}`, 201},
	} {
		req := httptest.NewRequest("POST", pair.Path()+"/products", strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != tc.code {
			t.Errorf("got HTTP %d want %d", rec.Code, tc.code)
		}
	}
}
