package inventory

import (
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

func TestInventoryRouteGrants(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	other := scope.Pair{ApplicationID: pair.ApplicationID, ShopID: uuid.New()}
	token := uuid.NewString()
	path := filepath.Join(t.TempDir(), "inventory.json")
	raw := fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["inventory.adjust"]}]`,
		pair.ApplicationID, pair.ShopID, token)
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	NewHandler(nil, zap.NewNop()).RegisterScopedRoutes(r, policy)
	for _, tc := range []struct {
		method, path, bearer string
		code                 int
	}{
		{"POST", pair.Path() + "/stocks/adjust", "", 401},
		{"POST", other.Path() + "/stocks/adjust", token, 403},
		{"POST", pair.Path() + "/reservations", token, 403},
		{"DELETE", pair.Path() + "/reservations/" + uuid.NewString(), token, 403},
		{"POST", "/api/v1/stocks/adjust", token, 404},
		{"POST", pair.Path() + "/stocks/adjust", token, 400},
	} {
		body := fmt.Sprintf(`{"product_id":"%s","delta":1,"shop_id":"%s"}`, uuid.New(), other.ShopID)
		req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, strings.NewReader(body))
		if tc.bearer != "" {
			req.Header.Set("Authorization", "Bearer "+tc.bearer)
		}
		req.Header.Set("X-User-ID", uuid.NewString())
		req.Header.Set("X-Shop-ID", pair.ShopID.String())
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != tc.code {
			t.Fatalf("%s %s: %d, want %d", tc.method, tc.path, rec.Code, tc.code)
		}
	}
}
