package orders

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

func TestCatalogOfferIdentity(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	ctx := scope.WithContext(t.Context(), pair)
	product := uuid.New()
	token := uuid.NewString()
	path := filepath.Join(t.TempDir(), "catalog.json")
	raw := fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["catalog.read"]}]`, pair.ApplicationID, pair.ShopID, token)
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []string{"valid", "application_id", "shop_id", "id", "disabled", "price", "currency", "redirect", "missing"} {
		t.Run(tc, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != pair.Path()+"/products/"+product.String() || r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("wrong destination or missing service authentication")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				offer := map[string]any{"application_id": pair.ApplicationID, "shop_id": pair.ShopID, "id": product, "price_cents": 250, "currency": "EUR", "enabled": true}
				switch tc {
				case "application_id", "shop_id", "id":
					offer[tc] = uuid.New()
				case "disabled":
					offer["enabled"] = false
				case "price":
					delete(offer, "price_cents")
				case "currency":
					offer["currency"] = "eur"
				case "redirect":
					http.Redirect(w, r, "/redirect", http.StatusFound)
					return
				case "missing":
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if err := json.NewEncoder(w).Encode(offer); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client := NewScopedCatalogClient(server.URL, policy, zap.NewNop())
			if _, err := client.GetProductPrice(t.Context(), product); err == nil {
				t.Fatal("used unscoped product endpoint")
			}
			price, currency, err := client.GetOffer(ctx, product)
			if tc == "valid" {
				if err != nil || price != 250 || currency != "EUR" {
					t.Fatalf("wrong offer: %d %s %v", price, currency, err)
				}
			} else if err == nil {
				t.Fatal("accepted invalid offer")
			}
		})
	}
}
