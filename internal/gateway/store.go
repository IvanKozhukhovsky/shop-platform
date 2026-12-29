package gateway

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

// RegisterScopedStore mounts only the operations allowed for store users.
// Authorization is per subject and pair, independent of the JWT role.
func RegisterScopedStore(r chi.Router, cfg *Config, log *zap.Logger) {
	register := func(policy *scope.Policy, target string, routes []storeRoute) {
		if policy == nil {
			return
		}
		proxy, err := NewProxy(target, log)
		if err != nil {
			panic("invalid scoped store endpoint")
		}
		for _, route := range routes {
			r.MethodFunc(route.method, scope.Prefix+route.path, route.handler(policy, proxy))
		}
	}
	register(cfg.CatalogAccess, cfg.Services.Catalog, []storeRoute{
		{"GET", "/products", "catalog.read"},
		{"GET", "/products/{id}", "catalog.read"},
		{"POST", "/products", "catalog.write"},
		{"PUT", "/products/{id}", "catalog.write"},
		{"DELETE", "/products/{id}", "catalog.write"},
	})
	register(cfg.InventoryAccess, cfg.Services.Inventory, []storeRoute{
		{"POST", "/stocks/adjust", "inventory.adjust"},
		{"POST", "/reservations", "inventory.reserve"},
		{"DELETE", "/reservations/{id}", "inventory.reserve"},
	})
	register(cfg.ReportingAccess, cfg.Services.Reporting, []storeRoute{
		{"GET", "/reports/sales", "reports.read"},
		{"GET", "/reports/orders/by-status", "reports.read"},
	})
}

type storeRoute struct {
	method, path, permission string
}

func (route storeRoute) handler(policy *scope.Policy, proxy *Proxy) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		user, ok := r.Context().Value(subjectKey{}).(uuid.UUID)
		if !ok || user == uuid.Nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		pair, err := scope.Parse(r)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		token, ok := policy.UserToken(pair, route.permission, user)
		if !ok {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		path := pair.Path() + route.path
		if strings.HasSuffix(path, "/{id}") {
			id, err := uuid.Parse(chi.URLParam(r, "id"))
			if err != nil || id == uuid.Nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			path = strings.TrimSuffix(path, "{id}") + id.String()
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || query.Has("application_id") || query.Has("shop_id") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Reconstruct the path and headers. Neither hop-by-hop headers nor a
		// client-selected credential or role may change the service identity.
		out := r.Clone(r.Context())
		out.URL.Path, out.URL.RawPath, out.URL.RawQuery = path, "", query.Encode()
		out.Header = make(http.Header)
		out.Trailer = nil
		for _, name := range []string{"Content-Type", "Idempotency-Key", "X-Request-ID", "trace_id"} {
			for _, value := range r.Header.Values(name) {
				out.Header.Add(name, value)
			}
		}
		out.Header.Set("Authorization", "Bearer "+token)
		out.Header.Set("X-User-ID", user.String())
		proxy.ServeHTTP(w, out)
	}
}
