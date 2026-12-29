package payments

import (
	"errors"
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

func TestSupportAuthorizationAndInput(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	service, read, write := uuid.NewString(), uuid.NewString(), uuid.NewString()
	actor := uuid.New()
	path := filepath.Join(t.TempDir(), "services.json")
	data := fmt.Sprintf(`[{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.read"]}]`, pair.ApplicationID, pair.ShopID, service)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	services, err := scope.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(t.TempDir(), "operators.json")
	data = fmt.Sprintf(`[
		{"application_id":"%s","shop_id":"%s","actor_id":"%s","tokens":["%s"],"permissions":["support.read"]},
		{"application_id":"%s","shop_id":"%s","actor_id":"%s","tokens":["%s"],"permissions":["support.reconcile","support.redeliver"]}]`,
		pair.ApplicationID, pair.ShopID, actor, read, pair.ApplicationID, pair.ShopID, uuid.New(), write)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	operators, err := scope.LoadOperators(path, services)
	if err != nil {
		t.Fatal(err)
	}
	// A nil service makes any access to storage or the provider a test failure.
	handler := NewHandler(nil, zap.NewNop(), "", "")
	base := pair.Path() + "/support/payments"
	id := uuid.NewString()
	reconcile := base + "/" + id + "/reconcile"
	replay := base + "/" + id + "/redeliver"
	router := chi.NewRouter()
	handler.RegisterScopedRoutes(router, services)
	handler.RegisterSupportRoutes(router, operators)
	otherShop := strings.Replace(base, pair.ShopID.String(), uuid.NewString(), 1)
	otherApp := strings.Replace(reconcile, pair.ApplicationID.String(), uuid.NewString(), 1)

	for _, tc := range []struct {
		method, path, token, body string
		code                      int
	}{
		{"GET", base, "", "", 401},
		{"GET", base, service, "", 401},
		{"GET", base, "duplicate", "", 401},
		{"GET", base, write, "", 403},
		{"GET", otherShop, read, "", 403},
		{"POST", otherApp, write, "", 403},
		{"POST", reconcile, read, "", 403},
		{"POST", replay, read, "", 403},
		{"POST", replay, service, "", 401},
		{"GET", base + "?actor_id=" + actor.String(), read, "", 400},
		{"GET", base + "?provider=mock&provider=stripe", read, "", 400},
		{"GET", base + "?payment_id=", read, "", 400},
		{"GET", base + "?after=bad", read, "", 400},
		{"GET", base + "?provider=unknown", read, "", 400},
		{"GET", base + "?payment_id=" + uuid.Nil.String(), read, "", 400},
		{"GET", base + "?provider=%ZZ", read, "", 400},
		{"POST", reconcile + "?after=" + id, write, "", 400},
		{"POST", base + "/not-a-uuid/redeliver", write, "", 400},
		{"POST", reconcile, write, "{}", 400},
		{"POST", replay, write, "x", 400},
		{"GET", pair.Path() + "/payments/" + id, read, "", 401},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("X-Actor-ID", actor.String())
		req.Header.Set("X-Service-Token", read)
		if tc.token == "duplicate" {
			req.Header.Add("Authorization", "Bearer "+read)
			req.Header.Add("Authorization", "Bearer "+write)
		} else if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		if tc.body != "" {
			req.ContentLength = -1
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != tc.code || rec.Header().Get("Cache-Control") != "no-store" || rec.Body.Len() != 0 {
			t.Errorf("%s %s, HTTP %d, wanted %d with no-store and empty response", tc.method, tc.path, rec.Code, tc.code)
		}
	}
	disabled := chi.NewRouter()
	handler.RegisterSupportRoutes(disabled, nil)
	rec := httptest.NewRecorder()
	disabled.ServeHTTP(rec, httptest.NewRequest("GET", base, nil))
	if rec.Code != 404 {
		t.Fatal("support exposed when disabled")
	}
}

func TestSupportFiltersAndSafeErrors(t *testing.T) {
	id, after := uuid.New(), uuid.New()
	f, ok := supportQuery("provider=stripe&payment_id=" + id.String() + "&after=" + after.String())
	if !ok || f.provider != "stripe" || f.paymentID != id || f.after != after {
		t.Fatal("lost report filters")
	}
	for _, raw := range []string{"", "provider=mock"} {
		if _, ok := supportQuery(raw); !ok {
			t.Fatal("valid report rejected")
		}
	}
	for err, want := range map[error]int{ErrPaymentNotFound: 404, errConflict: 409, errors.New("private provider details"): 503} {
		if got := supportErrorStatus(fmt.Errorf("private context: %w", err)); got != want {
			t.Fatalf("got %d want %d", got, want)
		}
	}
}
