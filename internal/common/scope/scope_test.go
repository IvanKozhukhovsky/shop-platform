package scope

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

func TestPair(t *testing.T) {
	p := Pair{uuid.New(), uuid.New()}
	if !p.Valid() || FromContext(t.Context()).Valid() || FromContext(WithContext(t.Context(), p)) != p {
		t.Fatal("lost or fabricated pair in context")
	}
	if p.Topic("payments.events") != "payments.events.v2."+p.ApplicationID.String()+"."+p.ShopID.String() {
		t.Fatal("unexpected topic")
	}

	r := chi.NewRouter()
	r.Get(Prefix, func(w http.ResponseWriter, req *http.Request) {
		got, err := Parse(req)
		if err != nil || got != p {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	for path, want := range map[string]int{
		p.Path(): 200, (Pair{ShopID: p.ShopID}).Path(): 400,
		(Pair{ApplicationID: p.ApplicationID}).Path():                 400,
		strings.Replace(p.Path(), p.ApplicationID.String(), "bad", 1): 400,
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("X-Application-ID", p.ApplicationID.String())
		req.Header.Set("X-Shop-ID", p.ShopID.String())
		r.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("%s got %d, want %d", path, rec.Code, want)
		}
	}
}

const (
	current  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	previous = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	second   = "cccccccccccccccccccccccccccccccc"
)

func policyFile(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "access.json")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestServiceAccess(t *testing.T) {
	a, b, user, other := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	p1 := Pair{a, uuid.New()}
	p2 := Pair{a, uuid.New()}
	p3 := Pair{b, p1.ShopID}
	config := fmt.Sprintf(`[
		{"application_id":"%s","shop_id":"%s","tokens":["%s","%s"],"permissions":["payments.read"],"users":["%s"]},
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.refund"],"users":["%s"]},
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.read"],"users":["%s"]}
	]`, a, p1.ShopID, current, previous, user, a, p1.ShopID, second, other, a, p2.ShopID, current, other)
	p, err := Load(policyFile(t, config))
	if err != nil {
		t.Fatal(err)
	}
	if p.RequireUsers() != nil || !slices.Equal(p.Pairs(), []Pair{p1, p2}) {
		t.Fatal("unexpected membership scope")
	}
	p.Pairs()[0] = p3
	if p.Pairs()[0] != p1 {
		t.Fatal("policy is mutable through Pairs")
	}
	if tok, ok := p.Token(p1, "payments.read"); !ok || tok != current {
		t.Fatal("incorrect outbound key")
	}
	if _, ok := p.UserToken(p1, "payments.refund", user); ok {
		t.Fatal("permission crosses grants")
	}
	if tok, ok := p.UserToken(p1, "payments.refund", other); !ok || tok != second {
		t.Fatal("missing valid grant")
	}
	if _, ok := p.UserToken(p1, "payments.read", uuid.Nil); ok {
		t.Fatal("anonymous access")
	}
	for _, tc := range []struct {
		pair              Pair
		token, permission string
		status            int
	}{
		{p1, current, "payments.read", 0}, {p1, previous, "payments.read", 0}, {p2, current, "payments.read", 0},
		{p2, previous, "payments.read", 403}, {p3, current, "payments.read", 403}, {p1, current, "payments.refund", 403},
		{p1, second, "payments.refund", 0}, {p1, "unknown", "payments.read", 401},
	} {
		req := httptest.NewRequest("GET", "/", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		if code := p.Check(req, tc.pair, tc.permission); code != tc.status {
			t.Fatalf("%s got %d want %d", tc.permission, code, tc.status)
		}
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-Service-Token", current)
	if p.Check(req, p1, "payments.read") != 401 {
		t.Fatal("accepted legacy credential")
	}
	req.Header.Add("Authorization", "Bearer "+current)
	req.Header.Add("Authorization", "Bearer "+current)
	if p.Check(req, p1, "payments.read") != 401 {
		t.Fatal("accepted ambiguous credential")
	}
}

func TestPolicyFailsClosed(t *testing.T) {
	if p, err := Load(""); p != nil || err != nil {
		t.Fatal("empty path should retain v1")
	}
	if p, err := Load(filepath.Join(t.TempDir(), "missing")); p != nil || err == nil {
		t.Fatal("missing path should fail")
	}
	app := uuid.NewString()
	g := fmt.Sprintf(`{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.read"]}`, app, uuid.New(), current)
	p, err := Load(policyFile(t, "["+g+"]"))
	if err != nil || p.RequireUsers() == nil {
		t.Fatal("service-only policy must fail buyer validation")
	}
	for _, data := range []string{
		"", "[]", "null", "[null]", "[" + g + "][]",
		"[" + g + "," + g + "]", "[" + g + "," + strings.Replace(g, app, uuid.NewString(), 1) + "]",
		"[" + strings.Replace(g, app, uuid.Nil.String(), 1) + "]",
		"[" + strings.Replace(g, current, "short", 1) + "]",
		"[" + strings.Replace(g, current, current+" ", 1) + "]",
		"[" + strings.Replace(g, "payments.read", "*", 1) + "]",
		"[" + strings.Replace(g, "permissions", "PermIssions", 1) + "]",
		"[" + strings.Replace(g, "{", `{"unknown":"secret",`, 1) + "]",
		"[" + strings.Replace(g, "{", `{"tokens":["other"],`, 1) + "]",
	} {
		if p, err := Load(policyFile(t, data)); err == nil || p != nil || strings.Contains(err.Error(), current) {
			t.Fatal("invalid policy accepted or secret exposed")
		}
	}
}
