package scope

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestOperatorIdentity(t *testing.T) {
	app, shop, other, actor := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	services, err := Load(policyFile(t, fmt.Sprintf(`[
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.read"]},
		{"application_id":"%s","shop_id":"%s","tokens":["%s"],"permissions":["payments.read"]}]`,
		app, shop, second, app, other, second)))
	if err != nil {
		t.Fatal(err)
	}
	g := fmt.Sprintf(`{"application_id":"%s","shop_id":"%s","actor_id":"%s","tokens":["%s","%s"],"permissions":["support.read"]}`,
		app, shop, actor, current, previous)
	another := strings.Replace(g, shop.String(), other.String(), 1)
	path := policyFile(t, "["+g+","+another+"]")
	if p, err := LoadOperators("", nil); p != nil || err != nil {
		t.Fatal("missing optional operator path must disable support")
	}
	if p, err := LoadOperators(path, nil); p != nil || err == nil {
		t.Fatal("accepted support without v2 service access")
	}
	if p, err := Load(path); p != nil || err == nil {
		t.Fatal("service policy silently accepted operator credentials")
	}
	p, err := LoadOperators(path, services)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-Actor-ID", uuid.NewString())
	for _, token := range []string{current, previous} {
		req.Header.Set("Authorization", "Bearer "+token)
		for _, pair := range []Pair{{app, shop}, {app, other}} {
			if id, code := p.Operator(req, pair, "support.read"); code != 0 || id != actor {
				t.Fatal("wrong actor during rotation")
			}
			if id, code := p.Operator(req, pair, "support.reconcile"); code != 403 || id != uuid.Nil {
				t.Fatal("accepted unauthorized command")
			}
		}
	}
	req.Header.Set("Authorization", "Bearer "+second)
	if id, code := p.Operator(req, Pair{app, shop}, "support.read"); id != uuid.Nil || code != 401 {
		t.Fatal("service token granted operator access")
	}
	for _, invalid := range []string{
		strings.Replace(g, `"actor_id":"`+actor.String()+`",`, "", 1),
		strings.Replace(g, actor.String(), uuid.Nil.String(), 1),
		strings.Replace(g, shop.String(), uuid.NewString(), 1),
		strings.Replace(g, previous, second, 1),
		strings.Replace(g, "support.read", "payments.read", 1),
		strings.Replace(g, "support.read", "support.delete", 1),
		strings.Replace(g, "{", `{"users":[],`, 1),
		g + "," + strings.Replace(another, actor.String(), uuid.NewString(), 1),
	} {
		if p, err := LoadOperators(policyFile(t, "["+invalid+"]"), services); p != nil || err == nil || strings.Contains(err.Error(), current) {
			t.Fatal("accepted invalid operator access or exposed credentials")
		}
	}
}
