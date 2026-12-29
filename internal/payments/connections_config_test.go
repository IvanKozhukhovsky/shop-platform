package payments

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

func TestStrictConnectionManifest(t *testing.T) {
	for _, body := range []string{
		`{"revision":1,"revision":2}`,
		`{"connections":[{"Enabled":true}]}`,
		`{"connections":[{"adopt_existing":false,"adopt_existing":true}]}`,
		`{"enabled":null}`,
	} {
		if validConfigKeys(json.NewDecoder(strings.NewReader(body))) {
			t.Fatal("ambiguous manifest accepted")
		}
	}
}

func TestConnectionValidation(t *testing.T) {
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	for _, tc := range []struct {
		name   string
		modify func(*connectionConfig)
	}{
		{"second_route", func(c *connectionConfig) { c.Enabled = true }},
		{"mixed_environments", func(c *connectionConfig) {
			c.Enabled = true
			c.Mode = "live"
			c.Capabilities[0].Currencies = []string{"SGD"}
		}},
		{"unauthorized_shop", func(c *connectionConfig) { c.ShopID = uuid.New() }},
		{"unknown_method", func(c *connectionConfig) { c.Capabilities[0].Method = "unregistered" }},
		{"invalid_range", func(c *connectionConfig) { c.Capabilities[0].Minimum = 3000 }},
		{"duplicate_account", func(c *connectionConfig) { c.Account = "acct_A" }},
		{"ambiguous_adoption", func(c *connectionConfig) { c.Adopt = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			makeRoute := func(account string, first bool) connectionConfig {
				return connectionConfig{connectionInfo: connectionInfo{Pair: p, ID: uuid.New(), Provider: ProviderStripe, Mode: "test", Account: account, Enabled: first, Adopt: first, Capabilities: []capability{{Method: "card", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 100, Maximum: 2000}}}}
			}
			m := manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{makeRoute("acct_A", true), makeRoute("acct_B", false)}}
			if err := m.validate([]scope.Pair{p}); err != nil {
				t.Fatal(err)
			}
			tc.modify(&m.Connections[1])
			if m.validate([]scope.Pair{p}) == nil {
				t.Fatal("accepted unsafe configuration")
			}
		})
	}
}
