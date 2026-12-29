package gateway

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProductionRequiresOrdersToken(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", "")
	t.Setenv("JWT_SECRET", "test")
	t.Setenv("ORDERS_SERVICE_TOKEN", "   ")
	defer func() {
		if recover() == nil {
			t.Fatal("accepted an empty ORDERS_SERVICE_TOKEN in production")
		}
	}()
	LoadConfig()
}

func TestProductionScopedOrdersConfig(t *testing.T) {
	const policy = `[{
		"application_id":"8581eb02-4437-4df8-b592-a6949dd51554",
		"shop_id":"0f9712fa-d489-4630-b19d-434f0e9cc87c",
		"users":["0c5560f0-1b55-41f1-ae18-d8b159138f34"],
		"permissions":["orders.read"],
		"tokens":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
	}]`
	t.Setenv("ENV", " Production ")
	t.Setenv("JWT_SECRET", "test")
	t.Setenv("ORDERS_SERVICE_TOKEN", "legacy")
	file := filepath.Join(t.TempDir(), "grants.json")
	t.Setenv("GATEWAY_ORDERS_ACCESS_FILE", file)
	const endpoint = "https://orders.local"
	for _, tc := range []struct{ name, body, address string }{
		{"no_implicit_v1", "[]", endpoint},
		{"no_plaintext", policy, "http://orders.local"},
		{"missing_members", strings.Replace(policy, "0c5560f0-1b55-41f1-ae18-d8b159138f34", "", 1), endpoint},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("ORDERS_SERVICE_URL", tc.address)
			defer func() {
				if recover() == nil {
					t.Fatal("invalid scoped configuration accepted")
				}
			}()
			LoadConfig()
		})
	}
	if err := os.WriteFile(file, []byte(policy), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ORDERS_SERVICE_URL", endpoint)
	if cfg := LoadConfig(); cfg.OrdersAccess == nil || cfg.OrdersServiceToken != "" {
		t.Fatal("scoped credentials were not selected exclusively")
	}
}
