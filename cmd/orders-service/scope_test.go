package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestScopedConfig(t *testing.T) {
	const pair = `"application_id":"00000000-0000-4000-8000-000000000001","shop_id":"00000000-0000-4000-8000-000000000002"`
	path := t.TempDir()
	write := func(name, grants string) string {
		file := filepath.Join(path, name)
		raw := `[{` + pair + `,"tokens":["` + strings.Repeat(name, 32) + `"],"permissions":[` + grants + `]}]`
		if err := os.WriteFile(file, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	t.Setenv("ENV", "test")
	t.Setenv("KAFKA_TOPIC", "orders.events")
	t.Setenv("ORDERS_ACCESS_FILE", write("gateway", `"orders.create","orders.cancel","orders.read"`))
	t.Setenv("ORDERS_PAYMENTS_ACCESS_FILE", "")
	t.Setenv("ORDERS_CATALOG_ACCESS_FILE", write("catalog", `"catalog.read"`))
	t.Setenv("CATALOG_SERVICE_URL", "http://catalog")
	t.Setenv("PAYMENT_SERVICE_URL", "http://payments")
	// Old credentials must not be used as a fallback for a missing grant.
	t.Setenv("ORDERS_SERVICE_TOKEN", "legacy")
	t.Setenv("PAYMENTS_SERVICE_TOKEN", "legacy")
	if loadConfig().validate() == nil {
		t.Fatal("accepted partial policy")
	}
	t.Setenv("ORDERS_PAYMENTS_ACCESS_FILE", write("partial", `"payments.create"`))
	if loadConfig().validate() == nil {
		t.Fatal("accepted incomplete payments permissions")
	}
	t.Setenv("ORDERS_PAYMENTS_ACCESS_FILE", write("payments", `"payments.create","payments.read","payments.capture","payments.refund","payments.void"`))
	if loadConfig().validate() == nil {
		t.Fatal("missing payments.methods grant")
	}
	t.Setenv("ORDERS_PAYMENTS_ACCESS_FILE", write("payments", `"payments.methods","payments.create","payments.read","payments.capture","payments.refund","payments.void"`))
	t.Setenv("ORDERS_CATALOG_ACCESS_FILE", "")
	if loadConfig().validate() == nil {
		t.Fatal("missing scoped catalog policy")
	}
	t.Setenv("ORDERS_CATALOG_ACCESS_FILE", write("write", `"catalog.write"`))
	if loadConfig().validate() == nil {
		t.Fatal("missing catalog.read permissions")
	}
	t.Setenv("ORDERS_CATALOG_ACCESS_FILE", write("catalog", `"catalog.read"`))
	cfg := loadConfig()
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	topics := cfg.topics()
	if len(topics) != 2 || topics[0] != "inventory.events" || topics[1] != cfg.OrdersAccess.Pairs()[0].Topic("payments.events") {
		t.Fatal("consumer subscribes outside configured scope")
	}
	t.Setenv("ENV", "production")
	if loadConfig().validate() == nil {
		t.Fatal("insecure payments endpoint allowed")
	}
}

func TestReservationTTL(t *testing.T) {
	t.Setenv("ORDERS_ACCESS_FILE", "")
	t.Setenv("ORDERS_PAYMENTS_ACCESS_FILE", "")
	t.Setenv("ORDERS_CATALOG_ACCESS_FILE", "")
	t.Setenv("ORDERS_SERVICE_TOKEN", "legacy")
	t.Setenv("PAYMENTS_SERVICE_TOKEN", "legacy")
	for _, raw := range []string{"no", "0", "-1m"} {
		t.Setenv("ORDERS_RESERVATION_TTL", raw)
		if loadConfig().validate() == nil {
			t.Fatalf("accepted TTL %q", raw)
		}
	}
	for raw, want := range map[string]string{"": "15m0s", "35s": "35s"} {
		t.Setenv("ORDERS_RESERVATION_TTL", raw)
		cfg := loadConfig()
		if err := cfg.validate(); err != nil || cfg.ReservationTTL.String() != want {
			t.Fatalf("unexpected TTL for %q: %v", raw, err)
		}
	}
}
