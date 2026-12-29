//go:build integration

package orders

import (
	"os"
	"testing"

	"shop-platform/internal/testutil"
)

func TestSavedSelectionMigration(t *testing.T) {
	ctx := t.Context()
	pool := testutil.EmptyPostgres(t, "orders")
	testutil.Migrate(t, pool, "orders", 0, 7)
	if _, err := pool.Exec(ctx, `INSERT INTO orders.orders(user_id,payment_method) VALUES(gen_random_uuid(),'pm_previous')`); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "orders", 7, 8)
	var legacy bool
	if err := pool.QueryRow(ctx, `SELECT saved_instrument_id IS NULL AND payment_method='pm_previous' FROM orders.orders`).Scan(&legacy); err != nil || !legacy {
		t.Fatal("legacy checkout changed", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders.orders SET payment_method='',saved_instrument_id=gen_random_uuid()`); err == nil {
		t.Fatal("legacy scopes must not use saved cards")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orders.orders(user_id,application_id,shop_id,saved_instrument_id)
		VALUES(gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid())`); err != nil {
		t.Fatal(err)
	}
	for _, change := range []string{"payment_method='pm_other'", "method_id='qr'", "status='cancelled'", "latest_payment_id=gen_random_uuid(),payment_command='capture'"} {
		if _, err := pool.Exec(ctx, "UPDATE orders.orders SET "+change+" WHERE saved_instrument_id IS NOT NULL"); err == nil {
			t.Fatalf("invalid pending selection %s", change)
		}
	}
	down, err := os.ReadFile("../../infra/sql/orders/008_saved_instrument.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("rollback discarded an in-flight selection")
	}
	if _, err := pool.Exec(ctx, "UPDATE orders.orders SET saved_instrument_id=NULL"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, pool, "orders", 7, 8)
}
