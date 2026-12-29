//go:build integration

package payments

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

func TestAdoptConnections(t *testing.T) {
	ctx := t.Context()
	db := testutil.EmptyPostgres(t, "payments")
	testutil.Migrate(t, db, "payments", 0, 7)
	p := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id := uuid.New()
	if _, err := db.Exec(ctx, `INSERT INTO payments.payments(order_id,amount_cents,provider_name,application_id,shop_id,external_order_id,transaction_id,status)
 VALUES($1,200,'mock',$2,$3,'existing','mock-reference','captured')`, uuid.New(), p.ApplicationID, p.ShopID); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, db, "payments", 7, 8)
	down, err := os.ReadFile("../../infra/sql/payments/008_provider_connections.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	testutil.Migrate(t, db, "payments", 7, 8)
	repo := NewRepository(db, zap.NewNop())
	save := func(v any) string {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	policy, err := scope.Load(save([]map[string]any{{"application_id": p.ApplicationID, "shop_id": p.ShopID, "tokens": []string{uuid.NewString()}, "permissions": []string{"payments.create"}}}))
	if err != nil {
		t.Fatal(err)
	}
	m := manifest{Revision: 1, Actor: uuid.New(), Connections: []connectionConfig{{connectionInfo: connectionInfo{Pair: p, ID: id, Account: "shop_mock", Mode: "test", Provider: ProviderMock, Capabilities: []capability{{Method: "card", Mode: "manual", Currencies: []string{"EUR"}, Minimum: 1, Maximum: 2000}}}}}}
	if _, err := repo.ConfigureConnections(ctx, policy, ""); err == nil {
		t.Fatal("missing manifest fell back to legacy provider")
	}
	if _, err := repo.ConfigureConnections(ctx, policy, save(m)); err == nil {
		t.Fatal("implicitly routed old charge")
	}
	m.Connections[0].Adopt = true
	t.Setenv("ENV", " Production ")
	m.Connections[0].Enabled = true
	if _, err := repo.ConfigureConnections(ctx, policy, save(m)); err == nil {
		t.Fatal("mock approved production charges")
	}
	t.Setenv("ENV", "test")
	m.Connections[0].Enabled = false
	if _, err := repo.ConfigureConnections(ctx, policy, save(m)); err != nil {
		t.Fatal(err)
	}
	var pinned bool
	if err := db.QueryRow(ctx, "SELECT connection_id=$1 AND account_id='shop_mock' FROM payments.payments WHERE external_order_id='existing'", id).Scan(&pinned); err != nil || !pinned {
		t.Fatal("missing binding", err)
	}
	m.Revision++
	if _, err := db.Exec(ctx, `UPDATE payments.payments SET connection_id=NULL,account_id=NULL`); err == nil {
		t.Fatal("detached payment from account")
	}
	if _, err := db.Exec(ctx, `INSERT INTO payments.payments(order_id,amount_cents,provider_name,application_id,shop_id,external_order_id)
 VALUES($1,200,'mock',$2,$3,'unbound')`, uuid.New(), p.ApplicationID, p.ShopID); err == nil {
		t.Fatal("legacy writer added a payment without an account")
	}
	m.Connections[0].Account = "replacement"
	if _, err := repo.ConfigureConnections(ctx, policy, save(m)); err == nil {
		t.Fatal("connection account changed")
	}
	if _, err := db.Exec(ctx, "DELETE FROM payments.connection_revisions"); err == nil {
		t.Fatal("deleted audit")
	}
	if _, err := db.Exec(ctx, string(down)); err == nil {
		t.Fatal("destructive rollback")
	}
}
