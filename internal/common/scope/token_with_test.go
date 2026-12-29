package scope

import (
	"testing"

	"github.com/google/uuid"
)

func TestTokenWithRequiresOneGrant(t *testing.T) {
	pair := Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	access := &Policy{grants: []grant{
		{Pair: pair, tokens: []string{"ordinary"}, permissions: []string{"payments.create"}},
		{Pair: pair, tokens: []string{"other"}, permissions: []string{"payments.instruments.use"}},
	}}
	if _, ok := access.TokenWith(pair, "payments.create", "payments.instruments.use"); ok {
		t.Fatal("combined two grants")
	}
	access.grants = append(access.grants, grant{Pair: pair, tokens: []string{"both", "previous"}, permissions: []string{"payments.create", "payments.instruments.use"}})
	if token, ok := access.TokenWith(pair, "payments.create", "payments.instruments.use"); !ok || token != "both" {
		t.Fatal("wrong credential")
	}
}
