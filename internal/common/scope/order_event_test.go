package scope

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
)

func TestOrderIdentityOnPrivateTopics(t *testing.T) {
	p := Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	id := uuid.NewString()
	base := `{"order_id":"` + id + `"`
	ids := fmt.Sprintf(`,"application_id":"%s","shop_id":"%s"`, p.ApplicationID, p.ShopID)
	snapshot := []byte(base + ids + `,"items":[]}`)
	for topic, validate := range map[string]func(string, int, string, []byte, []Pair) (Pair, error){
		"orders.events": OrderEventPair, "inventory.events": InventoryEventPair,
	} {
		if got, err := validate(topic, 1, id, snapshot, []Pair{p}); err != nil || got != p {
			t.Fatal("valid scoped order rejected")
		}
		if got, err := validate(topic, 1, id, []byte(base+"}"), []Pair{{}}); err != nil || got != (Pair{}) {
			t.Fatal("valid legacy order rejected")
		}
		for _, tt := range []struct {
			topic   string
			version int
			order   string
			pairs   []Pair
		}{
			{"", 1, id, []Pair{p}}, {"payments.events", 1, id, []Pair{p}}, {topic, 2, id, []Pair{p}},
			{topic, 1, uuid.NewString(), []Pair{p}}, {topic, 1, id, []Pair{{}}}, {topic, 1, id, []Pair{{ApplicationID: uuid.New(), ShopID: p.ShopID}}},
		} {
			if _, err := validate(tt.topic, tt.version, tt.order, snapshot, tt.pairs); err == nil {
				t.Fatalf("invalid source or owner accepted on %s", topic)
			}
		}
		for _, suffix := range []string{
			`,"shop_id":null}`, `,"application_id":"` + p.ApplicationID.String() + `"}`,
			ids + `,"Shop_ID":"` + p.ShopID.String() + `"}`, ids + ids + "}", ids + `,"order_id":"` + id + `"}`,
			`,"application_id":"` + uuid.Nil.String() + `","shop_id":"` + uuid.Nil.String() + `"}`,
		} {
			for _, pairs := range [][]Pair{{p}, {{}}} {
				if _, err := validate(topic, 1, id, []byte(base+suffix), pairs); err == nil {
					t.Fatalf("ambiguous scope accepted: %s", suffix)
				}
			}
		}
	}
}
