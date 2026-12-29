package gateway

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

func TestQuoteMustBelongToShop(t *testing.T) {
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	const method = `{"method_id":"qr","capture_mode":"automatic","instrument_required":false}`
	good := fmt.Sprintf(`{"application_id":"%s","shop_id":"%s","amount_minor":2500,"currency":"USD","methods":[%s]}`, pair.ApplicationID, pair.ShopID, method)
	for _, data := range []string{good, strings.Replace(good, method, "", 1)} {
		status, body := checkedMethods([]byte(data), pair)
		if status != 200 || len(body) == 0 {
			t.Fatal("valid quote rejected")
		}
	}
	for _, bad := range []string{
		"{}", strings.Replace(good, pair.ShopID.String(), uuid.NewString(), 1),
		strings.Replace(good, pair.ApplicationID.String(), uuid.NewString(), 1),
		strings.Replace(good, "USD", "usd", 1), strings.Replace(good, "2500", "0", 1),
		strings.Replace(good, method, method+","+method, 1),
		strings.Replace(good, "automatic", "invalid", 1),
	} {
		if status, body := checkedMethods([]byte(bad), pair); status != 502 || len(body) != 0 {
			t.Fatal("malformed or foreign quote forwarded")
		}
	}
}
