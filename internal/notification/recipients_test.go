package notification

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

func writeRecipients(t *testing.T, raw string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "recipients.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRecipientsStrictConfiguration(t *testing.T) {
	a := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	b := scope.Pair{ApplicationID: a.ApplicationID, ShopID: uuid.New()}
	row := func(p scope.Pair, urls string) string {
		return fmt.Sprintf(`{"application_id":"%s","shop_id":"%s","webhook_urls":%s}`, p.ApplicationID, p.ShopID, urls)
	}
	aURL := row(a, `["https://a.example/receive"]`)
	empty := row(b, `[]`)
	if got, err := LoadRecipients(writeRecipients(t, "["+aURL+","+empty+"]")); err != nil || len(got.pairs) != 2 || len(got.urls[a]) != 1 || len(got.urls[b]) != 0 {
		t.Fatal("configured recipients unavailable")
	}
	if got, err := LoadRecipients(""); err != nil || got != nil {
		t.Fatal("missing optional path must select legacy")
	}
	for _, raw := range []string{"", "null", "[]", "[{}]", "[" + aURL + "," + aURL + "]",
		"[" + aURL + "," + row(b, `["https://A.example:443/receive"]`) + "]",
		"[" + aURL[:len(aURL)-1] + `,"webhook_urls":[]}]`,
		"[" + aURL[:len(aURL)-1] + `,"recipient":"unknown"}]`,
		"[" + row(scope.Pair{}, `[]`) + "]",
		"[" + row(a, `null`) + "]",
		"[" + row(a, `["http://example.org/webhook"]`) + "]",
		"[" + row(a, `["https://user:pass@example.org/"]`) + "]",
		"[" + row(a, `["https://example.org/?token=hidden"]`) + "]",
		"[" + row(a, `["https://example.org/#url"]`) + "]",
	} {
		if got, err := LoadRecipients(writeRecipients(t, raw)); err != errRecipients || got != nil {
			t.Fatal("invalid configuration accepted or sensitive error")
		}
	}
}
