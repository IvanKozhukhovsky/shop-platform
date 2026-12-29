package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

func sign(secret string, ts int64, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", ts, body)
	return fmt.Sprintf("t=%d,v1=%x", ts, mac.Sum(nil))
}

func TestStripeSignature(t *testing.T) {
	now := time.Now()
	secret, body := "test", "{}"
	good := sign(secret, now.Unix(), body)
	if !validSignature(secret, good, []byte(body), now) || !validSignature(secret, "v1=bad,"+good, []byte(body), now) {
		t.Fatal("valid signature rejected")
	}
	for _, bad := range []string{"", sign("wrong", now.Unix(), body), sign(secret, now.Unix(), "other"),
		sign(secret, now.Unix()-301, body), sign(secret, now.Unix()+301, body)} {
		if validSignature(secret, bad, []byte(body), now) {
			t.Fatal("invalid signature accepted")
		}
	}
}

func TestPaymentsRequireServiceCredentials(t *testing.T) {
	for _, token := range []string{"", "internal-only"} {
		r := chi.NewRouter()
		NewHandler(nil, zap.NewNop(), token, "").RegisterRoutes(r)
		for _, cmd := range []string{authorize, refund, capture, void} {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/payments/"+cmd, nil)
			req.Header.Set("X-User-Role", "admin")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != http.StatusUnauthorized {
				t.Errorf("%s: got %d", cmd, w.Code)
			}
		}
	}
}

func TestProductionRequiresExplicitProvider(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("PAYMENT_PROVIDER", "")
	if _, err := NewProviderRegistry(); err == nil {
		t.Fatal("production auto-selected a mock provider")
	}
}
