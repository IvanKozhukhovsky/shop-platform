// Package qrsim implements a local-only QR test protocol. Its payload is
// deliberately incompatible with real bank applications.
package qrsim

import (
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"time"

	"github.com/google/uuid"
)

const (
	Pending  = "pending"
	Paid     = "paid"
	Declined = "declined"
	Expired  = "expired"
	Voided   = "voided"
	Refunded = "refunded"
)

type Account struct {
	AccountID    string    `json:"account_id"`
	ConnectionID uuid.UUID `json:"connection_id"`
}

type Command struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	AmountMinor int       `json:"amount_minor"`
	Currency    string    `json:"currency"`
}

func (c Command) Valid() bool {
	return c.PaymentID != uuid.Nil && c.AmountMinor > 0 && c.AmountMinor <= 9007199254740991 &&
		(c.Currency == "SGD" || c.Currency == "EUR")
}

// Notice contains only a lookup reference. The consumer retrieves the
// authoritative status using the credentials pinned to the payment.
type Notice struct {
	Account
	ID uuid.UUID `json:"id"`
}

type Payment struct {
	Notice
	Command
	Status    string    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
	RefundID  uuid.UUID `json:"refund_id,omitzero"`
}

func (p Payment) Payload() string {
	return fmt.Sprintf("SIMQR:1:%s:%s:%d", p.ID, p.Currency, p.AmountMinor)
}

var (
	keyPattern    = regexp.MustCompile(`^qrs_test_[A-Za-z0-9_+./=-]{15,}$`)
	secretPattern = regexp.MustCompile(`^qrwhsec_[A-Za-z0-9_+./=-]{16,}$`)
)

func ValidAPIKey(key string) bool    { return len(key) <= 4096 && keyPattern.MatchString(key) }
func ValidSecret(secret string) bool { return len(secret) <= 4096 && secretPattern.MatchString(secret) }

func Loopback(address string) bool {
	addr, err := netip.ParseAddrPort(address)
	return err == nil && addr.Addr().Zone() == "" && addr.Addr().IsLoopback() && addr.Port() != 0
}

// Use a literal address and canonical path. No DNS, HTTP proxy or redirects
// may forward a simulator credential or webhook outside the workstation.
func LocalURL(value, path string) bool {
	u, err := url.Parse(value)
	return err == nil && Loopback(u.Host) && value == "http://"+u.Host+path
}

func Client() *http.Client {
	return &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
