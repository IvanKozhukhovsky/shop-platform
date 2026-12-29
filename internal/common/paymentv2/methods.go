package paymentv2

import (
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

// MethodQuery is read-only. Providing MethodID requests a preflight check
// of one selection, including the opaque instrument if the method needs it.
type MethodQuery struct {
	OwnerID           uuid.UUID `json:"owner_id,omitzero"`
	SavedInstrumentID uuid.UUID `json:"saved_instrument_id,omitzero"`
	AmountMinor       int       `json:"amount_minor"`
	Currency          string    `json:"currency"`
	MethodID          string    `json:"method_id,omitempty"`
	InstrumentToken   string    `json:"instrument_token,omitempty"`
}

type Method struct {
	MethodID           string `json:"method_id"`
	CaptureMode        string `json:"capture_mode"`
	InstrumentRequired bool   `json:"instrument_required"`
}

type Methods struct {
	scope.Pair
	AmountMinor int      `json:"amount_minor"`
	Currency    string   `json:"currency"`
	Methods     []Method `json:"methods"`
}

var methodID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

func ValidMethodID(id string) bool { return methodID.MatchString(id) }

// Reject obvious card numbers and security codes at the HTTP boundary.
// Only an adapter can decide if a nonempty token is valid for its instrument.
func ValidInstrumentToken(token string) bool {
	if token == "" {
		return true
	}
	if len(token) > 1024 || !utf8.ValidString(token) || strings.IndexFunc(token, unicode.IsSpace) >= 0 || strings.IndexFunc(token, unicode.IsControl) >= 0 {
		return false
	}
	return strings.IndexFunc(token, unicode.IsLetter) >= 0
}

// Only one action may be presented. A redirect must be an absolute HTTPS
// URL with no credentials. A QR payload is opaque data, never a navigation URL.
func ValidAction(a *NextAction) bool {
	if a == nil || !a.ExpiresAt.After(time.Now()) {
		return false
	}
	valid := func(s string, limit int) bool {
		return len(s) <= limit && utf8.ValidString(s) && strings.TrimSpace(s) != "" && strings.IndexFunc(s, unicode.IsControl) < 0
	}
	switch a.Type {
	case "sdk":
		return valid(a.ClientSecret, 4096) && a.URL == "" && a.Payload == ""
	case "redirect":
		if a.ClientSecret != "" || a.Payload != "" || !valid(a.URL, 8192) || !strings.HasPrefix(a.URL, "https://") || strings.ContainsAny(a.URL, "\\ ") {
			return false
		}
		u, err := url.Parse(a.URL)
		return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil
	case "qr":
		return valid(a.Payload, 2953) && a.URL == "" && a.ClientSecret == ""
	default:
		return false
	}
}
