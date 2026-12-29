package paymentv2

import (
	"strings"
	"testing"
	"time"
)

func TestMethodAndInstrument(t *testing.T) {
	if !ValidMethodID("card_wallet-1") || ValidMethodID("..") || ValidMethodID("CARD") || ValidMethodID("") || ValidMethodID(strings.Repeat("x", 65)) {
		t.Fatal("method name outside contract")
	}
	for _, token := range []string{"123", "4242 4242 4242 4242", "4242-4242-4242-4242", "4242424242424242", "ref\nvalue", strings.Repeat("a", 1025)} {
		if ValidInstrumentToken(token) {
			t.Fatal("unsafe instrument accepted")
		}
	}
	for _, token := range []string{"", "opaque_session-42", "pm_test_visa"} {
		if !ValidInstrumentToken(token) {
			t.Fatal("unexpected instrument rejection")
		}
	}
}

func TestActionBoundary(t *testing.T) {
	future := time.Now().Add(time.Hour)
	for _, item := range []NextAction{
		{Type: "sdk", ClientSecret: "short_lived_session"},
		{Type: "qr", Payload: "000201010212"},
		{Type: "redirect", URL: "https://checkout.example/pay?state=1"},
	} {
		item.ExpiresAt = future
		if !ValidAction(&item) {
			t.Errorf("rejected %s", item.Type)
		}
		item.ExpiresAt = time.Now().Add(-time.Second)
		if ValidAction(&item) {
			t.Errorf("expired %s", item.Type)
		}
	}
	for _, item := range []NextAction{
		{Type: "sdk", ClientSecret: "token", Payload: "abc"},
		{Type: "qr", Payload: " "},
		{Type: "qr", Payload: strings.Repeat("a", 2954)},
		{Type: "qr", Payload: "abc", URL: "https://example.org"},
		{Type: "redirect", URL: "https://user@merchant.invalid"},
		{Type: "redirect", URL: "https://"},
		{Type: "redirect", URL: "http://example.org"},
		{Type: "redirect", URL: "javascript:alert(1)"},
		{Type: "unknown", ClientSecret: "token"},
	} {
		item.ExpiresAt = future
		if ValidAction(&item) {
			t.Errorf("accepted invalid %s", item.Type)
		}
	}
}
