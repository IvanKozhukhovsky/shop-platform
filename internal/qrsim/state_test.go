package qrsim

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	t.Setenv("ENV", "test")
	return Config{AccountID: "sim_shop", ConnectionID: uuid.New(), APIKey: "qrs_test_" + uuid.NewString(), WebhookSecret: "qrwhsec_" + uuid.NewString(), StateFile: filepath.Join(t.TempDir(), "state.json"), TTL: time.Minute}
}

func TestSimulatorLocalOnly(t *testing.T) {
	c := testConfig(t)
	for _, origin := range []string{"https://127.0.0.1:9087", "http://example.test:80", "http://localhost:8080", "http://0.0.0.0:9000", "http://127.0.0.1:123@other:80", "http://127.0.0.1:123/path", "http://127.0.0.1:123?query", "http://127.0.0.1:123#fragment", "http://[::]:9087", "http://127.0.0.1:0"} {
		if LocalURL(origin, "") {
			t.Errorf("invalid origin %q", origin)
		}
	}
	if !LocalURL("http://127.0.0.1:9090", "") || !LocalURL("http://[::1]:1234", "") {
		t.Fatal("rejected loopback")
	}
	wrong := c
	wrong.WebhookURL = "http://127.0.0.1:8085/api/v2/payments/webhooks/qr_simulator/" + uuid.NewString()
	if _, err := New(wrong); err == nil {
		t.Fatal("accepted foreign connection")
	}
	s, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/account", nil)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatal("missing authentication accepted")
	}
	t.Setenv("ENV", " Production ")
	if _, err = New(c); err == nil {
		t.Fatal("simulator started in production")
	}
}

func TestSimulatorPersistenceExpiryAndConcurrentRetries(t *testing.T) {
	c := testConfig(t)
	now := time.Now().UTC()
	open := func() *Simulator {
		s, err := New(c)
		if err != nil {
			t.Fatal(err)
		}
		s.now = func() time.Time { return now }
		return s
	}
	s := open()
	cmd := Command{PaymentID: uuid.New(), AmountMinor: 150, Currency: "SGD"}
	key := uuid.New()
	var first Payment
	var once sync.Once
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, code := s.change("create", uuid.Nil, key, cmd)
			once.Do(func() { first = p })
			if p != first || code != 200 || p.Status != Pending {
				t.Error("inconsistent retry")
			}
		}()
	}
	wg.Wait()
	if len(s.data.Payments) != 1 {
		t.Fatal("duplicate QR code")
	}
	s = open()
	different := cmd
	different.AmountMinor++
	if _, code := s.change("create", uuid.Nil, key, different); code != 409 {
		t.Fatal("key reused with another amount")
	}
	if _, code := s.change("create", uuid.Nil, uuid.New(), cmd); code != 409 {
		t.Fatal("same payment under different key")
	}
	if _, code := s.change("void", first.ID, key, cmd); code != 409 {
		t.Fatal("key reused for different command")
	}
	now = now.Add(c.TTL)
	if err := s.Expire(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, code := s.change("pay", first.ID, uuid.Nil, Command{}); code != 409 {
		t.Fatal("expired QR accepted")
	}
	if p, code := open().change("create", uuid.Nil, key, cmd); code != 200 || p.Status != Expired || p.ID != first.ID {
		t.Fatal("expired payment resurrected")
	}
	if _, code := s.change("late_pay", first.ID, uuid.Nil, Command{}); code != 200 {
		t.Fatal("late payment failed")
	}
	rkey := uuid.New()
	refunded, code := s.change("refund", first.ID, rkey, cmd)
	if code != 200 || refunded.Status != Refunded || refunded.RefundID == uuid.Nil {
		t.Fatal("refund failed")
	}
	if p, code := open().change("refund", first.ID, rkey, cmd); code != 200 || p != refunded {
		t.Fatal("refund replay changed")
	}
	raw, err := os.ReadFile(c.StateFile)
	if err != nil || bytes.Contains(raw, []byte(c.APIKey)) || bytes.Contains(raw, []byte(c.WebhookSecret)) {
		t.Fatal("unsafe state")
	}
	c.AccountID = "sim_other"
	if _, err := New(c); err == nil {
		t.Fatal("state reused with a different account")
	}
}
