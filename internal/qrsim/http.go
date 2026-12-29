package qrsim

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

func (s *Simulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.config.APIKey)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet && r.URL.Path == "/v1/account" {
		if err := json.NewEncoder(w).Encode(Account{s.config.AccountID, s.config.ConnectionID}); err != nil {
			log.Print("QR account response interrupted")
		}
		return
	}
	var id, key uuid.UUID
	var cmd Command
	action := "create"
	if r.URL.Path != "/v1/payments" {
		path, ok := strings.CutPrefix(r.URL.Path, "/v1/payments/")
		ref, suffix, found := strings.Cut(path, "/")
		var err error
		id, err = uuid.Parse(ref)
		if !ok || err != nil || id == uuid.Nil || id.String() != ref {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		action = suffix
		if !found {
			action = "read"
		} else if suffix == "read" || suffix == "create" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}
	if (action == "read" && r.Method != http.MethodGet) || (action != "read" && r.Method != http.MethodPost) {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var control bool
	switch action {
	case "create", "void", "refund":
		raw := r.Header.Get("Idempotency-Key")
		var err error
		key, err = uuid.Parse(raw)
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		d.DisallowUnknownFields()
		if len(r.Header.Values("Idempotency-Key")) != 1 || err != nil || key == uuid.Nil || key.String() != raw ||
			r.Header.Get("X-QR-Connection") != s.config.ConnectionID.String() || r.Header.Get("X-QR-Account") != s.config.AccountID ||
			d.Decode(&cmd) != nil || d.Decode(new(any)) != io.EOF || !cmd.Valid() {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	case "read":
	case "pay", "late_pay", "decline", "expire", "notify":
		control = true
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	p, status := s.change(action, id, key, cmd)
	if status != http.StatusOK {
		w.WriteHeader(status)
		return
	}
	// Commit first. A delivery failure does not roll back a simulated bank
	// payment. The operator can explicitly retry notify, or let Payments poll.
	if control && r.URL.Query().Get("notify") != "off" {
		if err := s.notify(r.Context(), p.Notice); err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
	}
	if err := json.NewEncoder(w).Encode(p); err != nil {
		log.Print("QR response interrupted")
	}
}

func (s *Simulator) notify(ctx context.Context, notice Notice) error {
	if s.config.WebhookURL == "" {
		return nil
	}
	raw, err := json.Marshal(notice)
	if err != nil {
		return err
	}
	timestamp := strconv.FormatInt(s.now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(s.config.WebhookSecret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(raw)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.config.WebhookURL, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("QR-Signature", fmt.Sprintf("t=%s,v1=%x", timestamp, mac.Sum(nil)))
	//nolint:gosec // The configured webhook is a fixed path on a literal loopback address.
	resp, err := Client().Do(req)
	if err != nil {
		return err
	}
	if err := resp.Body.Close(); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("QR webhook delivery failed")
	}
	return nil
}

// Expire publishes notices even without a client request. Reads also enforce
// the deadline after a restart or while the webhook endpoint is unavailable.
func (s *Simulator) Expire(ctx context.Context) error {
	s.mu.Lock()
	var due []uuid.UUID
	for id, p := range s.data.Payments {
		if p.Status == Pending && !s.now().Before(p.ExpiresAt) {
			due = append(due, id)
		}
	}
	s.mu.Unlock()
	var result error
	for _, id := range due {
		p, code := s.change("read", id, uuid.Nil, Command{})
		if code != http.StatusOK || (p.Status == Expired && s.notify(ctx, p.Notice) != nil) {
			result = errors.New("could not expire QR payment or deliver notice")
		}
	}
	return result
}

func (s *Simulator) RunExpiry(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := s.Expire(ctx); err != nil {
				log.Print("QR expiry or webhook failed")
			}
		}
	}
}
