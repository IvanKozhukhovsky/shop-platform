package qrsim

import (
	"encoding/json"
	"errors"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type Config struct {
	AccountID             string
	ConnectionID          uuid.UUID
	APIKey, WebhookSecret string
	WebhookURL, StateFile string
	TTL                   time.Duration
}

type Simulator struct {
	config Config
	mu     sync.Mutex
	data   state
	now    func() time.Time
}

type operation struct {
	Action string    `json:"action"`
	ID     uuid.UUID `json:"id"`
}

type state struct {
	Account
	Payments map[uuid.UUID]Payment   `json:"payments"`
	Keys     map[uuid.UUID]operation `json:"keys"`
}

var accountName = regexp.MustCompile(`^sim_[a-zA-Z0-9_-]{1,124}$`)

func New(c Config) (*Simulator, error) {
	if c.TTL == 0 {
		c.TTL = 5 * time.Minute
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv("ENV")), "production") || c.ConnectionID == uuid.Nil ||
		!accountName.MatchString(c.AccountID) || !ValidAPIKey(c.APIKey) || !ValidSecret(c.WebhookSecret) ||
		c.StateFile == "" || c.TTL <= 0 || c.TTL > 24*time.Hour || (c.WebhookURL != "" &&
		!LocalURL(c.WebhookURL, "/api/v2/payments/webhooks/qr_simulator/"+c.ConnectionID.String())) {
		return nil, errors.New("invalid QR simulator configuration")
	}
	account := Account{c.AccountID, c.ConnectionID}
	s := &Simulator{config: c, now: time.Now}
	raw, err := os.ReadFile(c.StateFile) // #nosec G304 -- local operator-selected state file.
	if errors.Is(err, os.ErrNotExist) {
		err = s.commit(state{Account: account, Payments: map[uuid.UUID]Payment{}, Keys: map[uuid.UUID]operation{}})
		if err != nil {
			return nil, err
		}
		return s, nil
	}
	if err != nil || json.Unmarshal(raw, &s.data) != nil || s.data.Account != account || s.data.Payments == nil || s.data.Keys == nil {
		return nil, errors.New("invalid QR state file or account mismatch")
	}
	for id, p := range s.data.Payments {
		if p.ID != id || id == uuid.Nil || !p.Valid() || p.Account != account || p.ExpiresAt.IsZero() || (p.Status == Refunded) != (p.RefundID != uuid.Nil) {
			return nil, errors.New("invalid QR payment record")
		}
	}
	for key, op := range s.data.Keys {
		if key == uuid.Nil || s.data.Payments[op.ID].ID == uuid.Nil {
			return nil, errors.New("invalid QR operation record")
		}
	}
	return s, nil
}

// Single-process simulator. An operation and its idempotency key are made
// visible together, only after the fully written file has been renamed.
func (s *Simulator) commit(next state) error {
	f, err := os.CreateTemp(filepath.Dir(s.config.StateFile), ".qr-state-*")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.Remove(f.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Print("QR temporary file cleanup failed")
		}
	}()
	err = json.NewEncoder(f).Encode(next)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), s.config.StateFile); err != nil {
		return err
	}
	s.data = next
	return nil
}

func (s *Simulator) change(action string, id, key uuid.UUID, cmd Command) (Payment, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	next := s.data
	original := action
	if key != uuid.Nil {
		if previous, found := next.Keys[key]; found {
			if previous.Action != action || (id != uuid.Nil && previous.ID != id) || next.Payments[previous.ID].Command != cmd {
				return Payment{}, http.StatusConflict
			}
			// A retry returns the current state of the original object. In
			// particular a lost create must never mint a new QR after expiry.
			action, id, key = "read", previous.ID, uuid.Nil
		}
	}
	p, exists := next.Payments[id]
	if action == "create" {
		for _, other := range next.Payments {
			if other.PaymentID == cmd.PaymentID {
				return Payment{}, http.StatusConflict
			}
		}
		id = uuid.New()
		p = Payment{Notice: Notice{Account: next.Account, ID: id}, Command: cmd, Status: Pending, ExpiresAt: now.Add(s.config.TTL)}
	} else if !exists {
		return Payment{}, http.StatusNotFound
	} else if key != uuid.Nil && p.Command != cmd {
		return Payment{}, http.StatusConflict
	}
	if p.Status == Pending && !now.Before(p.ExpiresAt) {
		p.Status = Expired
	}
	switch action {
	case "create", "read", "notify":
	case "pay", "decline", "expire":
		if p.Status != Pending {
			return Payment{}, http.StatusConflict
		}
		p.Status = map[string]string{"pay": Paid, "decline": Declined, "expire": Expired}[action]
	case "late_pay":
		if p.Status != Expired && p.Status != Declined && p.Status != Voided {
			return Payment{}, http.StatusConflict
		}
		p.Status = Paid
	case "void":
		// A payment that won the race is returned as paid, never as voided.
		if p.Status == Pending {
			p.Status = Voided
		}
	case "refund":
		if p.Status != Paid && p.Status != Refunded {
			return Payment{}, http.StatusConflict
		}
		if p.Status == Paid {
			p.Status, p.RefundID = Refunded, uuid.New()
		}
	default:
		return Payment{}, http.StatusNotFound
	}
	if key == uuid.Nil && p == next.Payments[id] {
		return p, http.StatusOK
	}
	next.Payments = maps.Clone(next.Payments)
	next.Payments[id] = p
	if key != uuid.Nil {
		next.Keys = maps.Clone(next.Keys)
		next.Keys[key] = operation{Action: original, ID: id}
	}
	if s.commit(next) != nil {
		return Payment{}, http.StatusServiceUnavailable
	}
	return p, http.StatusOK
}
