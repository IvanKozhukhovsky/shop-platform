// Package independent demonstrates a merchant-side client using only the
// public Payments v2 HTTP and Kafka contracts. One journal belongs to one shop.
package independent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
)

type Config struct {
	BaseURL       string
	ApplicationID uuid.UUID
	ShopID        uuid.UUID
	Token         string
	JournalPath   string
	HTTPClient    *http.Client
}

type Client struct {
	mu     sync.Mutex
	file   *os.File
	path   string
	state  journal
	http   *http.Client
	base   string
	token  string
	broken bool
}

var (
	ErrConflict    = errors.New("order, key or version conflict")
	ErrInvalid     = errors.New("invalid payment request or state")
	ErrContract    = errors.New("untrusted payment response or event")
	ErrUnavailable = errors.New("payment outcome not established")
	ErrClosed      = errors.New("journal closed or recovery required")
)

type journal struct {
	Version       int                  `json:"version"`
	ApplicationID uuid.UUID            `json:"application_id"`
	ShopID        uuid.UUID            `json:"shop_id"`
	Orders        map[string]entry     `json:"orders"`
	Receipts      map[uuid.UUID]string `json:"events"`
}

type entry struct {
	Order          Order     `json:"order"`
	CreateKey      string    `json:"create_key"`
	InstrumentHash string    `json:"instrument_hash"`
	Pending        string    `json:"pending,omitempty"`
	PendingSince   time.Time `json:"pending_since,omitzero"`
}

// Open takes an exclusive advisory lock on a stable sibling file. Renaming
// the journal cannot release the lock. Use a private merchant-owned directory.
func Open(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && (u.Scheme != "http" || (!net.ParseIP(u.Hostname()).IsLoopback() && u.Hostname() != "localhost"))) ||
		cfg.ApplicationID == uuid.Nil || cfg.ShopID == uuid.Nil || cfg.Token == "" || strings.ContainsAny(cfg.Token, " \r\n\t") || cfg.JournalPath == "" {
		return nil, ErrInvalid
	}
	path, err := filepath.Abs(cfg.JournalPath)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	// #nosec G304 -- trusted merchant configuration, no buyer-controlled path.
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	// #nosec G115 -- a live Unix file descriptor fits the int expected by flock.
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("journal already in use: %w", err), lock.Close())
	}
	h := http.Client{}
	if cfg.HTTPClient != nil {
		h = *cfg.HTTPClient
	}
	if h.Timeout <= 0 {
		h.Timeout = 15 * time.Second
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c := &Client{
		file: lock, path: path, http: &h, token: cfg.Token,
		base:  strings.TrimRight(cfg.BaseURL, "/") + "/api/v2/applications/" + cfg.ApplicationID.String() + "/shops/" + cfg.ShopID.String() + "/payments",
		state: journal{Version: 1, ApplicationID: cfg.ApplicationID, ShopID: cfg.ShopID, Orders: map[string]entry{}, Receipts: map[uuid.UUID]string{}},
	}
	if err := c.load(); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

func (c *Client) load() error {
	// #nosec G304 -- deployment-managed path, final component cannot be a symlink.
	f, err := os.OpenFile(c.path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return c.persist()
	}
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return errors.Join(errors.New("journal must be a private 0600 file"), f.Close())
	}
	var saved journal
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	valid := d.Decode(&saved) == nil && d.Decode(new(any)) == io.EOF
	if err := f.Close(); err != nil {
		return err
	}
	if !valid || saved.Version != 1 || saved.ApplicationID != c.state.ApplicationID || saved.ShopID != c.state.ShopID ||
		saved.Orders == nil || saved.Receipts == nil {
		return ErrConflict
	}
	for id, e := range saved.Orders {
		o := e.Order
		if id != o.ExternalOrderID || o.PaymentID == uuid.Nil || o.ApplicationID != saved.ApplicationID || o.ShopID != saved.ShopID ||
			e.CreateKey == "" || o.AmountMinor < 1 || ((e.Pending == "") != e.PendingSince.IsZero()) {
			return ErrConflict
		}
		switch e.Pending {
		case "", create, capture, refund:
		default:
			return ErrConflict
		}
	}
	c.state = saved
	return nil
}

// One durable snapshot includes both the order and the event receipts.
// After any write failure stop serving from memory until the journal reopens.
func (c *Client) persist() (err error) {
	c.broken = true
	dir := filepath.Dir(c.path)
	file, err := os.CreateTemp(dir, ".merchant-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if cleanup := os.Remove(file.Name()); cleanup != nil && !errors.Is(cleanup, os.ErrNotExist) {
				err = errors.Join(err, cleanup)
			}
		}
	}()
	err = json.NewEncoder(file).Encode(c.state)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), c.path); err != nil {
		return err
	}
	// #nosec G304 -- parent of the configured journal, flushed after atomic rename.
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err = errors.Join(d.Sync(), d.Close()); err != nil {
		return err
	}
	c.broken = false
	return nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file == nil {
		return nil
	}
	err := c.file.Close()
	c.file = nil
	c.token = ""
	return err
}

func (c *Client) Lookup(id string) (Order, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file == nil || c.broken {
		return Order{}, false
	}
	e, ok := c.state.Orders[id]
	return e.Order, ok
}

func (c *Client) existing(id string) (entry, error) {
	if c.file == nil || c.broken {
		return entry{}, ErrClosed
	}
	e, ok := c.state.Orders[id]
	if !ok {
		return entry{}, ErrInvalid
	}
	return e, nil
}
