package payments

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/scope"
	"shop-platform/internal/qrsim"
)

var errConnection = errors.New("invalid or unavailable payment connection")
var accountPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)
var configField = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// encoding/json accepts duplicate keys and case-insensitive aliases. Both
// would make the deployment's choice of account or enabled flag ambiguous.
func validConfigKeys(d *json.Decoder) bool {
	return validJSONFields(d, true)
}

func validJSONFields(d *json.Decoder, allowEmpty bool) bool {
	tok, err := d.Token()
	if err != nil || tok == nil || (!allowEmpty && tok == "") {
		return false
	}
	switch tok {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			field, err := d.Token()
			key, ok := field.(string)
			if err != nil || !ok || !configField.MatchString(key) || seen[key] || !validJSONFields(d, allowEmpty) {
				return false
			}
			seen[key] = true
		}
	case json.Delim('['):
		for d.More() {
			if !validJSONFields(d, allowEmpty) {
				return false
			}
		}
	default:
		return true
	}
	_, err = d.Token()
	return err == nil
}

type capability struct {
	Method     string   `json:"method_id"`
	Mode       string   `json:"capture_mode"`
	Currencies []string `json:"currencies"`
	Minimum    int      `json:"minimum_minor"`
	Maximum    int      `json:"maximum_minor"`
}

func (c capability) accepts(currency string, amount int) bool {
	return amount >= c.Minimum && amount <= c.Maximum && slices.Contains(c.Currencies, currency)
}

type connectionInfo struct {
	scope.Pair
	ID             uuid.UUID    `json:"connection_id"`
	Provider       ProviderName `json:"provider"`
	Account        string       `json:"account_id"`
	Mode           string       `json:"mode"`
	Enabled        bool         `json:"enabled"`
	Capabilities   []capability `json:"capabilities"`
	Adopt          bool         `json:"adopt_existing,omitempty"`
	PartialRefunds bool         `json:"partial_refunds,omitempty"`
}

type connectionConfig struct {
	connectionInfo
	SimulatorURL string   `json:"simulator_url,omitempty"`
	KeyFile      string   `json:"key_file,omitempty"`
	WebhookFiles []string `json:"webhook_files,omitempty"`
}

type manifest struct {
	Revision    int64              `json:"revision"`
	Actor       uuid.UUID          `json:"actor_id"`
	Connections []connectionConfig `json:"connections"`
}

type connection struct {
	connectionInfo
	provider       PaymentProvider
	webhookSecrets []string
}

func (r *ProviderRegistry) resolve(pair scope.Pair, id uuid.UUID, account string, name ProviderName) (PaymentProvider, bool) {
	if id == uuid.Nil && account == "" && r.connections == nil {
		return r.ByName(name)
	}
	c := r.connections[id]
	if c == nil || c.Pair != pair || c.Account != account || c.Provider != name {
		return nil, false
	}
	return c.provider, true
}

// The database check fences an old replica after the new manifest commits.
// An already reserved attempt always uses its stored identity instead.
func (r *ProviderRegistry) selectConnection(ctx context.Context, tx pgx.Tx, op *operation) (*connection, error) {
	if r.connections == nil && !op.Valid() {
		return &connection{connectionInfo: connectionInfo{Provider: r.defaultName}}, nil
	}
	if op.Create == nil || !op.Valid() {
		return nil, errConnection
	}
	in := op.Create
	for _, o := range r.offers(op.Pair, in.Currency, in.AmountMinor) {
		if o.method.MethodID != in.MethodID || o.method.CaptureMode != in.CaptureMode {
			continue
		}
		c := o.connection
		if r.connections != nil {
			var revision int64
			err := tx.QueryRow(ctx, `SELECT revision FROM payments.connections WHERE id=$1 AND enabled FOR SHARE`, c.ID).Scan(&revision)
			if err != nil || revision != r.revision {
				return nil, errConnection
			}
		}
		if err := o.checkInstrument(ctx, tx, in.OwnerID, in.SavedInstrumentID, in.InstrumentToken); err != nil {
			return nil, err
		}
		return c, nil
	}
	// A currency or range could have just been enabled on another replica.
	if err := r.checkRevision(ctx, tx); err != nil {
		return nil, err
	}
	return nil, errInvalidRequest
}

// Only the deployment's read-only manifest may reference files. Never include
// their contents or paths in errors, logs, events or database snapshots.
func readCredential(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errConnection
	}
	b, err := os.ReadFile(path) // #nosec G304 -- restricted deployment manifest
	v := strings.TrimSpace(string(b))
	if err != nil || len(v) < 24 || len(v) > 4096 || strings.ContainsAny(v, " \t\n\r") {
		return "", errConnection
	}
	return v, nil
}

func (m *manifest) validate(pairs []scope.Pair) error {
	if m.Revision <= 0 || m.Actor == uuid.Nil || len(m.Connections) == 0 {
		return errConnection
	}
	type route struct {
		scope.Pair
		method, currency string
	}
	active := map[route]bool{}
	modes := map[scope.Pair]string{}
	seen := map[uuid.UUID]bool{}
	type merchant struct {
		scope.Pair
		provider      ProviderName
		mode, account string
	}
	accounts := map[merchant]bool{}
	adopted := map[scope.Pair]map[ProviderName]bool{}
	for _, c := range m.Connections {
		k := merchant{c.Pair, c.Provider, c.Mode, c.Account}
		if c.ID == uuid.Nil || !c.Valid() || !slices.Contains(pairs, c.Pair) || seen[c.ID] || !accountPattern.MatchString(c.Account) ||
			accounts[k] || (c.Mode != "test" && c.Mode != "live") || len(c.Capabilities) == 0 {
			return errConnection
		}
		accounts[k], seen[c.ID] = true, true
		if c.Provider == ProviderQRSimulator {
			if c.PartialRefunds || c.Mode != "test" || c.Adopt || !qrsim.LocalURL(c.SimulatorURL, "") {
				return errConnection
			}
		} else if c.SimulatorURL != "" {
			return errConnection
		}
		if c.Enabled {
			if v := modes[c.Pair]; v != "" && v != c.Mode {
				return errConnection
			}
			modes[c.Pair] = c.Mode
		}
		if c.Adopt {
			if adopted[c.Pair] == nil {
				adopted[c.Pair] = map[ProviderName]bool{}
			}
			if adopted[c.Pair][c.Provider] {
				return errConnection
			}
			adopted[c.Pair][c.Provider] = true
		}
		for _, cap := range c.Capabilities {
			if _, ok := adapterMethod(c.Provider, cap.Method, cap.Mode); !ok || cap.Minimum < 1 || cap.Maximum < cap.Minimum || cap.Maximum > 9007199254740991 || len(cap.Currencies) == 0 {
				return errConnection
			}
			for _, currency := range cap.Currencies {
				// A buyer selects a method, not a capture mode or account.
				key := route{c.Pair, cap.Method, currency}
				if !currencyCode.MatchString(currency) || (c.Enabled && active[key]) ||
					(c.Provider == ProviderQRSimulator && currency != "SGD" && currency != "EUR") {
					return errConnection
				}
				if c.Enabled {
					active[key] = true
				}
			}
		}
	}
	return nil
}

func loadConnections(ctx context.Context, path string, pairs []scope.Pair, api string) (*ProviderRegistry, *manifest, []byte, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- startup configuration only
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	var m manifest
	if err != nil || !validConfigKeys(json.NewDecoder(bytes.NewReader(b))) || d.Decode(&m) != nil || d.Decode(new(any)) != io.EOF || m.validate(pairs) != nil {
		return nil, nil, nil, errConnection
	}
	r := &ProviderRegistry{revision: m.Revision, connections: map[uuid.UUID]*connection{}}
	fingerprint := sha256.New()
	_, _ = fingerprint.Write(b)
	secrets := map[string]bool{}
	production := strings.EqualFold(strings.TrimSpace(os.Getenv("ENV")), "production")
	for _, cfg := range m.Connections {
		if cfg.Enabled && production && cfg.Mode != "live" {
			return nil, nil, nil, errConnection
		}
		c := &connection{connectionInfo: cfg.connectionInfo}
		switch cfg.Provider {
		case ProviderQRSimulator:
			if production || len(cfg.WebhookFiles) < 1 || len(cfg.WebhookFiles) > 2 {
				return nil, nil, nil, errConnection
			}
			key, err := readCredential(cfg.KeyFile)
			if err != nil {
				return nil, nil, nil, errConnection
			}
			c.provider, err = connectQR(ctx, cfg, key)
			if err != nil {
				return nil, nil, nil, errConnection
			}
			_, _ = fingerprint.Write([]byte("\x00" + key))
			for _, file := range cfg.WebhookFiles {
				v, err := readCredential(file)
				if err != nil || secrets[v] || !qrsim.ValidSecret(v) {
					return nil, nil, nil, errConnection
				}
				secrets[v] = true
				_, _ = fingerprint.Write([]byte("\x00" + v))
				c.webhookSecrets = append(c.webhookSecrets, v)
			}
		case ProviderMock:
			if cfg.Mode != "test" || cfg.KeyFile != "" || len(cfg.WebhookFiles) != 0 {
				return nil, nil, nil, errConnection
			}
			c.provider = &MockProvider{AuthorizeSuccessRate: 1, CaptureSuccessRate: 1, RefundSuccessRate: 1}
		case ProviderStripe:
			key, err := readCredential(cfg.KeyFile)
			if err != nil || !strings.HasPrefix(c.Account, "acct_") || (!strings.HasPrefix(key, "sk_"+cfg.Mode+"_") && !strings.HasPrefix(key, "rk_"+cfg.Mode+"_")) ||
				(cfg.Mode == "live" && (!production || api != "")) || len(cfg.WebhookFiles) < 1 || len(cfg.WebhookFiles) > 2 {
				return nil, nil, nil, errConnection
			}
			stripe := NewStripeProvider(key, api)
			if err := stripe.configure(); err != nil {
				return nil, nil, nil, errConnection
			}
			account, err := stripe.request(ctx, "/v1/account", nil, uuid.Nil, nil)
			if err != nil || account.ID != cfg.Account {
				return nil, nil, nil, errConnection
			}
			c.provider = stripe
			_, _ = fingerprint.Write([]byte("\x00" + key))
			for _, file := range cfg.WebhookFiles {
				v, err := readCredential(file)
				if err != nil || secrets[v] || !strings.HasPrefix(v, "whsec_") {
					return nil, nil, nil, errConnection
				}
				secrets[v] = true
				_, _ = fingerprint.Write([]byte("\x00" + v))
				c.webhookSecrets = append(c.webhookSecrets, v)
			}
		default:
			return nil, nil, nil, errConnection
		}
		r.connections[c.ID] = c
	}
	return r, &m, fingerprint.Sum(nil), nil
}

// A higher revision is necessary to change routes or rotate a credential.
// Reject missing historical connections even if disabled, so a refund never
// accidentally moves to a new account.
func (repo *Repository) ConfigureConnections(ctx context.Context, policy *scope.Policy, path string) (*ProviderRegistry, error) {
	if policy == nil {
		if path != "" {
			return nil, errConnection
		}
		return NewProviderRegistry()
	}
	if path == "" {
		return nil, errConnection
	}
	r, m, hash, err := loadConnections(ctx, path, policy.Pairs(), "")
	if err != nil {
		return nil, err
	}
	if err := repo.applyConnections(ctx, m, hash, r); err != nil {
		return nil, err
	}
	return r, nil
}

func (repo *Repository) applyConnections(ctx context.Context, m *manifest, hash []byte, reg *ProviderRegistry) error {
	snapshot, err := adoptionSnapshot(ctx, repo.db)
	if err != nil {
		return err
	}
	if err := reg.verifyAdoption(ctx, snapshot); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, repo.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE payments.connection_revisions IN EXCLUSIVE MODE"); err != nil {
			return err
		}
		var last int64
		var prior []byte
		err := tx.QueryRow(ctx, "SELECT revision,fingerprint FROM payments.connection_revisions ORDER BY revision DESC LIMIT 1").Scan(&last, &prior)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if last > m.Revision || (last == m.Revision && !bytes.Equal(hash, prior)) {
			return errConnection
		}
		if last < m.Revision {
			if last == 0 || len(snapshot) != 0 {
				if err := confirmAdoption(ctx, tx, snapshot); err != nil {
					return err
				}
			}
			routes := make([]connectionInfo, len(m.Connections))
			for i, c := range m.Connections {
				routes[i] = c.connectionInfo
			}
			if _, err := tx.Exec(ctx, `INSERT INTO payments.connection_revisions(revision,actor,fingerprint,routes) VALUES($1,$2,$3,$4)`, m.Revision, m.Actor, hash, routes); err != nil {
				return err
			}
			for _, c := range routes {
				tag, err := tx.Exec(ctx, `INSERT INTO payments.connections AS old(id,application_id,shop_id,provider_name,account_id,mode,enabled,revision)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled,revision=excluded.revision
      WHERE (old.application_id,old.shop_id,old.provider_name,old.account_id,old.mode)=
            (excluded.application_id,excluded.shop_id,excluded.provider_name,excluded.account_id,excluded.mode)`, c.ID, c.ApplicationID, c.ShopID, c.Provider, c.Account, c.Mode, c.Enabled, m.Revision)
				if err != nil || tag.RowsAffected() != 1 {
					return errConnection
				}
				if c.Adopt && len(snapshot) != 0 {
					if _, err = tx.Exec(ctx, `UPDATE payments.payments SET connection_id=$1,account_id=$2
       WHERE connection_id IS NULL AND application_id=$3 AND shop_id=$4 AND provider_name=$5`, c.ID, c.Account, c.ApplicationID, c.ShopID, c.Provider); err != nil {
						return err
					}
				}
			}
		}
		var incomplete bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM payments.connections WHERE revision<>$1)
     OR EXISTS(SELECT FROM payments.payments WHERE connection_id IS NULL)
     OR (SELECT count(*) FROM payments.connections)<>$2`, m.Revision, len(m.Connections)).Scan(&incomplete); err != nil {
			return err
		}
		if incomplete {
			return errConnection
		}
		return nil
	})
}
