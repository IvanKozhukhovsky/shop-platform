package scope

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/google/uuid"
)

type grant struct {
	Pair
	actorID     uuid.UUID
	tokens      []string
	permissions []string
	users       []uuid.UUID
}

type Policy struct {
	grants []grant
	pairs  []Pair
}

var (
	errPolicy         = errors.New("invalid service access policy")
	tokenPattern      = regexp.MustCompile(`^[a-zA-Z0-9._~+/-]{32,}=*$`)
	permissionPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$`)
)

// UnmarshalJSON rejects duplicate and unknown fields, including case variants.
// Never include the offending JSON or credentials in an error.
func (g *grant) UnmarshalJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return errPolicy
	}
	fields := map[string]any{
		"application_id": &g.ApplicationID, "shop_id": &g.ShopID,
		"tokens": &g.tokens, "permissions": &g.permissions, "users": &g.users,
		"actor_id": &g.actorID,
	}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return errPolicy
		}
		delete(fields, name)
	}
	if !g.Valid() || len(g.tokens) == 0 || len(g.permissions) == 0 || slices.Contains(g.users, uuid.Nil) {
		return errPolicy
	}
	if fields["actor_id"] == nil && (g.actorID == uuid.Nil || fields["users"] == nil) {
		return errPolicy
	}
	for _, permission := range g.permissions {
		if !permissionPattern.MatchString(permission) {
			return errPolicy
		}
	}
	return nil
}

// Load selects legacy mode only when no path was configured. A missing, empty
// or malformed file must never silently restore the shared v1 credentials.
func Load(path string) (*Policy, error) {
	return load(path, false)
}

func load(path string, operators bool) (*Policy, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path) // #nosec G304 -- deployment-managed secret file, not request data.
	if err != nil {
		return nil, errors.New("cannot read service access policy")
	}
	p := &Policy{}
	if json.Unmarshal(raw, &p.grants) != nil || len(p.grants) == 0 {
		return nil, errPolicy
	}
	apps := make(map[string]uuid.UUID)
	seen := make(map[Pair]map[string]bool)
	for _, g := range p.grants {
		if operators != (g.actorID != uuid.Nil) {
			return nil, errPolicy
		}
		if seen[g.Pair] == nil {
			seen[g.Pair] = make(map[string]bool)
			p.pairs = append(p.pairs, g.Pair)
		}
		for _, token := range g.tokens {
			app, exists := apps[token]
			if !tokenPattern.MatchString(token) || seen[g.Pair][token] || (exists && app != g.ApplicationID) {
				return nil, errPolicy
			}
			apps[token] = g.ApplicationID
			seen[g.Pair][token] = true
		}
	}
	return p, nil
}

// LoadOperators restricts each support identity to existing application/shop
// pairs. Service and operator credentials must never overlap, even in rotation.
func LoadOperators(path string, services *Policy) (*Policy, error) {
	operators, err := load(path, true)
	if err != nil || operators == nil {
		return nil, err
	}
	if services == nil {
		return nil, errors.New("operator access requires a v2 service policy")
	}
	owners := make(map[string]uuid.UUID)
	for _, g := range services.grants {
		for _, token := range g.tokens {
			owners[token] = uuid.Nil
		}
	}
	for _, g := range operators.grants {
		if !slices.Contains(services.pairs, g.Pair) {
			return nil, errPolicy
		}
		for _, permission := range g.permissions {
			switch permission {
			case "support.read", "support.reconcile", "support.redeliver":
			default:
				return nil, errPolicy
			}
		}
		for _, token := range g.tokens {
			if owner, ok := owners[token]; ok && owner != g.actorID {
				return nil, errPolicy
			}
			owners[token] = g.actorID
		}
	}
	return operators, nil
}

// Check distinguishes invalid identities from authenticated services without
// the requested permission. Caller-supplied headers cannot select a grant.
func (p *Policy) Check(r *http.Request, pair Pair, permission string) int {
	_, code := p.authorize(r, pair, permission)
	return code
}

// Operator resolves the audit identity from the very same grant used for
// authorization. A service token has no actor and cannot authorize support.
func (p *Policy) Operator(r *http.Request, pair Pair, permission string) (uuid.UUID, int) {
	actor, code := p.authorize(r, pair, permission)
	if code == 0 && actor == uuid.Nil {
		return uuid.Nil, http.StatusForbidden
	}
	return actor, code
}

func (p *Policy) authorize(r *http.Request, pair Pair, permission string) (uuid.UUID, int) {
	if p == nil || len(r.Header.Values("Authorization")) != 1 {
		return uuid.Nil, http.StatusUnauthorized
	}
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return uuid.Nil, http.StatusUnauthorized
	}
	status := http.StatusUnauthorized
	for _, g := range p.grants {
		for _, secret := range g.tokens {
			if subtle.ConstantTimeCompare([]byte(secret), []byte(token)) == 1 {
				if g.Pair == pair && slices.Contains(g.permissions, permission) {
					return g.actorID, 0
				}
				status = http.StatusForbidden
			}
		}
	}
	return uuid.Nil, status
}

// Token returns only the current outbound credential. Receivers accept the
// remaining credentials during a rolling rotation.
func (p *Policy) Token(pair Pair, permission string) (string, bool) {
	return p.token(pair, permission, uuid.Nil, "")
}

// TokenWith requires both capabilities on a single outbound credential.
func (p *Policy) TokenWith(pair Pair, permission, extra string) (string, bool) {
	if extra == "" {
		return "", false
	}
	return p.token(pair, permission, uuid.Nil, extra)
}

// UserToken checks JWT subject membership and permission on the same grant.
func (p *Policy) UserToken(pair Pair, permission string, user uuid.UUID) (string, bool) {
	if user == uuid.Nil {
		return "", false
	}
	return p.token(pair, permission, user, "")
}

func (p *Policy) token(pair Pair, permission string, user uuid.UUID, extra string) (string, bool) {
	if p != nil {
		for _, g := range p.grants {
			if g.Pair == pair && slices.Contains(g.permissions, permission) && (user == uuid.Nil || slices.Contains(g.users, user)) &&
				(extra == "" || slices.Contains(g.permissions, extra)) {
				return g.tokens[0], true
			}
		}
	}
	return "", false
}

func (p *Policy) Pairs() []Pair {
	if p == nil {
		return nil
	}
	return slices.Clone(p.pairs)
}

// RequireUsers validates that every gateway grant names permitted JWT subjects.
func (p *Policy) RequireUsers() error {
	for _, g := range p.grants {
		if len(g.users) == 0 {
			return errors.New("missing users on a gateway access grant")
		}
	}
	return nil
}
