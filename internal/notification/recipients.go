package notification

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"shop-platform/internal/common/scope"
)

// Recipients is immutable after startup. Only deployment-managed files can
// assign webhook targets. A pair with an explicit empty list opts out.
type Recipients struct {
	pairs []scope.Pair
	urls  map[scope.Pair][]string
}

type route struct {
	scope.Pair
	urls []string
}

var errRecipients = errors.New("invalid notification recipients configuration")

func (r *route) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if start, err := d.Token(); err != nil || start != json.Delim('{') {
		return errRecipients
	}
	fields := map[string]any{
		"application_id": &r.ApplicationID, "shop_id": &r.ShopID, "webhook_urls": &r.urls,
	}
	for d.More() {
		field, err := d.Token()
		name, ok := field.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return errRecipients
		}
		delete(fields, name)
	}
	if !r.Valid() || r.urls == nil || len(fields) != 0 {
		return errRecipients
	}
	return nil
}

func LoadRecipients(path string) (*Recipients, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(filepath.Clean(path))
	var routes []route
	if err != nil || json.Unmarshal(raw, &routes) != nil || len(routes) == 0 {
		return nil, errRecipients
	}
	r := &Recipients{urls: make(map[scope.Pair][]string)}
	seen := make(map[string]bool)
	for _, route := range routes {
		if _, exists := r.urls[route.Pair]; exists {
			return nil, errRecipients
		}
		for _, target := range route.urls {
			u, err := url.Parse(target)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
				strings.ContainsAny(target, "?#") || len(target) > 2048 {
				return nil, errRecipients
			}
			u.Host = strings.TrimSuffix(strings.ToLower(u.Host), ":443")
			if u.Path == "" {
				u.Path = "/"
			}
			u.RawPath = ""
			key := u.String()
			if seen[key] {
				return nil, errRecipients
			}
			seen[key] = true
		}
		r.urls[route.Pair] = route.urls
		r.pairs = append(r.pairs, route.Pair)
	}
	return r, nil
}
