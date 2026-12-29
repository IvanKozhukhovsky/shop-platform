package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

const instrumentsPath = "/payments/instruments/"

// RegisterScopedInstruments exposes four fixed commands. Only the gateway
// supplies owner_id to Payments, from a verified JWT and a store membership.
func RegisterScopedInstruments(r chi.Router, cfg *Config, log *zap.Logger) {
	if cfg.InstrumentsAccess == nil {
		return
	}
	client := &http.Client{
		Timeout:       12 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	for op, permission := range map[string]string{"setup": "setup", "confirm": "setup", "list": "read", "detach": "detach"} {
		r.Post(scope.Prefix+instrumentsPath+op, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "private, no-store")
			owner, ok := r.Context().Value(subjectKey{}).(uuid.UUID)
			if !ok || owner == uuid.Nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			pair, err := scope.Parse(r)
			if err != nil || r.URL.RawQuery != "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			token, ok := cfg.InstrumentsAccess.UserToken(pair, "payments.instruments."+permission, owner)
			if !ok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			body := instrumentBody(w, r, op, owner)
			if body == nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			request, err := http.NewRequestWithContext(r.Context(), http.MethodPost, cfg.Services.Payments, body)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			request.URL.Path = strings.TrimRight(request.URL.Path, "/") + pair.Path() + instrumentsPath + op
			request.URL.RawPath = ""
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+token)
			if op == "setup" {
				request.Header.Set("Idempotency-Key", r.Header.Get("Idempotency-Key"))
			}
			res, err := client.Do(request)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			defer common.CloseAndLog(res.Body, log, "instrument response")
			code, data := instrumentResponse(res, op)
			if data == nil {
				w.WriteHeader(code)
				return
			}
			if err := common.EncodeJSON(w, code, data); err != nil {
				log.Warn("failed to write instrument response")
			}
		})
	}
}

func instrumentBody(w http.ResponseWriter, r *http.Request, op string, owner uuid.UUID) io.Reader {
	var currency string
	var consent bool
	var rawID string
	fields := map[string]any{}
	switch op {
	case "setup":
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 || !attemptKey.MatchString(keys[0]) {
			return nil
		}
		fields["currency"], fields["consent"] = &currency, &consent
	case "confirm":
		fields["setup_id"] = &rawID
	case "detach":
		fields["saved_instrument_id"] = &rawID
	}
	// Reject aliases, duplicate consent, extraneous credentials and owner_id.
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	if start, err := d.Token(); err != nil || start != json.Delim('{') {
		return nil
	}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return nil
		}
		delete(fields, name)
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') || len(fields) > 0 || d.Decode(new(any)) != io.EOF {
		return nil
	}
	var dto any
	var id uuid.UUID
	if op == "confirm" || op == "detach" {
		parsed, err := uuid.Parse(rawID)
		if err != nil || parsed == uuid.Nil || rawID != parsed.String() {
			return nil
		}
		id = parsed
	}
	switch {
	case op == "setup" && consent && quoteCurrency.MatchString(currency):
		dto = paymentv2.SetupInstrumentRequest{OwnerID: owner, Currency: currency, Consent: consent}
	case op == "list":
		dto = paymentv2.ListInstrumentsRequest{OwnerID: owner}
	case op == "confirm":
		dto = paymentv2.ConfirmInstrumentRequest{OwnerID: owner, SetupID: id}
	case op == "detach":
		dto = paymentv2.DetachInstrumentRequest{OwnerID: owner, SavedInstrumentID: id}
	default:
		return nil
	}
	raw, err := json.Marshal(dto)
	if err != nil {
		return nil
	}
	return bytes.NewReader(raw)
}

var lastFour = regexp.MustCompile(`^[0-9]{4}$`)
var instrumentBrand = regexp.MustCompile(`^[a-zA-Z][a-zA-Z _-]{0,31}$`)

func validCard(card paymentv2.SavedInstrument) bool {
	return card.SavedInstrumentID != uuid.Nil && instrumentBrand.MatchString(card.Brand) && lastFour.MatchString(card.Last4) &&
		card.ExpMonth >= 1 && card.ExpMonth <= 12 && card.ExpYear >= 2000 && card.ExpYear <= 9999
}

// Re-encode only display fields. A client secret may appear only on setup.
func instrumentResponse(res *http.Response, op string) (int, any) {
	code := res.StatusCode
	if (code >= 400 && code < 600) || (op == "detach" && (code == http.StatusNoContent || code == http.StatusAccepted)) {
		return code, nil
	}
	if code != http.StatusOK {
		return http.StatusBadGateway, nil
	}
	const limit = 64 << 10
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(data) > limit {
		return http.StatusBadGateway, nil
	}
	switch op {
	case "setup":
		var out paymentv2.SetupInstrumentResponse
		if json.Unmarshal(data, &out) == nil && out.SetupID != uuid.Nil && out.ClientSecret != "" && out.ExpiresAt.After(time.Now()) {
			return code, out
		}
	case "confirm":
		var out paymentv2.SavedInstrument
		if json.Unmarshal(data, &out) == nil && validCard(out) {
			return code, out
		}
	case "list":
		var out paymentv2.SavedInstruments
		if json.Unmarshal(data, &out) == nil && out.Instruments != nil {
			for _, card := range out.Instruments {
				if !validCard(card) {
					return http.StatusBadGateway, nil
				}
			}
			return code, out
		}
	}
	return http.StatusBadGateway, nil
}
