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

type scopedOrders struct {
	base   string
	access *scope.Policy
	client *http.Client
	log    *zap.Logger
}

const (
	paymentMethodsPath  = "/payment-methods"
	paymentAttemptsPath = "/payment-attempts"
)

var attemptKey = regexp.MustCompile(`^[!-~]{1,255}$`)

// RegisterScopedOrders exposes buyer actions only. Payments commands remain
// internal, and no wildcard route can forward a caller-selected service path.
func RegisterScopedOrders(r chi.Router, cfg *Config, log *zap.Logger) {
	h := &scopedOrders{
		base: cfg.Services.Orders, access: cfg.OrdersAccess, log: log,
		client: &http.Client{
			Timeout:       12 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	const path = scope.Prefix + "/orders"
	r.Post(path, h.handle("orders.create", ""))
	r.Post(path+paymentMethodsPath, h.handle("orders.create", paymentMethodsPath))
	r.Post(path+"/{id}"+paymentAttemptsPath, h.handle("orders.create", paymentAttemptsPath))
	r.Get(path+"/{id}", h.handle("orders.read", ""))
	r.Post(path+"/{id}/cancel", h.handle("orders.cancel", ""))
}

type orderIdentity struct {
	scope.Pair
	ID     uuid.UUID `json:"id"`
	UserID uuid.UUID `json:"user_id"`
}

func (h *scopedOrders) handle(permission, suffix string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		status, body := h.authorizeAndCall(w, r, permission, suffix)
		if status == http.StatusNoContent || status == http.StatusAccepted {
			w.WriteHeader(status)
			return
		}
		var err error
		if status >= 400 {
			// Never relay an unchecked upstream body (including error details).
			err = common.EncodeJSON(w, status, map[string]string{"error": http.StatusText(status)})
		} else {
			err = common.WriteJSONBytes(w, status, body)
		}
		if err != nil {
			h.log.Warn("failed to write order response", zap.Error(err))
		}
	}
}

func (h *scopedOrders) authorizeAndCall(w http.ResponseWriter, r *http.Request, permission, suffix string) (int, []byte) {
	user, ok := r.Context().Value(subjectKey{}).(uuid.UUID)
	if !ok || user == uuid.Nil {
		return http.StatusUnauthorized, nil
	}
	pair, err := scope.Parse(r)
	if err != nil {
		return http.StatusBadRequest, nil
	}
	token, ok := h.access.UserToken(pair, permission, user)
	if !ok {
		return http.StatusForbidden, nil
	}
	want := orderIdentity{Pair: pair, UserID: user}
	path := pair.Path() + "/orders"
	if suffix == paymentMethodsPath {
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		var quote struct {
			OrderID uuid.UUID `json:"order_id"`
		}
		if err != nil || json.Unmarshal(data, &quote) != nil {
			return http.StatusBadRequest, nil
		}
		if quote.OrderID != uuid.Nil {
			// The retry quote discloses the original order amount. Orders
			// verifies its owner and reservation before listing the methods.
			if _, ok := h.access.UserToken(pair, "orders.read", user); !ok {
				return http.StatusForbidden, nil
			}
		}
		return h.call(r, http.MethodPost, path+suffix, token, want, bytes.NewReader(data))
	}
	if permission == "orders.create" && suffix == "" {
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		return h.call(r, http.MethodPost, path, token, want, r.Body)
	}

	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil || id == uuid.Nil {
		return http.StatusBadRequest, nil
	}
	want.ID = id
	path += "/" + id.String()
	readToken, ok := h.access.UserToken(pair, "orders.read", user)
	if !ok {
		return http.StatusForbidden, nil
	}
	var attempt io.Reader
	if suffix == paymentAttemptsPath {
		attempt = decodeAttempt(w, r)
		if attempt == nil {
			return http.StatusBadRequest, nil
		}
	}
	status, body := h.call(r, http.MethodGet, path, readToken, want, nil)
	if permission == "orders.read" || status != http.StatusOK {
		return status, body
	}
	// The gateway checked the read result. Orders rechecks ownership under
	// its row lock before changing state.
	if suffix == paymentAttemptsPath {
		return h.call(r, http.MethodPost, path+suffix, token, want, attempt)
	}
	return h.call(r, http.MethodPost, path+"/cancel", token, want, nil)
}

func decodeAttempt(w http.ResponseWriter, r *http.Request) io.Reader {
	var input struct {
		MethodID string    `json:"method_id"`
		Token    string    `json:"instrument_token,omitempty"`
		SavedID  uuid.UUID `json:"saved_instrument_id,omitzero"`
	}
	keys := r.Header.Values("Idempotency-Key")
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
	if err != nil || !paymentv2.ValidSelectionJSON(data) {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if len(keys) != 1 || !attemptKey.MatchString(keys[0]) || d.Decode(&input) != nil || d.Decode(new(any)) != io.EOF ||
		!paymentv2.ValidMethodID(input.MethodID) || !paymentv2.ValidInstrumentToken(input.Token) ||
		(input.SavedID != uuid.Nil && (input.MethodID != "card" || input.Token != "")) {
		return nil
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil
	}
	return bytes.NewReader(raw)
}

func (h *scopedOrders) call(r *http.Request, method, path, token string, want orderIdentity, body io.Reader) (int, []byte) {
	req, err := http.NewRequestWithContext(r.Context(), method, h.base, body)
	if err != nil {
		return http.StatusBadGateway, nil
	}
	// Only parsed UUIDs enter path, and the origin always comes from config.
	req.URL.Path = strings.TrimRight(req.URL.Path, "/") + path
	req.URL.RawPath = ""
	for _, name := range []string{"Content-Type", "Idempotency-Key", "X-Request-ID", "trace_id"} {
		if method == http.MethodGet && name == "Idempotency-Key" {
			continue
		}
		for _, value := range r.Header.Values(name) {
			req.Header.Add(name, value)
		}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-User-ID", want.UserID.String())
	resp, err := h.client.Do(req)
	if err != nil {
		return http.StatusBadGateway, nil
	}
	defer common.CloseAndLog(resp.Body, h.log, "orders response")
	if resp.StatusCode >= 400 && resp.StatusCode < 600 {
		return resp.StatusCode, nil
	}
	if method == http.MethodPost && strings.HasSuffix(path, "/cancel") {
		if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent {
			return resp.StatusCode, nil
		}
		return http.StatusBadGateway, nil
	}
	isQuote := strings.HasSuffix(path, paymentMethodsPath)
	expected := http.StatusOK
	if method == http.MethodPost && !isQuote && want.ID == uuid.Nil {
		expected = http.StatusCreated
	}
	if resp.StatusCode != expected {
		return http.StatusBadGateway, nil
	}
	const maxResponse = 2 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(data) > maxResponse {
		return http.StatusBadGateway, nil
	}
	if isQuote {
		return checkedMethods(data, want.Pair)
	}
	var got orderIdentity
	if json.Unmarshal(data, &got) != nil || got.ID == uuid.Nil {
		return http.StatusBadGateway, nil
	}
	if got.Pair != want.Pair || got.UserID != want.UserID || (want.ID != uuid.Nil && got.ID != want.ID) {
		return http.StatusNotFound, nil
	}
	return resp.StatusCode, data
}

var quoteCurrency = regexp.MustCompile(`^[A-Z]{3}$`)

// The quote precedes the order and has no owner ID. Check the store and
// serialize only the public fields, never provider or account details.
func checkedMethods(data []byte, pair scope.Pair) (int, []byte) {
	var quote paymentv2.Methods
	if json.Unmarshal(data, &quote) != nil || quote.Pair != pair || !quoteCurrency.MatchString(quote.Currency) ||
		quote.AmountMinor < 1 || quote.AmountMinor > 9007199254740991 || quote.Methods == nil {
		return http.StatusBadGateway, nil
	}
	seen := make(map[string]bool, len(quote.Methods))
	for _, m := range quote.Methods {
		if !paymentv2.ValidMethodID(m.MethodID) || seen[m.MethodID] || (m.CaptureMode != "manual" && m.CaptureMode != "automatic") {
			return http.StatusBadGateway, nil
		}
		seen[m.MethodID] = true
	}
	body, err := json.Marshal(quote)
	if err != nil {
		return http.StatusBadGateway, nil
	}
	return http.StatusOK, body
}
