package gateway

import (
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

const paymentMethodsPath = "/payment-methods"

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
	if permission == "orders.create" {
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		return h.call(r, http.MethodPost, path+suffix, token, want, r.Body)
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
	status, body := h.call(r, http.MethodGet, path, readToken, want, nil)
	if permission == "orders.read" || status != http.StatusOK {
		return status, body
	}
	// The gateway checked the read result. Orders rechecks ownership under
	// its row lock before changing state.
	return h.call(r, http.MethodPost, path+"/cancel", token, want, nil)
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
	if method == http.MethodPost && want.ID != uuid.Nil {
		if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent {
			return resp.StatusCode, nil
		}
		return http.StatusBadGateway, nil
	}
	isQuote := strings.HasSuffix(path, paymentMethodsPath)
	expected := http.StatusOK
	if method == http.MethodPost && !isQuote {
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
