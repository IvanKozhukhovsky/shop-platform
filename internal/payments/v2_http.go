package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

var visibleKey = regexp.MustCompile(`^[!-~]{1,255}$`)

// RegisterScopedRoutes replaces the legacy command routes. A connection
// manifest also replaces the shared Stripe endpoint and signing key.
func (h *Handler) RegisterScopedRoutes(r chi.Router, policy *scope.Policy) {
	if h.service != nil && h.service.registry != nil && h.service.registry.connections != nil {
		r.Post("/api/v2/payments/webhooks/stripe/{connection_id}", h.connectionWebhook)
		r.Post("/api/v2/payments/webhooks/qr_simulator/{connection_id}", h.qrWebhook)
	} else {
		r.Post("/api/v1/payments/webhooks/stripe", h.stripeWebhook)
	}
	const base = scope.Prefix + "/payments"
	for action, permission := range map[string]string{"setup": "setup", "confirm": "setup", "detach": "detach", "list": "read"} {
		r.Post(base+"/instruments/"+action, scope.Guard(policy, "payments.instruments."+permission, h.instrumentCommand(action)))
	}
	r.Post(base+"/methods", h.scoped(policy, "methods"))
	r.Post(base, h.scoped(policy, "create"))
	r.Get(base+"/{payment_id}", h.scoped(policy, "read"))
	r.Get(base+"/{payment_id}/refunds", h.scoped(policy, "refunds"))
	r.Post(base+"/{payment_id}/operations", h.scoped(policy, "operation"))
}

func (h *Handler) scoped(policy *scope.Policy, route string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		pair, err := scope.Parse(r)
		if err != nil {
			h.v2Error(w, errInvalidRequest)
			return
		}
		action := route
		var requested *refundRequest
		if route == "refunds" {
			action = "read"
		}
		if action == "operation" {
			var command struct {
				Operation string `json:"operation"`
				Amount    *int   `json:"amount_minor"`
				Currency  string `json:"currency"`
			}
			if !decodeV2(w, r, &command) || (command.Operation != capture && command.Operation != void && command.Operation != refund) {
				h.v2Error(w, errInvalidRequest)
				return
			}
			action = command.Operation
			if command.Amount != nil || command.Currency != "" {
				if action != refund || command.Amount == nil || !validAmount(*command.Amount, command.Currency) {
					h.v2Error(w, errInvalidRequest)
					return
				}
				requested = &refundRequest{Amount: *command.Amount, Currency: command.Currency}
			}
		}
		if code := policy.Check(r, pair, "payments."+action); code != 0 {
			w.WriteHeader(code)
			return
		}
		if route == "methods" {
			var query paymentv2.MethodQuery
			if !decodeV2(w, r, &query) {
				h.v2Error(w, errInvalidRequest)
				return
			}
			if query.SavedInstrumentID != uuid.Nil {
				if code := policy.Check(r, pair, "payments.instruments.use"); code != 0 {
					w.WriteHeader(code)
					return
				}
			}
			methods, err := h.service.methods(r.Context(), pair, query)
			if err != nil {
				h.v2Error(w, err)
				return
			}
			h.respond(w, http.StatusOK, methods)
			return
		}
		var id uuid.UUID
		if route != "create" {
			raw := chi.URLParam(r, "payment_id")
			id, err = uuid.Parse(raw)
			if err != nil || len(raw) != 36 || id == uuid.Nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
		}
		if route == "refunds" {
			report, err := h.service.repo.refundSummary(r.Context(), pair, id)
			if err != nil {
				h.v2Error(w, err)
				return
			}
			h.respond(w, http.StatusOK, report)
			return
		}
		if route == "read" {
			state, err := h.service.repo.snapshot(r.Context(), pair, id)
			if err != nil {
				h.v2Error(w, err)
				return
			}
			h.respond(w, http.StatusOK, state)
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if len(r.Header.Values("Idempotency-Key")) != 1 || !visibleKey.MatchString(key) {
			h.v2Error(w, errInvalidRequest)
			return
		}
		op := &operation{Pair: pair, Kind: action, Key: key, PaymentID: id, requested: requested}
		if route == "create" {
			in := new(paymentv2.Create)
			if !decodeV2(w, r, in) {
				h.v2Error(w, errInvalidRequest)
				return
			}
			if in.SavedInstrumentID != uuid.Nil {
				if code := policy.Check(r, pair, "payments.instruments.use"); code != 0 {
					w.WriteHeader(code)
					return
				}
			}
			op.Kind, op.PaymentID, op.Create = authorize, in.PaymentID, in
		}
		if err := h.service.executeV2(r.Context(), op); err != nil {
			h.v2Error(w, err)
			return
		}
		h.respond(w, op.Code, op.V2)
	}
}

func decodeV2(w http.ResponseWriter, r *http.Request, dst any) bool {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
	// Optional fields are omitted on the wire. Explicit nulls or empty
	// strings must not turn validation of a selection into discovery.
	if err != nil || !utf8.Valid(raw) || !validJSONFields(json.NewDecoder(bytes.NewReader(raw)), false) {
		return false
	}
	// UUID fields are canonical strings. Reject explicit zeroes and aliases
	// which would otherwise turn a saved selection into an ordinary charge.
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	for _, name := range []string{"owner_id", "saved_instrument_id", "setup_id"} {
		if value, ok := fields[name]; ok {
			var id uuid.UUID
			if json.Unmarshal(value, &id) != nil || id == uuid.Nil || string(value) != `"`+id.String()+`"` {
				return false
			}
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst) == nil && decoder.Decode(new(any)) == io.EOF
}

// The selected adapter validates its instrument and mode when reserving the
// attempt. A replay is always bound to the originally reserved connection.
func validCreate(c *paymentv2.Create) bool {
	return c != nil && c.PaymentID != uuid.Nil && strings.TrimSpace(c.ExternalOrderID) != "" &&
		utf8.RuneCountInString(c.ExternalOrderID) <= 128 && !strings.ContainsRune(c.ExternalOrderID, 0) &&
		validAmount(c.AmountMinor, c.Currency) && paymentv2.ValidMethodID(c.MethodID) &&
		validSelection(c.MethodID, c.OwnerID, c.SavedInstrumentID, c.InstrumentToken) &&
		(c.CaptureMode == "manual" || c.CaptureMode == "automatic") && paymentv2.ValidInstrumentToken(c.InstrumentToken)
}

func (s *Service) executeV2(ctx context.Context, op *operation) error {
	if !op.Valid() || (op.Kind == authorize && (!validCreate(op.Create) || op.Create.PaymentID != op.PaymentID)) {
		return errInvalidRequest
	}
	// A foreign active lease must not affect either the status or the
	// response time for a command targeting an inaccessible attempt.
	if op.Kind != authorize {
		var owned bool
		if err := s.repo.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM payments.payments WHERE id=$1
            AND application_id=$2 AND shop_id=$3)`, op.PaymentID, op.ApplicationID, op.ShopID).Scan(&owned); err != nil {
			return err
		}
		if !owned {
			return ErrPaymentNotFound
		}
	}
	// Fingerprint the typed request, including command, target and instrument.
	canonical, err := json.Marshal(struct {
		Command string
		ID      uuid.UUID
		Create  *paymentv2.Create
		Refund  *refundRequest `json:",omitempty"`
	}{op.Kind, op.PaymentID, op.Create, op.requested})
	if err != nil {
		return err
	}
	op.Hash = idempotency.HashKey(string(canonical))
	var req *AuthorizeRequest
	if c := op.Create; c != nil {
		orderID, err := uuid.Parse(c.ExternalOrderID)
		if err != nil || orderID == uuid.Nil {
			orderID = uuid.New()
		}
		req = &AuthorizeRequest{PaymentID: c.PaymentID, OrderID: orderID, AmountCents: c.AmountMinor,
			Currency: c.Currency, PaymentMethod: c.InstrumentToken}
	}
	return s.perform(ctx, op, req)
}

func (h *Handler) v2Error(w http.ResponseWriter, err error) {
	status, code := http.StatusServiceUnavailable, "outcome_unknown"
	var conflict *stateConflict
	switch {
	case errors.Is(err, ErrPaymentNotFound):
		w.WriteHeader(http.StatusNotFound)
		return
	case errors.Is(err, errInvalidRequest), errors.Is(err, ErrPaymentMethodRequired):
		status, code = http.StatusBadRequest, "invalid_request"
	case errors.Is(err, errKeyExpired):
		status, code = http.StatusConflict, "key_expired"
	case errors.Is(err, errRefundBalance):
		status, code = http.StatusConflict, "insufficient_refundable_balance"
	case errors.Is(err, errConflict):
		status, code = http.StatusConflict, "key_conflict"
	case errors.As(err, &conflict), errors.Is(err, errInstrumentState):
		status, code = http.StatusConflict, "invalid_state"
	}
	h.respond(w, status, map[string]string{"code": code})
}
