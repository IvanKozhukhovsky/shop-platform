package payments

import (
	"errors"
	"io"
	"net/http"
	"net/url"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

// RegisterSupportRoutes is available only on the internal Payments v2 router.
// Each action has its own permission and the audit identity comes from the
// operator credential, never from a header, path or request parameter.
func (h *Handler) RegisterSupportRoutes(r chi.Router, policy *scope.Policy) {
	if policy == nil {
		return
	}
	const base = scope.Prefix + "/support/payments"
	r.Get(base, h.support(policy, "support.read"))
	r.Post(base+"/{payment_id}/reconcile", h.support(policy, "support.reconcile"))
	r.Post(base+"/{payment_id}/redeliver", h.support(policy, "support.redeliver"))
}

func (h *Handler) support(policy *scope.Policy, permission string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		pair, err := scope.Parse(r)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		actor, code := policy.Operator(r, pair, permission)
		if code != 0 {
			w.WriteHeader(code)
			return
		}
		// Also reject non-empty chunked requests with no Content-Length.
		var first [1]byte
		if _, err := io.ReadFull(r.Body, first[:]); err != io.EOF {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var result any
		if permission == "support.read" {
			filter, ok := supportQuery(r.URL.RawQuery)
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			result, err = h.service.supportReport(r.Context(), pair, actor, filter.provider, filter.paymentID, filter.after)
		} else {
			id, ok := supportID(chi.URLParam(r, "payment_id"))
			if !ok || r.URL.RawQuery != "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			switch permission {
			case "support.reconcile":
				result, err = h.service.supportReconcile(r.Context(), pair, actor, id)
			case "support.redeliver":
				var status string
				status, err = h.service.supportRedeliver(r.Context(), pair, actor, id)
				result = map[string]string{"result": status}
			default:
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		if err != nil {
			w.WriteHeader(supportErrorStatus(err))
			return
		}
		h.respond(w, http.StatusOK, result)
	}
}

func supportErrorStatus(err error) int {
	switch {
	case errors.Is(err, errInvalidRequest):
		return http.StatusBadRequest
	case errors.Is(err, ErrPaymentNotFound):
		return http.StatusNotFound
	case errors.Is(err, errConflict):
		return http.StatusConflict
	default:
		return http.StatusServiceUnavailable
	}
}

func supportID(value string) (uuid.UUID, bool) {
	id, err := uuid.Parse(value)
	return id, len(value) == 36 && err == nil && id != uuid.Nil
}

type supportFilter struct {
	provider         string
	paymentID, after uuid.UUID
}

func supportQuery(raw string) (supportFilter, bool) {
	var filter supportFilter
	values, err := url.ParseQuery(raw)
	if err != nil {
		return filter, false
	}
	for name, list := range values {
		if len(list) != 1 {
			return filter, false
		}
		var ok bool
		switch name {
		case "provider":
			filter.provider = list[0]
			ok = filter.provider == "stripe" || filter.provider == "mock" || filter.provider == string(ProviderQRSimulator)
		case "payment_id":
			filter.paymentID, ok = supportID(list[0])
		case "after":
			filter.after, ok = supportID(list[0])
		default:
			return filter, false
		}
		if !ok {
			return filter, false
		}
	}
	return filter, true
}
