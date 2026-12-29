package payments

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common"
)

type Handler struct {
	service       *Service
	logger        *zap.Logger
	token         string
	webhookSecret string
}

func NewHandler(service *Service, logger *zap.Logger, token, webhookSecret string) *Handler {
	return &Handler{service: service, logger: logger, token: token, webhookSecret: webhookSecret}
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post("/api/v1/payments/webhooks/stripe", h.stripeWebhook)
	r.Group(func(r chi.Router) {
		r.Use(h.requireService)
		for _, kind := range []string{authorize, capture, refund, void} {
			r.Post("/api/v1/payments/"+kind, h.command(kind))
		}
		r.Get("/api/v1/payments/{id}", h.status)
	})
}

func (h *Handler) requireService(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if h.token == "" || len(r.Header.Values("X-Service-Token")) != 1 || subtle.ConstantTimeCompare([]byte(h.token), []byte(r.Header.Get("X-Service-Token"))) != 1 {
			h.respond(w, http.StatusUnauthorized, ErrorResponse{Error: "service authentication required"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		h.failure(w, errInvalidRequest)
		return
	}
	p, err := h.service.repo.GetPaymentByID(r.Context(), id)
	if err != nil {
		h.failure(w, err)
		return
	}
	h.respond(w, http.StatusOK, responseFor(p))
}

func (h *Handler) command(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() { h.service.metrics.RecordLatency(time.Since(start)) }()
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
		decoder.DisallowUnknownFields()
		var auth AuthorizeRequest
		var byID CaptureRequest
		var input any = &byID
		if kind == authorize {
			input = &auth
		}
		if decoder.Decode(input) != nil || decoder.Decode(new(any)) != io.EOF {
			h.failure(w, errInvalidRequest)
			return
		}
		if len(r.Header.Values("Idempotency-Key")) != 1 {
			h.failure(w, errInvalidRequest)
			return
		}
		key := r.Header.Get("Idempotency-Key")
		var resp *PaymentResponse
		var err error
		switch kind {
		case authorize:
			h.service.metrics.RecordAuthorize()
			resp, err = h.service.Authorize(r.Context(), &auth, key)
		case capture:
			h.service.metrics.RecordCapture()
			resp, err = h.service.Capture(r.Context(), &byID, key)
		case refund:
			h.service.metrics.RecordRefund()
			resp, err = h.service.Refund(r.Context(), &byID, key)
		case void:
			resp, err = h.service.Void(r.Context(), &byID, key)
		}
		if err != nil {
			h.failure(w, err)
			return
		}
		code := http.StatusOK
		if pending(resp.Status) {
			code = http.StatusAccepted
		}
		h.respond(w, code, resp)
	}
}

func (h *Handler) failure(w http.ResponseWriter, err error) {
	var conflict *stateConflict
	switch {
	case errors.Is(err, errInvalidRequest), errors.Is(err, ErrPaymentMethodRequired):
		h.respond(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
	case errors.Is(err, ErrPaymentNotFound):
		h.respond(w, http.StatusNotFound, ErrorResponse{Error: err.Error()})
	case errors.Is(err, ErrPaymentAuthorizationFailed), errors.Is(err, ErrPaymentCaptureFailed), errors.Is(err, ErrPaymentRefundFailed):
		h.respond(w, http.StatusPaymentRequired, ErrorResponse{Error: err.Error()})
	case errors.As(err, &conflict):
		h.respond(w, http.StatusConflict, ErrorResponse{Error: err.Error(), Status: conflict.Status})
	case errors.Is(err, errConflict), errors.Is(err, errBusy):
		h.respond(w, http.StatusConflict, ErrorResponse{Error: err.Error()})
	default:
		h.logger.Error("payment operation unresolved", zap.Error(err))
		h.respond(w, http.StatusServiceUnavailable, ErrorResponse{Error: "retry the same operation with the same key"})
	}
}

func (h *Handler) respond(w http.ResponseWriter, status int, data any) {
	if err := common.EncodeJSON(w, status, data); err != nil {
		h.logger.Warn("payment response failed", zap.Error(err))
	}
}
