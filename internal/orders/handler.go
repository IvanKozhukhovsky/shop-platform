package orders

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

// Handler handles HTTP requests for orders
type Handler struct {
	service *Service
	logger  *zap.Logger
	metrics *Metrics
}

// NewHandler creates a new orders handler
func NewHandler(service *Service, logger *zap.Logger, metrics *Metrics) *Handler {
	return &Handler{
		service: service,
		logger:  logger,
		metrics: metrics,
	}
}

// RegisterRoutes registers order routes
func (h *Handler) RegisterRoutes(r chi.Router, token string) {
	r.Route("/api/v1/orders", func(r chi.Router) {
		r.Use(h.authenticate(token))
		r.Post("/", h.CreateOrder)
		r.Get("/{id}", h.GetOrder)
		r.Post("/{id}/cancel", h.CancelOrder)
	})
}

// RegisterScopedRoutes requires a service grant for the exact application,
// shop and operation. The gateway is the only caller allowed to assert the buyer.
func (h *Handler) RegisterScopedRoutes(r chi.Router, policy *scope.Policy) {
	guarded := func(permission string, next http.HandlerFunc) http.HandlerFunc {
		return scope.Guard(policy, permission, func(w http.ResponseWriter, r *http.Request) {
			h.withOwner(w, r, next)
		})
	}
	const base = scope.Prefix + "/orders"
	r.Post(base, guarded("orders.create", h.CreateOrder))
	r.Post(base+"/payment-methods", guarded("orders.create", h.PaymentMethods))
	r.Get(base+"/{id}", guarded("orders.read", h.GetOrder))
	r.Post(base+"/{id}/payment-attempts", guarded("orders.create", h.RetryPayment))
	r.Post(base+"/{id}/cancel", guarded("orders.cancel", h.CancelOrder))
}

type ownerKey struct{}

// Only the authenticated gateway can assert user identity.
func (h *Handler) authenticate(token string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "private, no-store")
			if token == "" || len(r.Header.Values("X-Service-Token")) != 1 ||
				subtle.ConstantTimeCompare([]byte(token), []byte(r.Header.Get("X-Service-Token"))) != 1 {
				h.respondError(w, http.StatusUnauthorized, "gateway authentication required")
				return
			}
			h.withOwner(w, r, next)
		})
	}
}

func (h *Handler) withOwner(w http.ResponseWriter, r *http.Request, next http.Handler) {
	id, err := uuid.Parse(r.Header.Get("X-User-ID"))
	if len(r.Header.Values("X-User-ID")) != 1 || err != nil || id == uuid.Nil {
		h.respondError(w, http.StatusUnauthorized, "valid user identity required")
		return
	}
	next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ownerKey{}, id)))
}

func owner(r *http.Request) uuid.UUID {
	id, ok := r.Context().Value(ownerKey{}).(uuid.UUID)
	if !ok {
		return uuid.Nil
	}
	return id
}

func decodeCheckout(w http.ResponseWriter, r *http.Request, dst any) bool {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil || !paymentv2.ValidSelectionJSON(raw) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst) == nil && decoder.Decode(&struct{}{}) == io.EOF
}

func (h *Handler) PaymentMethods(w http.ResponseWriter, r *http.Request) {
	var req PaymentMethodsRequest
	if !decodeCheckout(w, r, &req) {
		h.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	result, err := h.service.PaymentMethods(r.Context(), &req)
	if err != nil {
		h.checkoutError(w, err)
		return
	}
	h.respondJSON(w, http.StatusOK, result)
}

// CreateOrder handles POST /api/v1/orders
func (h *Handler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.metrics.RecordLatency(time.Since(start))
	}()

	var req CreateOrderRequest
	if !decodeCheckout(w, r, &req) {
		h.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if keys := r.Header.Values("Idempotency-Key"); len(keys) != 0 {
		if len(keys) != 1 || len(keys[0]) > 255 || strings.TrimSpace(keys[0]) == "" {
			h.respondError(w, http.StatusBadRequest, "invalid idempotency key")
			return
		}
		req.IdempotencyKey = keys[0]
	}
	order, err := h.service.CreateOrder(r.Context(), owner(r), &req)
	if err != nil {
		h.checkoutError(w, err)
		return
	}
	h.respondJSON(w, http.StatusCreated, order.ToResponse())
}

func (h *Handler) RetryPayment(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	var req PaymentAttemptRequest
	if err != nil || id == uuid.Nil || len(r.Header.Values("Idempotency-Key")) != 1 || !decodeCheckout(w, r, &req) {
		h.respondError(w, http.StatusBadRequest, "invalid payment attempt")
		return
	}
	req.IdempotencyKey = r.Header.Get("Idempotency-Key")
	order, err := h.service.RetryPayment(r.Context(), id, owner(r), &req)
	if err != nil {
		h.checkoutError(w, err)
		return
	}
	h.respondJSON(w, http.StatusOK, order.ToResponse())
}

func (h *Handler) checkoutError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrOrderNotFound):
		h.respondError(w, http.StatusNotFound, "order not found")
	case errors.Is(err, ErrAttemptConflict):
		h.respondError(w, http.StatusConflict, ErrAttemptConflict.Error())
	case errors.Is(err, ErrCheckoutConflict):
		h.respondError(w, http.StatusConflict, ErrCheckoutConflict.Error())
	case errors.Is(err, ErrInvalidOrder):
		h.respondError(w, http.StatusBadRequest, ErrInvalidOrder.Error())
	case errors.Is(err, ErrPaymentUnavailable):
		h.respondError(w, http.StatusServiceUnavailable, "payment methods unavailable")
	default:
		h.logger.Error("checkout failed", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "checkout failed")
	}
}

// GetOrder handles GET /api/v1/orders/{id}
func (h *Handler) GetOrder(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.metrics.RecordLatency(time.Since(start))
	}()

	orderIDStr := chi.URLParam(r, "id")
	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid order ID")
		return
	}

	order, err := h.service.GetOrder(r.Context(), orderID, owner(r))
	if err != nil {
		if errors.Is(err, ErrPaymentUnavailable) {
			h.respondError(w, http.StatusServiceUnavailable, "payment action unavailable")
			return
		}
		if err == ErrOrderNotFound {
			h.respondError(w, http.StatusNotFound, "order not found")
			return
		}
		h.logger.Error("failed to get order", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "failed to get order")
		return
	}

	h.respondJSON(w, http.StatusOK, order.ToResponse())
}

// CancelOrder handles POST /api/v1/orders/{id}/cancel
func (h *Handler) CancelOrder(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.metrics.RecordLatency(time.Since(start))
	}()

	orderIDStr := chi.URLParam(r, "id")
	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid order ID")
		return
	}

	err = h.service.CancelOrder(r.Context(), orderID, owner(r))
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, ErrCancellationPending):
		w.WriteHeader(http.StatusAccepted)
	case errors.Is(err, ErrOrderNotFound):
		h.respondError(w, http.StatusNotFound, "order not found")
	case errors.Is(err, ErrCancellationDeclined):
		h.respondError(w, http.StatusConflict, err.Error())
	case errors.Is(err, ErrPaymentUnavailable):
		h.respondError(w, http.StatusServiceUnavailable, err.Error())
	default:
		h.logger.Error("failed to cancel order", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "failed to cancel order")
	}
}

func (h *Handler) respondJSON(w http.ResponseWriter, status int, data interface{}) {
	if err := common.EncodeJSON(w, status, data); err != nil {
		h.logger.Error("failed to encode response", zap.Error(err))
	}
}

func (h *Handler) respondError(w http.ResponseWriter, status int, message string) {
	h.respondJSON(w, status, ErrorResponse{Error: message})
}
