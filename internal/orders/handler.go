package orders

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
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
func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Route("/api/v1/orders", func(r chi.Router) {
		r.Post("/", h.CreateOrder)
		r.Get("/{id}", h.GetOrder)
		r.Post("/{id}/cancel", h.CancelOrder)
	})
}

// CreateOrder handles POST /api/v1/orders
func (h *Handler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.metrics.RecordLatency(time.Since(start))
	}()

	// Extract user ID from context (set by gateway/auth middleware)
	userIDStr := r.Header.Get("X-User-ID")
	if userIDStr == "" {
		h.respondError(w, http.StatusUnauthorized, "user ID not found")
		return
	}

	userID, err := uuid.Parse(userIDStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid user ID")
		return
	}

	var req CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if len(req.Items) == 0 {
		h.respondError(w, http.StatusBadRequest, "order must have at least one item")
		return
	}

	order, err := h.service.CreateOrder(r.Context(), userID, &req)
	if err != nil {
		h.logger.Error("failed to create order", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "failed to create order")
		return
	}

	h.respondJSON(w, http.StatusCreated, order.ToResponse())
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

	order, err := h.service.GetOrder(r.Context(), orderID)
	if err != nil {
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

	if err := h.service.CancelOrder(r.Context(), orderID); err != nil {
		if err == ErrOrderNotFound {
			h.respondError(w, http.StatusNotFound, "order not found")
			return
		}
		h.logger.Error("failed to cancel order", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "failed to cancel order")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (h *Handler) respondError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{Error: message})
}

