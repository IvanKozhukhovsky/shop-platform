package inventory

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

type Handler struct {
	service *Service
	logger  *zap.Logger
}

func NewHandler(service *Service, logger *zap.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post("/api/v1/stocks/adjust", h.AdjustStock)
	r.Post("/api/v1/reservations", h.CreateReservation)
	r.Delete("/api/v1/reservations/{id}", h.ReleaseReservation)
}

func (h *Handler) RegisterScopedRoutes(r chi.Router, policy *scope.Policy) {
	r.Post(scope.Prefix+"/stocks/adjust", scope.Guard(policy, "inventory.adjust", h.AdjustStock))
	r.Post(scope.Prefix+"/reservations", scope.Guard(policy, "inventory.reserve", h.CreateReservation))
	r.Delete(scope.Prefix+"/reservations/{id}", scope.Guard(policy, "inventory.reserve", h.ReleaseReservation))
}

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if scope.FromContext(r.Context()).Valid() {
		d.DisallowUnknownFields()
	}
	return d.Decode(dst) == nil && d.Decode(&struct{}{}) == io.EOF
}

func (h *Handler) AdjustStock(w http.ResponseWriter, r *http.Request) {
	var req AdjustStockRequest
	if !decodeRequest(w, r, &req) {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.ProductID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "product_id is required")
		return
	}

	resp, err := h.service.AdjustStock(r.Context(), &req, r.Header.Get("Idempotency-Key"), r.Header.Get("X-Trace-Id"))
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	h.respondJSON(w, http.StatusOK, resp)
}

func (h *Handler) CreateReservation(w http.ResponseWriter, r *http.Request) {
	var req CreateReservationRequest
	if !decodeRequest(w, r, &req) {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.OrderID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "order_id is required")
		return
	}

	if len(req.Items) == 0 {
		h.respondError(w, http.StatusBadRequest, "items are required")
		return
	}

	resp, err := h.service.CreateReservation(r.Context(), &req, r.Header.Get("Idempotency-Key"), r.Header.Get("X-Trace-Id"))
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	h.respondJSON(w, http.StatusCreated, resp)
}

func (h *Handler) ReleaseReservation(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")
	if idStr == "" {
		h.respondError(w, http.StatusBadRequest, "reservation id is required")
		return
	}

	id, err := uuid.Parse(idStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid reservation id")
		return
	}

	traceID := r.Header.Get("X-Trace-Id")

	if err := h.service.ReleaseReservation(r.Context(), id, traceID); err != nil {
		if err == ErrReservationNotFound {
			h.respondError(w, http.StatusNotFound, "Reservation not found")
			return
		}
		h.logger.Error("release reservation failed", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleServiceError(w http.ResponseWriter, err error) {
	if err == ErrRequestConflict || err == ErrOrderReleased {
		h.respondError(w, http.StatusConflict, err.Error())
		return
	}
	if err == ErrInsufficientStock {
		h.respondError(w, http.StatusConflict, "Insufficient stock")
		return
	}
	if err == ErrInvalidQuantity {
		h.respondError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err == ErrStockNotFound {
		h.respondError(w, http.StatusNotFound, "Stock not found")
		return
	}

	h.logger.Error("service error", zap.Error(err))
	h.respondError(w, http.StatusInternalServerError, "Internal server error")
}

func (h *Handler) respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		h.logger.Error("failed to encode response", zap.Error(err))
	}
}

func (h *Handler) respondError(w http.ResponseWriter, status int, message string) {
	h.respondJSON(w, status, ErrorResponse{Error: message})
}
