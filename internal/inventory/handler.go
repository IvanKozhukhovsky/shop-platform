package inventory

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/idempotency"
)

type Handler struct {
	service          *Service
	logger           *zap.Logger
	idempotency      *idempotency.Handler
	idempotencyStore *idempotency.PostgresStore
}

func NewHandler(service *Service, logger *zap.Logger, idempotencyStore *idempotency.PostgresStore) *Handler {
	return &Handler{
		service:          service,
		logger:           logger,
		idempotencyStore: idempotencyStore,
		idempotency:      idempotency.NewHandler(idempotencyStore, logger, 24*3600*time.Second), // 24 hours TTL
	}
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post("/api/v1/stocks/adjust", h.AdjustStock)
	r.Post("/api/v1/reservations", h.CreateReservation)
	r.Delete("/api/v1/reservations/{id}", h.ReleaseReservation)
}

func (h *Handler) AdjustStock(w http.ResponseWriter, r *http.Request) {
	var req AdjustStockRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.ProductID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "product_id is required")
		return
	}

	traceID := r.Header.Get("X-Trace-Id")
	idempotencyKey := idempotency.GetIdempotencyKeyFromHeader(r.Header.Get("Idempotency-Key"))

	var resp *AdjustStockResponse
	var err error

	if idempotencyKey != "" {
		// Execute with idempotency (Execute's error is the handler fn error, e.g. insufficient stock)
		result, execErr := h.idempotency.Execute(r.Context(), idempotencyKey, func() ([]byte, error) {
			serviceResp, serviceErr := h.service.AdjustStock(r.Context(), &req, idempotencyKey, traceID)
			if serviceErr != nil {
				return nil, serviceErr
			}
			return json.Marshal(serviceResp)
		})

		if execErr != nil {
			if execErr.Error() == "request is still being processed" {
				h.respondError(w, http.StatusConflict, "Request is still being processed")
				return
			}
			// Business / service errors from the wrapped handler
			if execErr == ErrInsufficientStock || execErr == ErrInvalidQuantity || execErr == ErrStockNotFound {
				h.handleServiceError(w, execErr)
				return
			}
			h.logger.Error("idempotency error", zap.Error(execErr))
			h.respondError(w, http.StatusInternalServerError, "Internal server error")
			return
		}

		if unmarshalErr := json.Unmarshal(result, &resp); unmarshalErr != nil {
			h.respondError(w, http.StatusInternalServerError, "Internal server error")
			return
		}
	} else {
		resp, err = h.service.AdjustStock(r.Context(), &req, "", traceID)
		if err != nil {
			h.handleServiceError(w, err)
			return
		}
	}

	h.respondJSON(w, http.StatusOK, resp)
}

func (h *Handler) CreateReservation(w http.ResponseWriter, r *http.Request) {
	var req CreateReservationRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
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

	traceID := r.Header.Get("X-Trace-Id")
	idempotencyKey := idempotency.GetIdempotencyKeyFromHeader(r.Header.Get("Idempotency-Key"))

	var resp []*ReservationResponse
	var err error

	if idempotencyKey != "" {
		result, execErr := h.idempotency.Execute(r.Context(), idempotencyKey, func() ([]byte, error) {
			serviceResp, serviceErr := h.service.CreateReservation(r.Context(), &req, idempotencyKey, traceID)
			if serviceErr != nil {
				return nil, serviceErr
			}
			return json.Marshal(serviceResp)
		})

		if execErr != nil {
			if execErr.Error() == "request is still being processed" {
				h.respondError(w, http.StatusConflict, "Request is still being processed")
				return
			}
			if execErr == ErrInsufficientStock || execErr == ErrInvalidQuantity {
				h.handleServiceError(w, execErr)
				return
			}
			h.logger.Error("idempotency error", zap.Error(execErr))
			h.respondError(w, http.StatusInternalServerError, "Internal server error")
			return
		}

		if unmarshalErr := json.Unmarshal(result, &resp); unmarshalErr != nil {
			h.respondError(w, http.StatusInternalServerError, "Internal server error")
			return
		}
	} else {
		resp, err = h.service.CreateReservation(r.Context(), &req, "", traceID)
		if err != nil {
			h.handleServiceError(w, err)
			return
		}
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
	if err == ErrInsufficientStock {
		h.respondError(w, http.StatusConflict, "Insufficient stock")
		return
	}
	if err == ErrInvalidQuantity {
		h.respondError(w, http.StatusBadRequest, "Invalid quantity")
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
