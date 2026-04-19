package payments

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Handler struct {
	service *Service
	logger  *zap.Logger
}

func NewHandler(service *Service, logger *zap.Logger) *Handler {
	return &Handler{
		service: service,
		logger:  logger,
	}
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post("/api/v1/payments/authorize", h.Authorize)
	r.Post("/api/v1/payments/capture", h.Capture)
	r.Post("/api/v1/payments/refund", h.Refund)
	r.Post("/api/v1/payments/void", h.Void)
}

// Authorize handles payment authorization request
func (h *Handler) Authorize(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.service.metrics.RecordAuthorize()
		h.service.metrics.RecordLatency(time.Since(start))
	}()

	var req AuthorizeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.OrderID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "order_id is required")
		return
	}

	if req.AmountCents <= 0 {
		h.respondError(w, http.StatusBadRequest, "amount_cents must be greater than 0")
		return
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")

	resp, err := h.service.Authorize(r.Context(), &req, idempotencyKey)
	if err != nil {
		h.logger.Error("authorize failed",
			zap.Error(err),
			zap.String("order_id", req.OrderID.String()),
		)

		if err == ErrPaymentNotFound {
			h.respondError(w, http.StatusNotFound, "Payment not found")
			return
		}

		// Check if it's a PSP failure (authorization failed)
		errMsg := err.Error()
		if errMsg == "payment authorization failed" {
			h.respondError(w, http.StatusPaymentRequired, "Payment authorization failed")
			return
		}

		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	h.respondJSON(w, http.StatusOK, resp)
}

// Capture handles payment capture request
func (h *Handler) Capture(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.service.metrics.RecordCapture()
		h.service.metrics.RecordLatency(time.Since(start))
	}()

	var req CaptureRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.PaymentID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "payment_id is required")
		return
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")

	resp, err := h.service.Capture(r.Context(), &req, idempotencyKey)
	if err != nil {
		h.logger.Error("capture failed",
			zap.Error(err),
			zap.String("payment_id", req.PaymentID.String()),
		)

		if err == ErrPaymentNotFound {
			h.respondError(w, http.StatusNotFound, "Payment not found")
			return
		}

		// Check if it's a PSP failure (capture failed)
		errMsg := err.Error()
		if errMsg == "payment capture failed" {
			h.respondError(w, http.StatusPaymentRequired, "Payment capture failed")
			return
		}

		if len(errMsg) > 0 && len(errMsg) > 50 && errMsg[:50] == "payment must be authorized to capture" {
			h.respondError(w, http.StatusBadRequest, errMsg)
			return
		}

		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	h.respondJSON(w, http.StatusOK, resp)
}

// Refund handles payment refund request
func (h *Handler) Refund(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.service.metrics.RecordRefund()
		h.service.metrics.RecordLatency(time.Since(start))
	}()

	var req RefundRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.PaymentID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "payment_id is required")
		return
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")

	resp, err := h.service.Refund(r.Context(), &req, idempotencyKey)
	if err != nil {
		h.logger.Error("refund failed",
			zap.Error(err),
			zap.String("payment_id", req.PaymentID.String()),
		)

		if err == ErrPaymentNotFound {
			h.respondError(w, http.StatusNotFound, "Payment not found")
			return
		}

		// Check if it's a PSP failure (refund failed)
		errMsg := err.Error()
		if errMsg == "payment refund failed" {
			h.respondError(w, http.StatusPaymentRequired, "Payment refund failed")
			return
		}

		if len(errMsg) > 0 && len(errMsg) > 50 && errMsg[:50] == "payment must be captured to refund" {
			h.respondError(w, http.StatusBadRequest, errMsg)
			return
		}

		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	h.respondJSON(w, http.StatusOK, resp)
}

// Void handles POST /api/v1/payments/void — release authorized hold (compensation).
func (h *Handler) Void(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		h.service.metrics.RecordLatency(time.Since(start))
	}()

	var req VoidRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.PaymentID == uuid.Nil {
		h.respondError(w, http.StatusBadRequest, "payment_id is required")
		return
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")

	resp, err := h.service.Void(r.Context(), &req, idempotencyKey)
	if err != nil {
		h.logger.Error("void failed",
			zap.Error(err),
			zap.String("payment_id", req.PaymentID.String()),
		)

		if err == ErrPaymentNotFound {
			h.respondError(w, http.StatusNotFound, "Payment not found")
			return
		}

		errMsg := err.Error()
		if len(errMsg) > 0 && len(errMsg) > 50 && errMsg[:50] == "payment must be authorized to void" {
			h.respondError(w, http.StatusBadRequest, errMsg)
			return
		}

		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	h.respondJSON(w, http.StatusOK, resp)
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
