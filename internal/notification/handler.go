package notification

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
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
	r.Post("/api/v1/webhooks/test", h.TestWebhook)
}

// TestWebhook тестирует отправку webhook
func (h *Handler) TestWebhook(w http.ResponseWriter, r *http.Request) {
	var req WebhookTestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.URL == "" {
		h.respondError(w, http.StatusBadRequest, "URL is required")
		return
	}

	success, statusCode, err := h.service.SendTestWebhook(r.Context(), req.URL, req.Payload)
	if err != nil {
		h.logger.Error("test webhook failed", zap.Error(err))
		h.respondJSON(w, http.StatusOK, WebhookTestResponse{
			Success:    false,
			Message:    err.Error(),
			StatusCode: &statusCode,
		})
		return
	}

	message := "Webhook sent successfully"
	if !success {
		message = "Webhook returned non-2xx status"
	}

	h.respondJSON(w, http.StatusOK, WebhookTestResponse{
		Success:    success,
		Message:    message,
		StatusCode: &statusCode,
	})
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

