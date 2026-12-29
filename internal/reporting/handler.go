package reporting

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

// Handler handles HTTP requests for reporting service
type Handler struct {
	service         *Service
	logger          *zap.Logger
	defaultCurrency string
}

// NewHandler creates a new reporting handler
func NewHandler(service *Service, logger *zap.Logger) *Handler {
	currency := strings.ToUpper(strings.TrimSpace(os.Getenv("ORDERS_CURRENCY")))
	if currency == "" {
		currency = "USD"
	}
	return &Handler{
		defaultCurrency: currency,
		service:         service,
		logger:          logger,
	}
}

func (h *Handler) currency(r *http.Request) string {
	if value := r.URL.Query().Get("currency"); value != "" {
		return strings.ToUpper(value)
	}
	return h.defaultCurrency
}

// RegisterRoutes registers HTTP routes
func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Get("/api/v1/reports/sales", h.GetSalesReport)
	r.Get("/api/v1/reports/orders/by-status", h.GetOrdersByStatus)
}

func (h *Handler) RegisterScopedRoutes(r chi.Router, p *scope.Policy) {
	r.Get(scope.Prefix+"/reports/sales", scope.Guard(p, "reports.read", h.GetSalesReport))
	r.Get(scope.Prefix+"/reports/orders/by-status", scope.Guard(p, "reports.read", h.GetOrdersByStatus))
}

// GetSalesReport handles GET /api/v1/reports/sales
func (h *Handler) GetSalesReport(w http.ResponseWriter, r *http.Request) {
	fromStr := r.URL.Query().Get("from")
	toStr := r.URL.Query().Get("to")

	if fromStr == "" || toStr == "" {
		h.respondError(w, http.StatusBadRequest, "from and to query parameters are required")
		return
	}

	from, err := time.Parse("2006-01-02", fromStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid from date format, expected YYYY-MM-DD")
		return
	}

	to, err := time.Parse("2006-01-02", toStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid to date format, expected YYYY-MM-DD")
		return
	}

	if from.After(to) {
		h.respondError(w, http.StatusBadRequest, "from date must be before or equal to to date")
		return
	}

	// Limit date range to prevent excessive queries
	if to.Sub(from) > 365*24*time.Hour {
		h.respondError(w, http.StatusBadRequest, "date range cannot exceed 365 days")
		return
	}

	currency := h.currency(r)
	if !currencyCode.MatchString(currency) {
		h.respondError(w, http.StatusBadRequest, "currency must be a three-letter code")
		return
	}
	report, err := h.service.GetSalesReport(r.Context(), from, to, currency)
	if err != nil {
		h.logger.Error("failed to get sales report",
			zap.Error(err),
			zap.String("from", fromStr),
			zap.String("to", toStr),
		)
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	h.respondJSON(w, http.StatusOK, report)
}

// GetOrdersByStatus handles GET /api/v1/reports/orders/by-status
func (h *Handler) GetOrdersByStatus(w http.ResponseWriter, r *http.Request) {
	currency := h.currency(r)
	if !currencyCode.MatchString(currency) {
		h.respondError(w, http.StatusBadRequest, "currency must be a three-letter code")
		return
	}
	report, err := h.service.GetOrdersByStatus(r.Context(), currency)
	if err != nil {
		h.logger.Error("failed to get orders by status",
			zap.Error(err),
		)
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	h.respondJSON(w, http.StatusOK, report)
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
