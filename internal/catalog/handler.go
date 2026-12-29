package catalog

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
)

type Handler struct {
	service *Service
	logger  *zap.Logger
	metrics *Metrics
}

func NewHandler(service *Service, logger *zap.Logger, metrics *Metrics) *Handler {
	return &Handler{
		service: service,
		logger:  logger,
		metrics: metrics,
	}
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Route("/api/v1/products", func(r chi.Router) {
		r.Post("/", h.CreateProduct)
		r.Get("/", h.ListProducts)
		r.Get("/{id}", h.GetProduct)
		r.Put("/{id}", h.UpdateProduct)
		r.Delete("/{id}", h.DeleteProduct)
	})
}

func (h *Handler) RegisterScopedRoutes(r chi.Router, policy *scope.Policy) {
	const base = scope.Prefix + "/products"
	r.Get(base, scope.Guard(policy, "catalog.read", h.ListProducts))
	r.Get(base+"/{id}", scope.Guard(policy, "catalog.read", h.GetProduct))
	r.Post(base, scope.Guard(policy, "catalog.write", h.CreateProduct))
	r.Put(base+"/{id}", scope.Guard(policy, "catalog.write", h.UpdateProduct))
	r.Delete(base+"/{id}", scope.Guard(policy, "catalog.write", h.DeleteProduct))
}

var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

func decodeProduct(w http.ResponseWriter, r *http.Request, dst any) bool {
	if !scope.FromContext(r.Context()).Valid() {
		return json.NewDecoder(r.Body).Decode(dst) == nil
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst) == nil && decoder.Decode(new(any)) == io.EOF
}

func (h *Handler) CreateProduct(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	var input struct {
		CreateProductRequest
		Price *int `json:"price_cents"`
	}
	if !decodeProduct(w, r, &input) {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		h.recordRequest("POST", "/api/v1/products", "400")
		return
	}
	req := input.CreateProductRequest
	if scope.FromContext(ctx).Valid() {
		if !currencyCode.MatchString(req.Currency) || input.Price == nil {
			h.respondError(w, http.StatusBadRequest, "Currency and price are required")
			return
		}
	} else {
		req.Currency = ""
	}
	if input.Price != nil {
		req.PriceCents = *input.Price
	}

	if req.SKU == "" || req.Name == "" {
		h.respondError(w, http.StatusBadRequest, "SKU and name are required")
		h.recordRequest("POST", "/api/v1/products", "400")
		return
	}

	if req.PriceCents < 0 || req.PriceCents > math.MaxInt32 {
		h.respondError(w, http.StatusBadRequest, "Price must be non-negative")
		h.recordRequest("POST", "/api/v1/products", "400")
		return
	}

	product, err := h.service.CreateProduct(ctx, &req)
	if err != nil {
		if err == ErrProductAlreadyExists {
			h.respondError(w, http.StatusConflict, "Product with this SKU already exists")
			h.recordRequest("POST", "/api/v1/products", "409")
			return
		}
		h.logger.Error("failed to create product", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		h.recordRequest("POST", "/api/v1/products", "500")
		return
	}

	h.respondJSON(w, http.StatusCreated, product)
	h.recordRequest("POST", "/api/v1/products", "201")
}

func (h *Handler) GetProduct(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	idStr := chi.URLParam(r, "id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid product ID")
		h.recordRequest("GET", "/api/v1/products/{id}", "400")
		return
	}

	product, err := h.service.GetProduct(ctx, id)
	if err != nil {
		if err == ErrProductNotFound {
			h.respondError(w, http.StatusNotFound, "Product not found")
			h.recordRequest("GET", "/api/v1/products/{id}", "404")
			return
		}
		h.logger.Error("failed to get product", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		h.recordRequest("GET", "/api/v1/products/{id}", "500")
		return
	}

	h.respondJSON(w, http.StatusOK, product)
	h.recordRequest("GET", "/api/v1/products/{id}", "200")
}

func (h *Handler) ListProducts(w http.ResponseWriter, r *http.Request) {
	params := ListProductsParams{
		Page:      1,
		PageSize:  20,
		SortBy:    "created_at",
		SortOrder: "desc",
	}

	if pageStr := r.URL.Query().Get("page"); pageStr != "" {
		if page, err := strconv.Atoi(pageStr); err == nil && page > 0 {
			params.Page = page
		}
	}

	if pageSizeStr := r.URL.Query().Get("page_size"); pageSizeStr != "" {
		if pageSize, err := strconv.Atoi(pageSizeStr); err == nil && pageSize > 0 {
			params.PageSize = pageSize
		}
	}

	if sortBy := r.URL.Query().Get("sort_by"); sortBy != "" {
		params.SortBy = sortBy
	}

	if sortOrder := r.URL.Query().Get("sort_order"); sortOrder != "" {
		params.SortOrder = sortOrder
	}

	if enabledStr := r.URL.Query().Get("enabled"); enabledStr != "" {
		if enabled, err := strconv.ParseBool(enabledStr); err == nil {
			params.Enabled = &enabled
		}
	}

	if search := r.URL.Query().Get("search"); search != "" {
		params.Search = search
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	response, err := h.service.ListProducts(ctx, params)
	if err != nil {
		h.logger.Error("failed to list products", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		h.recordRequest("GET", "/api/v1/products", "500")
		return
	}

	h.respondJSON(w, http.StatusOK, response)
	h.recordRequest("GET", "/api/v1/products", "200")
}

func (h *Handler) UpdateProduct(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	idStr := chi.URLParam(r, "id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid product ID")
		h.recordRequest("PUT", "/api/v1/products/{id}", "400")
		return
	}

	var req UpdateProductRequest
	if !decodeProduct(w, r, &req) || (req.PriceCents != nil && *req.PriceCents > math.MaxInt32) {
		h.respondError(w, http.StatusBadRequest, "Invalid request body")
		h.recordRequest("PUT", "/api/v1/products/{id}", "400")
		return
	}

	product, err := h.service.UpdateProduct(ctx, id, &req)
	if err != nil {
		if err == ErrProductNotFound {
			h.respondError(w, http.StatusNotFound, "Product not found")
			h.recordRequest("PUT", "/api/v1/products/{id}", "404")
			return
		}
		if err == ErrInvalidPrice {
			h.respondError(w, http.StatusBadRequest, "Price must be non-negative")
			h.recordRequest("PUT", "/api/v1/products/{id}", "400")
			return
		}
		h.logger.Error("failed to update product", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		h.recordRequest("PUT", "/api/v1/products/{id}", "500")
		return
	}

	h.respondJSON(w, http.StatusOK, product)
	h.recordRequest("PUT", "/api/v1/products/{id}", "200")
}

func (h *Handler) DeleteProduct(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	idStr := chi.URLParam(r, "id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid product ID")
		h.recordRequest("DELETE", "/api/v1/products/{id}", "400")
		return
	}

	if err := h.service.DeleteProduct(ctx, id); err != nil {
		if err == ErrProductNotFound {
			h.respondError(w, http.StatusNotFound, "Product not found")
			h.recordRequest("DELETE", "/api/v1/products/{id}", "404")
			return
		}
		h.logger.Error("failed to delete product", zap.Error(err))
		h.respondError(w, http.StatusInternalServerError, "Internal server error")
		h.recordRequest("DELETE", "/api/v1/products/{id}", "500")
		return
	}

	w.WriteHeader(http.StatusNoContent)
	h.recordRequest("DELETE", "/api/v1/products/{id}", "204")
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

func (h *Handler) recordRequest(method, endpoint, status string) {
	h.metrics.RecordRequest(method, endpoint, status)
}
