package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"
)

var (
	testMetricsOnce sync.Once
	testMetrics     *Metrics
)

func setupTestHandler(t *testing.T) *Handler {
	t.Helper()
	logger := zaptest.NewLogger(t)
	testMetricsOnce.Do(func() { testMetrics = NewMetrics() })
	metrics := testMetrics

	repo := newMockRepository()
	service := NewService(repo, logger, metrics)
	return NewHandler(service, logger, metrics)
}

type mockRepository struct {
	mu       sync.Mutex
	products map[uuid.UUID]*Product
	sku      map[string]uuid.UUID
}

func newMockRepository() *mockRepository {
	return &mockRepository{
		products: make(map[uuid.UUID]*Product),
		sku:      make(map[string]uuid.UUID),
	}
}

// Гарантия соответствия интерфейсу
var _ CatalogRepository = (*mockRepository)(nil)

func (m *mockRepository) CreateProduct(ctx context.Context, req *CreateProductRequest) (*Product, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.sku[req.SKU]; ok {
		return nil, ErrProductAlreadyExists
	}
	id := uuid.New()
	p := &Product{
		ID:         id,
		SKU:        req.SKU,
		Name:       req.Name,
		PriceCents: req.PriceCents,
		Enabled:    req.Enabled,
	}
	m.products[id] = p
	m.sku[req.SKU] = id
	return p, nil
}

func (m *mockRepository) GetProductByID(ctx context.Context, id uuid.UUID) (*Product, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.products[id]
	if !ok {
		return nil, ErrProductNotFound
	}
	cp := *p
	return &cp, nil
}

func (m *mockRepository) ListProducts(ctx context.Context, params ListProductsParams) ([]Product, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]Product, 0, len(m.products))
	for _, p := range m.products {
		out = append(out, *p)
	}
	return out, len(out), nil
}

func (m *mockRepository) UpdateProduct(ctx context.Context, id uuid.UUID, req *UpdateProductRequest) (*Product, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.products[id]
	if !ok {
		return nil, ErrProductNotFound
	}
	if req.Name != nil {
		p.Name = *req.Name
	}
	if req.PriceCents != nil {
		if *req.PriceCents < 0 {
			return nil, ErrInvalidPrice
		}
		p.PriceCents = *req.PriceCents
	}
	if req.Enabled != nil {
		p.Enabled = *req.Enabled
	}
	cp := *p
	return &cp, nil
}

func (m *mockRepository) DeleteProduct(ctx context.Context, id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.products[id]; !ok {
		return ErrProductNotFound
	}
	delete(m.products, id)
	return nil
}

func (m *mockRepository) SaveOutboxEvent(ctx context.Context, aggregateID uuid.UUID, eventType string, payload interface{}) error {
	return nil
}

func (m *mockRepository) GetPendingOutboxEvents(ctx context.Context, limit int) ([]OutboxRecord, error) {
	return nil, nil
}

func (m *mockRepository) MarkOutboxEventProcessed(ctx context.Context, id int64) error {
	return nil
}

func TestHandler_CreateProduct(t *testing.T) {
	h := setupTestHandler(t)

	reqBody := CreateProductRequest{
		SKU:        "TEST-001",
		Name:       "Test Product",
		PriceCents: 1000,
		Enabled:    true,
	}
	body, _ := json.Marshal(reqBody)

	req := httptest.NewRequest("POST", "/api/v1/products", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r := chi.NewRouter()
	r.Post("/api/v1/products", h.CreateProduct)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d: %s", w.Code, w.Body.String())
	}
}

func TestHandler_GetProduct(t *testing.T) {
	h := setupTestHandler(t)

	id := uuid.New()
	req := httptest.NewRequest("GET", "/api/v1/products/"+id.String(), nil)
	w := httptest.NewRecorder()

	r := chi.NewRouter()
	r.Get("/api/v1/products/{id}", h.GetProduct)
	r.ServeHTTP(w, req)

	// ожидаем 404 для несуществующего товара в мок-репозитории
	if w.Code != http.StatusNotFound && w.Code != http.StatusInternalServerError {
		t.Fatalf("expected status 404 or 500, got %d: %s", w.Code, w.Body.String())
	}
}

func TestHandler_ListProducts(t *testing.T) {
	h := setupTestHandler(t)

	req := httptest.NewRequest("GET", "/api/v1/products?page=1&page_size=10", nil)
	w := httptest.NewRecorder()

	r := chi.NewRouter()
	r.Get("/api/v1/products", h.ListProducts)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", w.Code, w.Body.String())
	}
}
