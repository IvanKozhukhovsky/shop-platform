package catalog

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Service struct {
	repo    CatalogRepository
	logger  *zap.Logger
	metrics *Metrics
}

func NewService(repo CatalogRepository, logger *zap.Logger, metrics *Metrics) *Service {
	return &Service{
		repo:    repo,
		logger:  logger,
		metrics: metrics,
	}
}

// CreateProduct creates a new product and publishes an event
func (s *Service) CreateProduct(ctx context.Context, req *CreateProductRequest) (*ProductResponse, error) {
	start := time.Now()

	product, err := s.repo.CreateProduct(ctx, req)
	if err != nil {
		s.metrics.RecordDBQueryDuration("create", time.Since(start))
		return nil, err
	}

	// Save event to outbox
	eventData := ProductCreatedEventData{
		ProductID:  product.ID,
		SKU:        product.SKU,
		Name:       product.Name,
		PriceCents: product.PriceCents,
		Enabled:    product.Enabled,
		CreatedAt:  product.CreatedAt,
	}

	if err := s.repo.SaveOutboxEvent(ctx, product.ID, "product.created", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
		// Don't fail the request, event will be published later
	}

	s.metrics.RecordDBQueryDuration("create", time.Since(start))

	return &ProductResponse{
		ID:         product.ID,
		SKU:        product.SKU,
		Name:       product.Name,
		PriceCents: product.PriceCents,
		Enabled:    product.Enabled,
		CreatedAt:  product.CreatedAt,
		UpdatedAt:  product.UpdatedAt,
	}, nil
}

// GetProduct retrieves a product by ID
func (s *Service) GetProduct(ctx context.Context, id uuid.UUID) (*ProductResponse, error) {
	start := time.Now()

	product, err := s.repo.GetProductByID(ctx, id)
	if err != nil {
		s.metrics.RecordDBQueryDuration("get", time.Since(start))
		return nil, err
	}

	s.metrics.RecordDBQueryDuration("get", time.Since(start))

	return &ProductResponse{
		ID:         product.ID,
		SKU:        product.SKU,
		Name:       product.Name,
		PriceCents: product.PriceCents,
		Enabled:    product.Enabled,
		CreatedAt:  product.CreatedAt,
		UpdatedAt:  product.UpdatedAt,
	}, nil
}

// ListProducts retrieves a paginated list of products
func (s *Service) ListProducts(ctx context.Context, params ListProductsParams) (*ListProductsResponse, error) {
	start := time.Now()

	products, total, err := s.repo.ListProducts(ctx, params)
	if err != nil {
		s.metrics.RecordDBQueryDuration("list", time.Since(start))
		return nil, err
	}

	s.metrics.RecordDBQueryDuration("list", time.Since(start))

	productResponses := make([]ProductResponse, len(products))
	for i, p := range products {
		productResponses[i] = ProductResponse{
			ID:         p.ID,
			SKU:        p.SKU,
			Name:       p.Name,
			PriceCents: p.PriceCents,
			Enabled:    p.Enabled,
			CreatedAt:  p.CreatedAt,
			UpdatedAt:  p.UpdatedAt,
		}
	}

	return &ListProductsResponse{
		Products: productResponses,
		Total:    total,
		Page:     params.Page,
		PageSize: params.PageSize,
	}, nil
}

// UpdateProduct updates a product and publishes an event
func (s *Service) UpdateProduct(ctx context.Context, id uuid.UUID, req *UpdateProductRequest) (*ProductResponse, error) {
	start := time.Now()

	product, err := s.repo.UpdateProduct(ctx, id, req)
	if err != nil {
		s.metrics.RecordDBQueryDuration("update", time.Since(start))
		return nil, err
	}

	// Save event to outbox
	eventData := ProductUpdatedEventData{
		ProductID: product.ID,
		SKU:       product.SKU,
		UpdatedAt: product.UpdatedAt,
	}

	if req.Name != nil {
		eventData.Name = *req.Name
	}
	if req.PriceCents != nil {
		eventData.PriceCents = req.PriceCents
	}
	if req.Enabled != nil {
		eventData.Enabled = req.Enabled
	}

	if err := s.repo.SaveOutboxEvent(ctx, product.ID, "product.updated", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
		// Don't fail the request, event will be published later
	}

	s.metrics.RecordDBQueryDuration("update", time.Since(start))

	return &ProductResponse{
		ID:         product.ID,
		SKU:        product.SKU,
		Name:       product.Name,
		PriceCents: product.PriceCents,
		Enabled:    product.Enabled,
		CreatedAt:  product.CreatedAt,
		UpdatedAt:  product.UpdatedAt,
	}, nil
}

// DeleteProduct deletes a product and publishes an event
func (s *Service) DeleteProduct(ctx context.Context, id uuid.UUID) error {
	start := time.Now()

	// Get product before deletion to include in event
	product, err := s.repo.GetProductByID(ctx, id)
	if err != nil {
		s.metrics.RecordDBQueryDuration("delete", time.Since(start))
		return err
	}

	if err := s.repo.DeleteProduct(ctx, id); err != nil {
		s.metrics.RecordDBQueryDuration("delete", time.Since(start))
		return err
	}

	// Save event to outbox
	eventData := ProductDeletedEventData{
		ProductID: product.ID,
		SKU:       product.SKU,
		DeletedAt: time.Now(),
	}

	if err := s.repo.SaveOutboxEvent(ctx, product.ID, "product.deleted", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
		// Don't fail the request, event will be published later
	}

	s.metrics.RecordDBQueryDuration("delete", time.Since(start))

	return nil
}
