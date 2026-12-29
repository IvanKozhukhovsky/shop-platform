package catalog

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Service struct {
	repo    CatalogRepository
	metrics *Metrics
}

func NewService(repo CatalogRepository, _ *zap.Logger, metrics *Metrics) *Service {
	return &Service{
		repo:    repo,
		metrics: metrics,
	}
}

// Each write commits its event with the product mutation in the repository.
func (s *Service) CreateProduct(ctx context.Context, req *CreateProductRequest) (*ProductResponse, error) {
	start := time.Now()
	product, err := s.repo.CreateProduct(ctx, req)
	s.metrics.RecordDBQueryDuration("create", time.Since(start))
	return product, err
}

func (s *Service) GetProduct(ctx context.Context, id uuid.UUID) (*ProductResponse, error) {
	start := time.Now()
	product, err := s.repo.GetProductByID(ctx, id)
	s.metrics.RecordDBQueryDuration("get", time.Since(start))
	return product, err
}

func (s *Service) ListProducts(ctx context.Context, params ListProductsParams) (*ListProductsResponse, error) {
	start := time.Now()
	products, total, err := s.repo.ListProducts(ctx, params)
	s.metrics.RecordDBQueryDuration("list", time.Since(start))
	if err != nil {
		return nil, err
	}
	if products == nil {
		products = []Product{}
	}
	return &ListProductsResponse{
		Products: products, Total: total, Page: params.Page, PageSize: params.PageSize,
	}, nil
}

func (s *Service) UpdateProduct(ctx context.Context, id uuid.UUID, req *UpdateProductRequest) (*ProductResponse, error) {
	start := time.Now()
	product, err := s.repo.UpdateProduct(ctx, id, req)
	s.metrics.RecordDBQueryDuration("update", time.Since(start))
	return product, err
}

func (s *Service) DeleteProduct(ctx context.Context, id uuid.UUID) error {
	start := time.Now()
	err := s.repo.DeleteProduct(ctx, id)
	s.metrics.RecordDBQueryDuration("delete", time.Since(start))
	return err
}
