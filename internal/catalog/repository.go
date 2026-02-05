package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	ErrProductNotFound      = errors.New("product not found")
	ErrProductAlreadyExists = errors.New("product with this SKU already exists")
	ErrInvalidPrice         = errors.New("price must be non-negative")
)

// CatalogRepository задаёт контракт для сервиса (интерфейс для внедрения моков в тестах).
type CatalogRepository interface {
	CreateProduct(ctx context.Context, req *CreateProductRequest) (*Product, error)
	GetProductByID(ctx context.Context, id uuid.UUID) (*Product, error)
	ListProducts(ctx context.Context, params ListProductsParams) ([]Product, int, error)
	UpdateProduct(ctx context.Context, id uuid.UUID, req *UpdateProductRequest) (*Product, error)
	DeleteProduct(ctx context.Context, id uuid.UUID) error

	SaveOutboxEvent(ctx context.Context, aggregateID uuid.UUID, eventType string, payload interface{}) error
	GetPendingOutboxEvents(ctx context.Context, limit int) ([]OutboxRecord, error)
	MarkOutboxEventProcessed(ctx context.Context, id int64) error
}

// Repository — конкретная реализация на pgx.
type Repository struct {
	db     *pgxpool.Pool
	logger *zap.Logger
}

// Гарантируем, что *Repository реализует интерфейс.
var _ CatalogRepository = (*Repository)(nil)

func NewRepository(db *pgxpool.Pool, logger *zap.Logger) *Repository {
	return &Repository{db: db, logger: logger}
}

// CreateProduct creates a new product
func (r *Repository) CreateProduct(ctx context.Context, req *CreateProductRequest) (*Product, error) {
	if req.PriceCents < 0 {
		return nil, ErrInvalidPrice
	}

	var product Product
	err := r.db.QueryRow(
		ctx,
		`INSERT INTO catalog.products (sku, name, price_cents, enabled)
		 VALUES ($1, $2, $3, $4)
		 RETURNING id, sku, name, price_cents, enabled, created_at, updated_at`,
		req.SKU, req.Name, req.PriceCents, req.Enabled,
	).Scan(&product.ID, &product.SKU, &product.Name, &product.PriceCents, &product.Enabled, &product.CreatedAt, &product.UpdatedAt)

	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
			return nil, ErrProductAlreadyExists
		}
		return nil, fmt.Errorf("failed to create product: %w", err)
	}

	return &product, nil
}

// GetProductByID retrieves a product by ID
func (r *Repository) GetProductByID(ctx context.Context, id uuid.UUID) (*Product, error) {
	var product Product
	err := r.db.QueryRow(
		ctx,
		`SELECT id, sku, name, price_cents, enabled, created_at, updated_at
		 FROM catalog.products
		 WHERE id = $1`,
		id,
	).Scan(&product.ID, &product.SKU, &product.Name, &product.PriceCents, &product.Enabled, &product.CreatedAt, &product.UpdatedAt)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrProductNotFound
		}
		return nil, fmt.Errorf("failed to get product: %w", err)
	}

	return &product, nil
}

// ListProducts retrieves a paginated list of products with filters
func (r *Repository) ListProducts(ctx context.Context, params ListProductsParams) ([]Product, int, error) {
	// WHERE
	where := []string{"1=1"}
	args := []interface{}{}
	arg := 1

	if params.Enabled != nil {
		where = append(where, fmt.Sprintf("enabled = $%d", arg))
		args = append(args, *params.Enabled)
		arg++
	}

	if params.Search != "" {
		// FIX: два плейсхолдера и ДВА аргумента
		where = append(where, fmt.Sprintf("(name ILIKE $%d OR sku ILIKE $%d)", arg, arg+1))
		search := "%" + params.Search + "%"
		args = append(args, search, search)
		arg += 2
	}

	whereClause := strings.Join(where, " AND ")

	// COUNT
	var total int
	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM catalog.products WHERE %s", whereClause)
	if err := r.db.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("failed to count products: %w", err)
	}

	// ORDER BY
	orderBy := "created_at DESC"
	if params.SortBy != "" {
		sortOrder := "ASC"
		if strings.EqualFold(params.SortOrder, "desc") {
			sortOrder = "DESC"
		}
		switch params.SortBy {
		case "name":
			orderBy = "name " + sortOrder
		case "price":
			orderBy = "price_cents " + sortOrder
		case "created_at":
			orderBy = "created_at " + sortOrder
		}
	}

	// Pagination
	if params.Page < 1 {
		params.Page = 1
	}
	if params.PageSize < 1 {
		params.PageSize = 20
	}
	if params.PageSize > 100 {
		params.PageSize = 100
	}
	offset := (params.Page - 1) * params.PageSize

	// Query
	query := fmt.Sprintf(
		`SELECT id, sku, name, price_cents, enabled, created_at, updated_at
		 FROM catalog.products
		 WHERE %s
		 ORDER BY %s
		 LIMIT $%d OFFSET $%d`,
		whereClause, orderBy, arg, arg+1,
	)
	args = append(args, params.PageSize, offset)

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to list products: %w", err)
	}
	defer rows.Close()

	var products []Product
	for rows.Next() {
		var p Product
		if err := rows.Scan(&p.ID, &p.SKU, &p.Name, &p.PriceCents, &p.Enabled, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, 0, fmt.Errorf("failed to scan product: %w", err)
		}
		products = append(products, p)
	}
	return products, total, rows.Err()
}

// UpdateProduct updates a product
func (r *Repository) UpdateProduct(ctx context.Context, id uuid.UUID, req *UpdateProductRequest) (*Product, error) {
	updates := []string{}
	args := []interface{}{}
	arg := 1

	if req.Name != nil {
		updates = append(updates, fmt.Sprintf("name = $%d", arg))
		args = append(args, *req.Name)
		arg++
	}
	if req.PriceCents != nil {
		if *req.PriceCents < 0 {
			return nil, ErrInvalidPrice
		}
		updates = append(updates, fmt.Sprintf("price_cents = $%d", arg))
		args = append(args, *req.PriceCents)
		arg++
	}
	if req.Enabled != nil {
		updates = append(updates, fmt.Sprintf("enabled = $%d", arg))
		args = append(args, *req.Enabled)
		arg++
	}

	if len(updates) == 0 {
		return r.GetProductByID(ctx, id)
	}

	updates = append(updates, "updated_at = NOW()")
	args = append(args, id)

	query := fmt.Sprintf(
		`UPDATE catalog.products
		 SET %s
		 WHERE id = $%d
		 RETURNING id, sku, name, price_cents, enabled, created_at, updated_at`,
		strings.Join(updates, ", "), arg,
	)

	var p Product
	err := r.db.QueryRow(ctx, query, args...).Scan(
		&p.ID, &p.SKU, &p.Name, &p.PriceCents, &p.Enabled, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrProductNotFound
		}
		return nil, fmt.Errorf("failed to update product: %w", err)
	}
	return &p, nil
}

// DeleteProduct deletes a product
func (r *Repository) DeleteProduct(ctx context.Context, id uuid.UUID) error {
	res, err := r.db.Exec(ctx, `DELETE FROM catalog.products WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("failed to delete product: %w", err)
	}
	if res.RowsAffected() == 0 {
		return ErrProductNotFound
	}
	return nil
}

// SaveOutboxEvent saves an event to outbox table
func (r *Repository) SaveOutboxEvent(ctx context.Context, aggregateID uuid.UUID, eventType string, payload interface{}) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}
	_, err = r.db.Exec(
		ctx,
		`INSERT INTO catalog.outbox (aggregate_id, event_type, payload)
		 VALUES ($1, $2, $3::jsonb)`,
		aggregateID, eventType, b,
	)
	if err != nil {
		return fmt.Errorf("failed to save outbox event: %w", err)
	}
	return nil
}

// GetPendingOutboxEvents retrieves pending outbox events
func (r *Repository) GetPendingOutboxEvents(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.db.Query(
		ctx,
		`SELECT id, aggregate_id, event_type, payload, created_at, processed_at
		 FROM catalog.outbox
		 WHERE processed_at IS NULL
		 ORDER BY created_at ASC
		 LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get pending outbox events: %w", err)
	}
	defer rows.Close()

	var out []OutboxRecord
	for rows.Next() {
		var e OutboxRecord
		if err := rows.Scan(&e.ID, &e.AggregateID, &e.EventType, &e.Payload, &e.CreatedAt, &e.ProcessedAt); err != nil {
			return nil, fmt.Errorf("failed to scan outbox event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// MarkOutboxEventProcessed marks an outbox event as processed
func (r *Repository) MarkOutboxEventProcessed(ctx context.Context, id int64) error {
	_, err := r.db.Exec(
		ctx,
		`UPDATE catalog.outbox SET processed_at = NOW() WHERE id = $1`,
		id,
	)
	if err != nil {
		return fmt.Errorf("failed to mark outbox event as processed: %w", err)
	}
	return nil
}

// OutboxRecord represents an outbox record
type OutboxRecord struct {
	ID          int64
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
	CreatedAt   time.Time
	ProcessedAt sql.NullTime
}
