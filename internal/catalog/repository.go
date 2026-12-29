package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/scope"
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

const productColumns = `id, sku, name, price_cents, enabled, created_at, updated_at, application_id, shop_id, currency`

func scanProduct(row pgx.Row) (*Product, error) {
	var p Product
	err := row.Scan(&p.ID, &p.SKU, &p.Name, &p.PriceCents, &p.Enabled, &p.CreatedAt, &p.UpdatedAt, &p.ApplicationID, &p.ShopID, &p.Currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrProductNotFound
	}
	if err != nil {
		return nil, err
	}
	return &p, nil
}

// ValidateScopes prevents accidentally switching a v2 database back to v1 or
// serving a legacy catalog with only partially adopted store data.
func (r *Repository) ValidateScopes(ctx context.Context, policy *scope.Policy) error {
	allowed := map[scope.Pair]bool{}
	if policy == nil {
		allowed[scope.Pair{}] = true
	}
	for _, p := range policy.Pairs() {
		allowed[p] = true
	}
	rows, err := r.db.Query(ctx, `SELECT application_id,shop_id FROM catalog.products
		UNION SELECT application_id,shop_id FROM catalog.outbox WHERE processed_at IS NULL`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var pair scope.Pair
		if err := rows.Scan(&pair.ApplicationID, &pair.ShopID); err != nil {
			return err
		}
		if !allowed[pair] {
			return errors.New("unmapped catalog scope, check migration and grants")
		}
	}
	return rows.Err()
}

// The mutation returns the exact offer used for the outbox event, including
// the original currency and SKU when a product is removed.
func (r *Repository) write(ctx context.Context, eventType string, payload func(*Product) any, query string, args ...any) (*Product, error) {
	var product *Product
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var err error
		product, err = scanProduct(tx.QueryRow(ctx, query, args...))
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "products_scoped_sku" {
				return ErrProductAlreadyExists
			}
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO catalog.outbox (aggregate_id,event_type,payload,application_id,shop_id)
			VALUES ($1,$2,$3,$4,$5)`, product.ID, eventType, payload(product), product.ApplicationID, product.ShopID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return product, nil
}

func (r *Repository) CreateProduct(ctx context.Context, req *CreateProductRequest) (*Product, error) {
	if req.PriceCents < 0 {
		return nil, ErrInvalidPrice
	}
	pair := scope.FromContext(ctx)
	return r.write(ctx, "product.created", func(p *Product) any {
		return ProductCreatedEventData{Pair: p.Pair, Currency: p.Currency, ProductID: p.ID, SKU: p.SKU, Name: p.Name, PriceCents: p.PriceCents, Enabled: p.Enabled, CreatedAt: p.CreatedAt}
	}, `INSERT INTO catalog.products(sku,name,price_cents,enabled,application_id,shop_id,currency)
		VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING `+productColumns, req.SKU, req.Name, req.PriceCents, req.Enabled, pair.ApplicationID, pair.ShopID, req.Currency)
}

func (r *Repository) GetProductByID(ctx context.Context, id uuid.UUID) (*Product, error) {
	pair := scope.FromContext(ctx)
	return scanProduct(r.db.QueryRow(ctx, `SELECT `+productColumns+` FROM catalog.products WHERE id=$1 AND application_id=$2 AND shop_id=$3`, id, pair.ApplicationID, pair.ShopID))
}

// ListProducts retrieves a paginated list of products with filters
func (r *Repository) ListProducts(ctx context.Context, params ListProductsParams) ([]Product, int, error) {
	// WHERE
	pair := scope.FromContext(ctx)
	where := []string{"application_id=$1", "shop_id=$2"}
	args := []interface{}{pair.ApplicationID, pair.ShopID}
	arg := 3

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
		`SELECT `+productColumns+`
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
		product, err := scanProduct(rows)
		if err != nil {
			return nil, 0, err
		}
		products = append(products, *product)
	}
	return products, total, rows.Err()
}

func (r *Repository) UpdateProduct(ctx context.Context, id uuid.UUID, req *UpdateProductRequest) (*Product, error) {
	if req.PriceCents != nil && *req.PriceCents < 0 {
		return nil, ErrInvalidPrice
	}
	if req.PriceCents == nil && req.Name == nil && req.Enabled == nil {
		return r.GetProductByID(ctx, id)
	}
	pair := scope.FromContext(ctx)
	return r.write(ctx, "product.updated", func(p *Product) any {
		data := ProductUpdatedEventData{Pair: p.Pair, Currency: p.Currency, ProductID: p.ID, SKU: p.SKU, PriceCents: req.PriceCents, Enabled: req.Enabled, UpdatedAt: p.UpdatedAt}
		if req.Name != nil {
			data.Name = *req.Name
		}
		return data
	}, `UPDATE catalog.products SET name=COALESCE($4,name),price_cents=COALESCE($5,price_cents),enabled=COALESCE($6,enabled),updated_at=now()
		WHERE id=$1 AND application_id=$2 AND shop_id=$3 RETURNING `+productColumns, id, pair.ApplicationID, pair.ShopID, req.Name, req.PriceCents, req.Enabled)
}

func (r *Repository) DeleteProduct(ctx context.Context, id uuid.UUID) error {
	pair := scope.FromContext(ctx)
	_, err := r.write(ctx, "product.deleted", func(p *Product) any {
		return ProductDeletedEventData{Pair: p.Pair, Currency: p.Currency, ProductID: p.ID, SKU: p.SKU, DeletedAt: time.Now()}
	}, `DELETE FROM catalog.products WHERE id=$1 AND application_id=$2 AND shop_id=$3 RETURNING `+productColumns, id, pair.ApplicationID, pair.ShopID)
	return err
}

// GetPendingOutboxEvents retrieves pending outbox events
func (r *Repository) GetPendingOutboxEvents(ctx context.Context, limit int) ([]OutboxRecord, error) {
	pair := scope.FromContext(ctx)
	rows, err := r.db.Query(
		ctx,
		`SELECT id, event_id, aggregate_id, event_type, payload, created_at, processed_at
		 FROM catalog.outbox
		 WHERE processed_at IS NULL AND application_id=$1 AND shop_id=$2
		 ORDER BY id
		 LIMIT $3`,
		pair.ApplicationID, pair.ShopID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get pending outbox events: %w", err)
	}
	defer rows.Close()

	var out []OutboxRecord
	for rows.Next() {
		e := OutboxRecord{Pair: pair}
		if err := rows.Scan(&e.ID, &e.EventID, &e.AggregateID, &e.EventType, &e.Payload, &e.CreatedAt, &e.ProcessedAt); err != nil {
			return nil, fmt.Errorf("failed to scan outbox event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// MarkOutboxEventProcessed marks an outbox event as processed
func (r *Repository) MarkOutboxEventProcessed(ctx context.Context, id int64) error {
	pair := scope.FromContext(ctx)
	_, err := r.db.Exec(
		ctx,
		`UPDATE catalog.outbox SET processed_at=now() WHERE id=$1 AND application_id=$2 AND shop_id=$3`,
		id, pair.ApplicationID, pair.ShopID,
	)
	if err != nil {
		return fmt.Errorf("failed to mark outbox event as processed: %w", err)
	}
	return nil
}

// OutboxRecord represents an outbox record
type OutboxRecord struct {
	scope.Pair
	EventID     uuid.UUID
	ID          int64
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
	CreatedAt   time.Time
	ProcessedAt sql.NullTime
}
