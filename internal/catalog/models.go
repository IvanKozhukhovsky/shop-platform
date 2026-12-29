package catalog

import (
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/scope"
)

// CreateProductRequest represents request to create a product
type CreateProductRequest struct {
	Currency   string `json:"currency,omitempty"`
	SKU        string `json:"sku"`
	Name       string `json:"name"`
	PriceCents int    `json:"price_cents"`
	Enabled    bool   `json:"enabled,omitempty"`
}

// UpdateProductRequest represents request to update a product
type UpdateProductRequest struct {
	Name       *string `json:"name,omitempty"`
	PriceCents *int    `json:"price_cents,omitempty"`
	Enabled    *bool   `json:"enabled,omitempty"`
}

// Product identifies a single offer in its issuing application and shop.
type Product struct {
	scope.Pair
	Currency   string    `json:"currency,omitempty"`
	ID         uuid.UUID `json:"id"`
	SKU        string    `json:"sku"`
	Name       string    `json:"name"`
	PriceCents int       `json:"price_cents"`
	Enabled    bool      `json:"enabled"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type ProductResponse = Product

// ListProductsResponse represents paginated list of products
type ListProductsResponse struct {
	Products []ProductResponse `json:"products"`
	Total    int               `json:"total"`
	Page     int               `json:"page"`
	PageSize int               `json:"page_size"`
}

// ListProductsParams represents query parameters for listing products
type ListProductsParams struct {
	Page      int
	PageSize  int
	SortBy    string // "name", "price", "created_at"
	SortOrder string // "asc", "desc"
	Enabled   *bool
	Search    string // search by name or SKU
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// Event data structures for product events
type ProductCreatedEventData struct {
	scope.Pair
	Currency   string    `json:"currency,omitempty"`
	ProductID  uuid.UUID `json:"product_id"`
	SKU        string    `json:"sku"`
	Name       string    `json:"name"`
	PriceCents int       `json:"price_cents"`
	Enabled    bool      `json:"enabled"`
	CreatedAt  time.Time `json:"created_at"`
}

type ProductUpdatedEventData struct {
	scope.Pair
	Currency   string    `json:"currency,omitempty"`
	ProductID  uuid.UUID `json:"product_id"`
	SKU        string    `json:"sku"`
	Name       string    `json:"name,omitempty"`
	PriceCents *int      `json:"price_cents,omitempty"`
	Enabled    *bool     `json:"enabled,omitempty"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type ProductDeletedEventData struct {
	scope.Pair
	Currency  string    `json:"currency,omitempty"`
	ProductID uuid.UUID `json:"product_id"`
	SKU       string    `json:"sku"`
	DeletedAt time.Time `json:"deleted_at"`
}
