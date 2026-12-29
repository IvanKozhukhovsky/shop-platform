package inventory

import (
	"time"

	"shop-platform/internal/common/scope"

	"github.com/google/uuid"
)

// Stock represents stock quantity for a product
type Stock struct {
	ProductID uuid.UUID
	Qty       int
	UpdatedAt time.Time
}

// ReservationStatus represents reservation status
type ReservationStatus string

const (
	ReservationStatusReserved  ReservationStatus = "reserved"
	ReservationStatusReleased  ReservationStatus = "released"
	ReservationStatusCommitted ReservationStatus = "committed"
)

// Reservation represents a stock reservation for an order
type Reservation struct {
	ID        uuid.UUID
	OrderID   uuid.UUID
	ProductID uuid.UUID
	Qty       int
	Status    ReservationStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

// AdjustStockRequest represents request to adjust stock
type AdjustStockRequest struct {
	ProductID uuid.UUID `json:"product_id"`
	Delta     int       `json:"delta"` // Positive for increase, negative for decrease
}

// AdjustStockResponse represents response for stock adjustment
type AdjustStockResponse struct {
	ProductID uuid.UUID `json:"product_id"`
	Qty       int       `json:"qty"`
}

// CreateReservationRequest represents request to create a reservation
type CreateReservationRequest struct {
	pair    scope.Pair
	OrderID uuid.UUID                `json:"order_id"`
	Items   []ReservationItemRequest `json:"items"`
}

// ReservationItemRequest represents a single item in reservation request
type ReservationItemRequest struct {
	ProductID uuid.UUID `json:"product_id"`
	Qty       int       `json:"qty"`
}

// ReservationResponse represents response for reservation operations
type ReservationResponse struct {
	ID        uuid.UUID `json:"id"`
	OrderID   uuid.UUID `json:"order_id"`
	ProductID uuid.UUID `json:"product_id"`
	Qty       int       `json:"qty"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// ToResponse converts Reservation to ReservationResponse
func (r *Reservation) ToResponse() ReservationResponse {
	return ReservationResponse{
		ID:        r.ID,
		OrderID:   r.OrderID,
		ProductID: r.ProductID,
		Qty:       r.Qty,
		Status:    string(r.Status),
		CreatedAt: r.CreatedAt,
		UpdatedAt: r.UpdatedAt,
	}
}

// OrderCreatedEventData represents data from order.created event
type OrderCreatedEventData struct {
	scope.Pair
	OrderID    uuid.UUID                `json:"order_id"`
	UserID     uuid.UUID                `json:"user_id"`
	Items      []ReservationItemRequest `json:"items"`
	TotalCents int                      `json:"total_cents"`
}

func (req *CreateReservationRequest) eventData(data map[string]any) map[string]any {
	if req.pair.Valid() {
		data["application_id"] = req.pair.ApplicationID
		data["shop_id"] = req.pair.ShopID
	}
	return data
}
