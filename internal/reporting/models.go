package reporting

import (
	"time"

	"github.com/google/uuid"
)

// DailySales represents daily sales aggregation
type DailySales struct {
	Date        time.Time `json:"date"`
	AmountCents int64     `json:"amount_cents"`
	OrderCount  int       `json:"order_count"`
}

// OrdersByStatus represents orders aggregated by status
type OrdersByStatus struct {
	Status           string    `json:"status"`
	Count            int       `json:"count"`
	TotalAmountCents int64     `json:"total_amount_cents"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// SalesReportRequest represents request for sales report
type SalesReportRequest struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// SalesReportResponse represents sales report response
type SalesReportResponse struct {
	From        time.Time    `json:"from"`
	To          time.Time    `json:"to"`
	DailySales  []DailySales `json:"daily_sales"`
	TotalAmount int64        `json:"total_amount_cents"`
	TotalOrders int          `json:"total_orders"`
}

// OrdersByStatusResponse represents orders by status response
type OrdersByStatusResponse struct {
	OrdersByStatus []OrdersByStatus `json:"orders_by_status"`
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// Order event data structures
type OrderCreatedEventData struct {
	OrderID    uuid.UUID            `json:"order_id"`
	UserID     uuid.UUID            `json:"user_id,omitempty"`
	Items      []OrderItemEventData `json:"items"`
	TotalCents int                  `json:"total_cents"`
	CreatedAt  time.Time            `json:"created_at,omitempty"`
}

type OrderItemEventData struct {
	ProductID  uuid.UUID `json:"product_id"`
	Qty        int       `json:"qty"`
	PriceCents int       `json:"price_cents,omitempty"`
}

type OrderConfirmedEventData struct {
	OrderID     uuid.UUID `json:"order_id"`
	TotalCents  int       `json:"total_cents"`
	ConfirmedAt time.Time `json:"confirmed_at,omitempty"`
}

type OrderCancelledEventData struct {
	OrderID     uuid.UUID `json:"order_id"`
	CancelledAt time.Time `json:"cancelled_at,omitempty"`
}

type OrderFailedEventData struct {
	OrderID  uuid.UUID `json:"order_id"`
	Reason   string    `json:"reason,omitempty"`
	FailedAt time.Time `json:"failed_at,omitempty"`
}

// Payment event data structures
type PaymentAuthorizedEventData struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	OrderID     uuid.UUID `json:"order_id"`
	AmountCents int       `json:"amount_cents"`
}

type PaymentCapturedEventData struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	OrderID     uuid.UUID `json:"order_id"`
	AmountCents int       `json:"amount_cents"`
	CapturedAt  time.Time `json:"captured_at,omitempty"`
}

type PaymentRefundedEventData struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	OrderID     uuid.UUID `json:"order_id"`
	AmountCents int       `json:"amount_cents"`
	RefundedAt  time.Time `json:"refunded_at,omitempty"`
}

type PaymentFailedEventData struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	OrderID     uuid.UUID `json:"order_id"`
	AmountCents int       `json:"amount_cents"`
	Reason      string    `json:"reason,omitempty"`
}
