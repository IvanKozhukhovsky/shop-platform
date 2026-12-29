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
	Currency    string       `json:"currency"`
	From        time.Time    `json:"from"`
	To          time.Time    `json:"to"`
	DailySales  []DailySales `json:"daily_sales"`
	TotalAmount int64        `json:"total_amount_cents"`
	TotalOrders int          `json:"total_orders"`
}

// OrdersByStatusResponse represents orders by status response
type OrdersByStatusResponse struct {
	Currency       string           `json:"currency"`
	OrdersByStatus []OrdersByStatus `json:"orders_by_status"`
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// Order events carry the order snapshot. Older events may omit the total.
type orderEvent struct {
	OrderID             uuid.UUID `json:"order_id"`
	TotalCents          *int64    `json:"total_cents"`
	Currency            string    `json:"currency"`
	ConfirmedAt         time.Time `json:"confirmed_at"`
	PaymentID           uuid.UUID `json:"payment_id"`
	PaymentVersion      int64     `json:"payment_version"`
	RefundedAmountMinor int64     `json:"refunded_amount_minor"`
}
