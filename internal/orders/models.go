package orders

import (
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

// OrderStatus represents the status of an order
type OrderStatus string

const (
	OrderStatusPending   OrderStatus = "pending"
	OrderStatusConfirmed OrderStatus = "confirmed"
	OrderStatusCancelled OrderStatus = "cancelled"
	OrderStatusFailed    OrderStatus = "failed"
)

// Order represents an order entity
type Order struct {
	nextAction *paymentv2.NextAction
	scope.Pair
	ID          uuid.UUID
	UserID      uuid.UUID
	TotalCents  int
	MethodID    string
	CaptureMode string
	Currency    string
	orderState
	Items     []OrderItem
	CreatedAt time.Time
	UpdatedAt time.Time
}

// orderState is persisted under a row lock together with any resulting order event.
type orderState struct {
	RefundedAmountMinor      int
	PendingRefundAmountMinor int
	pendingRefundOwned       bool
	saleConfirmedAt          time.Time
	ReservationExpiresAt     time.Time
	attemptNo                int
	commandTries             int
	needsReview              bool
	retryKeyHash             string
	requestHash              string
	paymentVersion           int64
	operationID              uuid.UUID
	operation                string
	Status                   OrderStatus
	LatestPaymentID          uuid.UUID
	PaymentStatus            string
	paymentMethod            string
	savedInstrumentID        uuid.UUID
	clientSecret             string
	nextActionURL            string
	CancellationPending      bool
	cancellationAttempt      int
	command                  string
	reason                   string // only for the current status event
}

// OrderItem represents an item in an order
type OrderItem struct {
	OrderID    uuid.UUID
	ProductID  uuid.UUID
	Qty        int
	PriceCents int
	Currency   string
}

// OutboxRecord represents a record in the outbox table
type OutboxRecord struct {
	ID          int64
	EventID     uuid.UUID
	Aggregate   string
	EventType   string
	Payload     []byte
	CreatedAt   time.Time
	ProcessedAt *time.Time
}

// CreateOrderRequest represents a request to create an order
type CreateOrderRequest struct {
	IdempotencyKey      string             `json:"-"`
	Currency            string             `json:"currency,omitempty"`
	PaymentMethod       string             `json:"payment_method,omitempty"`
	MethodID            string             `json:"method_id,omitempty"`
	InstrumentToken     string             `json:"instrument_token,omitempty"`
	SavedInstrumentID   uuid.UUID          `json:"saved_instrument_id,omitzero"`
	ExpectedAmountMinor *int               `json:"expected_amount_minor,omitempty"`
	Items               []OrderItemRequest `json:"items"`
}

// PaymentMethodsRequest contains only a basket. Orders always computes its price.
type PaymentMethodsRequest struct {
	OrderID  uuid.UUID          `json:"order_id,omitzero"`
	Currency string             `json:"currency,omitempty"`
	Items    []OrderItemRequest `json:"items"`
}

// OrderItemRequest represents a single item in order creation request
type OrderItemRequest struct {
	ProductID uuid.UUID `json:"product_id"`
	Qty       int       `json:"qty"`
}

// OrderResponse represents the response for order operations
type OrderResponse struct {
	RefundedAmountMinor      int                   `json:"refunded_amount_minor"`
	PendingRefundAmountMinor int                   `json:"pending_refund_amount_minor"`
	RefundableAmountMinor    int                   `json:"refundable_amount_minor"`
	ReservationExpiresAt     time.Time             `json:"reservation_expires_at,omitzero"`
	CanRetry                 bool                  `json:"can_retry"`
	NextAction               *paymentv2.NextAction `json:"next_action,omitempty"`
	ApplicationID            uuid.UUID             `json:"application_id,omitzero"`
	ShopID                   uuid.UUID             `json:"shop_id,omitzero"`
	ID                       uuid.UUID             `json:"id"`
	UserID                   uuid.UUID             `json:"user_id"`
	Status                   string                `json:"status"`
	TotalCents               int                   `json:"total_cents"`
	Currency                 string                `json:"currency"`
	MethodID                 string                `json:"method_id,omitempty"`
	CaptureMode              string                `json:"capture_mode,omitempty"`
	PaymentStatus            string                `json:"payment_status,omitempty"`
	CancellationPending      bool                  `json:"cancellation_pending"`
	ClientSecret             string                `json:"client_secret,omitempty"`
	NextActionURL            string                `json:"next_action_url,omitempty"`
	LatestPaymentID          uuid.UUID             `json:"latest_payment_id,omitzero"`
	Items                    []OrderItemResponse   `json:"items"`
	CreatedAt                time.Time             `json:"created_at"`
	UpdatedAt                time.Time             `json:"updated_at"`
}

// OrderItemResponse represents a single item in order response
type OrderItemResponse struct {
	ProductID  uuid.UUID `json:"product_id"`
	Qty        int       `json:"qty"`
	PriceCents int       `json:"price_cents"`
	Currency   string    `json:"currency"`
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// ToResponse converts Order to OrderResponse
func (o *Order) ToResponse() OrderResponse {
	items := make([]OrderItemResponse, len(o.Items))
	for i, item := range o.Items {
		items[i] = OrderItemResponse{
			ProductID:  item.ProductID,
			Qty:        item.Qty,
			PriceCents: item.PriceCents,
			Currency:   item.Currency,
		}
	}

	resp := OrderResponse{
		ApplicationID: o.ApplicationID, ShopID: o.ShopID,
		ID:                  o.ID,
		UserID:              o.UserID,
		Status:              string(o.Status),
		TotalCents:          o.TotalCents,
		Currency:            o.Currency,
		PaymentStatus:       o.PaymentStatus,
		CancellationPending: o.CancellationPending,
		LatestPaymentID:     o.LatestPaymentID,
		Items:               items,
		CreatedAt:           o.CreatedAt,
		UpdatedAt:           o.UpdatedAt,
	}
	if o.Valid() {
		resp.MethodID, resp.CaptureMode = o.MethodID, o.CaptureMode
		resp.ReservationExpiresAt = o.ReservationExpiresAt
		resp.CanRetry = o.canRetry()
		resp.RefundedAmountMinor = o.RefundedAmountMinor
		resp.PendingRefundAmountMinor = o.PendingRefundAmountMinor
		if o.PaymentStatus == "captured" || o.PaymentStatus == "refund_pending" {
			resp.RefundableAmountMinor = o.TotalCents - o.RefundedAmountMinor - o.PendingRefundAmountMinor
		}
	}
	if o.Status == OrderStatusPending && !o.expired() && !o.CancellationPending && o.PaymentStatus == "requires_action" {
		if o.Valid() {
			resp.NextAction = o.nextAction
		} else {
			resp.ClientSecret, resp.NextActionURL = o.clientSecret, o.nextActionURL
		}
	}
	return resp
}
