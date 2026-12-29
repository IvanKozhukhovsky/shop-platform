package orders

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

var (
	ErrCheckoutConflict     = errors.New("idempotency key already used for a different checkout")
	ErrInvalidOrder         = errors.New("invalid items, currency or payment method")
	ErrCancellationDeclined = errors.New("cancellation declined")
	ErrCancellationPending  = errors.New("cancellation pending")
	ErrPaymentUnavailable   = errors.New("payment operation not yet resolved")
	currencyCode            = regexp.MustCompile(`^[A-Z]{3}$`)
)

type CatalogClient interface {
	GetProductPrice(ctx context.Context, productID uuid.UUID) (int, error)
}

type Service struct {
	reservationTTL time.Duration
	repo           *Repository
	logger         *zap.Logger
	metrics        *Metrics
	paymentClient  PaymentClient
	catalogClient  CatalogClient
	currency       string
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, paymentClient PaymentClient, catalogClient CatalogClient, currency string) *Service {
	return &Service{
		repo: repo, logger: logger, metrics: metrics, paymentClient: paymentClient,
		catalogClient: catalogClient, currency: currency, reservationTTL: DefaultReservationTTL,
	}
}

// Canonicalize the basket independently of line order, current prices and
// request formatting. Store neither the original key nor the raw request.
type checkout struct {
	keyHash     string
	requestHash string
}

func checkoutFingerprint(req CreateOrderRequest) (checkout, error) {
	if req.IdempotencyKey == "" {
		return checkout{}, nil
	}
	// Hash both spellings of the card instrument exactly as legacy checkouts.
	if req.MethodID == "card" {
		req.MethodID = ""
		if req.InstrumentToken != "" {
			req.PaymentMethod, req.InstrumentToken = req.InstrumentToken, ""
		}
	}
	req.Items = slices.Clone(req.Items)
	slices.SortFunc(req.Items, func(a, b OrderItemRequest) int {
		return bytes.Compare(a.ProductID[:], b.ProductID[:])
	})
	body, err := json.Marshal(req)
	if err != nil {
		return checkout{}, err
	}
	return checkout{keyHash: idempotency.HashKey(req.IdempotencyKey), requestHash: idempotency.HashKey(string(body))}, nil
}

// A scoped checkout must always read a store offer, never a global price.
func (s *Service) offer(ctx context.Context, productID uuid.UUID) (int, string, error) {
	if scope.FromContext(ctx) == (scope.Pair{}) {
		price, err := s.catalogClient.GetProductPrice(ctx, productID)
		return price, s.currency, err
	}
	client, ok := s.catalogClient.(interface {
		GetOffer(context.Context, uuid.UUID) (int, string, error)
	})
	if !ok {
		return 0, "", errors.New("scoped catalog is unavailable")
	}
	return client.GetOffer(ctx, productID)
}

// Calculate a quote from the current offers for both method discovery and
// checkout. A previous quote never authorizes a reservation at a stale price.
func (s *Service) priceBasket(ctx context.Context, order *Order, items []OrderItemRequest) error {
	if len(items) == 0 || (!order.Valid() && order.Currency != s.currency) {
		return ErrInvalidOrder
	}
	seen := make(map[uuid.UUID]bool, len(items))
	for _, item := range items {
		if item.ProductID == uuid.Nil || seen[item.ProductID] || item.Qty <= 0 || item.Qty > math.MaxInt32 {
			return ErrInvalidOrder
		}
		seen[item.ProductID] = true
		price, currency, err := s.offer(ctx, item.ProductID)
		if err != nil {
			return fmt.Errorf("get product price: %w", err)
		}
		if order.Currency == "" {
			order.Currency = currency
		}
		if !currencyCode.MatchString(currency) || order.Currency != currency || price < 0 || price > (math.MaxInt32-order.TotalCents)/item.Qty {
			return ErrInvalidOrder
		}
		order.TotalCents += price * item.Qty
		order.Items = append(order.Items, OrderItem{
			OrderID: order.ID, ProductID: item.ProductID, Qty: item.Qty, PriceCents: price, Currency: currency,
		})
	}
	if order.TotalCents == 0 {
		return ErrInvalidOrder
	}
	return nil
}

func (s *Service) CreateOrder(ctx context.Context, userID uuid.UUID, req *CreateOrderRequest) (*Order, error) {
	if userID == uuid.Nil {
		return nil, ErrInvalidOrder
	}
	normalized := *req
	normalized.Currency = strings.ToUpper(req.Currency)
	pair := scope.FromContext(ctx)
	if normalized.Currency == "" && !pair.Valid() {
		normalized.Currency = s.currency
	}
	if !pair.Valid() && (req.MethodID != "" || req.InstrumentToken != "" || req.ExpectedAmountMinor != nil || len(req.PaymentMethod) > 255) {
		return nil, ErrInvalidOrder
	}
	if req.SavedInstrumentID != uuid.Nil && (!pair.Valid() || req.MethodID != "card" || req.InstrumentToken != "" || req.PaymentMethod != "") {
		return nil, ErrInvalidOrder
	}
	if normalized.MethodID == "" {
		normalized.MethodID = "card"
	}
	if req.PaymentMethod != "" {
		if normalized.MethodID != "card" || req.InstrumentToken != "" {
			return nil, ErrInvalidOrder
		}
		normalized.InstrumentToken, normalized.PaymentMethod = req.PaymentMethod, ""
	}
	if !paymentv2.ValidMethodID(normalized.MethodID) || !paymentv2.ValidInstrumentToken(normalized.InstrumentToken) {
		return nil, ErrInvalidOrder
	}
	fingerprint, err := checkoutFingerprint(normalized)
	if err != nil {
		return nil, err
	}
	if fingerprint.keyHash != "" {
		existing, err := s.repo.checkoutOrder(ctx, userID, fingerprint)
		if errors.Is(err, ErrCheckoutConflict) && pair.Valid() && normalized.Currency == "" {
			// Before store offers, an omitted currency was hashed as ORDERS_CURRENCY.
			// Retry only that existing key, never insert using the legacy fingerprint.
			normalized.Currency = s.currency
			legacy, err := checkoutFingerprint(normalized)
			if err != nil {
				return nil, err
			}
			return s.repo.checkoutOrder(ctx, userID, legacy)
		}
		if !errors.Is(err, ErrOrderNotFound) {
			return existing, err
		}
	}
	now := time.Now()
	order := &Order{
		Pair: pair, ID: uuid.New(), UserID: userID, Currency: normalized.Currency, CreatedAt: now, UpdatedAt: now,
		MethodID: normalized.MethodID, CaptureMode: "manual",
		orderState: orderState{Status: OrderStatusPending, paymentMethod: normalized.InstrumentToken, savedInstrumentID: normalized.SavedInstrumentID},
	}
	if err := s.priceBasket(ctx, order, req.Items); err != nil {
		return nil, err
	}
	// A quote is a guard, never a source for the amount to charge.
	if req.ExpectedAmountMinor != nil && (*req.ExpectedAmountMinor != order.TotalCents || req.Currency == "") {
		return nil, ErrInvalidOrder
	}
	if pair.Valid() {
		result, err := s.methods(ctx, order.selection(order.MethodID, order.paymentMethod, order.savedInstrumentID))
		if err != nil {
			return nil, err
		}
		order.CaptureMode = result.Methods[0].CaptureMode
	}
	data := map[string]interface{}{
		"order_id": order.ID, "user_id": userID, "total_cents": order.TotalCents,
		"currency": order.Currency, "items": req.Items,
	}
	if pair.Valid() {
		data["items"] = order.ToResponse().Items
	}
	if err := s.repo.CreateOrderWithOutbox(ctx, order, fingerprint, data); err != nil {
		if errors.Is(err, errCheckoutExists) {
			// A concurrent request committed the key after our initial read.
			return s.repo.checkoutOrder(ctx, userID, fingerprint)
		}
		return nil, fmt.Errorf("create order: %w", err)
	}
	s.metrics.RecordOrderCreated()
	return order, nil
}

func (s *Service) GetOrder(ctx context.Context, orderID, userID uuid.UUID) (*Order, error) {
	o, err := s.repo.getOwnedOrder(ctx, orderID, userID)
	if err != nil {
		return nil, err
	}
	if err := s.ownerAction(ctx, o); err != nil {
		return nil, ErrPaymentUnavailable
	}
	return o, nil
}

func (s *Service) update(ctx context.Context, id uuid.UUID, apply func(*Order) error) (*Order, error) {
	return s.updateWithReceipt(ctx, id, nil, apply)
}

func (s *Service) updateWithReceipt(ctx context.Context, id uuid.UUID, receipt *paymentReceipt, apply func(*Order) error) (*Order, error) {
	order, previous, err := s.repo.transition(ctx, id, receipt, apply)
	if err != nil {
		return nil, err
	}
	if order.Status != previous {
		switch order.Status {
		case OrderStatusConfirmed:
			s.metrics.RecordOrderConfirmed()
		case OrderStatusCancelled:
			s.metrics.RecordOrderCancelled()
		case OrderStatusFailed:
			s.metrics.RecordOrderFailed()
		}
	}
	return order, nil
}

func (s *Service) CancelOrder(ctx context.Context, orderID, userID uuid.UUID) error {
	order, err := s.update(ctx, orderID, func(order *Order) error {
		if order.UserID != userID || userID == uuid.Nil {
			return ErrOrderNotFound
		}
		return order.requestCancellation()
	})
	if err != nil || order.Status == OrderStatusCancelled {
		return err
	}
	if err := s.dispatch(ctx, orderID); err != nil {
		s.logger.Warn("cancellation command pending retry", zap.String("order_id", orderID.String()), zap.Error(err))
		return ErrPaymentUnavailable
	}
	order, err = s.GetOrder(ctx, orderID, userID)
	if err != nil {
		return err
	}
	if order.CancellationPending {
		return ErrCancellationPending
	}
	if order.Status != OrderStatusCancelled {
		return ErrCancellationDeclined
	}
	return nil
}

// HandleEvent validates the envelope and the active payment before any side effects.
func (s *Service) HandleEvent(ctx context.Context, event *kafka.Event) error {
	if event.SchemaVersion == 2 {
		return s.handlePaymentV2(ctx, event)
	}
	switch event.EventType {
	case "inventory.reserved", "inventory.insufficient":
		return s.handleInventory(ctx, event)
	case "payment.authorized", "payment.captured", "payment.failed", "payment.voided",
		"payment.refunded", "payment.refund_failed":
	default:
		return nil
	}
	if !slices.Contains(s.repo.pairs, scope.Pair{}) || (event.Topic != "" && event.Topic != "payments.events") {
		return nil
	}
	ctx = scope.WithContext(ctx, scope.Pair{})
	var data paymentResult
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}
	if data.PaymentID == uuid.Nil || data.OrderID == uuid.Nil ||
		event.AggregateID != data.PaymentID.String() || event.SchemaVersion != 1 {
		return nil
	}
	return s.applyEvent(ctx, data.OrderID, func(o *Order) {
		if !data.matches(o) {
			return
		}
		if (event.EventType == "payment.refund_failed" || event.EventType == "payment.refunded") &&
			data.OperationKeySHA256 != idempotency.HashKey(o.paymentKey(refund)) {
			return
		}
		if event.EventType == "payment.refund_failed" {
			if data.Status == "captured" && o.CancellationPending && (o.PaymentStatus == "refund_pending" || o.command == refund) {
				o.declineCancellation()
			}
			return
		}
		if event.EventType == "payment."+data.Status {
			o.applyPaymentStatus(data.Status)
		}
	})
}

func (s *Service) handleInventory(ctx context.Context, event *kafka.Event) error {
	pair, err := scope.InventoryEventPair(event.Topic, event.SchemaVersion, event.AggregateID, event.Data, s.repo.pairs)
	if err != nil {
		return nil
	}
	var data struct {
		OrderID      uuid.UUID          `json:"order_id"`
		Reservations []OrderItemRequest `json:"reservations"`
		Items        []OrderItemRequest `json:"items"`
	}
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}
	ctx = scope.WithContext(ctx, pair)
	items := data.Items
	if event.EventType == "inventory.reserved" && data.Reservations != nil {
		items = data.Reservations
	}
	// Order lines are immutable. Partial reservations must not initiate payment for the entire order.
	if ok, err := s.repo.matchesItems(ctx, data.OrderID, items); !ok || err != nil {
		return err
	}
	return s.applyEvent(ctx, data.OrderID, func(o *Order) {
		if o.Status != OrderStatusPending || o.LatestPaymentID != uuid.Nil {
			return
		}
		if event.EventType == "inventory.insufficient" {
			o.finish(OrderStatusFailed, "insufficient_stock")
			return
		}
		if pair.Valid() {
			start := event.OccurredAt
			now := time.Now()
			if start.After(now) {
				start = now
			}
			o.ReservationExpiresAt = start.Add(s.reservationTTL)
			if o.expired() {
				o.finish(OrderStatusCancelled, "reservation_expired")
				return
			}
		}
		// Persist the ID before calling Payments, so even a webhook arriving
		// before the HTTP reply can be correlated with this exact attempt.
		o.LatestPaymentID = uuid.New()
		o.PaymentStatus, o.command = "pending", authorize
	})
}

func (s *Service) applyEvent(ctx context.Context, id uuid.UUID, apply func(*Order)) error {
	var dispatch bool
	_, err := s.update(ctx, id, func(o *Order) error {
		before := o.command
		apply(o)
		dispatch = o.command != "" && o.command != before
		return nil
	})
	if errors.Is(err, ErrOrderNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if dispatch {
		// The command is durable at this point. Retries do not require Kafka redelivery.
		if err := s.dispatch(ctx, id); err != nil {
			s.logger.Warn("payment command pending retry", zap.String("order_id", id.String()), zap.Error(err))
		}
	}
	return nil
}
