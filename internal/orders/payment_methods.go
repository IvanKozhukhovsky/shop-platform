package orders

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

// PaymentMethods returns a read-only quote. The caller cannot supply an amount,
// a provider account, a capture mode or a credential.
func (s *Service) PaymentMethods(ctx context.Context, req *PaymentMethodsRequest) (paymentv2.Methods, error) {
	order := &Order{Pair: scope.FromContext(ctx), Currency: strings.ToUpper(req.Currency)}
	if !order.Valid() {
		return paymentv2.Methods{}, ErrInvalidOrder
	}
	if req.OrderID != uuid.Nil {
		if req.Currency != "" || req.Items != nil {
			return paymentv2.Methods{}, ErrInvalidOrder
		}
		user, ok := ctx.Value(ownerKey{}).(uuid.UUID)
		if !ok || user == uuid.Nil {
			return paymentv2.Methods{}, ErrOrderNotFound
		}
		owned, err := s.repo.getOwnedOrder(ctx, req.OrderID, user)
		if err != nil {
			return paymentv2.Methods{}, err
		}
		if !owned.canRetry() {
			return paymentv2.Methods{}, ErrAttemptConflict
		}
		order = owned
	} else if err := s.priceBasket(ctx, order, req.Items); err != nil {
		return paymentv2.Methods{}, err
	}
	return s.methods(ctx, paymentv2.MethodQuery{AmountMinor: order.TotalCents, Currency: order.Currency})
}

// Only a saved selection needs the verified owner at Payments.
func (o *Order) selection(method, token string, saved uuid.UUID) paymentv2.MethodQuery {
	q := paymentv2.MethodQuery{AmountMinor: o.TotalCents, Currency: o.Currency, MethodID: method, InstrumentToken: token, SavedInstrumentID: saved}
	if saved != uuid.Nil {
		q.OwnerID = o.UserID
	}
	return q
}

// A selection is valid only if Payments approves that one method for this exact
// basket. Recheck at order creation regardless of a prior discovery request.
func (s *Service) methods(ctx context.Context, q paymentv2.MethodQuery) (paymentv2.Methods, error) {
	client, ok := s.paymentClient.(interface {
		Methods(context.Context, paymentv2.MethodQuery) (paymentv2.Methods, error)
	})
	if !ok {
		return paymentv2.Methods{}, ErrPaymentUnavailable
	}
	result, err := client.Methods(ctx, q)
	if errors.Is(err, ErrInvalidOrder) {
		return paymentv2.Methods{}, ErrInvalidOrder
	}
	if err != nil || result.Pair != scope.FromContext(ctx) || result.AmountMinor != q.AmountMinor || result.Currency != q.Currency || result.Methods == nil {
		return paymentv2.Methods{}, ErrPaymentUnavailable
	}
	seen := make(map[string]bool, len(result.Methods))
	for _, method := range result.Methods {
		if !paymentv2.ValidMethodID(method.MethodID) || seen[method.MethodID] || (method.CaptureMode != "manual" && method.CaptureMode != "automatic") {
			return paymentv2.Methods{}, ErrPaymentUnavailable
		}
		seen[method.MethodID] = true
	}
	if q.MethodID != "" && (len(result.Methods) != 1 || result.Methods[0].MethodID != q.MethodID ||
		(result.Methods[0].InstrumentRequired && q.InstrumentToken == "" && q.SavedInstrumentID == uuid.Nil) ||
		(q.SavedInstrumentID != uuid.Nil && result.Methods[0].CaptureMode != "manual")) {
		return paymentv2.Methods{}, ErrInvalidOrder
	}
	return result, nil
}

func (c *HTTPPaymentClient) Methods(ctx context.Context, q paymentv2.MethodQuery) (paymentv2.Methods, error) {
	var result paymentv2.Methods
	p := scope.FromContext(ctx)
	if q.SavedInstrumentID != uuid.Nil {
		if _, ok := c.policy.TokenWith(p, "payments.create", instrumentUse); !ok {
			return paymentv2.Methods{}, ErrPaymentUnavailable
		}
	}
	code, err := c.doV2(ctx, p, "methods", "/methods", "", q, &result)
	if code == http.StatusBadRequest {
		return paymentv2.Methods{}, ErrInvalidOrder
	}
	if err != nil || code != http.StatusOK {
		return paymentv2.Methods{}, ErrPaymentUnavailable
	}
	return result, nil
}
