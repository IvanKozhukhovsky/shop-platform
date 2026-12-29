package payments

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/idempotency"
)

func validSelection(method string, owner, id uuid.UUID, token string) bool {
	return (owner == uuid.Nil && id == uuid.Nil) ||
		(owner != uuid.Nil && id != uuid.Nil && method == "card" && token == "")
}

type instrumentDB interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (o offer) checkInstrument(ctx context.Context, db instrumentDB, owner, id uuid.UUID, token string) error {
	c := o.connection
	if !validSelection(o.method.MethodID, owner, id, token) {
		return errInvalidRequest
	}
	if id == uuid.Nil {
		if !c.provider.ValidateInstrument(o.method.MethodID, o.method.CaptureMode, token) {
			return errInvalidRequest
		}
		if token == "" || c.ID == uuid.Nil {
			return nil
		}
		// A raw token must never be an alternative way to select a saved (or
		// previously revoked) instrument, even after account rotation.
		var known bool
		err := db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM payments.saved_instruments WHERE method_hash=$1)`, idempotency.HashKey(token)).Scan(&known)
		if err != nil {
			return err
		}
		if known {
			return errInvalidRequest
		}
		return nil
	}
	if c.ID == uuid.Nil || c.Provider != ProviderStripe || o.method.CaptureMode != "manual" {
		return errInvalidRequest
	}
	var ok bool
	err := db.QueryRow(ctx, `SELECT true FROM payments.saved_instruments i
 WHERE i.id=$1 AND i.owner_id=$2 AND i.application_id=$3 AND i.shop_id=$4
 AND i.connection_id=$5 AND i.account_id=$6 AND `+activeInstrument+` FOR SHARE`,
		id, owner, c.ApplicationID, c.ShopID, c.ID, c.Account).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) {
		return errInvalidRequest
	}
	return err
}

// The operation journal carries a local binding, never a second copy of the
// token. Check the remote owner first, then serialize dispatch with revocation
// without holding a DB transaction over the network.
func (s *Service) savedAuthorization(ctx context.Context, p *Payment, input *ProviderInput) error {
	c := s.registry.connections[p.ConnectionID]
	if c == nil || c.Pair != p.Pair || c.Account != p.AccountID || c.Provider != ProviderStripe {
		return errConnection
	}
	var instrument uuid.UUID
	var dispatched, active bool
	var card stripeCard
	err := s.repo.db.QueryRow(ctx, `SELECT i.id,b.dispatched,`+activeInstrument+`,
    i.method_ref,u.customer_ref,i.brand,i.last4,i.exp_month,i.exp_year
  FROM payments.payment_instruments b
  JOIN payments.saved_instruments i ON (i.id,i.owner_id,i.connection_id)=(b.instrument_id,b.owner_id,b.connection_id)
  JOIN payments.instrument_customers u ON (u.connection_id,u.owner_id)=(i.connection_id,i.owner_id)
  WHERE b.payment_id=$1 AND b.connection_id=$2 AND i.application_id=$3 AND i.shop_id=$4 AND i.account_id=$5 AND i.detached_at IS NULL`,
		p.ID, c.ID, c.ApplicationID, c.ShopID, c.Account).Scan(&instrument, &dispatched, &active, &input.PaymentMethod, &input.customer,
		&card.Brand, &card.Last4, &card.ExpMonth, &card.ExpYear)
	if errors.Is(err, pgx.ErrNoRows) {
		return errInstrumentState
	}
	if err != nil {
		return err
	}
	if !customerID.MatchString(input.customer) || !validCardToken(input.PaymentMethod) {
		return errConnection
	}
	// A lost response can only be recovered by retrying the identical POST
	// on the original account and key, never a new attempt after revocation.
	if dispatched {
		return nil
	}
	if !active {
		return errInstrumentState
	}
	if err = s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return err
	}
	eligible := false
	for _, o := range s.registry.offers(p.Pair, p.Currency, p.AmountCents) {
		if o.connection.ID == c.ID && o.method.MethodID == p.MethodID && o.method.CaptureMode == p.CaptureMode {
			eligible = true
		}
	}
	if !eligible {
		return errInstrumentState
	}
	method, err := c.readMethod(ctx, input.PaymentMethod)
	if err != nil {
		return err
	}
	if method.Customer.detached {
		if err := s.recordExternalDetach(ctx, c, input.PaymentMethod); err != nil {
			return err
		}
		return errInstrumentState
	}
	if method.Customer.id != input.customer || method.Type != "card" || method.Card != card || !card.valid() {
		return errInstrumentState
	}
	tag, err := s.repo.db.Exec(ctx, `WITH eligible AS (
    SELECT i.id FROM payments.saved_instruments i JOIN payments.connections c ON i.connection_id=c.id
    WHERE i.id=$1 AND c.enabled AND c.revision=$2 AND `+activeInstrument+` FOR SHARE OF c,i)
  UPDATE payments.payment_instruments b SET dispatched=true FROM eligible
  WHERE b.instrument_id=eligible.id AND b.payment_id=$3`, instrument, s.registry.revision, p.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		if err = s.registry.checkRevision(ctx, s.repo.db); err != nil {
			return err
		}
		return errInstrumentState
	}
	return nil
}
