package payments

import (
	"context"
	"errors"
	"net/url"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

// Consent withdrawal commits first. A timeout can never restore eligibility;
// subsequent requests and the worker use the original detach key.
func (s *Service) detachInstrument(ctx context.Context, pair scope.Pair, in paymentv2.DetachInstrumentRequest) (bool, error) {
	if in.OwnerID == uuid.Nil || in.SavedInstrumentID == uuid.Nil {
		return false, errInvalidRequest
	}
	var done bool
	err := s.repo.db.QueryRow(ctx, `UPDATE payments.saved_instruments
  SET revoked_at=coalesce(revoked_at,now()),retry_at=now()+interval '1 minute'
  WHERE id=$1 AND owner_id=$2 AND application_id=$3 AND shop_id=$4 AND confirmed_at IS NOT NULL
  RETURNING detached_at IS NOT NULL`, in.SavedInstrumentID, in.OwnerID, pair.ApplicationID, pair.ShopID).Scan(&done)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrPaymentNotFound
	}
	if err != nil || done {
		return done, err
	}
	return s.finishDetach(ctx, in.SavedInstrumentID) == nil, nil
}

func (s *Service) finishDetach(ctx context.Context, id uuid.UUID) error {
	var ref, customer, account string
	var conn, key, setup uuid.UUID
	var intent string
	var pair scope.Pair
	var busy bool
	err := s.repo.db.QueryRow(ctx, `SELECT i.connection_id,i.account_id,i.application_id,i.shop_id,coalesce(i.method_ref,''),
    i.setup_id,coalesce(i.intent_ref,''),i.detach_key,coalesce(u.customer_ref,''),EXISTS(SELECT FROM payments.payment_instruments b
      JOIN payments.idempotency_keys k ON k.payment_id=b.payment_id
      WHERE b.instrument_id=i.id AND b.dispatched AND k.operation='authorize' AND k.response_status=0)
   FROM payments.saved_instruments i JOIN payments.instrument_customers u USING(connection_id,owner_id)
   WHERE i.id=$1 AND i.revoked_at IS NOT NULL AND i.detached_at IS NULL`, id).
		Scan(&conn, &account, &pair.ApplicationID, &pair.ShopID, &ref, &setup, &intent, &key, &customer, &busy)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if busy {
		return errBusy
	}
	c := s.registry.connections[conn]
	if c == nil || c.Pair != pair || c.Account != account || c.Provider != ProviderStripe {
		return errConnection
	}
	stripe, ok := c.provider.(*StripeProvider)
	if ref == "" && intent == "" {
		return s.closeSetup(ctx, id)
	}
	if !ok || !customerID.MatchString(customer) {
		return errConnection
	}
	if ref == "" {
		return s.abandonSetup(ctx, c, stripe, id, setup, intent, customer)
	}
	// A lost successful response can be confirmed by GET. Never detach a
	// method whose remote owner no longer matches this customer.
	method, err := c.readMethod(ctx, ref)
	if err != nil {
		return err
	}
	if !method.Customer.detached {
		if method.Customer.id != customer {
			return errInstrumentState
		}
		obj, err := stripe.request(ctx, "/v1/payment_methods/"+ref+"/detach", url.Values{}, key, nil)
		if err != nil || obj.ID != ref || !obj.Customer.detached || obj.Live == nil || *obj.Live != (c.Mode == "live") {
			return errConnection
		}
	}
	_, err = s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments SET detached_at=now(),retry_at=NULL,
    method_ref=NULL,intent_ref=NULL,brand=NULL,last4=NULL,exp_year=NULL,exp_month=NULL
  WHERE id=$1 AND revoked_at IS NOT NULL AND method_ref=$2`, id, ref)
	return err
}

// A notification can be late or signed with a rotated key. Resolve its
// reference only on the original account before revoking locally.
func (s *Service) externalDetach(ctx context.Context, c *connection, ref string) error {
	var known bool
	err := s.repo.db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM payments.saved_instruments WHERE connection_id=$1 AND
     account_id=$2 AND method_hash=$3 AND method_ref=$4 AND revoked_at IS NULL)`, c.ID, c.Account, idempotency.HashKey(ref), ref).Scan(&known)
	if err != nil || !known {
		return err
	}
	if err := s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return err
	}
	method, err := c.readMethod(ctx, ref)
	if err != nil || !method.Customer.detached {
		return err
	}
	return s.recordExternalDetach(ctx, c, ref)
}

func (s *Service) recordExternalDetach(ctx context.Context, c *connection, ref string) error {
	_, err := s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments SET revoked_at=now(),retry_at=now()
  WHERE connection_id=$1 AND account_id=$2 AND method_hash=$3 AND method_ref=$4 AND revoked_at IS NULL`,
		c.ID, c.Account, idempotency.HashKey(ref), ref)
	return err
}

func (s *Service) closeSetup(ctx context.Context, id uuid.UUID) error {
	_, err := s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments SET detached_at=now(),intent_ref=NULL,retry_at=NULL
    WHERE id=$1 AND revoked_at IS NOT NULL AND confirmed_at IS NULL AND method_ref IS NULL`, id)
	return err
}

// A successful SDK confirmation may outlive the browser tab. Only a verified
// SetupIntent on the original account can identify the method to unlink.
func (s *Service) abandonSetup(ctx context.Context, c *connection, stripe *StripeProvider, id, setup uuid.UUID, intent, customer string) error {
	if !setupIntentID.MatchString(intent) {
		return errConnection
	}
	path := "/v1/setup_intents/" + intent
	obj, err := stripe.request(ctx, path, nil, uuid.Nil, nil)
	if err != nil || obj.ID != intent || !c.matchesSetup(obj, setup, customer) {
		return errConnection
	}
	switch obj.Status {
	case "requires_action", "requires_confirmation", "requires_payment_method":
		obj, err = stripe.request(ctx, path+"/cancel", url.Values{}, id, nil)
		if err != nil || obj.ID != intent || !c.matchesSetup(obj, setup, customer) || obj.Status != "canceled" {
			return errConnection
		}
		return s.closeSetup(ctx, id)
	case "canceled":
		return s.closeSetup(ctx, id)
	case "succeeded":
		if !validCardToken(obj.PaymentMethod) {
			return errInstrumentState
		}
		tag, err := s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments SET method_ref=$2,method_hash=$3
    WHERE id=$1 AND revoked_at IS NOT NULL AND detached_at IS NULL AND confirmed_at IS NULL AND method_ref IS NULL`,
			id, obj.PaymentMethod, idempotency.HashKey(obj.PaymentMethod))
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			// Another setup already owns this method. Do not revoke its consent.
			return s.closeSetup(ctx, id)
		}
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		return s.finishDetach(ctx, id)
	default:
		return errBusy
	}
}

func (s *Service) revokeInstruments(ctx context.Context) error {
	if err := s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return err
	}
	_, err := s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments i SET revoked_at=now(),retry_at=now()
   WHERE revoked_at IS NULL AND ((confirmed_at IS NOT NULL AND NOT (`+validExpiry+`))
     OR (confirmed_at IS NULL AND expires_at<=now()))`)
	if err != nil {
		return err
	}
	rows, err := s.repo.db.Query(ctx, `UPDATE payments.saved_instruments SET retry_at=now()+interval '1 minute'
  WHERE id IN (SELECT id FROM payments.saved_instruments WHERE revoked_at IS NOT NULL
    AND detached_at IS NULL AND retry_at<=now() ORDER BY retry_at LIMIT 20 FOR UPDATE SKIP LOCKED) RETURNING id`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	var last error
	for _, id := range ids {
		if err = s.finishDetach(ctx, id); err != nil && !errors.Is(err, errBusy) {
			last = errConnection
		}
	}
	return last
}
