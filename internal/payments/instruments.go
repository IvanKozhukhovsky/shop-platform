package payments

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

var (
	customerID         = regexp.MustCompile("^cus_[A-Za-z0-9_]{1,128}$")
	setupIntentID      = regexp.MustCompile("^seti_[A-Za-z0-9_]{1,128}$")
	setupSecretSuffix  = regexp.MustCompile("^[A-Za-z0-9_-]{1,256}$")
	lastFour           = regexp.MustCompile("^[0-9]{4}$")
	errInstrumentState = errors.New("instrument unavailable")
)

type stripeCard struct {
	Brand    string `json:"brand"`
	Last4    string `json:"last4"`
	ExpMonth int    `json:"exp_month"`
	ExpYear  int    `json:"exp_year"`
}

func (card stripeCard) valid() bool {
	switch card.Brand {
	case "amex", "cartes_bancaires", "diners", "discover", "eftpos_au", "jcb", "link", "mastercard", "unionpay", "visa", "unknown":
	default:
		return false
	}
	now := time.Now().UTC()
	return lastFour.MatchString(card.Last4) && card.ExpYear <= 9999 && card.ExpMonth >= 1 && card.ExpMonth <= 12 &&
		card.ExpYear*100+card.ExpMonth >= now.Year()*100+int(now.Month())
}

func (c *connection) matchesSetup(obj *stripeObject, setup uuid.UUID, customer string) bool {
	return obj.Live != nil && *obj.Live == (c.Mode == "live") && obj.Usage == "on_session" &&
		obj.Metadata.InternalSetupID == setup.String() && obj.Customer.id == customer && customerID.MatchString(customer)
}

func (r *ProviderRegistry) instrumentConnection(pair scope.Pair, currency string) (*connection, *StripeProvider, error) {
	for _, c := range r.connections {
		stripe, ok := c.provider.(*StripeProvider)
		if !ok || !c.Enabled || c.Provider != ProviderStripe || c.Pair != pair {
			continue
		}
		for _, cap := range c.Capabilities {
			if cap.Method == "card" && cap.Mode == "manual" && slices.Contains(cap.Currencies, currency) {
				return c, stripe, nil
			}
		}
	}
	return nil, nil, errInvalidRequest
}

// Reserve both idempotency keys and explicit consent before reaching Stripe.
// Concurrent setups for one customer use the same provider key. A stale
// unresolved customer creation needs manual reconciliation, never a new key.
func (s *Service) setupInstrument(ctx context.Context, pair scope.Pair, in paymentv2.SetupInstrumentRequest, key string) (paymentv2.SetupInstrumentResponse, error) {
	var out paymentv2.SetupInstrumentResponse
	if in.OwnerID == uuid.Nil || !in.Consent || !currencyCode.MatchString(in.Currency) || !visibleKey.MatchString(key) {
		return out, errInvalidRequest
	}
	if err := s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return out, err
	}
	c, stripe, err := s.registry.instrumentConnection(pair, in.Currency)
	if err != nil {
		return out, err
	}
	var customer string
	var customerKey uuid.UUID
	var stale bool
	err = pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO payments.instrument_customers(connection_id,owner_id,account_id) VALUES($1,$2,$3)
   ON CONFLICT(connection_id,owner_id) DO NOTHING`, c.ID, in.OwnerID, c.Account); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT id,COALESCE(customer_ref,''),created_at<now()-interval '23 hours'
    FROM payments.instrument_customers WHERE connection_id=$1 AND owner_id=$2`, c.ID, in.OwnerID).Scan(&customerKey, &customer, &stale); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `INSERT INTO payments.saved_instruments AS old
    (application_id,shop_id,owner_id,key_hash,currency,connection_id,account_id)
    SELECT $1,$2,$3,$4,$5,$6,$7 FROM payments.connections WHERE id=$6 AND enabled AND revision=$8
    ON CONFLICT(application_id,shop_id,owner_id,key_hash) DO UPDATE SET key_hash=old.key_hash
    WHERE old.currency=excluded.currency AND old.connection_id=excluded.connection_id AND
       old.confirmed_at IS NULL AND old.expires_at>now() AND old.revoked_at IS NULL
    RETURNING setup_id,expires_at`, pair.ApplicationID, pair.ShopID, in.OwnerID, idempotency.HashKey(key), in.Currency, c.ID, c.Account, s.registry.revision).Scan(&out.SetupID, &out.ExpiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return errConflict
		}
		return err
	})
	if err != nil {
		return out, err
	}
	if customer == "" {
		if stale {
			return out, errExpired
		}
		obj, err := stripe.request(ctx, "/v1/customers", url.Values{}, customerKey, nil)
		if err != nil || !customerID.MatchString(obj.ID) || obj.Live != nil && *obj.Live != (c.Mode == "live") {
			return out, errConnection
		}
		customer = obj.ID
		tag, err := s.repo.db.Exec(ctx, `UPDATE payments.instrument_customers SET customer_ref=$2
   WHERE id=$1 AND (customer_ref IS NULL OR customer_ref=$2)`, customerKey, customer)
		if err != nil || tag.RowsAffected() != 1 {
			return out, errConnection
		}
	}
	form := url.Values{"customer": {customer}, "usage": {"on_session"}, "allowed_payment_method_types[]": {"card"}, "metadata[internal_setup_id]": {out.SetupID.String()}}
	obj, err := stripe.request(ctx, "/v1/setup_intents", form, out.SetupID, nil)
	if err != nil || !setupIntentID.MatchString(obj.ID) || !c.matchesSetup(obj, out.SetupID, customer) ||
		obj.Status != "requires_payment_method" {
		return out, errConnection
	}
	suffix, ok := strings.CutPrefix(obj.ClientSecret, obj.ID+"_secret_")
	if !ok || !setupSecretSuffix.MatchString(suffix) {
		return out, errConnection
	}
	tag, err := s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments i SET intent_ref=$2
  FROM payments.connections c WHERE i.setup_id=$1 AND (i.intent_ref IS NULL OR i.intent_ref=$2)
  AND i.confirmed_at IS NULL AND i.revoked_at IS NULL AND i.expires_at>now()
  AND i.connection_id=c.id AND c.enabled AND c.revision=$3`, out.SetupID, obj.ID, s.registry.revision)
	if err != nil || tag.RowsAffected() != 1 {
		return out, errConnection
	}
	out.ClientSecret = obj.ClientSecret
	return out, nil
}

func (c *connection) readMethod(ctx context.Context, ref string) (*stripeObject, error) {
	stripe, ok := c.provider.(*StripeProvider)
	if !ok || !validCardToken(ref) {
		return nil, errConnection
	}
	obj, err := stripe.request(ctx, "/v1/payment_methods/"+ref, nil, uuid.Nil, nil)
	if err != nil || obj.ID != ref || obj.Live == nil || *obj.Live != (c.Mode == "live") ||
		(!obj.Customer.detached && !customerID.MatchString(obj.Customer.id)) {
		return nil, errConnection
	}
	return obj, nil
}

const validExpiry = `(i.exp_year*100+i.exp_month)>=to_char(now() AT TIME ZONE 'UTC','YYYYMM')::int`
const activeInstrument = `i.confirmed_at IS NOT NULL AND i.revoked_at IS NULL AND ` + validExpiry
const instrumentDisplay = `i.id,i.brand,i.last4,i.exp_month,i.exp_year`

func scanInstrument(row pgx.Row) (paymentv2.SavedInstrument, error) {
	var out paymentv2.SavedInstrument
	err := row.Scan(&out.SavedInstrumentID, &out.Brand, &out.Last4, &out.ExpMonth, &out.ExpYear)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, errInstrumentState
	}
	return out, err
}

func (s *Service) confirmInstrument(ctx context.Context, pair scope.Pair, in paymentv2.ConfirmInstrumentRequest) (paymentv2.SavedInstrument, error) {
	var out paymentv2.SavedInstrument
	if in.OwnerID == uuid.Nil || in.SetupID == uuid.Nil {
		return out, errInvalidRequest
	}
	var intent, customer, currency string
	var conn uuid.UUID
	var confirmed, expired, revoked bool
	err := s.repo.db.QueryRow(ctx, `SELECT i.connection_id,i.currency,coalesce(i.intent_ref,''),coalesce(u.customer_ref,''),
  i.confirmed_at IS NOT NULL,i.expires_at<=now(),i.revoked_at IS NOT NULL
  FROM payments.saved_instruments i JOIN payments.instrument_customers u USING(connection_id,owner_id)
  WHERE i.application_id=$1 AND i.shop_id=$2 AND i.owner_id=$3 AND i.setup_id=$4`, pair.ApplicationID, pair.ShopID, in.OwnerID, in.SetupID).
		Scan(&conn, &currency, &intent, &customer, &confirmed, &expired, &revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrPaymentNotFound
	}
	if err != nil {
		return out, err
	}
	c, stripe, err := s.registry.instrumentConnection(pair, currency)
	if err != nil || c.ID != conn || revoked || !confirmed && expired || !setupIntentID.MatchString(intent) {
		return out, errInstrumentState
	}
	if err = s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return out, err
	}
	if !confirmed {
		obj, err := stripe.request(ctx, "/v1/setup_intents/"+intent, nil, uuid.Nil, nil)
		if err != nil {
			return out, errConnection
		}
		if obj.ID != intent || !c.matchesSetup(obj, in.SetupID, customer) || obj.Status != "succeeded" || !validCardToken(obj.PaymentMethod) {
			return out, errInstrumentState
		}
		method, err := c.readMethod(ctx, obj.PaymentMethod)
		if err != nil {
			return out, err
		}
		card := method.Card
		if method.Type != "card" || method.Customer.id != customer || !card.valid() {
			return out, errInstrumentState
		}
		_, err = s.repo.db.Exec(ctx, `UPDATE payments.saved_instruments i SET confirmed_at=now(),
     method_ref=$2,method_hash=$3,brand=$4,last4=$5,exp_month=$6,exp_year=$7
     FROM payments.connections c WHERE i.setup_id=$1 AND i.confirmed_at IS NULL
     AND i.revoked_at IS NULL AND i.expires_at>now() AND i.connection_id=c.id AND c.enabled AND c.revision=$8`,
			in.SetupID, method.ID, idempotency.HashKey(method.ID), card.Brand, card.Last4, card.ExpMonth, card.ExpYear, s.registry.revision)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return out, errInstrumentState
		}
		if err != nil {
			return out, err
		}
	}
	return scanInstrument(s.repo.db.QueryRow(ctx, `SELECT `+instrumentDisplay+` FROM payments.saved_instruments i
 JOIN payments.connections c ON i.connection_id=c.id WHERE i.setup_id=$1 AND c.enabled AND c.revision=$2 AND `+activeInstrument, in.SetupID, s.registry.revision))
}

func (s *Service) listInstruments(ctx context.Context, pair scope.Pair, owner uuid.UUID) (paymentv2.SavedInstruments, error) {
	var result paymentv2.SavedInstruments
	if owner == uuid.Nil {
		return result, errInvalidRequest
	}
	if err := s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return result, err
	}
	rows, err := s.repo.db.Query(ctx, `SELECT `+instrumentDisplay+` FROM payments.saved_instruments i
 JOIN payments.connections c ON i.connection_id=c.id
 WHERE i.application_id=$1 AND i.shop_id=$2 AND i.owner_id=$3 AND c.enabled AND c.revision=$4 AND `+activeInstrument+`
 ORDER BY i.confirmed_at,i.id`, pair.ApplicationID, pair.ShopID, owner, s.registry.revision)
	if err != nil {
		return result, err
	}
	result.Instruments, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (paymentv2.SavedInstrument, error) { return scanInstrument(row) })
	return result, err
}
