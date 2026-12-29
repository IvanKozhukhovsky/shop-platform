package orders

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

const DefaultReservationTTL = 15 * time.Minute

// SetReservationTTL configures new reservations before starting the service.
// Existing reservations retain their original deadline across restarts.
func (s *Service) SetReservationTTL(ttl time.Duration) {
	if ttl > 0 {
		s.reservationTTL = ttl
	}
}

var ErrAttemptConflict = errors.New("payment attempt unavailable or idempotency key reused")

type PaymentAttemptRequest struct {
	IdempotencyKey    string    `json:"-"`
	MethodID          string    `json:"method_id"`
	InstrumentToken   string    `json:"instrument_token,omitempty"`
	SavedInstrumentID uuid.UUID `json:"saved_instrument_id,omitzero"`
}

func (o *Order) expired() bool {
	return !o.ReservationExpiresAt.IsZero() && !o.ReservationExpiresAt.After(time.Now())
}

func (o *Order) canRetry() bool {
	return o.Valid() && o.Status == OrderStatusPending && !o.CancellationPending &&
		!o.ReservationExpiresAt.IsZero() && !o.expired() && !o.needsReview && o.command == "" &&
		o.LatestPaymentID != uuid.Nil && (o.PaymentStatus == "failed" || o.PaymentStatus == "voided")
}

// The row lock on orders serializes attempts. The partial unique index on
// active rows protects this invariant even if another writer bypasses the lock.
// Closed attempts retain only their integrity hashes, never the instrument.
func saveAttempt(ctx context.Context, tx pgx.Tx, o *Order) error {
	active := o.Status == OrderStatusPending && o.PaymentStatus != "failed" && o.PaymentStatus != "voided" && o.PaymentStatus != "refunded"
	tag, err := tx.Exec(ctx, `INSERT INTO orders.payment_attempts
		(application_id,shop_id,order_id,payment_id,attempt_no,method_id,capture_mode,status,payment_version,
		 operation_id,active,create_key,retry_key_hash,request_hash,needs_review)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NULLIF($13,''),NULLIF($14,''),$15)
		ON CONFLICT (application_id,shop_id,payment_id) DO UPDATE SET
			status=EXCLUDED.status,payment_version=EXCLUDED.payment_version,operation_id=EXCLUDED.operation_id,
			active=EXCLUDED.active,needs_review=EXCLUDED.needs_review,updated_at=now()
		WHERE payment_attempts.order_id=EXCLUDED.order_id AND payment_attempts.attempt_no=EXCLUDED.attempt_no
			AND payment_attempts.method_id=EXCLUDED.method_id AND payment_attempts.capture_mode=EXCLUDED.capture_mode
			AND payment_attempts.payment_version<=EXCLUDED.payment_version`,
		o.ApplicationID, o.ShopID, o.ID, o.LatestPaymentID, o.attemptNo, o.MethodID, o.CaptureMode, o.PaymentStatus,
		o.paymentVersion, nullUUID(o.operationID), active, o.paymentKey(authorize), o.retryKeyHash, o.requestHash, o.needsReview)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrAttemptConflict
	}
	return err
}

func (r *Repository) replayAttempt(ctx context.Context, o *Order, keyHash, requestHash string) (bool, error) {
	var matches bool
	err := r.pool.QueryRow(ctx, `SELECT request_hash=$5 FROM orders.payment_attempts
		WHERE application_id=$1 AND shop_id=$2 AND order_id=$3 AND retry_key_hash=$4`,
		o.ApplicationID, o.ShopID, o.ID, keyHash, requestHash).Scan(&matches)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !matches {
		return false, ErrAttemptConflict
	}
	return true, nil
}

// RetryPayment reuses the reserved basket. Authorization and method checks
// happen before taking the order lock. The old attempt must still be current
// and conclusively closed when the new attempt commits.
func (s *Service) RetryPayment(ctx context.Context, orderID, userID uuid.UUID, req *PaymentAttemptRequest) (*Order, error) {
	if userID == uuid.Nil || !scope.FromContext(ctx).Valid() {
		return nil, ErrOrderNotFound
	}
	previous, err := s.repo.getOwnedOrder(ctx, orderID, userID)
	if err != nil {
		return nil, err
	}
	if !paymentv2.ValidMethodID(req.MethodID) || !paymentv2.ValidInstrumentToken(req.InstrumentToken) ||
		(req.SavedInstrumentID != uuid.Nil && (req.MethodID != "card" || req.InstrumentToken != "")) ||
		len(req.IdempotencyKey) > 255 || strings.TrimSpace(req.IdempotencyKey) == "" {
		return nil, ErrInvalidOrder
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	keyHash, requestHash := idempotency.HashKey(req.IdempotencyKey), idempotency.HashKey(string(raw))
	if found, err := s.repo.replayAttempt(ctx, previous, keyHash, requestHash); err != nil {
		return nil, err
	} else if found {
		// Always return the owner's current projection, never revive an old action.
		return s.repo.getOwnedOrder(ctx, orderID, userID)
	}
	if !previous.canRetry() {
		return nil, ErrAttemptConflict
	}
	result, err := s.methods(ctx, previous.selection(req.MethodID, req.InstrumentToken, req.SavedInstrumentID))
	if err != nil {
		return nil, err
	}
	_, err = s.update(ctx, orderID, func(o *Order) error {
		if o.UserID != userID {
			return ErrOrderNotFound
		}
		if !o.canRetry() || o.LatestPaymentID != previous.LatestPaymentID || o.paymentVersion != previous.paymentVersion {
			return ErrAttemptConflict
		}
		o.MethodID, o.CaptureMode = req.MethodID, result.Methods[0].CaptureMode
		o.orderState = orderState{
			Status: OrderStatusPending, ReservationExpiresAt: o.ReservationExpiresAt,
			LatestPaymentID: uuid.New(), attemptNo: o.attemptNo + 1, PaymentStatus: "pending",
			paymentMethod: req.InstrumentToken, savedInstrumentID: req.SavedInstrumentID, command: authorize, retryKeyHash: keyHash, requestHash: requestHash,
		}
		return nil
	})
	if errors.Is(err, ErrAttemptConflict) {
		found, lookupErr := s.repo.replayAttempt(ctx, previous, keyHash, requestHash)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if found {
			return s.repo.getOwnedOrder(ctx, orderID, userID)
		}
	}
	if err != nil {
		return nil, err
	}
	if err := s.dispatch(ctx, orderID); err != nil {
		// The attempt and its command are already durable. A timeout does not
		// make the order eligible for another payment.
		s.logger.Warn("payment attempt pending recovery", zap.String("order_id", orderID.String()), zap.Error(err))
	}
	return s.repo.getOwnedOrder(ctx, orderID, userID)
}
