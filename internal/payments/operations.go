package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"shop-platform/internal/common/idempotency"
)

var (
	errConflict = errors.New("idempotency key or payment ID already used for a different request")
	errBusy     = errors.New("payment operation in progress")
	errExpired  = errors.New("unresolved payment requires manual reconciliation")
)

const (
	authorize = "authorize"
	capture   = "capture"
	refund    = "refund"
	void      = "void"
)

type operation struct {
	Key, Kind, Hash      string
	ID, Lease, PaymentID uuid.UUID
	Payment              *Payment
	Code                 int
	Response             PaymentResponse
}

type stateConflict struct{ Status PaymentStatus }

func (e *stateConflict) Error() string { return fmt.Sprintf("invalid payment status: %s", e.Status) }

func allowed(kind string, state PaymentStatus) bool {
	switch kind {
	case authorize:
		return state == PaymentStatusPending
	case capture:
		return state == PaymentStatusAuthorized
	case refund:
		return state == PaymentStatusCaptured
	case void:
		return state == PaymentStatusAuthorized || state == PaymentStatusRequiresAction
	}
	return false
}

// Reserve a key and a payment attempt atomically. No connection or transaction is held
// during an HTTP call. A second command for the same payment cannot bypass an active lease.
func (s *Service) reserve(ctx context.Context, op *operation, req *AuthorizeRequest, recovery bool) error {
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		fresh := false
		if !recovery {
			if op.PaymentID == uuid.Nil {
				op.PaymentID = uuid.New()
			}
			tag, err := tx.Exec(ctx, `INSERT INTO payments.idempotency_keys
               (key,operation,request_hash,payment_id,response_status,response_body)
               VALUES ($1,$2,$3,$4,0,'{}') ON CONFLICT DO NOTHING`, op.Key, op.Kind, op.Hash, op.PaymentID)
			if err != nil {
				return err
			}
			fresh = tag.RowsAffected() == 1
		}
		var hash, kind string
		var body []byte
		var busy, expired bool
		err := tx.QueryRow(ctx, `SELECT COALESCE(request_hash,''),COALESCE(operation,''),operation_id,
           COALESCE(payment_id,'00000000-0000-0000-0000-000000000000'::uuid),
           response_status,response_body,COALESCE(retry_at>now(),false),created_at < now()-interval '23 hours'
           FROM payments.idempotency_keys WHERE key=$1 FOR UPDATE`, op.Key).
			Scan(&hash, &kind, &op.ID, &op.PaymentID, &op.Code, &body, &busy, &expired)
		if errors.Is(err, pgx.ErrNoRows) {
			return errBusy
		}
		if err != nil {
			return err
		}
		// Entries created before migration 005 lack a fingerprint. Never replay one
		// against a possibly unrelated command or silently repeat a charge.
		if op.Hash != hash || op.Kind != kind || hash == "" {
			return errConflict
		}
		if op.Code != 0 {
			return json.Unmarshal(body, &op.Response)
		}
		if busy {
			return errBusy
		}
		if expired {
			return errExpired
		}
		if fresh && op.Kind == authorize {
			// A replay belongs to the provider stored on the original attempt,
			// even when the default provider has since changed.
			if s.registry.DefaultName() == ProviderStripe && !stripeMethod.MatchString(req.PaymentMethod) {
				return ErrPaymentMethodRequired
			}
			tag, err := tx.Exec(ctx, `INSERT INTO payments.payments(id,order_id,amount_cents,currency,provider_name,payment_method)
                VALUES($1,$2,$3,$4,$5,NULLIF($6,'')) ON CONFLICT (id) DO NOTHING`,
				op.PaymentID, req.OrderID, req.AmountCents, req.Currency, s.registry.DefaultName(), req.PaymentMethod)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return errConflict
			}
		}
		p, err := lockPayment(ctx, tx, op.PaymentID)
		if err != nil {
			return err
		}
		if !allowed(op.Kind, p.Status) {
			return &stateConflict{p.Status}
		}
		op.Payment = p
		op.Lease = uuid.New()
		_, err = tx.Exec(ctx, `UPDATE payments.idempotency_keys SET lease_id=$2,retry_at=now()+interval '45 seconds' WHERE key=$1`, op.Key, op.Lease)
		return err
	})
}

func (s *Service) release(op *operation) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := s.repo.db.Exec(ctx, `UPDATE payments.idempotency_keys SET lease_id=NULL,retry_at=now()+interval '2 seconds'
        WHERE key=$1 AND lease_id=$2 AND response_status=0`, op.Key, op.Lease)
	if err != nil {
		s.logger.Error("cannot release payment operation", zap.Error(err))
	}
}

func (s *Service) complete(ctx context.Context, op *operation, result *ProviderResult, declined bool) error {
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		var lease uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT lease_id FROM payments.idempotency_keys WHERE key=$1 FOR UPDATE`, op.Key).Scan(&lease); err != nil {
			return err
		}
		if lease != op.Lease {
			return errBusy
		}
		p, err := lockPayment(ctx, tx, op.PaymentID)
		if err != nil {
			return err
		}
		if !allowed(op.Kind, p.Status) {
			return &stateConflict{p.Status}
		}
		if op.Kind == refund {
			p.RefundKeyHash = idempotency.HashKey(op.Key)
		}
		if result.ProviderPaymentID != "" {
			p.TransactionID = result.ProviderPaymentID
		}
		if result.RefundID != "" {
			p.RefundID = result.RefundID
		}
		if err := transition(ctx, tx, p, result.Status, declined && op.Kind == refund); err != nil {
			return err
		}
		op.Response = responseFor(p)
		op.Response.ClientSecret = result.ClientSecret
		op.Response.NextActionURL = result.NextActionURL
		op.Code = http.StatusOK
		if pending(p.Status) {
			op.Code = http.StatusAccepted
		}
		if declined {
			op.Code = http.StatusPaymentRequired
		}
		_, err = tx.Exec(ctx, `UPDATE payments.idempotency_keys SET response_status=$2,response_body=$3,
            expires_at=$4,retry_at=NULL,lease_id=NULL WHERE key=$1`, op.Key, op.Code, op.Response, time.Now().Add(s.idempotencyTTL))
		return err
	})
}

func responseFor(p *Payment) PaymentResponse {
	return PaymentResponse{PaymentID: p.ID, OrderID: p.OrderID, AmountCents: p.AmountCents, Currency: p.Currency, Status: p.Status}
}

func pending(st PaymentStatus) bool {
	return st == PaymentStatusProcessing || st == PaymentStatusRequiresAction || st == PaymentStatusRefundPending
}

// The provider result and its outbox entry must be committed together. Only
// non-sensitive fields may be sent to consumers, never payment tokens or client secrets.
func transition(ctx context.Context, tx pgx.Tx, p *Payment, status PaymentStatus, refundFailed bool) error {
	_, err := tx.Exec(ctx, `UPDATE payments.payments SET status=$2,transaction_id=NULLIF($3,''),refund_id=NULLIF($4,''),
        refund_key_hash=NULLIF($5,''),updated_at=now(),payment_method=NULL,
        next_check_at=CASE WHEN $6 THEN now()+interval '1 minute' END,
        authorized_at=CASE WHEN $2='authorized' THEN now() ELSE authorized_at END,
        captured_at=CASE WHEN $2='captured' THEN COALESCE(captured_at,now()) ELSE captured_at END,
        refunded_at=CASE WHEN $2='refunded' THEN now() ELSE refunded_at END
        WHERE id=$1`, p.ID, status, p.TransactionID, p.RefundID, p.RefundKeyHash, pending(status))
	if err != nil {
		return err
	}
	if p.Status == PaymentStatusRequiresAction && status != p.Status {
		// Do not retain credentials for a challenge that is no longer active.
		_, err = tx.Exec(ctx, `UPDATE payments.idempotency_keys
			SET response_body=response_body-'client_secret'-'next_action_url'
			WHERE payment_id=$1 AND operation='authorize' AND response_status=202`, p.ID)
		if err != nil {
			return err
		}
	}
	p.Status = status
	if pending(status) {
		return nil
	}
	name := "payment." + string(status)
	data := map[string]any{"payment_id": p.ID, "order_id": p.OrderID, "amount_cents": p.AmountCents,
		"currency": p.Currency, "status": status}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		data["trace_id"] = sc.TraceID().String()
	}
	if status == PaymentStatusFailed {
		data["reason"] = "provider_declined"
	}
	if refundFailed {
		name = "payment.refund_failed"
		data["reason"] = "refund_failed"
	}
	if p.RefundKeyHash != "" {
		data["operation_key_sha256"] = p.RefundKeyHash
	}
	_, err = tx.Exec(ctx, `INSERT INTO payments.outbox(aggregate_id,event_type,payload) VALUES ($1,$2,$3)`, p.ID, name, data)
	return err
}
