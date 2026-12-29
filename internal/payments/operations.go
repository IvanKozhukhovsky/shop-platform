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
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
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
	scope.Pair
	Create               *paymentv2.Create
	V2                   paymentv2.Payment
	Key, Kind, Hash      string
	ID, Lease, PaymentID uuid.UUID
	Payment              *Payment
	Code                 int
	Response             PaymentResponse
	explicitMethod       bool
	requested            *refundRequest
	refundAmount         int
	explicitRefund       bool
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
               (key,operation,request_hash,payment_id,response_status,response_body,application_id,shop_id,explicit_method)
               VALUES ($1,$2,$3,$4,0,'{}',$5,$6,$7) ON CONFLICT DO NOTHING`, op.Key, op.Kind, op.Hash, op.PaymentID, op.ApplicationID, op.ShopID, op.Valid() && op.Kind == authorize)
			if err != nil {
				return err
			}
			fresh = tag.RowsAffected() == 1
		}
		var hash, kind string
		var body []byte
		var busy, expired, replayExpired bool
		err := tx.QueryRow(ctx, `SELECT COALESCE(request_hash,''),COALESCE(operation,''),operation_id,
           COALESCE(payment_id,'00000000-0000-0000-0000-000000000000'::uuid),
           response_status,response_body,COALESCE(retry_at>now(),false),created_at < now()-interval '23 hours',COALESCE(expires_at<=now(),false),explicit_method
           FROM payments.idempotency_keys WHERE key=$1 AND application_id=$2 AND shop_id=$3 FOR UPDATE`, op.Key, op.ApplicationID, op.ShopID).
			Scan(&hash, &kind, &op.ID, &op.PaymentID, &op.Code, &body, &busy, &expired, &replayExpired, &op.explicitMethod)
		if errors.Is(err, pgx.ErrNoRows) {
			return errBusy
		}
		if err != nil {
			return err
		}
		// Entries created before migration 005 lack a fingerprint. Never replay one
		// against a possibly unrelated command or silently repeat a charge.
		if op.Valid() && replayExpired && op.Code != 0 {
			return errKeyExpired
		}
		if op.Hash != hash || op.Kind != kind || hash == "" {
			return errConflict
		}
		if op.Code != 0 {
			if op.Valid() {
				if err := json.Unmarshal(body, &op.V2); err != nil {
					return err
				}
				if op.V2.Data.Pair != op.Pair || op.V2.Data.PaymentID != op.PaymentID || op.V2.Data.OperationID != op.ID {
					return errConflict
				}
				if !validSnapshotAction(op.V2) {
					return &stateConflict{PaymentStatusRequiresAction}
				}
				return nil
			}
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
			c, err := s.registry.selectConnection(ctx, tx, op)
			if err != nil {
				return err
			}
			if !op.Valid() && c.Provider == ProviderStripe && !stripeMethod.MatchString(req.PaymentMethod) {
				return ErrPaymentMethodRequired
			}
			method, mode := "card", "manual"
			var external *string
			if op.Valid() {
				external = &op.Create.ExternalOrderID
				method, mode = op.Create.MethodID, op.Create.CaptureMode
			}
			tag, err := tx.Exec(ctx, `INSERT INTO payments.payments(id,order_id,amount_cents,currency,provider_name,payment_method,application_id,shop_id,external_order_id,connection_id,account_id,method_id,capture_mode)
                VALUES($1,$2,$3,$4,$5,NULLIF($6,''),$7,$8,$9,NULLIF($10::uuid,'00000000-0000-0000-0000-000000000000'),NULLIF($11,''),$12,$13) ON CONFLICT DO NOTHING`,
				op.PaymentID, req.OrderID, req.AmountCents, req.Currency, c.Provider, req.PaymentMethod, op.ApplicationID, op.ShopID, external, c.ID, c.Account, method, mode)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return errConflict
			}
			if op.Create != nil && op.Create.SavedInstrumentID != uuid.Nil {
				if _, err := tx.Exec(ctx, `INSERT INTO payments.payment_instruments(payment_id,connection_id,owner_id,instrument_id)
				 VALUES($1,$2,$3,$4)`, op.PaymentID, c.ID, op.Create.OwnerID, op.Create.SavedInstrumentID); err != nil {
					return err
				}
			}
		}
		p, err := lockPayment(ctx, tx, op.PaymentID, op.Pair)
		if err != nil {
			return err
		}
		if op.Create != nil && (op.Create.MethodID != p.MethodID || op.Create.CaptureMode != p.CaptureMode) {
			return errConflict
		}
		if !allowed(op.Kind, p.Status) || (op.Kind == capture && p.CaptureMode != "manual") {
			return &stateConflict{p.Status}
		}
		if op.Valid() && op.Kind == refund {
			if err := s.reserveRefund(ctx, tx, p, op, fresh); err != nil {
				return err
			}
		}
		op.Payment = p
		op.Lease = uuid.New()
		_, err = tx.Exec(ctx, `UPDATE payments.idempotency_keys SET lease_id=$2,retry_at=now()+interval '45 seconds' WHERE operation_id=$1`, op.ID, op.Lease)
		return err
	})
}

func (s *Service) release(op *operation) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := s.repo.db.Exec(ctx, `UPDATE payments.idempotency_keys SET lease_id=NULL,retry_at=now()+interval '2 seconds'
        WHERE operation_id=$1 AND lease_id=$2 AND response_status=0`, op.ID, op.Lease)
	if err != nil {
		s.logger.Error("cannot release payment operation", zap.Error(err))
	}
}

func (s *Service) complete(ctx context.Context, op *operation, result *ProviderResult, declined bool) error {
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		var lease uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT lease_id FROM payments.idempotency_keys WHERE key=$1 AND application_id=$2 AND shop_id=$3 FOR UPDATE`, op.Key, op.ApplicationID, op.ShopID).Scan(&lease); err != nil {
			return err
		}
		if lease != op.Lease {
			return errBusy
		}
		p, err := lockPayment(ctx, tx, op.PaymentID, op.Pair)
		if err != nil {
			return err
		}
		if !allowed(op.Kind, p.Status) || (op.Kind == capture && p.CaptureMode != "manual") {
			return &stateConflict{p.Status}
		}
		if op.Kind == refund {
			p.RefundKeyHash = idempotency.HashKey(op.Key)
			if p.Valid() {
				p.RefundID = ""
			}
		}
		if result.ProviderPaymentID != "" {
			p.TransactionID = result.ProviderPaymentID
		}
		if result.RefundID != "" {
			p.RefundID = result.RefundID
		}
		if p.Valid() {
			return finishV2(ctx, tx, p, op, result, declined)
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
            expires_at=$4,retry_at=NULL,lease_id=NULL WHERE operation_id=$1`, op.ID, op.Code, op.Response, time.Now().Add(s.idempotencyTTL))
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
func saveStatus(ctx context.Context, tx pgx.Tx, p *Payment, status PaymentStatus) error {
	_, err := tx.Exec(ctx, `UPDATE payments.payments SET status=$2,transaction_id=NULLIF($3,''),refund_id=NULLIF($4,''),
        refund_key_hash=NULLIF($5,''),updated_at=now(),payment_method=NULL,
        next_check_at=CASE WHEN $6 THEN now()+interval '1 minute'
            WHEN $2 IN ('voided','failed') AND connection_id IS NOT NULL AND $3<>'' AND provider_name<>'mock'
            THEN now()+interval '15 minutes' END,
        authorized_at=CASE WHEN $2='authorized' THEN now() ELSE authorized_at END,
        captured_at=CASE WHEN $2='captured' THEN COALESCE(captured_at,now()) ELSE captured_at END,
        refunded_at=CASE WHEN $2='refunded' THEN now() ELSE refunded_at END
        WHERE id=$1 AND application_id=$7 AND shop_id=$8`, p.ID, status, p.TransactionID, p.RefundID, p.RefundKeyHash, pending(status), p.ApplicationID, p.ShopID)
	if err != nil {
		return err
	}
	return nil
}

func transition(ctx context.Context, tx pgx.Tx, p *Payment, status PaymentStatus, refundFailed bool) error {
	if p.Valid() {
		return settleV2(ctx, tx, p, status, refundFailed)
	}
	if err := saveStatus(ctx, tx, p, status); err != nil {
		return err
	}
	if p.Status == PaymentStatusRequiresAction && status != p.Status {
		// Do not retain credentials for a challenge that is no longer active.
		_, err := tx.Exec(ctx, `UPDATE payments.idempotency_keys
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
	_, err := tx.Exec(ctx, `INSERT INTO payments.outbox(aggregate_id,event_type,payload) VALUES ($1,$2,$3)`, p.ID, name, data)
	return err
}
