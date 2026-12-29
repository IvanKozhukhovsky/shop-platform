package payments

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

var errKeyExpired = errors.New("payment replay expired")

// ValidateScopes prevents rolling back to a universal credential, or starting
// the recovery workers against a partially adopted legacy database.
func (r *Repository) ValidateScopes(ctx context.Context, policy *scope.Policy) error {
	allowed := map[scope.Pair]bool{}
	if policy == nil {
		allowed[scope.Pair{}] = true
	} else {
		for _, pair := range policy.Pairs() {
			allowed[pair] = true
		}
	}
	rows, err := r.db.Query(ctx, `SELECT application_id,shop_id FROM payments.payments
        UNION SELECT application_id,shop_id FROM payments.connections
        UNION SELECT application_id,shop_id FROM payments.idempotency_keys
        UNION SELECT application_id,shop_id FROM payments.outbox WHERE processed_at IS NULL`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var pair scope.Pair
		if err := rows.Scan(&pair.ApplicationID, &pair.ShopID); err != nil {
			return err
		}
		if !allowed[pair] {
			return errors.New("unmapped payment scope, check migration and grants")
		}
	}
	return rows.Err()
}

func (r *Repository) snapshot(ctx context.Context, pair scope.Pair, id uuid.UUID) (paymentv2.Payment, error) {
	var snapshot paymentv2.Payment
	err := r.db.QueryRow(ctx, `SELECT k.response_body FROM payments.payments p
        LEFT JOIN payments.idempotency_keys k ON k.operation_id=p.last_operation_id
        AND (k.application_id,k.shop_id,k.payment_id)=(p.application_id,p.shop_id,p.id)
        WHERE p.application_id=$1 AND p.shop_id=$2 AND p.id=$3`, pair.ApplicationID, pair.ShopID, id).Scan(&snapshot)
	if errors.Is(err, pgx.ErrNoRows) {
		return snapshot, ErrPaymentNotFound
	}
	if err != nil {
		return snapshot, err
	}
	if snapshot.Data.Pair != pair || snapshot.Data.PaymentID != id || (snapshot.NextAction != nil && !time.Now().Before(snapshot.NextAction.ExpiresAt)) {
		return snapshot, errBusy
	}
	return snapshot, nil
}

// A webhook or poll completes the operation that produced the pending snapshot.
// An unsolicited settlement of a different command must not mint a new operation.
func settleV2(ctx context.Context, tx pgx.Tx, p *Payment, status PaymentStatus, declined bool) error {
	op := operation{Pair: p.Pair, ID: p.LastOperationID, PaymentID: p.ID}
	err := tx.QueryRow(ctx, `SELECT operation FROM payments.idempotency_keys WHERE operation_id=$1
        AND payment_id=$2 AND application_id=$3 AND shop_id=$4 AND response_status=202 FOR UPDATE`,
		op.ID, p.ID, p.ApplicationID, p.ShopID).Scan(&op.Kind)
	if err != nil {
		return err
	}
	if status == PaymentStatusVoided && op.Kind != void {
		status = PaymentStatusFailed
	}
	return finishV2(ctx, tx, p, &op, &ProviderResult{Status: status}, declined)
}

func outcome(kind string, status PaymentStatus, declined bool) (string, string, int, error) {
	switch {
	case status == PaymentStatusProcessing && (kind == authorize || kind == capture || kind == void),
		status == PaymentStatusRequiresAction && kind == authorize, status == PaymentStatusRefundPending && kind == refund:
		return "pending", "payment." + string(status), http.StatusAccepted, nil
	case kind == void && (status == PaymentStatusCaptured || status == PaymentStatusAuthorized):
		return "declined", "payment.void_failed", http.StatusPaymentRequired, nil
	case kind == refund && declined && status == PaymentStatusCaptured:
		return "declined", "payment.refund_failed", http.StatusPaymentRequired, nil
	case status == PaymentStatusFailed && (kind == capture || kind == authorize):
		return "declined", "payment.failed", http.StatusPaymentRequired, nil
	case kind == authorize && status == PaymentStatusAuthorized, kind == capture && status == PaymentStatusCaptured,
		kind == void && status == PaymentStatusVoided, kind == refund && status == PaymentStatusRefunded:
		return "succeeded", "payment." + string(status), http.StatusOK, nil
	default:
		return "", "", 0, errors.New("provider result does not match payment operation")
	}
}

func nextAction(result *ProviderResult) (*paymentv2.NextAction, error) {
	if result.Status != PaymentStatusRequiresAction {
		return nil, nil
	}
	// Limit client-side exposure independently of the PSP's authorization window.
	action := &paymentv2.NextAction{ExpiresAt: time.Now().UTC().Add(15 * time.Minute)}
	if result.NextActionURL != "" {
		u, err := url.Parse(result.NextActionURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
			return nil, errInvalidRequest
		}
		action.Type, action.URL = "redirect", result.NextActionURL
	} else if result.ClientSecret != "" {
		action.Type, action.ClientSecret = "sdk", result.ClientSecret
	} else {
		return nil, errors.New("provider did not supply a next action")
	}
	return action, nil
}

// Commit the operation snapshot, payment version and public event atomically.
// No next action, instrument or service credential can enter the event payload.
func finishV2(ctx context.Context, tx pgx.Tx, p *Payment, op *operation, result *ProviderResult, declined bool) error {
	state, event, code, err := outcome(op.Kind, result.Status, declined)
	if err != nil {
		return err
	}
	action, err := nextAction(result)
	if err != nil {
		return err
	}
	name := op.Kind
	if name == authorize {
		name = "create"
	}
	d := paymentv2.Data{Pair: p.Pair, ExternalOrderID: p.ExternalOrderID, PaymentID: p.ID, PaymentVersion: p.Version + 1,
		OperationID: op.ID, Operation: name, OperationStatus: state, Status: string(result.Status),
		AmountMinor: p.AmountCents, Currency: p.Currency, MethodID: p.MethodID, CaptureMode: p.CaptureMode}
	if state == "declined" {
		d.Reason = "provider_declined"
	}
	op.V2 = paymentv2.Payment{Data: d, NextAction: action}
	op.Code = code
	if err := saveStatus(ctx, tx, p, result.Status); err != nil {
		return err
	}
	if p.Status == PaymentStatusRequiresAction && p.LastOperationID != op.ID {
		// A separate void supersedes the challenge. Keep its key reserved and
		// invalidate the old action even when the original request is replayed.
		if _, err = tx.Exec(ctx, `UPDATE payments.idempotency_keys SET response_body=response_body-'next_action',
            expires_at=now()+interval '30 days' WHERE operation_id=$1 AND payment_id=$2`, p.LastOperationID, p.ID); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE payments.payments SET last_operation_id=$2,payment_version=$3
        WHERE id=$1 AND application_id=$4 AND shop_id=$5`, p.ID, op.ID, d.PaymentVersion, p.ApplicationID, p.ShopID)
	if err != nil {
		return err
	}
	body, err := json.Marshal(op.V2)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE payments.idempotency_keys SET response_status=$2,response_body=$3,
        expires_at=CASE WHEN $2<>202 THEN now()+interval '30 days' END,retry_at=NULL,lease_id=NULL
        WHERE operation_id=$1 AND payment_id=$4 AND application_id=$5 AND shop_id=$6`, op.ID, code, body, p.ID, p.ApplicationID, p.ShopID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errConflict
	}
	_, err = tx.Exec(ctx, `INSERT INTO payments.outbox(aggregate_id,event_type,payload,application_id,shop_id)
        VALUES ($1,$2,$3,$4,$5)`, p.ID, event, d, p.ApplicationID, p.ShopID)
	return err
}
