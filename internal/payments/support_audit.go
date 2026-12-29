package payments

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	paymentscontract "shop-platform/docs/contracts/payments"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

// Reject free-form values before sending any query to the database. The actor
// comes from the authenticated support grant, never a request parameter.
func appendSupportAudit(ctx context.Context, tx pgx.Tx, pair scope.Pair, actorID, paymentID uuid.UUID, action, outcome string) error {
	if !pair.Valid() || actorID == uuid.Nil {
		return errInvalidRequest
	}
	switch action {
	case "report", "reconcile", "redeliver":
	default:
		return errInvalidRequest
	}
	switch outcome {
	case "matched", "reconciled", "mismatch", "unknown", "unavailable", "busy", "listed", "queued", "pending", "not_found":
	default:
		return errInvalidRequest
	}
	_, err := tx.Exec(ctx, `INSERT INTO payments.support_audit
        (actor_id,application_id,shop_id,payment_id,action,outcome)
        VALUES ($1,$2,$3,NULLIF($4::uuid,'00000000-0000-0000-0000-000000000000'),$5,$6)`,
		actorID, pair.ApplicationID, pair.ShopID, paymentID, action, outcome)
	return err
}

// supportRedeliver reopens the original outbox row. There is deliberately no
// provider, command or payload-writing path here. Commit the audit for rejected
// requests as well, while a database failure must roll back both writes.
func (s *Service) supportRedeliver(ctx context.Context, pair scope.Pair, actorID, paymentID uuid.UUID) (string, error) {
	if !pair.Valid() || actorID == uuid.Nil || paymentID == uuid.Nil {
		return "", errInvalidRequest
	}
	var result string
	var rejected error
	err := pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		p, err := lockPayment(ctx, tx, paymentID, pair)
		if err == nil {
			result, err = requeueLatest(ctx, tx, p)
		}
		switch {
		case errors.Is(err, ErrPaymentNotFound):
			result, rejected = "not_found", err
		case errors.Is(err, errConflict):
			result, rejected = "mismatch", err
		case err != nil:
			return err
		}
		return appendSupportAudit(ctx, tx, pair, actorID, paymentID, "redeliver", result)
	})
	if err != nil {
		return "", err
	}
	return result, rejected
}

// lockPayment serializes support requests with each other and with payment
// transitions. A concurrent worker may already have queued this exact event.
func requeueLatest(ctx context.Context, tx pgx.Tx, p *Payment) (string, error) {
	e := kafka.Event{SchemaVersion: 2, AggregateID: p.ID.String()}
	var id int64
	var pendingEvent, matchesOperation, uniqueVersion bool
	err := tx.QueryRow(ctx, `SELECT o.id,o.event_id,o.event_type,o.payload,o.created_at,o.processed_at IS NULL,
        EXISTS (SELECT FROM payments.idempotency_keys k
            WHERE (k.application_id,k.shop_id,k.payment_id)=(o.application_id,o.shop_id,o.aggregate_id)
              AND k.operation_id=$4 AND k.response_status IN (200,202,402) AND k.response_body->'data'=o.payload),
        NOT EXISTS (SELECT FROM payments.outbox earlier
            WHERE (earlier.application_id,earlier.shop_id,earlier.aggregate_id)=(o.application_id,o.shop_id,o.aggregate_id)
              AND earlier.id<>o.id AND earlier.payload->'payment_version'=o.payload->'payment_version')
        FROM payments.outbox o
        WHERE o.application_id=$1 AND o.shop_id=$2 AND o.aggregate_id=$3
        ORDER BY o.id DESC LIMIT 1 FOR UPDATE OF o`, p.ApplicationID, p.ShopID, p.ID, p.LastOperationID).
		Scan(&id, &e.EventID, &e.EventType, &e.Data, &e.OccurredAt, &pendingEvent, &matchesOperation, &uniqueVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", errConflict
	}
	if err != nil {
		return "", err
	}
	raw, err := e.ToJSON()
	var data paymentv2.Data
	if err != nil || !matchesOperation || !uniqueVersion || e.OccurredAt.IsZero() || !paymentscontract.ValidEventV2(raw) ||
		json.Unmarshal(e.Data, &data) != nil || data.Pair != p.Pair || data.PaymentID != p.ID || data.OperationID != p.LastOperationID ||
		data.PaymentVersion != p.Version || data.ExternalOrderID != p.ExternalOrderID || data.Status != string(p.Status) ||
		data.AmountMinor != p.AmountCents || data.Currency != p.Currency || data.MethodID != p.MethodID || data.CaptureMode != p.CaptureMode {
		return "", errConflict
	}
	if pendingEvent {
		return "pending", nil
	}
	tag, err := tx.Exec(ctx, `UPDATE payments.outbox SET processed_at=NULL
        WHERE id=$1 AND application_id=$2 AND shop_id=$3 AND aggregate_id=$4 AND processed_at IS NOT NULL`,
		id, p.ApplicationID, p.ShopID, p.ID)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() != 1 {
		return "", errConflict
	}
	return "queued", nil
}
