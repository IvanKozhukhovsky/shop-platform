package payments

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/scope"
)

// SupportCase contains a deliberately small projection. Never serialize the
// payment row, Stripe object, idempotency key or cached response to an operator.
type SupportCase struct {
	PaymentID           uuid.UUID     `json:"payment_id"`
	OperationID         uuid.UUID     `json:"operation_id,omitzero"`
	Provider            ProviderName  `json:"provider"`
	ProviderReference   string        `json:"provider_reference,omitempty"`
	LocalStatus         PaymentStatus `json:"local_status"`
	AmountMinor         int           `json:"amount_minor"`
	Currency            string        `json:"currency"`
	RefundAmountMinor   int           `json:"refund_amount_minor,omitempty"`
	RefundedAmountMinor int           `json:"refunded_amount_minor,omitempty"`
	ObservedStatus      string        `json:"observed_status,omitempty"`
	ObservedAmount      int           `json:"observed_amount_minor,omitempty"`
	ObservedCurrency    string        `json:"observed_currency,omitempty"`
	PendingDelivery     bool          `json:"pending_delivery"`
	Compensation        string        `json:"compensation,omitempty"`
	CompensationID      uuid.UUID     `json:"compensation_id,omitzero"`
	AgeSeconds          int64         `json:"age_seconds"`
	Finding             string        `json:"finding"`
}

type SupportReport struct {
	Cases   []SupportCase `json:"cases"`
	Scanned int           `json:"scanned"`
	Next    uuid.UUID     `json:"next_after,omitzero"`
}

type observation struct {
	SupportCase
	pair                   scope.Pair
	connectionID           uuid.UUID
	accountID              string
	captureMode            string
	intent, refundID, kind string
	version                int64
	code                   int
	busy                   bool
	result                 *ProviderResult
	declined               bool
}

// Limit provider reads even for a merchant with many unresolved attempts.
// Inspect all statuses, including captured payments whose events were lost.
const pageSize = 8

func (r *Repository) supportPage(ctx context.Context, pair scope.Pair, provider string, id, after uuid.UUID) ([]observation, error) {
	rows, err := r.db.Query(ctx, `SELECT p.id,p.provider_name,p.status,p.amount_cents,p.currency,p.payment_version,
        COALESCE(p.connection_id,$6::uuid),COALESCE(p.account_id,''),p.capture_mode,
        COALESCE(p.transaction_id,''),COALESCE(p.refund_id,''),COALESCE(k.operation_id,$6::uuid),
        COALESCE(k.operation,''),COALESCE(k.response_status,-1),
        COALESCE(k.lease_id IS NOT NULL AND k.retry_at>now(),false),
        GREATEST(0,extract(epoch FROM now()-COALESCE(k.created_at,p.updated_at)))::bigint,
        EXISTS(SELECT FROM payments.outbox o WHERE o.aggregate_id=p.id AND o.application_id=p.application_id
            AND o.shop_id=p.shop_id AND o.processed_at IS NULL),COALESCE(l.state,''),COALESCE(l.operation_id,$6::uuid),
        COALESCE(f.amount_minor,0),COALESCE((SELECT SUM(amount_minor) FROM payments.refunds
          WHERE payment_id=p.id AND state='succeeded'),0)
        FROM payments.payments p
        LEFT JOIN payments.late_settlements l ON l.payment_id=p.id
        LEFT JOIN LATERAL (
            SELECT operation_id,operation,response_status,lease_id,retry_at,created_at FROM payments.idempotency_keys
            WHERE payment_id=p.id AND application_id=p.application_id AND shop_id=p.shop_id
              AND (response_status=0 OR operation_id=p.last_operation_id)
            ORDER BY (response_status=0) DESC LIMIT 1
        ) k ON true LEFT JOIN payments.refunds f ON f.operation_id=k.operation_id AND f.payment_id=p.id
        WHERE p.application_id=$1 AND p.shop_id=$2 AND ($3='' OR p.provider_name=$3)
          AND ($4=$6::uuid OR p.id=$4) AND p.id>$5
        ORDER BY p.id LIMIT $7`, pair.ApplicationID, pair.ShopID, provider, id, after, uuid.Nil, pageSize+1)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (observation, error) {
		x := observation{pair: pair}
		err := row.Scan(&x.PaymentID, &x.Provider, &x.LocalStatus, &x.AmountMinor, &x.Currency, &x.version,
			&x.connectionID, &x.accountID, &x.captureMode,
			&x.intent, &x.refundID, &x.OperationID, &x.kind, &x.code, &x.busy, &x.AgeSeconds, &x.PendingDelivery, &x.Compensation, &x.CompensationID, &x.RefundAmountMinor, &x.RefundedAmountMinor)
		return x, err
	})
}

func (s *Service) supportReport(ctx context.Context, pair scope.Pair, actor uuid.UUID, provider string, id, after uuid.UUID) (SupportReport, error) {
	report := SupportReport{Cases: []SupportCase{}}
	if !pair.Valid() || actor == uuid.Nil {
		return report, errInvalidRequest
	}
	items, err := s.repo.supportPage(ctx, pair, provider, id, after)
	if err != nil {
		return report, err
	}
	if len(items) > pageSize {
		items = items[:pageSize]
		report.Next = items[len(items)-1].PaymentID
	}
	if err := pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		return appendSupportAudit(ctx, tx, pair, actor, id, "report", "listed")
	}); err != nil {
		return report, err
	}
	// Do not hold database connections while waiting for the provider.
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := range items {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.inspect(checkCtx, &items[i])
		}()
	}
	wg.Wait()
	report.Scanned = len(items)
	for _, x := range items {
		if x.Finding != "matched" || x.PendingDelivery || id != uuid.Nil {
			report.Cases = append(report.Cases, x.SupportCase)
		}
	}
	return report, nil
}

func (s *Service) inspect(ctx context.Context, x *observation) {
	x.Finding = s.compareProvider(ctx, x)
	// A successful last refund alone cannot prove the cumulative balance.
	// Preserve recovery of an in-flight operation and never automatically
	// reverse an already posted refund because of a later discrepancy.
	if x.Finding == "matched" && x.Provider == ProviderStripe && x.kind == refund && x.RefundedAmountMinor > 0 {
		x.Finding = s.checkEarlierRefunds(ctx, x)
	}
	switch x.Finding {
	case "mismatch", "unknown", "unavailable":
		s.metrics.RecordDiscrepancy(x.Finding)
	}
}

// Recheck earlier credits using their original provider references. Release
// the DB connection before any provider call, and bound the total read time.
func (s *Service) checkEarlierRefunds(ctx context.Context, x *observation) string {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	type credit struct {
		id     uuid.UUID
		ref    string
		amount int
	}
	rows, err := s.repo.db.Query(ctx, `SELECT operation_id,provider_ref,amount_minor
		FROM payments.refunds WHERE payment_id=$1 AND operation_id<>$2
		AND state='succeeded' ORDER BY created_at DESC`, x.PaymentID, x.OperationID)
	if err != nil {
		return "unavailable"
	}
	credits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (credit, error) {
		var c credit
		err := row.Scan(&c.id, &c.ref, &c.amount)
		return c, err
	})
	if err != nil {
		return "unavailable"
	}
	for _, c := range credits {
		obj, err := s.readStripe(ctx, x.pair, x.connectionID, x.accountID, c.ref, true)
		if err == nil && obj.matches(x.intent, c.amount, x.Currency, true) && obj.Status == "succeeded" {
			continue
		}
		x.OperationID, x.ProviderReference, x.RefundAmountMinor = c.id, c.ref, c.amount
		x.ObservedStatus, x.ObservedAmount, x.ObservedCurrency = "", 0, ""
		if errors.Is(err, errStripeMismatch) {
			return "mismatch"
		}
		if err != nil {
			return "unavailable"
		}
		x.ObservedStatus, x.ObservedAmount = obj.Status, obj.Amount
		if currency := strings.ToUpper(obj.Currency); currencyCode.MatchString(currency) {
			x.ObservedCurrency = currency
		}
		return "mismatch"
	}
	return "matched"
}

// An unresolved authorization with no recorded provider ID must be escalated.
// Never infer success from matching amounts or use a caller-supplied reference.
func (s *Service) compareProvider(ctx context.Context, x *observation) string {
	if x.Compensation != "" {
		x.ProviderReference = x.intent
		switch x.Compensation {
		case "refunded":
			return "matched"
		case "review":
			return "unknown"
		default:
			return "busy"
		}
	}
	if x.busy {
		return "busy"
	}
	if x.intent == "" {
		return "unknown"
	}
	if x.Provider == ProviderQRSimulator {
		return s.compareQR(ctx, x)
	}
	if x.Provider != ProviderStripe {
		return "unknown"
	}
	isRefund := x.kind == refund || x.LocalStatus == PaymentStatusRefunded || x.LocalStatus == PaymentStatusRefundPending
	x.ProviderReference = x.intent
	if isRefund {
		// An ID left by a previous failed refund cannot prove a subsequent
		// refund whose initial response was lost.
		if x.refundID == "" || x.code == 0 {
			return "unknown"
		}
		x.ProviderReference = x.refundID
	}
	obj, err := s.readStripe(ctx, x.pair, x.connectionID, x.accountID, x.ProviderReference, isRefund)
	if errors.Is(err, errStripeMismatch) {
		return "mismatch"
	}
	if err != nil {
		return "unavailable"
	}
	x.ObservedAmount = obj.Amount
	if currency := strings.ToUpper(obj.Currency); currencyCode.MatchString(currency) {
		x.ObservedCurrency = currency
	}
	expected := x.AmountMinor
	if isRefund && x.RefundAmountMinor > 0 {
		expected = x.RefundAmountMinor
	}
	if !obj.matches(x.intent, expected, x.Currency, isRefund) {
		return "mismatch"
	}
	var result *ProviderResult
	if isRefund {
		result, err = obj.refundResult()
		if errors.Is(err, ErrPaymentRefundFailed) {
			result = &ProviderResult{Status: PaymentStatusCaptured}
			x.declined = true
			err = nil
		}
	} else {
		result, err = obj.intentResult()
	}
	if err != nil {
		return "unknown"
	}
	x.ObservedStatus = obj.Status
	// After a partial success the payment remains captured, just as it
	// would after a decline. Compare the operation's own result first.
	if isRefund && x.LocalStatus == PaymentStatusCaptured && x.code == 200 {
		if result.Status == PaymentStatusRefunded && x.RefundedAmountMinor > 0 && x.RefundedAmountMinor < x.AmountMinor {
			return "matched"
		}
		return "mismatch"
	}
	return x.compareStatus(result)
}

func (s *Service) compareQR(ctx context.Context, x *observation) string {
	x.ProviderReference = x.intent
	provider, ok := s.registry.resolve(x.pair, x.connectionID, x.accountID, x.Provider)
	q, isQR := provider.(*qrProvider)
	if !ok || !isQR || s.registry.checkRevision(ctx, s.repo.db) != nil {
		return "unavailable"
	}
	remote, err := q.read(ctx, x.intent)
	if errors.Is(err, errQRMismatch) {
		return "mismatch"
	}
	if err != nil {
		return "unavailable"
	}
	x.ObservedAmount, x.ObservedCurrency = remote.AmountMinor, remote.Currency
	result, err := qrResult(remote)
	if err != nil || remote.PaymentID != x.PaymentID || remote.AmountMinor != x.AmountMinor || remote.Currency != x.Currency {
		return "mismatch"
	}
	if x.kind == refund && x.code == 0 {
		return "unknown"
	}
	if result.RefundID != x.refundID {
		return "mismatch"
	}
	x.ObservedStatus = remote.Status
	if result.Status == PaymentStatusFailed && x.kind == void {
		result.Status = PaymentStatusVoided
	}
	return x.compareStatus(result)
}

func (x *observation) compareStatus(result *ProviderResult) string {
	if result.Status == x.LocalStatus {
		if x.code == 0 {
			return "unknown"
		}
		return "matched"
	}
	if pending(result.Status) || (x.code != 0 && x.code != 202) {
		return "mismatch"
	}
	if result.Status == PaymentStatusVoided && x.kind != void {
		result.Status = PaymentStatusFailed
	}
	if _, _, _, err := outcome(x.kind, x.captureMode, result.Status, x.declined); err != nil {
		return "mismatch"
	}
	x.result = result
	return "mismatch"
}

func (s *Service) supportReconcile(ctx context.Context, pair scope.Pair, actor, id uuid.UUID) (SupportCase, error) {
	if !pair.Valid() || actor == uuid.Nil || id == uuid.Nil {
		return SupportCase{}, errInvalidRequest
	}
	items, err := s.repo.supportPage(ctx, pair, "", id, uuid.Nil)
	if err != nil {
		return SupportCase{}, err
	}
	x := observation{SupportCase: SupportCase{PaymentID: id, Finding: "not_found"}}
	if len(items) == 1 {
		x = items[0]
		s.inspect(ctx, &x)
	}
	err = pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		if x.result != nil {
			if err := x.restore(ctx, tx, pair); err != nil {
				return err
			}
		}
		return appendSupportAudit(ctx, tx, pair, actor, id, "reconcile", x.Finding)
	})
	if err != nil {
		return SupportCase{}, err
	}
	if x.Finding == "not_found" {
		return SupportCase{}, ErrPaymentNotFound
	}
	return x.SupportCase, nil
}

func (x *observation) restore(ctx context.Context, tx pgx.Tx, pair scope.Pair) error {
	// Same lock order as a normal command. A lease acquired while the GET was
	// in flight, a changed attempt or a newer outcome invalidates this read.
	var code int
	var busy bool
	err := tx.QueryRow(ctx, `SELECT response_status,COALESCE(lease_id IS NOT NULL AND retry_at>now(),false)
        FROM payments.idempotency_keys WHERE application_id=$1 AND shop_id=$2 AND payment_id=$3
        AND operation_id=$4 AND operation=$5 FOR UPDATE`, pair.ApplicationID, pair.ShopID, x.PaymentID, x.OperationID, x.kind).Scan(&code, &busy)
	if err != nil {
		return err
	}
	x.Finding = "busy"
	if code != x.code || busy {
		return nil
	}
	p, err := lockPayment(ctx, tx, x.PaymentID, pair)
	if err != nil {
		return err
	}
	if p.Version != x.version || p.Status != x.LocalStatus || p.AmountCents != x.AmountMinor || p.Currency != x.Currency ||
		p.TransactionID != x.intent || p.RefundID != x.refundID || p.ProviderName != x.Provider ||
		p.ConnectionID != x.connectionID || p.AccountID != x.accountID || p.CaptureMode != x.captureMode {
		return nil
	}
	if code == 202 {
		if p.LastOperationID != x.OperationID {
			return nil
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM payments.idempotency_keys WHERE payment_id=$1 AND response_status=0)`, p.ID).Scan(&active); err != nil {
			return err
		}
		if active {
			return nil
		}
	} else if code != 0 || !allowed(x.kind, p.Status) {
		return nil
	}
	op := operation{Pair: pair, ID: x.OperationID, Kind: x.kind, PaymentID: p.ID}
	if err := finishV2(ctx, tx, p, &op, x.result, x.declined); err != nil {
		return err
	}
	x.LocalStatus = PaymentStatus(op.V2.Data.Status)
	if op.Kind == refund && !x.declined && x.result.Status == PaymentStatusRefunded {
		x.RefundedAmountMinor += x.RefundAmountMinor
	}
	x.Finding = "reconciled"
	x.PendingDelivery = true
	return nil
}
