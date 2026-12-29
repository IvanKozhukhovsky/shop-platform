package payments

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Stripe signs the original bytes, not a re-encoded JSON document. Accept
// multiple v1 signatures during key rotation and reject stale or future timestamps.
func validSignature(secret, header string, raw []byte, now time.Time) bool {
	if secret == "" {
		return false
	}
	var timestamp string
	var signatures []string
	for part := range strings.SplitSeq(header, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch name {
		case "t":
			if timestamp != "" {
				return false
			}
			timestamp = value
		case "v1":
			signatures = append(signatures, value)
		}
	}
	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || ts < now.Unix()-300 || ts > now.Unix()+300 {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(raw)
	expected := mac.Sum(nil)
	for _, sig := range signatures {
		b, err := hex.DecodeString(sig)
		if err == nil && hmac.Equal(b, expected) {
			return true
		}
	}
	return false
}

func (h *Handler) stripeWebhook(w http.ResponseWriter, r *http.Request) {
	h.handleStripeWebhook(w, r, nil, []string{h.webhookSecret})
}

func (h *Handler) connectionWebhook(w http.ResponseWriter, r *http.Request) {
	raw := chi.URLParam(r, "connection_id")
	id, err := uuid.Parse(raw)
	c := h.service.registry.connections[id]
	if err != nil || id == uuid.Nil || raw != id.String() || c == nil || c.Provider != ProviderStripe {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	// A disabled connection still owns unfinished payments and refunds.
	h.handleStripeWebhook(w, r, c, c.webhookSecrets)
}

func (h *Handler) handleStripeWebhook(w http.ResponseWriter, r *http.Request, c *connection, secrets []string) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	valid := false
	headers := r.Header.Values("Stripe-Signature")
	if len(headers) == 1 {
		now := time.Now()
		for _, secret := range secrets {
			if validSignature(secret, headers[0], raw, now) {
				valid = true
				break
			}
		}
	}
	if !valid {
		h.service.metrics.signatureErrors.Inc()
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var event struct {
		Type    string  `json:"type"`
		Account *string `json:"account"`
		Live    *bool   `json:"livemode"`
		Data    struct {
			Object json.RawMessage `json:"object"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &event) != nil || (c != nil &&
		(event.Live == nil || *event.Live != (c.Mode == "live") || event.Account != nil && *event.Account != c.Account)) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch event.Type {
	case "payment_method.detached":
		if c != nil {
			var method struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(event.Data.Object, &method) != nil || method.ID == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if err := h.service.externalDetach(r.Context(), c, method.ID); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
		return
	case "payment_intent.amount_capturable_updated", "payment_intent.succeeded", "payment_intent.payment_failed", "payment_intent.canceled",
		"refund.created", "refund.updated", "refund.failed", "charge.refund.updated":
	default:
		w.WriteHeader(http.StatusNoContent)
		return
	}
	var obj stripeObject
	if json.Unmarshal(event.Data.Object, &obj) != nil || obj.ID == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	isRefund := !strings.HasPrefix(event.Type, "payment_intent.")
	if c != nil && event.Account == nil {
		// Direct-account events omit account. A swapped signing key must never
		// let an event payload settle the same reference on another account.
		// Only the provider's current state on this connection is authoritative.
		current, err := h.service.directStripeObject(r.Context(), c, &obj, isRefund)
		if errors.Is(err, ErrPaymentNotFound) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err != nil || (isRefund && current.PaymentIntent != obj.PaymentIntent) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		obj = *current
	}
	if err := h.service.applyStripeFor(r.Context(), c, &obj, isRefund); err != nil {
		h.logger.Warn("stripe notification could not be reconciled")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Ignore unrelated Stripe activity. Only a reference already bound to this
// connection may trigger a GET. Do not hold a transaction across the network.
func (s *Service) directStripeObject(ctx context.Context, c *connection, event *stripeObject, refund bool) (*stripeObject, error) {
	ref := event.ID
	if refund {
		ref = event.PaymentIntent
	}
	var revision int64
	err := s.repo.db.QueryRow(ctx, `SELECT c.revision FROM payments.payments p
        JOIN payments.connections c ON c.id=p.connection_id
        WHERE p.provider_name='stripe' AND p.connection_id=$1 AND p.transaction_id=$2
        AND p.account_id=$3 AND p.application_id=$4 AND p.shop_id=$5 AND (NOT $6 OR p.refund_id=$7)`,
		c.ID, ref, c.Account, c.ApplicationID, c.ShopID, refund, event.ID).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPaymentNotFound
	}
	if err != nil || revision != s.registry.revision {
		return nil, errConnection
	}
	return s.readStripe(ctx, c.Pair, c.ID, c.Account, event.ID, refund)
}

func (s *Service) applyStripe(ctx context.Context, obj *stripeObject, isRefund bool) error {
	return s.applyStripeFor(ctx, nil, obj, isRefund)
}

// Both polling and signed events use this path. The connection, transaction
// and current state identify the attempt. Duplicate or obsolete events are no-ops.
func (s *Service) applyStripeFor(ctx context.Context, c *connection, obj *stripeObject, isRefund bool) error {
	ref := obj.ID
	if isRefund {
		ref = obj.PaymentIntent
	}
	if ref == "" || (c == nil) != (s.registry.connections == nil) {
		return errInvalidRequest
	}
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		const query = `SELECT ` + paymentColumns + ` FROM payments.payments
            WHERE provider_name='stripe' AND transaction_id=$1`
		var row pgx.Row
		if c == nil {
			row = tx.QueryRow(ctx, query+` AND connection_id IS NULL FOR UPDATE`, ref)
		} else {
			// Fence replicas whose webhook secrets have already been rotated.
			var revision int64
			if err := tx.QueryRow(ctx, `SELECT revision FROM payments.connections WHERE id=$1 FOR SHARE`, c.ID).Scan(&revision); err != nil || revision != s.registry.revision {
				return errConnection
			}
			row = tx.QueryRow(ctx, query+` AND connection_id=$2 AND account_id=$3 AND application_id=$4 AND shop_id=$5 FOR UPDATE`,
				ref, c.ID, c.Account, c.ApplicationID, c.ShopID)
		}
		p, err := scanPayment(row)
		if errors.Is(err, ErrPaymentNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if c != nil && !isRefund && terminalAttempt(p.Status) && obj.Status == "succeeded" {
			if !obj.matches(p.TransactionID, p.AmountCents, p.Currency, false) {
				s.metrics.RecordDiscrepancy("mismatch")
				return errInvalidRequest
			}
			return s.queueCompensation(ctx, tx, p)
		}
		if isRefund {
			if p.Status != PaymentStatusRefundPending || p.RefundID != obj.ID {
				return nil
			}
		} else if p.Status != PaymentStatusProcessing && p.Status != PaymentStatusRequiresAction && p.Status != PaymentStatusAuthorized {
			return nil
		}
		amount := p.AmountCents
		if isRefund && p.Valid() {
			if err := tx.QueryRow(ctx, `SELECT amount_minor FROM payments.refunds
                WHERE payment_id=$1 AND operation_id=$2 AND provider_ref=$3 AND state='pending'`,
				p.ID, p.LastOperationID, obj.ID).Scan(&amount); err != nil {
				return err
			}
		}
		if !obj.matches(p.TransactionID, amount, p.Currency, isRefund) {
			s.metrics.RecordDiscrepancy("mismatch")
			return errInvalidRequest
		}
		var res *ProviderResult
		if isRefund {
			res, err = obj.refundResult()
		} else {
			res, err = obj.intentResult()
		}
		refundFailed := errors.Is(err, ErrPaymentRefundFailed)
		if refundFailed {
			res = &ProviderResult{Status: PaymentStatusCaptured}
		} else if err != nil {
			return err
		}
		if res.Status == p.Status || pending(res.Status) {
			return nil
		}
		// A command can be between its external call and the local commit. Let
		// the provider redeliver instead of racing its response.
		var active bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM payments.idempotency_keys WHERE payment_id=$1 AND response_status=0)`, p.ID).Scan(&active)
		if err != nil {
			return err
		}
		if active {
			return errBusy
		}
		return transition(ctx, tx, p, res.Status, refundFailed)
	})
}
