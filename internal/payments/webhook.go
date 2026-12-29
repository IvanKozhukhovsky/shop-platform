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

	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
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
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if !validSignature(h.webhookSecret, r.Header.Get("Stripe-Signature"), raw, time.Now()) {
		h.service.metrics.signatureErrors.Inc()
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var event struct {
		Type string `json:"type"`
		Data struct {
			Object json.RawMessage `json:"object"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &event) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch event.Type {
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
	if err := h.service.applyStripe(r.Context(), &obj, !strings.HasPrefix(event.Type, "payment_intent.")); err != nil {
		h.logger.Warn("stripe notification could not be reconciled", zap.Error(err))
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Both polling and signed events use this path. The transaction reference and
// current state identify the attempt. Duplicate or obsolete events are no-ops.
func (s *Service) applyStripe(ctx context.Context, obj *stripeObject, isRefund bool) error {
	ref := obj.ID
	if isRefund {
		ref = obj.PaymentIntent
	}
	if ref == "" {
		return errInvalidRequest
	}
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		p, err := scanPayment(tx.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments.payments
            WHERE provider_name='stripe' AND transaction_id=$1 FOR UPDATE`, ref))
		if errors.Is(err, ErrPaymentNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if isRefund {
			if p.Status != PaymentStatusRefundPending || p.RefundID != obj.ID {
				return nil
			}
		} else if p.Status != PaymentStatusProcessing && p.Status != PaymentStatusRequiresAction && p.Status != PaymentStatusAuthorized {
			return nil
		}
		if !obj.matches(p.TransactionID, p.AmountCents, p.Currency, isRefund) {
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
