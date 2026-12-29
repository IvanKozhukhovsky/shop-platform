package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"shop-platform/internal/qrsim"
)

func (h *Handler) qrWebhook(w http.ResponseWriter, r *http.Request) {
	rawID := chi.URLParam(r, "connection_id")
	id, err := uuid.Parse(rawID)
	c := h.service.registry.connections[id]
	if err != nil || id.String() != rawID || c == nil || c.Provider != ProviderQRSimulator {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	headers := r.Header.Values("QR-Signature")
	valid := false
	if err == nil && len(headers) == 1 {
		now := time.Now()
		for _, secret := range c.webhookSecrets {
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
	var event qrsim.Notice
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if !validJSONFields(json.NewDecoder(bytes.NewReader(raw)), false) || d.Decode(&event) != nil || d.Decode(new(any)) != io.EOF ||
		event.ConnectionID != id || event.AccountID != c.Account || event.ID == uuid.Nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	err = h.service.reconcileQR(r.Context(), c, event.ID.String())
	if err != nil && !errors.Is(err, ErrPaymentNotFound) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Both notices and polling retrieve the current state. No transaction is held
// during the HTTP request. Unknown references never trigger an external read.
func (s *Service) reconcileQR(ctx context.Context, c *connection, ref string) error {
	if c == nil {
		return errConnection
	}
	q, ok := c.provider.(*qrProvider)
	if !ok {
		return errConnection
	}
	var id uuid.UUID
	var revision int64
	err := s.repo.db.QueryRow(ctx, `SELECT p.id,c.revision FROM payments.payments p JOIN payments.connections c ON c.id=p.connection_id
		WHERE p.provider_name='qr_simulator' AND p.transaction_id=$1 AND p.connection_id=$2 AND p.account_id=$3 AND p.application_id=$4 AND p.shop_id=$5`,
		ref, c.ID, c.Account, c.ApplicationID, c.ShopID).Scan(&id, &revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrPaymentNotFound
	}
	if err != nil || revision != s.registry.revision {
		return errConnection
	}
	remote, err := q.read(ctx, ref)
	if err != nil {
		return err
	}
	res, err := qrResult(remote)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.repo.db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT revision FROM payments.connections WHERE id=$1 FOR SHARE`, c.ID).Scan(&revision); err != nil || revision != s.registry.revision {
			return errConnection
		}
		p, err := lockPayment(ctx, tx, id, c.Pair)
		if err != nil {
			return err
		}
		if p.ProviderName != ProviderQRSimulator || p.ConnectionID != c.ID || p.AccountID != c.Account || p.TransactionID != ref ||
			p.ID != remote.PaymentID || p.AmountCents != remote.AmountMinor || p.Currency != remote.Currency || p.MethodID != "qr" || p.CaptureMode != "automatic" {
			s.metrics.RecordDiscrepancy("mismatch")
			return errQRMismatch
		}
		if terminalAttempt(p.Status) && res.Status == PaymentStatusCaptured {
			return s.queueCompensation(ctx, tx, p)
		}
		if p.Status == res.Status || pending(res.Status) || !pending(p.Status) {
			return nil
		}
		if p.Status == PaymentStatusRefundPending && (res.Status != PaymentStatusRefunded || res.RefundID != p.RefundID) {
			return errQRMismatch
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM payments.idempotency_keys WHERE payment_id=$1 AND response_status=0)`, id).Scan(&active); err != nil {
			return err
		}
		if active {
			return errBusy
		}
		return settleResultV2(ctx, tx, p, res, false)
	})
}
