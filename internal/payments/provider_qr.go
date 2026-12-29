package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"shop-platform/internal/common"
	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/qrsim"
)

const ProviderQRSimulator ProviderName = "qr_simulator"

type qrProvider struct {
	account   qrsim.Account
	base, key string
	client    *http.Client
}

var errQRMismatch = errors.New("QR simulator response mismatch")

func connectQR(ctx context.Context, cfg connectionConfig, key string) (*qrProvider, error) {
	if !qrsim.LocalURL(cfg.SimulatorURL, "") || !qrsim.ValidAPIKey(key) || !strings.HasPrefix(cfg.Account, "sim_") {
		return nil, errConnection
	}
	p := &qrProvider{account: qrsim.Account{AccountID: cfg.Account, ConnectionID: cfg.ID}, base: cfg.SimulatorURL, key: key, client: qrsim.Client()}
	var identity qrsim.Account
	if err := p.request(ctx, "/v1/account", uuid.Nil, nil, &identity); err != nil || identity != p.account {
		return nil, errConnection
	}
	return p, nil
}

func (*qrProvider) Name() ProviderName { return ProviderQRSimulator }

func (*qrProvider) ValidateInstrument(method, mode, token string) bool {
	return method == "qr" && mode == "automatic" && token == ""
}

func (p *qrProvider) request(ctx context.Context, path string, key uuid.UUID, cmd *qrsim.Command, dst any) error {
	method := http.MethodGet
	var body io.Reader
	if cmd != nil {
		if key == uuid.Nil || !cmd.Valid() {
			return errInvalidRequest
		}
		raw, err := json.Marshal(cmd)
		if err != nil {
			return err
		}
		method, body = http.MethodPost, bytes.NewReader(raw)
	}
	//nolint:gosec // Validated loopback origin, fixed paths and canonical UUIDs.
	req, err := http.NewRequestWithContext(ctx, method, p.base+path, body)
	if err != nil {
		return errConnection
	}
	req.Header.Set("Authorization", "Bearer "+p.key)
	if cmd != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key.String())
		req.Header.Set("X-QR-Connection", p.account.ConnectionID.String())
		req.Header.Set("X-QR-Account", p.account.AccountID)
	}
	//nolint:gosec // Literal loopback only, canonical UUID, no proxy or redirects.
	resp, err := p.client.Do(req)
	if err != nil {
		return errConnection
	}
	defer common.CloseAndLog(resp.Body, nil, "QR simulator response")
	if resp.StatusCode != http.StatusOK {
		return errConnection
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8193))
	if err != nil || len(raw) > 8192 || !validJSONFields(json.NewDecoder(bytes.NewReader(raw)), false) {
		return errQRMismatch
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(new(any)) != io.EOF {
		return errQRMismatch
	}
	return nil
}

func (p *qrProvider) read(ctx context.Context, ref string) (qrsim.Payment, error) {
	id, err := uuid.Parse(ref)
	if err != nil || id == uuid.Nil || id.String() != ref {
		return qrsim.Payment{}, errQRMismatch
	}
	var remote qrsim.Payment
	if err = p.request(ctx, "/v1/payments/"+ref, uuid.Nil, nil, &remote); err != nil {
		return remote, err
	}
	if remote.Account != p.account || remote.ID != id || !remote.Valid() {
		return remote, errQRMismatch
	}
	return remote, nil
}

func qrCommand(in *ProviderInput) qrsim.Command {
	return qrsim.Command{PaymentID: in.InternalPaymentID, AmountMinor: in.AmountCents, Currency: in.Currency}
}

func qrResult(remote qrsim.Payment) (*ProviderResult, error) {
	if remote.ID == uuid.Nil || remote.ExpiresAt.IsZero() || (remote.Status == qrsim.Refunded) != (remote.RefundID != uuid.Nil) {
		return nil, errQRMismatch
	}
	result := &ProviderResult{ProviderPaymentID: remote.ID.String()}
	switch remote.Status {
	case qrsim.Pending:
		result.Status = PaymentStatusRequiresAction
		result.NextAction = &paymentv2.NextAction{Type: "qr", Payload: remote.Payload(), ExpiresAt: remote.ExpiresAt}
	case qrsim.Paid:
		result.Status = PaymentStatusCaptured
	case qrsim.Expired, qrsim.Declined:
		result.Status = PaymentStatusFailed
		result.Expired = remote.Status == qrsim.Expired
	case qrsim.Voided:
		result.Status = PaymentStatusVoided
	case qrsim.Refunded:
		result.Status, result.RefundID = PaymentStatusRefunded, remote.RefundID.String()
	default:
		return nil, errQRMismatch
	}
	return result, nil
}

func (p *qrProvider) mutate(ctx context.Context, in *ProviderInput, kind string) (*ProviderResult, error) {
	path := "/v1/payments"
	if kind != authorize {
		id, err := uuid.Parse(in.ProviderPaymentID)
		if err != nil || id == uuid.Nil || id.String() != in.ProviderPaymentID {
			return nil, errQRMismatch
		}
		path += "/" + id.String() + "/" + kind
	}
	cmd := qrCommand(in)
	var remote qrsim.Payment
	if err := p.request(ctx, path, in.OperationID, &cmd, &remote); err != nil {
		return nil, err
	}
	if remote.Account != p.account || remote.Command != cmd || kind != authorize && remote.ID.String() != in.ProviderPaymentID {
		return nil, errQRMismatch
	}
	result, err := qrResult(remote)
	if err != nil {
		return nil, err
	}
	switch kind {
	case authorize:
		if result.Status == PaymentStatusVoided || result.Status == PaymentStatusRefunded {
			return nil, errQRMismatch
		}
	case void:
		if result.Status == PaymentStatusFailed {
			result.Status = PaymentStatusVoided
		}
		if result.Status != PaymentStatusVoided && result.Status != PaymentStatusCaptured {
			return nil, errQRMismatch
		}
	case refund:
		if result.Status != PaymentStatusRefunded {
			return nil, errQRMismatch
		}
	}
	return result, nil
}

func (p *qrProvider) Authorize(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	if !p.ValidateInstrument(in.MethodID, in.CaptureMode, in.PaymentMethod) || in.ProviderPaymentID != "" {
		return nil, errInvalidRequest
	}
	return p.mutate(ctx, in, authorize)
}

func (*qrProvider) Capture(context.Context, *ProviderInput) (*ProviderResult, error) {
	return nil, errInvalidRequest
}

func (p *qrProvider) Void(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	return p.mutate(ctx, in, void)
}

func (p *qrProvider) Refund(ctx context.Context, in *ProviderInput) (*ProviderResult, error) {
	return p.mutate(ctx, in, refund)
}

// VerifyLate is read-only. A notification itself is never evidence of a
// charge or a completed refund.
func (p *qrProvider) VerifyLate(ctx context.Context, in *ProviderInput, refundID string) (PaymentStatus, error) {
	remote, err := p.read(ctx, in.ProviderPaymentID)
	if err != nil {
		return "", err
	}
	if remote.Command != qrCommand(in) {
		return "", errQRMismatch
	}
	res, err := qrResult(remote)
	if err != nil {
		return "", err
	}
	if (refundID == "" && res.Status == PaymentStatusCaptured) ||
		(refundID != "" && res.Status == PaymentStatusRefunded && res.RefundID == refundID) {
		return res.Status, nil
	}
	return "", errQRMismatch
}
