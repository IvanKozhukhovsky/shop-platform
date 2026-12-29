package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"shop-platform/internal/common/idempotency"
)

var (
	tracer            = otel.Tracer("payments-service")
	currencyCode      = regexp.MustCompile("^[A-Z]{3}$")
	stripeMethod      = regexp.MustCompile("^pm_[a-zA-Z0-9_]{1,252}$")
	errInvalidRequest = errors.New("invalid payment request")
)

type Service struct {
	repo           *Repository
	logger         *zap.Logger
	metrics        *Metrics
	idempotencyTTL time.Duration
	registry       *ProviderRegistry
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, ttl time.Duration, registry *ProviderRegistry) *Service {
	return &Service{repo: repo, logger: logger, metrics: metrics, idempotencyTTL: ttl, registry: registry}
}

func (s *Service) Authorize(ctx context.Context, request *AuthorizeRequest, key string) (*AuthorizeResponse, error) {
	req := *request
	req.Currency = strings.ToUpper(strings.TrimSpace(req.Currency))
	if req.Currency == "" {
		req.Currency = "USD"
	}
	req.PaymentMethod = strings.TrimSpace(req.PaymentMethod)
	if req.OrderID == uuid.Nil || req.AmountCents <= 0 || req.AmountCents > 2147483647 || !currencyCode.MatchString(req.Currency) {
		return nil, errInvalidRequest
	}
	if len(req.PaymentMethod) > 255 {
		return nil, errInvalidRequest
	}
	resp, err := s.execute(ctx, authorize, req.PaymentID, &req, key)
	if err != nil {
		s.metrics.RecordAuthorizeFailure()
	} else if !pending(resp.Status) {
		s.metrics.RecordAuthorizeSuccess()
	}
	return resp, err
}

func (s *Service) Capture(ctx context.Context, req *CaptureRequest, key string) (*CaptureResponse, error) {
	resp, err := s.execute(ctx, capture, req.PaymentID, nil, key)
	if err != nil {
		s.metrics.RecordCaptureFailure()
	} else if resp.Status == PaymentStatusCaptured {
		s.metrics.RecordCaptureSuccess()
	}
	return resp, err
}

func (s *Service) Refund(ctx context.Context, req *RefundRequest, key string) (*RefundResponse, error) {
	resp, err := s.execute(ctx, refund, req.PaymentID, nil, key)
	if err != nil {
		s.metrics.RecordRefundFailure()
	} else if resp.Status == PaymentStatusRefunded {
		s.metrics.RecordRefundSuccess()
	}
	return resp, err
}

func (s *Service) Void(ctx context.Context, req *VoidRequest, key string) (*VoidResponse, error) {
	return s.execute(ctx, void, req.PaymentID, nil, key)
}

func (s *Service) execute(ctx context.Context, kind string, id uuid.UUID, req *AuthorizeRequest, key string) (*PaymentResponse, error) {
	ctx, span := tracer.Start(ctx, "payments."+kind)
	defer span.End()
	if strings.TrimSpace(key) == "" || len(key) > 255 || kind != authorize && id == uuid.Nil {
		return nil, errInvalidRequest
	}
	body, err := json.Marshal(struct {
		Kind      string
		PaymentID uuid.UUID
		Request   *AuthorizeRequest
	}{kind, id, req})
	if err != nil {
		return nil, err
	}
	op := &operation{Key: key, Kind: kind, PaymentID: id, Hash: idempotency.HashKey(string(body))}
	if err := s.perform(ctx, op, req); err != nil {
		return nil, err
	}
	if op.Code == http.StatusPaymentRequired {
		switch kind {
		case authorize:
			return nil, ErrPaymentAuthorizationFailed
		case capture:
			return nil, ErrPaymentCaptureFailed
		case refund:
			return nil, ErrPaymentRefundFailed
		}
	}
	return &op.Response, nil
}

func (s *Service) run(ctx context.Context, op *operation) (err error) {
	defer func() {
		if err != nil {
			s.release(op)
		}
	}()
	p := op.Payment
	prov, ok := s.registry.resolve(p.Pair, p.ConnectionID, p.AccountID, p.ProviderName)
	if !ok {
		return fmt.Errorf("no registered payment provider %q", p.ProviderName)
	}
	input := &ProviderInput{OperationID: op.ID, InternalPaymentID: p.ID, OrderID: p.OrderID,
		AmountCents: p.AmountCents, Currency: p.Currency, ProviderPaymentID: p.TransactionID, PaymentMethod: p.PaymentMethod}
	if p.Valid() {
		if op.Kind == authorize && p.ProviderName == ProviderStripe && p.PaymentMethod == "" && p.ConnectionID != uuid.Nil {
			if err := s.savedAuthorization(ctx, p, input); err != nil {
				if errors.Is(err, errInstrumentState) {
					return s.complete(ctx, op, &ProviderResult{Status: PaymentStatusFailed}, true)
				}
				return err
			}
		}
		if _, supported := adapterMethod(prov.Name(), p.MethodID, p.CaptureMode); !supported ||
			(op.Kind == authorize && !prov.ValidateInstrument(p.MethodID, p.CaptureMode, input.PaymentMethod)) {
			return errConnection
		}
		input.MethodID, input.CaptureMode = p.MethodID, p.CaptureMode
		input.legacyMethodForm = op.Kind == authorize && !op.explicitMethod
	}
	var result *ProviderResult
	switch op.Kind {
	case authorize:
		result, err = prov.Authorize(ctx, input)
	case capture:
		result, err = prov.Capture(ctx, input)
	case refund:
		if op.Valid() {
			if op.refundAmount <= 0 {
				return errInvalidRequest
			}
			input.AmountCents, input.explicitRefundAmount = op.refundAmount, op.explicitRefund
		}
		result, err = prov.Refund(ctx, input)
	case void:
		result, err = prov.Void(ctx, input)
	default:
		return errInvalidRequest
	}
	declined := errors.Is(err, ErrPaymentAuthorizationFailed) || errors.Is(err, ErrPaymentCaptureFailed) || errors.Is(err, ErrPaymentRefundFailed)
	if declined {
		if result == nil || op.Kind != refund {
			result = &ProviderResult{Status: PaymentStatusFailed}
		}
		if op.Kind == refund {
			result.Status = PaymentStatusCaptured
		}
	} else if err != nil {
		return err
	}
	if result == nil || result.Status == "" {
		return errors.New("provider returned no payment status")
	}
	// Even if Orders disconnected, commit an observed provider outcome.
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return s.complete(finish, op, result, declined)
}

func (s *Service) perform(ctx context.Context, op *operation, req *AuthorizeRequest) error {
	// The other worker may be about to persist our response. Wait without holding
	// a pool connection, then ask the caller to retry if the provider is slow.
	var err error
	until := time.Now().Add(6 * time.Second)
	for {
		err = s.reserve(ctx, op, req, false)
		if !errors.Is(err, errBusy) || time.Now().After(until) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err != nil {
		return err
	}
	if op.Code == 0 {
		if err := s.run(ctx, op); err != nil {
			return err
		}
	}
	return nil
}
