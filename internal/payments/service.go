package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

var tracer = otel.Tracer("payments-service")

type Service struct {
	repo           *Repository
	logger         *zap.Logger
	metrics        *Metrics
	idempotencyTTL time.Duration
	registry       *ProviderRegistry
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, idempotencyTTL time.Duration, registry *ProviderRegistry) *Service {
	return &Service{
		repo:           repo,
		logger:         logger,
		metrics:        metrics,
		idempotencyTTL: idempotencyTTL,
		registry:       registry,
	}
}

func (s *Service) providerForPayment(p *Payment) (PaymentProvider, error) {
	if s.registry == nil {
		return nil, fmt.Errorf("payment provider registry not configured")
	}
	name := p.ProviderName
	if name == "" {
		name = s.registry.DefaultName()
	}
	prov, ok := s.registry.ByName(name)
	if !ok {
		return nil, fmt.Errorf("no payment provider registered for %q", name)
	}
	return prov, nil
}

// Authorize authorizes a payment via the configured PSP.
func (s *Service) Authorize(ctx context.Context, req *AuthorizeRequest, idempotencyKey string) (*AuthorizeResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Authorize",
		trace.WithAttributes(
			attribute.String("order_id", req.OrderID.String()),
			attribute.Int("amount_cents", req.AmountCents),
		),
	)
	defer span.End()

	if idempotencyKey != "" {
		record, err := s.repo.GetIdempotencyKey(ctx, idempotencyKey)
		if err != nil {
			s.logger.Error("failed to get idempotency key", zap.Error(err))
		} else if record != nil {
			s.logger.Debug("idempotent request", zap.String("key", idempotencyKey))
			var resp AuthorizeResponse
			if err := json.Unmarshal(record.ResponseBody, &resp); err != nil {
				s.logger.Error("failed to unmarshal idempotency response", zap.Error(err))
			} else {
				return &resp, nil
			}
		}
	}

	currency := req.Currency
	if currency == "" {
		currency = "USD"
	}

	def := s.registry.Default()
	if def.Name() == ProviderStripe && strings.TrimSpace(req.PaymentMethod) == "" {
		s.metrics.RecordAuthorizeFailure()
		span.SetStatus(codes.Error, "payment_method required")
		return nil, ErrPaymentMethodRequired
	}
	payment, err := s.repo.CreatePayment(ctx, req.OrderID, req.AmountCents, currency, def.Name(), req.PaymentMethod)
	if err != nil {
		s.metrics.RecordAuthorizeFailure()
		return nil, fmt.Errorf("failed to create payment: %w", err)
	}

	pIn := &ProviderAuthorizeInput{
		InternalPaymentID: payment.ID,
		OrderID:           req.OrderID,
		AmountCents:       req.AmountCents,
		Currency:          currency,
		PaymentMethod:     req.PaymentMethod,
	}

	authResult, err := def.Authorize(ctx, pIn)
	if err != nil {
		if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusFailed); err != nil {
			s.logger.Error("failed to update payment status", zap.Error(err))
		}

		traceID := getTraceID(ctx)
		reason := err.Error()
		if errors.Is(err, ErrPaymentAuthorizationFailed) {
			reason = "PSP authorization failed"
		}
		eventData := map[string]interface{}{
			"payment_id":   payment.ID.String(),
			"order_id":     payment.OrderID.String(),
			"amount_cents": payment.AmountCents,
			"status":       string(PaymentStatusFailed),
			"reason":       reason,
			"trace_id":     traceID,
		}

		if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.failed", eventData); err != nil {
			s.logger.Error("failed to save outbox event", zap.Error(err))
		}

		s.metrics.RecordAuthorizeFailure()
		span.SetStatus(codes.Error, "payment authorization failed")
		if errors.Is(err, ErrPaymentAuthorizationFailed) {
			return nil, ErrPaymentAuthorizationFailed
		}
		return nil, err
	}

	if authResult != nil && authResult.ProviderPaymentID != "" {
		if err := s.repo.SetProviderTransactionID(ctx, payment.ID, authResult.ProviderPaymentID); err != nil {
			s.metrics.RecordAuthorizeFailure()
			return nil, fmt.Errorf("failed to persist provider reference: %w", err)
		}
		payment.TransactionID = authResult.ProviderPaymentID
	}

	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusAuthorized); err != nil {
		s.metrics.RecordAuthorizeFailure()
		return nil, fmt.Errorf("failed to update payment status: %w", err)
	}

	payment.Status = PaymentStatusAuthorized

	traceID := getTraceID(ctx)
	eventData := map[string]interface{}{
		"payment_id":   payment.ID.String(),
		"order_id":     payment.OrderID.String(),
		"amount_cents": payment.AmountCents,
		"currency":     payment.Currency,
		"status":       string(payment.Status),
		"trace_id":     traceID,
	}

	if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.authorized", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
	}

	resp := &AuthorizeResponse{
		PaymentID:   payment.ID,
		OrderID:     payment.OrderID,
		AmountCents: payment.AmountCents,
		Currency:    payment.Currency,
		Status:      payment.Status,
	}

	if idempotencyKey != "" {
		if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
			s.logger.Warn("failed to save idempotency key", zap.Error(err))
		}
	}

	s.metrics.RecordAuthorizeSuccess()
	span.SetStatus(codes.Ok, "payment authorized")
	return resp, nil
}

// Capture captures an authorized payment
func (s *Service) Capture(ctx context.Context, req *CaptureRequest, idempotencyKey string) (*CaptureResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Capture",
		trace.WithAttributes(
			attribute.String("payment_id", req.PaymentID.String()),
		),
	)
	defer span.End()

	if idempotencyKey != "" {
		record, err := s.repo.GetIdempotencyKey(ctx, idempotencyKey)
		if err != nil {
			s.logger.Error("failed to get idempotency key", zap.Error(err))
		} else if record != nil {
			s.logger.Debug("idempotent request", zap.String("key", idempotencyKey))
			var resp CaptureResponse
			if err := json.Unmarshal(record.ResponseBody, &resp); err != nil {
				s.logger.Error("failed to unmarshal idempotency response", zap.Error(err))
			} else {
				return &resp, nil
			}
		}
	}

	payment, err := s.repo.GetPaymentByID(ctx, req.PaymentID)
	if err != nil {
		s.metrics.RecordCaptureFailure()
		return nil, err
	}

	if payment.Status != PaymentStatusAuthorized {
		s.metrics.RecordCaptureFailure()
		return nil, fmt.Errorf("payment must be authorized to capture, current status: %s", payment.Status)
	}

	prov, err := s.providerForPayment(payment)
	if err != nil {
		s.metrics.RecordCaptureFailure()
		return nil, err
	}

	err = prov.Capture(ctx, &ProviderCaptureInput{
		InternalPaymentID: payment.ID,
		ProviderPaymentID: payment.TransactionID,
		AmountCents:       payment.AmountCents,
		Currency:          payment.Currency,
	})
	if err != nil {
		if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusFailed); err != nil {
			s.logger.Error("failed to update payment status", zap.Error(err))
		}

		traceID := getTraceID(ctx)
		reason := err.Error()
		if errors.Is(err, ErrPaymentCaptureFailed) {
			reason = "PSP capture failed"
		}
		eventData := map[string]interface{}{
			"payment_id":   payment.ID.String(),
			"order_id":     payment.OrderID.String(),
			"amount_cents": payment.AmountCents,
			"status":       string(PaymentStatusFailed),
			"reason":       reason,
			"trace_id":     traceID,
		}

		if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.failed", eventData); err != nil {
			s.logger.Error("failed to save outbox event", zap.Error(err))
		}

		s.metrics.RecordCaptureFailure()
		span.SetStatus(codes.Error, "payment capture failed")
		if errors.Is(err, ErrPaymentCaptureFailed) {
			return nil, ErrPaymentCaptureFailed
		}
		return nil, err
	}

	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusCaptured); err != nil {
		s.metrics.RecordCaptureFailure()
		return nil, fmt.Errorf("failed to update payment status: %w", err)
	}

	payment.Status = PaymentStatusCaptured

	traceID := getTraceID(ctx)
	eventData := map[string]interface{}{
		"payment_id":   payment.ID.String(),
		"order_id":     payment.OrderID.String(),
		"amount_cents": payment.AmountCents,
		"status":       string(payment.Status),
		"trace_id":     traceID,
	}

	if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.captured", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
	}

	resp := &CaptureResponse{
		PaymentID:   payment.ID,
		OrderID:     payment.OrderID,
		AmountCents: payment.AmountCents,
		Status:      payment.Status,
	}

	if idempotencyKey != "" {
		if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
			s.logger.Warn("failed to save idempotency key", zap.Error(err))
		}
	}

	s.metrics.RecordCaptureSuccess()
	span.SetStatus(codes.Ok, "payment captured")
	return resp, nil
}

// Refund refunds a captured payment
func (s *Service) Refund(ctx context.Context, req *RefundRequest, idempotencyKey string) (*RefundResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Refund",
		trace.WithAttributes(
			attribute.String("payment_id", req.PaymentID.String()),
		),
	)
	defer span.End()

	if idempotencyKey != "" {
		record, err := s.repo.GetIdempotencyKey(ctx, idempotencyKey)
		if err != nil {
			s.logger.Error("failed to get idempotency key", zap.Error(err))
		} else if record != nil {
			s.logger.Debug("idempotent request", zap.String("key", idempotencyKey))
			var resp RefundResponse
			if err := json.Unmarshal(record.ResponseBody, &resp); err != nil {
				s.logger.Error("failed to unmarshal idempotency response", zap.Error(err))
			} else {
				return &resp, nil
			}
		}
	}

	payment, err := s.repo.GetPaymentByID(ctx, req.PaymentID)
	if err != nil {
		s.metrics.RecordRefundFailure()
		return nil, err
	}

	if payment.Status != PaymentStatusCaptured {
		s.metrics.RecordRefundFailure()
		return nil, fmt.Errorf("payment must be captured to refund, current status: %s", payment.Status)
	}

	prov, err := s.providerForPayment(payment)
	if err != nil {
		s.metrics.RecordRefundFailure()
		return nil, err
	}

	err = prov.Refund(ctx, &ProviderRefundInput{
		InternalPaymentID: payment.ID,
		ProviderPaymentID: payment.TransactionID,
		AmountCents:       payment.AmountCents,
		Currency:          payment.Currency,
	})
	if err != nil {
		s.metrics.RecordRefundFailure()
		span.SetStatus(codes.Error, "payment refund failed")
		if errors.Is(err, ErrPaymentRefundFailed) {
			return nil, ErrPaymentRefundFailed
		}
		return nil, err
	}

	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusRefunded); err != nil {
		s.metrics.RecordRefundFailure()
		return nil, fmt.Errorf("failed to update payment status: %w", err)
	}

	payment.Status = PaymentStatusRefunded

	traceID := getTraceID(ctx)
	eventData := map[string]interface{}{
		"payment_id":   payment.ID.String(),
		"order_id":     payment.OrderID.String(),
		"amount_cents": payment.AmountCents,
		"status":       string(payment.Status),
		"trace_id":     traceID,
	}

	if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.refunded", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
	}

	resp := &RefundResponse{
		PaymentID:   payment.ID,
		OrderID:     payment.OrderID,
		AmountCents: payment.AmountCents,
		Status:      payment.Status,
	}

	if idempotencyKey != "" {
		if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
			s.logger.Warn("failed to save idempotency key", zap.Error(err))
		}
	}

	s.metrics.RecordRefundSuccess()
	span.SetStatus(codes.Ok, "payment refunded")
	return resp, nil
}

// Void releases an authorized hold before capture (saga compensation).
func (s *Service) Void(ctx context.Context, req *VoidRequest, idempotencyKey string) (*VoidResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Void",
		trace.WithAttributes(attribute.String("payment_id", req.PaymentID.String())),
	)
	defer span.End()

	if idempotencyKey != "" {
		record, err := s.repo.GetIdempotencyKey(ctx, idempotencyKey)
		if err != nil {
			s.logger.Error("failed to get idempotency key", zap.Error(err))
		} else if record != nil {
			s.logger.Debug("idempotent request", zap.String("key", idempotencyKey))
			var resp VoidResponse
			if err := json.Unmarshal(record.ResponseBody, &resp); err != nil {
				s.logger.Error("failed to unmarshal idempotency response", zap.Error(err))
			} else {
				return &resp, nil
			}
		}
	}

	payment, err := s.repo.GetPaymentByID(ctx, req.PaymentID)
	if err != nil {
		return nil, err
	}

	if payment.Status != PaymentStatusAuthorized {
		return nil, fmt.Errorf("payment must be authorized to void, current status: %s", payment.Status)
	}

	prov, err := s.providerForPayment(payment)
	if err != nil {
		return nil, err
	}

	if err := prov.Void(ctx, &ProviderVoidInput{
		InternalPaymentID: payment.ID,
		ProviderPaymentID: payment.TransactionID,
	}); err != nil {
		return nil, err
	}

	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusVoided); err != nil {
		return nil, fmt.Errorf("failed to update payment status: %w", err)
	}
	payment.Status = PaymentStatusVoided

	traceID := getTraceID(ctx)
	eventData := map[string]interface{}{
		"payment_id":   payment.ID.String(),
		"order_id":     payment.OrderID.String(),
		"amount_cents": payment.AmountCents,
		"status":       string(payment.Status),
		"trace_id":     traceID,
	}
	if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.voided", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
	}

	resp := &VoidResponse{
		PaymentID:   payment.ID,
		OrderID:     payment.OrderID,
		AmountCents: payment.AmountCents,
		Status:      payment.Status,
	}
	if idempotencyKey != "" {
		if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
			s.logger.Warn("failed to save idempotency key", zap.Error(err))
		}
	}

	span.SetStatus(codes.Ok, "payment voided")
	return resp, nil
}

func getTraceID(ctx context.Context) string {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return ""
	}

	spanContext := span.SpanContext()
	if !spanContext.IsValid() {
		return ""
	}

	return spanContext.TraceID().String()
}
