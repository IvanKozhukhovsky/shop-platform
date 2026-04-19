package payments

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math/big"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

const (
	// PSP emulation probabilities
	authorizeSuccessRate = 0.85 // 85% success rate
	captureSuccessRate   = 0.95 // 95% success rate
	refundSuccessRate    = 0.98 // 98% success rate
)

var (
	tracer = otel.Tracer("payments-service")
)

type Service struct {
	repo           *Repository
	logger         *zap.Logger
	metrics        *Metrics
	idempotencyTTL time.Duration
}

func NewService(repo *Repository, logger *zap.Logger, metrics *Metrics, idempotencyTTL time.Duration) *Service {
	return &Service{
		repo:           repo,
		logger:         logger,
		metrics:        metrics,
		idempotencyTTL: idempotencyTTL,
	}
}

// Authorize authorizes a payment (PSP emulation)
func (s *Service) Authorize(ctx context.Context, req *AuthorizeRequest, idempotencyKey string) (*AuthorizeResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Authorize",
		trace.WithAttributes(
			attribute.String("order_id", req.OrderID.String()),
			attribute.Int("amount_cents", req.AmountCents),
		),
	)
	defer span.End()

	// Check idempotency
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

	// Create payment record
	payment, err := s.repo.CreatePayment(ctx, req.OrderID, req.AmountCents, currency)
	if err != nil {
		s.metrics.RecordAuthorizeFailure()
		return nil, fmt.Errorf("failed to create payment: %w", err)
	}

	// Emulate PSP authorization with random success/failure
	success := s.shouldSucceed(authorizeSuccessRate)

	if success {
		// Update payment status to authorized
		if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusAuthorized); err != nil {
			s.metrics.RecordAuthorizeFailure()
			return nil, fmt.Errorf("failed to update payment status: %w", err)
		}

		payment.Status = PaymentStatusAuthorized

		// Save event to outbox
		traceID := s.getTraceID(ctx)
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

		// Save idempotency key
		if idempotencyKey != "" {
			if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
				s.logger.Warn("failed to save idempotency key", zap.Error(err))
			}
		}

		s.metrics.RecordAuthorizeSuccess()
		span.SetStatus(codes.Ok, "payment authorized")
		return resp, nil
	}

	// Failed authorization path
	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusFailed); err != nil {
		s.logger.Error("failed to update payment status", zap.Error(err))
	}

	traceID := s.getTraceID(ctx)
	eventData := map[string]interface{}{
		"payment_id":   payment.ID.String(),
		"order_id":     payment.OrderID.String(),
		"amount_cents": payment.AmountCents,
		"status":       string(PaymentStatusFailed),
		"reason":       "PSP authorization failed",
		"trace_id":     traceID,
	}

	if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.failed", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
	}

	s.metrics.RecordAuthorizeFailure()
	span.SetStatus(codes.Error, "payment authorization failed")
	return nil, fmt.Errorf("payment authorization failed")
}

// Capture captures an authorized payment
func (s *Service) Capture(ctx context.Context, req *CaptureRequest, idempotencyKey string) (*CaptureResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Capture",
		trace.WithAttributes(
			attribute.String("payment_id", req.PaymentID.String()),
		),
	)
	defer span.End()

	// Check idempotency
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

	// Get payment
	payment, err := s.repo.GetPaymentByID(ctx, req.PaymentID)
	if err != nil {
		s.metrics.RecordCaptureFailure()
		return nil, err
	}

	// Validate payment status
	if payment.Status != PaymentStatusAuthorized {
		s.metrics.RecordCaptureFailure()
		return nil, fmt.Errorf("payment must be authorized to capture, current status: %s", payment.Status)
	}

	// Emulate PSP capture with random success/failure
	success := s.shouldSucceed(captureSuccessRate)

	if success {
		// Update payment status to captured
		if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusCaptured); err != nil {
			s.metrics.RecordCaptureFailure()
			return nil, fmt.Errorf("failed to update payment status: %w", err)
		}

		payment.Status = PaymentStatusCaptured

		// Save event to outbox
		traceID := s.getTraceID(ctx)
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

		// Save idempotency key
		if idempotencyKey != "" {
			if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
				s.logger.Warn("failed to save idempotency key", zap.Error(err))
			}
		}

		s.metrics.RecordCaptureSuccess()
		span.SetStatus(codes.Ok, "payment captured")
		return resp, nil
	}

	// Failed capture path
	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusFailed); err != nil {
		s.logger.Error("failed to update payment status", zap.Error(err))
	}

	traceID := s.getTraceID(ctx)
	eventData := map[string]interface{}{
		"payment_id":   payment.ID.String(),
		"order_id":     payment.OrderID.String(),
		"amount_cents": payment.AmountCents,
		"status":       string(PaymentStatusFailed),
		"reason":       "PSP capture failed",
		"trace_id":     traceID,
	}

	if err := s.repo.SaveOutboxEvent(ctx, payment.ID, "payment.failed", eventData); err != nil {
		s.logger.Error("failed to save outbox event", zap.Error(err))
	}

	s.metrics.RecordCaptureFailure()
	span.SetStatus(codes.Error, "payment capture failed")
	return nil, fmt.Errorf("payment capture failed")
}

// Refund refunds a captured payment
func (s *Service) Refund(ctx context.Context, req *RefundRequest, idempotencyKey string) (*RefundResponse, error) {
	ctx, span := tracer.Start(ctx, "payments.Refund",
		trace.WithAttributes(
			attribute.String("payment_id", req.PaymentID.String()),
		),
	)
	defer span.End()

	// Check idempotency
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

	// Get payment
	payment, err := s.repo.GetPaymentByID(ctx, req.PaymentID)
	if err != nil {
		s.metrics.RecordRefundFailure()
		return nil, err
	}

	// Validate payment status
	if payment.Status != PaymentStatusCaptured {
		s.metrics.RecordRefundFailure()
		return nil, fmt.Errorf("payment must be captured to refund, current status: %s", payment.Status)
	}

	// Emulate PSP refund with random success/failure
	success := s.shouldSucceed(refundSuccessRate)

	if success {
		// Update payment status to refunded
		if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusRefunded); err != nil {
			s.metrics.RecordRefundFailure()
			return nil, fmt.Errorf("failed to update payment status: %w", err)
		}

		payment.Status = PaymentStatusRefunded

		// Save event to outbox
		traceID := s.getTraceID(ctx)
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

		// Save idempotency key
		if idempotencyKey != "" {
			if err := s.repo.SaveIdempotencyKey(ctx, idempotencyKey, 200, resp, s.idempotencyTTL); err != nil {
				s.logger.Warn("failed to save idempotency key", zap.Error(err))
			}
		}

		s.metrics.RecordRefundSuccess()
		span.SetStatus(codes.Ok, "payment refunded")
		return resp, nil
	}

	// Refund failure - keep status as captured
	s.metrics.RecordRefundFailure()
	span.SetStatus(codes.Error, "payment refund failed")
	return nil, fmt.Errorf("payment refund failed")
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

	if err := s.repo.UpdatePaymentStatus(ctx, payment.ID, PaymentStatusVoided); err != nil {
		return nil, fmt.Errorf("failed to update payment status: %w", err)
	}
	payment.Status = PaymentStatusVoided

	traceID := s.getTraceID(ctx)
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

// shouldSucceed returns true with the given probability
func (s *Service) shouldSucceed(probability float64) bool {
	// Generate random number between 0 and 100
	n, err := rand.Int(rand.Reader, big.NewInt(100))
	if err != nil {
		// Fallback to time-based randomness on error
		return time.Now().UnixNano()%100 < int64(probability*100)
	}

	threshold := int64(probability * 100)
	return n.Int64() < threshold
}

// getTraceID extracts trace ID from context
func (s *Service) getTraceID(ctx context.Context) string {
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
