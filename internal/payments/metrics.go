package payments

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	authorizeTotal   prometheus.Counter
	authorizeSuccess prometheus.Counter
	authorizeFailure prometheus.Counter
	captureTotal     prometheus.Counter
	captureSuccess   prometheus.Counter
	captureFailure   prometheus.Counter
	refundTotal      prometheus.Counter
	refundSuccess    prometheus.Counter
	refundFailure    prometheus.Counter
	requestDuration  prometheus.Histogram
	signatureErrors  prometheus.Counter
	discrepancies    map[string]prometheus.Counter
	unresolvedAge    prometheus.Gauge
	pendingAge       prometheus.Gauge
	outboxAge        prometheus.Gauge
	lastCollection   prometheus.Gauge
}

func NewMetrics() *Metrics {
	return newMetrics(prometheus.DefaultRegisterer)
}

func newMetrics(registerer prometheus.Registerer) *Metrics {
	factory := promauto.With(registerer)
	reasons := factory.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_reconciliation_discrepancies_total",
		Help: "Discrepancies observed during payment reconciliation, including repeated observations.",
	}, []string{"reason"})
	discrepancies := make(map[string]prometheus.Counter)
	for _, reason := range []string{"mismatch", "unknown", "unavailable", "overdue", "missing_event"} {
		discrepancies[reason] = reasons.WithLabelValues(reason)
	}
	age := factory.NewGaugeVec(prometheus.GaugeOpts{
		Name: "payments_oldest_unfinished_operation_seconds",
		Help: "Age of the oldest unresolved POST or active pending payment operation, zero when empty.",
	}, []string{"state"})
	return &Metrics{
		discrepancies: discrepancies,
		unresolvedAge: age.WithLabelValues("unresolved"),
		pendingAge:    age.WithLabelValues("pending"),
		signatureErrors: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_webhook_signature_errors_total",
			Help: "Webhook requests rejected because signature verification failed.",
		}),
		outboxAge: factory.NewGauge(prometheus.GaugeOpts{
			Name: "payments_oldest_unpublished_event_seconds",
			Help: "Age of the oldest unpublished payment outbox event, zero when empty.",
		}),
		lastCollection: factory.NewGauge(prometheus.GaugeOpts{
			Name: "payments_reconciliation_metrics_last_success_timestamp_seconds",
			Help: "Unix timestamp of the last successful database backlog snapshot.",
		}),
		authorizeTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_authorize_total",
			Help: "Total number of payment authorization requests",
		}),
		authorizeSuccess: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_authorize_success_total",
			Help: "Total number of successful payment authorizations",
		}),
		authorizeFailure: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_authorize_failure_total",
			Help: "Total number of failed payment authorizations",
		}),
		captureTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_capture_total",
			Help: "Total number of payment capture requests",
		}),
		captureSuccess: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_capture_success_total",
			Help: "Total number of successful payment captures",
		}),
		captureFailure: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_capture_failure_total",
			Help: "Total number of failed payment captures",
		}),
		refundTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_refund_total",
			Help: "Total number of payment refund requests",
		}),
		refundSuccess: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_refund_success_total",
			Help: "Total number of successful payment refunds",
		}),
		refundFailure: factory.NewCounter(prometheus.CounterOpts{
			Name: "payments_refund_failure_total",
			Help: "Total number of failed payment refunds",
		}),
		requestDuration: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "payments_request_duration_seconds",
			Help:    "Payment request duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
	}
}

// RecordDiscrepancy limits labels to a fixed set, even when given an arbitrary provider error.
func (m *Metrics) RecordDiscrepancy(reason string) {
	counter, ok := m.discrepancies[reason]
	if !ok {
		counter = m.discrepancies["unknown"]
	}
	counter.Inc()
}

// Collect all ages from the same database snapshot, outside the scrape path.
// v1 keeps historical 202 responses, so only its newest pending operation
// applies. v2 tracks the exact operation that owns the current payment state.
func (s *Service) collectBacklogMetrics(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var unresolved, pending, outbox float64
	err := s.repo.db.QueryRow(ctx, `
		WITH active AS (
			SELECT max(k.created_at) AS started_at
			FROM payments.payments p
			JOIN payments.idempotency_keys k ON (k.payment_id,k.application_id,k.shop_id)=(p.id,p.application_id,p.shop_id)
			WHERE k.response_status=202 AND p.status IN ('processing','requires_action','refund_pending')
			  AND (p.external_order_id IS NULL OR p.last_operation_id=k.operation_id)
			GROUP BY p.id
		)
		SELECT
			GREATEST(0, extract(epoch FROM now() - LEAST(
				(SELECT min(created_at) FROM payments.idempotency_keys WHERE response_status=0),
				(SELECT min(created_at) FROM payments.late_settlements WHERE state<>'refunded'))))::float8,
			GREATEST(0, extract(epoch FROM now() - (SELECT min(started_at) FROM active)))::float8,
			GREATEST(0, extract(epoch FROM now() - (SELECT min(created_at) FROM payments.outbox WHERE processed_at IS NULL)))::float8
	`).Scan(&unresolved, &pending, &outbox)
	if err != nil {
		return err
	}
	s.metrics.unresolvedAge.Set(unresolved)
	s.metrics.pendingAge.Set(pending)
	s.metrics.outboxAge.Set(outbox)
	s.metrics.lastCollection.SetToCurrentTime()
	return nil
}

func (m *Metrics) RecordAuthorize() {
	m.authorizeTotal.Inc()
}

func (m *Metrics) RecordAuthorizeSuccess() {
	m.authorizeSuccess.Inc()
}

func (m *Metrics) RecordAuthorizeFailure() {
	m.authorizeFailure.Inc()
}

func (m *Metrics) RecordCapture() {
	m.captureTotal.Inc()
}

func (m *Metrics) RecordCaptureSuccess() {
	m.captureSuccess.Inc()
}

func (m *Metrics) RecordCaptureFailure() {
	m.captureFailure.Inc()
}

func (m *Metrics) RecordRefund() {
	m.refundTotal.Inc()
}

func (m *Metrics) RecordRefundSuccess() {
	m.refundSuccess.Inc()
}

func (m *Metrics) RecordRefundFailure() {
	m.refundFailure.Inc()
}

func (m *Metrics) RecordLatency(duration time.Duration) {
	m.requestDuration.Observe(duration.Seconds())
}
