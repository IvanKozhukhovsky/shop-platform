package payments

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	authorizeTotal      prometheus.Counter
	authorizeSuccess    prometheus.Counter
	authorizeFailure    prometheus.Counter
	captureTotal        prometheus.Counter
	captureSuccess      prometheus.Counter
	captureFailure      prometheus.Counter
	refundTotal         prometheus.Counter
	refundSuccess       prometheus.Counter
	refundFailure       prometheus.Counter
	requestDuration     prometheus.Histogram
}

func NewMetrics() *Metrics {
	return &Metrics{
		authorizeTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_authorize_total",
			Help: "Total number of payment authorization requests",
		}),
		authorizeSuccess: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_authorize_success_total",
			Help: "Total number of successful payment authorizations",
		}),
		authorizeFailure: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_authorize_failure_total",
			Help: "Total number of failed payment authorizations",
		}),
		captureTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_capture_total",
			Help: "Total number of payment capture requests",
		}),
		captureSuccess: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_capture_success_total",
			Help: "Total number of successful payment captures",
		}),
		captureFailure: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_capture_failure_total",
			Help: "Total number of failed payment captures",
		}),
		refundTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_refund_total",
			Help: "Total number of payment refund requests",
		}),
		refundSuccess: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_refund_success_total",
			Help: "Total number of successful payment refunds",
		}),
		refundFailure: promauto.NewCounter(prometheus.CounterOpts{
			Name: "payments_refund_failure_total",
			Help: "Total number of failed payment refunds",
		}),
		requestDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "payments_request_duration_seconds",
			Help:    "Payment request duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
	}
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

