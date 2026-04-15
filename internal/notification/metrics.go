package notification

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	notificationsTotal      prometheus.Counter
	notificationsSent       prometheus.Counter
	notificationsFailed     prometheus.Counter
	notificationsDeadLetter prometheus.Counter
	notificationDuration    prometheus.Histogram
	webhookCallsTotal       prometheus.Counter
	webhookErrorsTotal      prometheus.Counter
	retriesTotal            prometheus.Counter
}

func NewMetrics() *Metrics {
	return &Metrics{
		notificationsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_total",
			Help: "Total number of notifications received",
		}),
		notificationsSent: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_sent_total",
			Help: "Total number of successfully sent notifications",
		}),
		notificationsFailed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_failed_total",
			Help: "Total number of failed notifications",
		}),
		notificationsDeadLetter: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_dead_letter_total",
			Help: "Total number of notifications moved to dead letter queue",
		}),
		notificationDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "notification_duration_seconds",
			Help:    "Notification processing duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
		webhookCallsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_webhook_calls_total",
			Help: "Total number of webhook calls",
		}),
		webhookErrorsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_webhook_errors_total",
			Help: "Total number of webhook call errors",
		}),
		retriesTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "notification_retries_total",
			Help: "Total number of notification retries",
		}),
	}
}

func (m *Metrics) RecordNotification(eventType string) {
	m.notificationsTotal.Inc()
}

func (m *Metrics) RecordSent() {
	m.notificationsSent.Inc()
}

func (m *Metrics) RecordFailed() {
	m.notificationsFailed.Inc()
}

func (m *Metrics) RecordDeadLetter() {
	m.notificationsDeadLetter.Inc()
}

func (m *Metrics) RecordDuration(duration time.Duration) {
	m.notificationDuration.Observe(duration.Seconds())
}

func (m *Metrics) RecordWebhookCall() {
	m.webhookCallsTotal.Inc()
}

func (m *Metrics) RecordWebhookError() {
	m.webhookErrorsTotal.Inc()
}

func (m *Metrics) RecordRetry() {
	m.retriesTotal.Inc()
}
