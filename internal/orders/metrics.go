package orders

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics handles Prometheus metrics for orders service
type Metrics struct {
	ordersCreatedTotal   prometheus.Counter
	ordersConfirmedTotal prometheus.Counter
	ordersFailedTotal    prometheus.Counter
	ordersCancelledTotal prometheus.Counter
	requestDuration      prometheus.Histogram
}

// NewMetrics creates a new metrics instance
func NewMetrics() *Metrics {
	return &Metrics{
		ordersCreatedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "orders_created_total",
			Help: "Total number of orders created",
		}),
		ordersConfirmedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "orders_confirmed_total",
			Help: "Total number of orders confirmed",
		}),
		ordersFailedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "orders_failed_total",
			Help: "Total number of orders failed",
		}),
		ordersCancelledTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "orders_cancelled_total",
			Help: "Total number of orders cancelled",
		}),
		requestDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "orders_request_duration_seconds",
			Help:    "Request duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
	}
}

// RecordOrderCreated increments the orders created counter
func (m *Metrics) RecordOrderCreated() {
	m.ordersCreatedTotal.Inc()
}

// RecordOrderConfirmed increments the orders confirmed counter
func (m *Metrics) RecordOrderConfirmed() {
	m.ordersConfirmedTotal.Inc()
}

// RecordOrderFailed increments the orders failed counter
func (m *Metrics) RecordOrderFailed() {
	m.ordersFailedTotal.Inc()
}

// RecordOrderCancelled increments the orders cancelled counter
func (m *Metrics) RecordOrderCancelled() {
	m.ordersCancelledTotal.Inc()
}

// RecordLatency records request latency
func (m *Metrics) RecordLatency(duration time.Duration) {
	m.requestDuration.Observe(duration.Seconds())
}

