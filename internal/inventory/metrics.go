package inventory

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	adjustStockTotal           prometheus.Counter
	adjustStockErrors          prometheus.Counter
	adjustStockDuration        prometheus.Histogram
	reservationTotal           prometheus.Counter
	reservationErrors          prometheus.Counter
	reservationDuration        prometheus.Histogram
	releaseReservationTotal    prometheus.Counter
	releaseReservationErrors   prometheus.Counter
	releaseReservationDuration prometheus.Histogram
	stockQty                   *prometheus.GaugeVec
}

func NewMetrics() *Metrics {
	return &Metrics{
		adjustStockTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "inventory_adjust_stock_total",
			Help: "Total number of stock adjustments",
		}),
		adjustStockErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "inventory_adjust_stock_errors_total",
			Help: "Total number of stock adjustment errors",
		}),
		adjustStockDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "inventory_adjust_stock_duration_seconds",
			Help:    "Stock adjustment duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
		reservationTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "inventory_reservation_total",
			Help: "Total number of reservations created",
		}),
		reservationErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "inventory_reservation_errors_total",
			Help: "Total number of reservation errors",
		}),
		reservationDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "inventory_reservation_duration_seconds",
			Help:    "Reservation creation duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
		releaseReservationTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "inventory_release_reservation_total",
			Help: "Total number of reservations released",
		}),
		releaseReservationErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "inventory_release_reservation_errors_total",
			Help: "Total number of reservation release errors",
		}),
		releaseReservationDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "inventory_release_reservation_duration_seconds",
			Help:    "Reservation release duration in seconds",
			Buckets: prometheus.DefBuckets,
		}),
		stockQty: promauto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "inventory_stock_qty",
			Help: "Current stock quantity per product",
		}, []string{"product_id"}),
	}
}

func (m *Metrics) RecordAdjustStock() {
	m.adjustStockTotal.Inc()
}

func (m *Metrics) RecordAdjustStockError() {
	m.adjustStockErrors.Inc()
}

func (m *Metrics) RecordAdjustStockDuration(duration time.Duration) {
	m.adjustStockDuration.Observe(duration.Seconds())
}

func (m *Metrics) RecordReservation() {
	m.reservationTotal.Inc()
}

func (m *Metrics) RecordReservationError() {
	m.reservationErrors.Inc()
}

func (m *Metrics) RecordReservationDuration(duration time.Duration) {
	m.reservationDuration.Observe(duration.Seconds())
}

func (m *Metrics) RecordReleaseReservation() {
	m.releaseReservationTotal.Inc()
}

func (m *Metrics) RecordReleaseReservationError() {
	m.releaseReservationErrors.Inc()
}

func (m *Metrics) RecordReleaseReservationDuration(duration time.Duration) {
	m.releaseReservationDuration.Observe(duration.Seconds())
}

func (m *Metrics) UpdateStockQty(productID string, qty int) {
	m.stockQty.WithLabelValues(productID).Set(float64(qty))
}
