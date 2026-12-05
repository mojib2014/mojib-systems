// Package metrics exposes the ledger's Prometheus metrics.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics is a process-local registry. Each process owns one instance.
type Metrics struct {
	reg *prometheus.Registry

	Produced            prometheus.Counter
	ProducedV1          prometheus.Counter
	Projected           prometheus.Counter
	Duplicates          prometheus.Counter
	Invalid             prometheus.Counter
	DLQ                 prometheus.Counter
	TransactionFailures prometheus.Counter
	E2E                 prometheus.Histogram
	ProjectionLag       prometheus.Gauge
	OffsetLag           prometheus.Gauge
	RebuildEvents       prometheus.Gauge
	RebuildDuration     prometheus.Gauge
	RebuildInProgress   prometheus.Gauge
}

// New builds a fresh registry and all collectors.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector())
	m := &Metrics{
		reg: reg,
		Produced: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "events_produced_total", Help: "Events successfully committed to Kafka.",
		}),
		ProducedV1: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "events_produced_v1_total", Help: "Events produced with the v1 writer schema.",
		}),
		Projected: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "events_projected_total", Help: "Events applied to the read model.",
		}),
		Duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "events_duplicate_total", Help: "Events suppressed by the consumer dedup ledger.",
		}),
		Invalid: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "events_invalid_total", Help: "Events rejected and routed to the DLQ.",
		}),
		DLQ: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "dlq_produced_total", Help: "Records written to the dead-letter topic.",
		}),
		TransactionFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "ledger", Name: "producer_transaction_failures_total", Help: "Failed producer transactions.",
		}),
		E2E: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "ledger", Name: "e2e_latency_seconds",
			Help:    "Event-time to projection-time latency.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}),
		ProjectionLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "ledger", Name: "projection_lag_seconds",
			Help: "Seconds since the newest projected event occurred.",
		}),
		OffsetLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "ledger", Name: "projection_offset_lag",
			Help: "Kafka end offset minus the live projection offset.",
		}),
		RebuildEvents: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "ledger", Name: "rebuild_events_total",
			Help: "Events replayed into the inactive schema by the current rebuild.",
		}),
		RebuildDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "ledger", Name: "rebuild_duration_seconds",
			Help: "Duration of the last completed rebuild.",
		}),
		RebuildInProgress: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "ledger", Name: "rebuild_in_progress",
			Help: "1 while a blue-green rebuild is running.",
		}),
	}
	for _, c := range []prometheus.Collector{
		m.Produced, m.ProducedV1, m.Projected, m.Duplicates, m.Invalid, m.DLQ,
		m.TransactionFailures, m.E2E, m.ProjectionLag, m.OffsetLag,
		m.RebuildEvents, m.RebuildDuration, m.RebuildInProgress,
	} {
		reg.MustRegister(c)
	}
	return m
}

// Handler returns the Prometheus scrape handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}
