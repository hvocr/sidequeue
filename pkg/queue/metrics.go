package queue

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics is the Prometheus metric set the Worker emits.
// Nil-safe: if nil is passed to NewWorker, no metrics are recorded.
type Metrics struct {
	Enqueued *prometheus.CounterVec
	Claimed  *prometheus.CounterVec
	Done     *prometheus.CounterVec
	Failed   *prometheus.CounterVec
	Duration *prometheus.HistogramVec
	Inflight *prometheus.GaugeVec
}

// NewMetrics registers the sidequeue metric set on the default registry.
// Safe to call once per process. If you need multiple registries, use
// NewMetricsWith and pass a *prometheus.Registry.
func NewMetrics() *Metrics {
	return NewMetricsWith(prometheus.DefaultRegisterer)
}

// NewMetricsWith registers on the given registerer. Pass prometheus.NewRegistry()
// in tests to avoid duplicate-registration panics across test runs.
func NewMetricsWith(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	return &Metrics{
		Enqueued: f.NewCounterVec(prometheus.CounterOpts{
			Name: "sidequeue_jobs_enqueued_total",
			Help: "Total jobs enqueued, partitioned by queue and kind.",
		}, []string{"queue", "kind"}),
		Claimed: f.NewCounterVec(prometheus.CounterOpts{
			Name: "sidequeue_jobs_claimed_total",
			Help: "Total job claim attempts, partitioned by queue.",
		}, []string{"queue"}),
		Done: f.NewCounterVec(prometheus.CounterOpts{
			Name: "sidequeue_jobs_completed_total",
			Help: "Total jobs completed successfully, partitioned by queue and kind.",
		}, []string{"queue", "kind"}),
		Failed: f.NewCounterVec(prometheus.CounterOpts{
			Name: "sidequeue_jobs_failed_total",
			Help: "Total job failures, partitioned by queue, kind, and whether the job was dead-lettered.",
		}, []string{"queue", "kind", "dead"}),
		Duration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "sidequeue_job_duration_seconds",
			Help:    "Handler execution time in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"queue", "kind"}),
		Inflight: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "sidequeue_jobs_inflight",
			Help: "Jobs currently being executed by this process.",
		}, []string{"queue"}),
	}
}