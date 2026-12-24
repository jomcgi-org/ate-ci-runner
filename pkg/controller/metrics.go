// Package controller implements the provider-agnostic Substrate CI runner lifecycle loop.
package controller

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus metrics and readiness state for ate-ci-runner.
type Metrics struct {
	registry         *prometheus.Registry
	poolNamespace    string
	poolName         string
	runnersActive    *prometheus.GaugeVec
	runnersDesired   *prometheus.GaugeVec
	spawnsTotal      *prometheus.CounterVec
	jobsCompleted    *prometheus.CounterVec
	reapedTotal      prometheus.Counter
	recycledTotal    prometheus.Counter
	spawnDuration    prometheus.Histogram
	poolDemand       *prometheus.GaugeVec
	poolSpare        *prometheus.GaugeVec
	warmTagTimestamp *prometheus.GaugeVec
	ready            atomic.Bool
}

// NewMetrics constructs an isolated Prometheus registry for the runner controller.
func NewMetrics(poolNamespace, poolName string) *Metrics {
	if poolNamespace == "" {
		poolNamespace = "substrate-ci-runners"
	}
	if poolName == "" {
		poolName = "ci-runners"
	}
	reg := prometheus.NewRegistry()
	m := &Metrics{
		registry:      reg,
		poolNamespace: poolNamespace,
		poolName:      poolName,
		runnersActive: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ate_ci_runner_actors_active",
			Help: "Number of active ephemeral CI runner actors tracked by the controller.",
		}, []string{"pool_namespace", "pool"}),
		runnersDesired: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ate_ci_runner_actors_desired",
			Help: "Target number of ephemeral CI runner actors requested by the controller.",
		}, []string{"pool_namespace", "pool"}),
		spawnsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ate_ci_runner_spawns_total",
			Help: "Total ephemeral CI runner spawn attempts by result.",
		}, []string{"result"}),
		jobsCompleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ate_ci_runner_jobs_completed_total",
			Help: "Total CI jobs completed by result.",
		}, []string{"result"}),
		reapedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ate_ci_runner_reaped_actors_total",
			Help: "Total exited or crashed runner actors reaped in background sweeps.",
		}),
		recycledTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ate_ci_runner_recycled_actors_total",
			Help: "Total stale idle runner actors recycled onto a newer warm snapshot tag.",
		}),
		spawnDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ate_ci_runner_spawn_duration_seconds",
			Help:    "End-to-end duration from CreateActor through dispatch acceptance.",
			Buckets: []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 30},
		}),
		poolDemand: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ate_ci_runner_worker_pool_demand",
			Help: "Worker pods needed by the Substrate WorkerPool, split by source (actors, pending) for HPA.",
		}, []string{"pool_namespace", "pool", "source"}),
		poolSpare: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ate_ci_runner_worker_pool_spare",
			Help: "Extra spare worker pods requested for the Substrate WorkerPool while active.",
		}, []string{"pool_namespace", "pool"}),
		warmTagTimestamp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ate_ci_runner_warm_tag_timestamp_seconds",
			Help: "Unix timestamp of the active warm snapshot tag (0 when no warm tag is ready).",
		}, []string{"pool_namespace", "pool"}),
	}
	reg.MustRegister(
		m.runnersActive,
		m.runnersDesired,
		m.spawnsTotal,
		m.jobsCompleted,
		m.reapedTotal,
		m.recycledTotal,
		m.spawnDuration,
		m.poolDemand,
		m.poolSpare,
		m.warmTagTimestamp,
	)
	m.SetActorCounts(0, 0)
	m.SetPoolDemand(0, 0)
	m.poolSpare.WithLabelValues(poolNamespace, poolName).Set(0)
	m.SetWarmTagTimestamp(time.Time{})
	return m
}

// SetActorCounts publishes active and desired actor counts labelled by target WorkerPool,
// allowing shared-pool HPA rules to sum exact actor demand across multiple controller releases.
func (m *Metrics) SetActorCounts(active, desired int) {
	m.runnersActive.WithLabelValues(m.poolNamespace, m.poolName).Set(float64(max(0, active)))
	m.runnersDesired.WithLabelValues(m.poolNamespace, m.poolName).Set(float64(max(0, desired)))
}

// SetPoolDemand publishes worker pod demand split by active vs pending workers for HPA.
func (m *Metrics) SetPoolDemand(actors, pending int) {
	m.poolDemand.WithLabelValues(m.poolNamespace, m.poolName, "actors").Set(float64(max(0, actors)))
	m.poolDemand.WithLabelValues(m.poolNamespace, m.poolName, "pending").Set(float64(max(0, pending)))
}

// SetWarmTagTimestamp publishes the creation Unix timestamp of the active warm snapshot tag,
// or 0 when no ready warm tag exists.
func (m *Metrics) SetWarmTagTimestamp(ts time.Time) {
	v := 0.0
	if !ts.IsZero() {
		v = float64(ts.Unix())
	}
	m.warmTagTimestamp.WithLabelValues(m.poolNamespace, m.poolName).Set(v)
}

// SetReady updates the /readyz probe status.
func (m *Metrics) SetReady(v bool) {
	m.ready.Store(v)
}

// Handler returns an HTTP handler serving /healthz, /readyz, and /metrics.
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !m.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	return mux
}
