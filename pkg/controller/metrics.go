// Package controller implements the provider-agnostic Substrate CI runner lifecycle loop.
package controller

import (
	"maps"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus metrics and readiness state for ate-ci-runner.
type Metrics struct {
	registry          *prometheus.Registry
	identity          prometheus.Labels
	runnersActive     prometheus.Gauge
	runnersDesired    prometheus.Gauge
	externalActive    prometheus.Gauge
	deletingActors    prometheus.Gauge
	oldestDeletionAge prometheus.Gauge
	spawnsTotal       *prometheus.CounterVec
	jobsCompleted     *prometheus.CounterVec
	capacityExhausted *prometheus.CounterVec
	reapedTotal       prometheus.Counter
	recycledTotal     prometheus.Counter
	spawnDuration     prometheus.Histogram
	poolDemand        *prometheus.GaugeVec
	poolSpare         prometheus.Gauge
	warmTagTimestamp  prometheus.Gauge
	ready             atomic.Bool
}

// Values of the reason label on ate_ci_runner_capacity_exhausted_total.
const (
	capacityReasonMaxRunners = "max_runners"
	capacityReasonWorkerPool = "worker_pool"
)

// NewMetrics constructs metrics with default atespace and scale_set labels.
func NewMetrics(poolNamespace, poolName string) *Metrics {
	return NewMetricsWithIdentity(poolNamespace, poolName, "", "")
}

// NewMetricsWithIdentity constructs an isolated Prometheus registry for the runner controller.
// The WorkerPool labels group controllers that share a pool; atespace and scaleSet tell those
// controllers apart, so queries can sum over releases without counting a series twice.
func NewMetricsWithIdentity(poolNamespace, poolName, atespace, scaleSet string) *Metrics {
	if poolNamespace == "" {
		poolNamespace = "substrate-ci-runners"
	}
	if poolName == "" {
		poolName = "ci-runners"
	}
	// Prometheus treats an empty label as a missing one, so always set a value.
	if atespace == "" {
		atespace = "ci-runners"
	}
	if scaleSet == "" {
		scaleSet = "default"
	}
	identity := prometheus.Labels{
		"pool_namespace": poolNamespace,
		"pool":           poolName,
		"atespace":       atespace,
		"scale_set":      scaleSet,
	}
	reg := prometheus.NewRegistry()
	m := &Metrics{
		registry: reg,
		identity: identity,
		runnersActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_actors_active",
			Help:        "Number of active ephemeral CI runner actors tracked by the controller.",
			ConstLabels: identity,
		}),
		runnersDesired: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_actors_desired",
			Help:        "Target number of ephemeral CI runner actors requested by the controller.",
			ConstLabels: identity,
		}),
		externalActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_external_actors_active",
			Help:        "Number of active non-runner actors in the atespace (e.g. tagRefresh maintenance), which also occupy WorkerPool slots.",
			ConstLabels: identity,
		}),
		deletingActors: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_deleting_actors",
			Help:        "Number of actors in the atespace, of any owner, that were in DELETING on the last complete reap list.",
			ConstLabels: identity,
		}),
		oldestDeletionAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_oldest_deletion_age_seconds",
			Help:        "Age of the oldest pending actor deletion on the last complete reap list (0 when none are pending).",
			ConstLabels: identity,
		}),
		spawnsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "ate_ci_runner_spawns_total",
			Help:        "Total ephemeral CI runner spawn attempts by result.",
			ConstLabels: identity,
		}, []string{"result"}),
		jobsCompleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "ate_ci_runner_jobs_completed_total",
			Help:        "Total CI jobs completed by result.",
			ConstLabels: identity,
		}, []string{"result"}),
		capacityExhausted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "ate_ci_runner_capacity_exhausted_total",
			Help:        "Times job demand could not get a runner: max_runners (release at its limit) or worker_pool (Substrate had no free worker).",
			ConstLabels: identity,
		}, []string{"reason"}),
		reapedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "ate_ci_runner_reaped_actors_total",
			Help:        "Total exited or crashed runner actors reaped in background sweeps.",
			ConstLabels: identity,
		}),
		recycledTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "ate_ci_runner_recycled_actors_total",
			Help:        "Total stale idle runner actors recycled onto a newer warm snapshot tag.",
			ConstLabels: identity,
		}),
		spawnDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ate_ci_runner_spawn_duration_seconds",
			Help:    "End-to-end duration from CreateActor through dispatch acceptance.",
			Buckets: []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300},
		}),
		poolDemand: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_worker_pool_demand",
			Help:        "Worker pods needed by the Substrate WorkerPool, split by source (actors, pending) for HPA.",
			ConstLabels: identity,
		}, []string{"source"}),
		poolSpare: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_worker_pool_spare",
			Help:        "Extra spare worker pods requested for the Substrate WorkerPool while active.",
			ConstLabels: identity,
		}),
		warmTagTimestamp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_warm_tag_timestamp_seconds",
			Help:        "Unix timestamp of the active warm snapshot tag (0 when no warm tag is ready).",
			ConstLabels: identity,
		}),
	}
	reg.MustRegister(
		m.runnersActive,
		m.runnersDesired,
		m.externalActive,
		m.deletingActors,
		m.oldestDeletionAge,
		m.spawnsTotal,
		m.jobsCompleted,
		m.capacityExhausted,
		m.reapedTotal,
		m.recycledTotal,
		m.spawnDuration,
		m.poolDemand,
		m.poolSpare,
		m.warmTagTimestamp,
	)
	m.SetActorCounts(0, 0)
	m.SetPoolDemand(0, 0)
	m.capacityExhausted.WithLabelValues(capacityReasonMaxRunners)
	m.capacityExhausted.WithLabelValues(capacityReasonWorkerPool)
	m.SetWarmTagTimestamp(time.Time{})
	return m
}

// Identity returns a copy of the labels that every series of this release carries.
func (m *Metrics) Identity() prometheus.Labels { return maps.Clone(m.identity) }

// MustRegister adds collectors of another component to the same /metrics endpoint.
func (m *Metrics) MustRegister(collectors ...prometheus.Collector) {
	m.registry.MustRegister(collectors...)
}

// ObserveSpawn records one actor start. The duration counts only for the result "ok".
func (m *Metrics) ObserveSpawn(result string, duration time.Duration) {
	m.spawnsTotal.WithLabelValues(result).Inc()
	if result == "ok" {
		m.spawnDuration.Observe(duration.Seconds())
	}
}

// ObserveCapacityExhausted records a request that found no free runner slot (workerPool false)
// or no free worker (workerPool true).
func (m *Metrics) ObserveCapacityExhausted(workerPool bool) {
	reason := capacityReasonMaxRunners
	if workerPool {
		reason = capacityReasonWorkerPool
	}
	m.capacityExhausted.WithLabelValues(reason).Inc()
}

// SetActorCounts publishes active and desired actor counts labelled by target WorkerPool,
// allowing shared-pool HPA rules to sum exact actor demand across multiple controller releases.
func (m *Metrics) SetActorCounts(active, desired int) {
	m.runnersActive.Set(float64(max(0, active)))
	m.runnersDesired.Set(float64(max(0, desired)))
}

// SetExternalActors publishes the number of active non-runner actors in the atespace.
func (m *Metrics) SetExternalActors(n int) {
	m.externalActive.Set(float64(max(0, n)))
}

// SetDeletingActors publishes the number of actors in DELETING and the age of the oldest deletion.
func (m *Metrics) SetDeletingActors(count int, oldestAge time.Duration) {
	m.deletingActors.Set(float64(max(0, count)))
	m.oldestDeletionAge.Set(max(0, oldestAge.Seconds()))
}

// SetPoolDemand publishes worker pod demand split by active vs pending workers for HPA.
func (m *Metrics) SetPoolDemand(actors, pending int) {
	m.poolDemand.WithLabelValues("actors").Set(float64(max(0, actors)))
	m.poolDemand.WithLabelValues("pending").Set(float64(max(0, pending)))
}

// SetWarmTagTimestamp publishes the creation Unix timestamp of the active warm snapshot tag,
// or 0 when no ready warm tag exists.
func (m *Metrics) SetWarmTagTimestamp(ts time.Time) {
	v := 0.0
	if !ts.IsZero() {
		v = float64(ts.Unix())
	}
	m.warmTagTimestamp.Set(v)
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
