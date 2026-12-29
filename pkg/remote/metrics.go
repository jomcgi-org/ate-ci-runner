package remote

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
)

// Values of the result label on ate_ci_runner_remote_exec_total.
const (
	resultSucceeded = "succeeded" // exit code 0
	resultFailed    = "failed"    // any other exit code
	resultCancelled = "cancelled" // the client went away
	resultRejected  = "rejected"  // busy session or no free slot
	resultError     = "error"     // the sandbox or the workspace sync failed
)

// sessionMetrics adds the session series to the metrics that every controller publishes.
type sessionMetrics struct {
	*controller.Metrics
	sessions *prometheus.GaugeVec
	execs    *prometheus.CounterVec
}

func newSessionMetrics(base *controller.Metrics) *sessionMetrics {
	m := &sessionMetrics{
		Metrics: base,
		sessions: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:        "ate_ci_runner_remote_sessions",
			Help:        "Number of remote sessions by state.",
			ConstLabels: base.Identity(),
		}, []string{"state"}),
		execs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "ate_ci_runner_remote_exec_total",
			Help:        "Total remote exec requests by result.",
			ConstLabels: base.Identity(),
		}, []string{"result"}),
	}
	base.MustRegister(m.sessions, m.execs)
	for _, result := range []string{resultSucceeded, resultFailed, resultCancelled, resultRejected, resultError} {
		m.execs.WithLabelValues(result)
	}
	return m
}

// publish sets the gauges from the current number of sessions in each state.
func (m *sessionMetrics) publish(counts map[State]int, runnersPerWorker int) {
	active := 0
	for _, state := range allStates {
		m.sessions.WithLabelValues(string(state)).Set(float64(counts[state]))
		if state.active() {
			active += counts[state]
		}
	}
	// The external actor count stays 0. A runner controller in the same atespace already
	// reports maintenance actors, and autoscaler queries add the counts of all releases.
	m.SetActorCounts(active, active)
	per := max(1, runnersPerWorker)
	m.SetPoolDemand((active+per-1)/per, 0)
}
