package controller

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func wantSeries(t *testing.T, m *Metrics, lines ...string) {
	t.Helper()
	body := scrape(t, m)
	for _, line := range lines {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("missing series %q in:\n%s", line, body)
		}
	}
}

func TestMetricsCarryReleaseIdentity(t *testing.T) {
	m := NewMetricsWithIdentity("ns", "pool", "repo-a", "runners-a")
	m.spawnsTotal.WithLabelValues("ok").Inc()
	m.jobsCompleted.WithLabelValues("failed").Inc()

	const id = `atespace="repo-a",pool="pool",pool_namespace="ns"`
	// Gauges and unlabelled counters are exported before the first event.
	wantSeries(t, m,
		`ate_ci_runner_actors_active{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_actors_desired{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_external_actors_active{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_deleting_actors{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_oldest_deletion_age_seconds{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_worker_pool_demand{`+id+`,scale_set="runners-a",source="actors"} 0`,
		`ate_ci_runner_worker_pool_demand{`+id+`,scale_set="runners-a",source="pending"} 0`,
		`ate_ci_runner_worker_pool_spare{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_warm_tag_timestamp_seconds{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_reaped_actors_total{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_recycled_actors_total{`+id+`,scale_set="runners-a"} 0`,
		`ate_ci_runner_capacity_exhausted_total{`+id+`,reason="max_runners",scale_set="runners-a"} 0`,
		`ate_ci_runner_capacity_exhausted_total{`+id+`,reason="worker_pool",scale_set="runners-a"} 0`,
		`ate_ci_runner_spawns_total{`+id+`,result="ok",scale_set="runners-a"} 1`,
		`ate_ci_runner_jobs_completed_total{`+id+`,result="failed",scale_set="runners-a"} 1`,
	)
	wantSeries(t, NewMetrics("", ""),
		`ate_ci_runner_actors_active{atespace="ci-runners",pool="ci-runners",pool_namespace="substrate-ci-runners",scale_set="default"} 0`)
}

func TestControllerPublishesExternalActorsAndCapacityReasons(t *testing.T) {
	const id = `atespace="a",pool="pool",pool_namespace="ns"`
	assigned := func(n int) provider.Event { return provider.Event{AssignedJobs: &n} }
	handle := func(t *testing.T, c *Controller, ev provider.Event) {
		t.Helper()
		if err := c.HandleEvent(context.Background(), ev); err != nil {
			t.Fatalf("HandleEvent: %v", err)
		}
	}
	setup := func(cfg Config, rt *fakeRuntime) (*Controller, *Metrics) {
		m := NewMetricsWithIdentity("ns", "pool", "a", "s")
		cfg.ActorPrefix = "ci-runner-"
		return New(cfg, &fakeProvider{}, rt, m, nil), m
	}
	capacity := func(reason, value string) string {
		return `ate_ci_runner_capacity_exhausted_total{` + id + `,reason="` + reason + `",scale_set="s"} ` + value
	}

	t.Run("external actors", func(t *testing.T) {
		c, m := setup(Config{MaxRunners: 4}, &fakeRuntime{seed: "gs", extActive: 2})
		c.Reap(context.Background())
		wantSeries(t, m, `ate_ci_runner_external_actors_active{`+id+`,scale_set="s"} 2`)
	})
	t.Run("level demand above max", func(t *testing.T) {
		c, m := setup(Config{MinRunners: 1, MaxRunners: 2}, &fakeRuntime{seed: "gs"})
		handle(t, c, assigned(2)) // demand 2 + 1 standby: all jobs have a runner
		handle(t, c, assigned(2))
		wantSeries(t, m, capacity("max_runners", "0"))
		handle(t, c, assigned(3)) // one job waits
		wantSeries(t, m, capacity("max_runners", "1"), capacity("worker_pool", "0"))
	})
	t.Run("edge spawn at max", func(t *testing.T) {
		c, m := setup(Config{MaxRunners: 1}, &fakeRuntime{seed: "gs"})
		if err := c.HandleEvent(context.Background(), provider.Event{SpawnRequests: 2}); !errors.Is(err, provider.ErrAtCapacity) {
			t.Fatalf("got %v, want ErrAtCapacity", err)
		}
		wantSeries(t, m, capacity("max_runners", "1"), capacity("worker_pool", "0"))
	})
	t.Run("worker pool full", func(t *testing.T) {
		c, m := setup(Config{MaxRunners: 4}, &fakeRuntime{seed: "gs", spawnErr: status.Error(codes.ResourceExhausted, "pool full")})
		handle(t, c, assigned(1))
		wantSeries(t, m, capacity("max_runners", "0"), capacity("worker_pool", "1"))
	})
}

func TestSpawnDurationBucketsCoverSlowRestores(t *testing.T) {
	m := NewMetrics("", "")
	m.spawnDuration.Observe(250)
	wantSeries(t, m,
		`ate_ci_runner_spawn_duration_seconds_bucket{le="180"} 0`,
		`ate_ci_runner_spawn_duration_seconds_bucket{le="300"} 1`,
	)
	for _, le := range []string{"20", "30", "60", "120"} {
		wantSeries(t, m, `ate_ci_runner_spawn_duration_seconds_bucket{le="`+le+`"} 0`)
	}
}
