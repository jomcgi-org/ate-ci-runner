package tagrefresh

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

func TestReconcilerColdQueueGate(t *testing.T) {
	const (
		running    = ateapi.ActorState_ACTOR_STATE_RUNNING
		resuming   = ateapi.ActorState_ACTOR_STATE_RESUMING
		suspended  = ateapi.ActorState_ACTOR_STATE_SUSPENDED
		crashed    = ateapi.ActorState_ACTOR_STATE_CRASHED
		deleting   = ateapi.ActorState_ACTOR_STATE_DELETING
		runnerPref = "gh-bazel-"
	)
	now := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	busy := map[string]ateapi.ActorState{"gh-bazel-1": running, "gh-bazel-2": resuming, "gh-bazel-3": running}

	tests := []struct {
		name       string
		disabled   bool
		force      bool
		actors     map[string]ateapi.ActorState
		prefix     string
		maxIdle    int
		maxTagAge  time.Duration
		tagAge     time.Duration // 0 = no ready tag
		wantActive int           // > 0 = expect a skip that reports this many
	}{
		{name: "gate disabled ignores busy pool", disabled: true, actors: busy, prefix: runnerPref, tagAge: 38 * time.Minute},
		{name: "busy pool skips", actors: busy, prefix: runnerPref, maxIdle: 2, tagAge: 38 * time.Minute, wantActive: 3},
		{name: "force does not bypass the gate", force: true, actors: busy, prefix: runnerPref, tagAge: 38 * time.Minute, wantActive: 3},
		{name: "at threshold proceeds", actors: busy, prefix: runnerPref, maxIdle: 3, tagAge: 38 * time.Minute},
		{name: "below threshold proceeds", actors: busy, prefix: runnerPref, maxIdle: 5, tagAge: 38 * time.Minute},
		{name: "fresh tag keeps gate with max tag age", actors: busy, prefix: runnerPref, maxTagAge: 45 * time.Minute, tagAge: 38 * time.Minute, wantActive: 3},
		{name: "stale tag bypasses gate", actors: busy, prefix: runnerPref, maxTagAge: 45 * time.Minute, tagAge: 46 * time.Minute},
		{name: "no ready tag bypasses gate", actors: busy, prefix: runnerPref},
		{
			name: "other and exited actors do not count",
			actors: map[string]ateapi.ActorState{
				"golden-build": running, "tag-refresh-old": running, "gh-other-1": running,
				"gh-bazel-1": suspended, "gh-bazel-2": crashed, "gh-bazel-3": deleting,
			},
			prefix: runnerPref, tagAge: 38 * time.Minute,
		},
		{
			name:   "empty prefix counts all but maintenance actors",
			actors: map[string]ateapi.ActorState{"tag-refresh-old": running, "a": running, "b": running},
			tagAge: 38 * time.Minute, wantActive: 2,
		},
		{
			name: "runner prefix misses remote sessions",
			actors: map[string]ateapi.ActorState{
				"gh-bazel-1": running, "ci-remote-1": running, "ci-remote-2": resuming, "ci-remote-3": suspended,
			},
			prefix: runnerPref, maxIdle: 1, tagAge: 38 * time.Minute,
		},
		{
			name: "empty prefix counts remote sessions that hold a worker",
			actors: map[string]ateapi.ActorState{
				"gh-bazel-1": running, "ci-remote-1": running, "ci-remote-2": resuming, "ci-remote-3": suspended,
				"tag-refresh-old": running,
			},
			maxIdle: 1, tagAge: 38 * time.Minute, wantActive: 3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeControl()
			fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", now.Add(-24*time.Hour))}
			for name, state := range tc.actors {
				fake.actors[name] = &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: name},
					Status:   &ateapi.ActorStatus{State: state},
				}
			}
			if tc.tagAge > 0 {
				tagName, err := FormatTagName("ci-runner-t-", 1, "aaaaaaaaaaaa", now.Add(-tc.tagAge))
				if err != nil {
					t.Fatal(err)
				}
				fake.tags[tagName] = &ateapi.Tag{
					Metadata: &ateapi.ResourceMetadata{Name: tagName, Uid: "t", CreateTime: timestamppb.New(now.Add(-tc.tagAge))},
					Status: &ateapi.TagStatus{
						ActorTemplateUid: "tpl-uid-1",
						Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}},
					},
				}
			}
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK) // synchronous /warm success
			}))
			defer router.Close()

			cfg := DefaultConfig()
			cfg.Revision = "bbbbbbbbbbbb"
			cfg.PollInterval = time.Millisecond
			cfg.SkipVerify = true
			cfg.AllowInsecure = true
			cfg.Force = tc.force
			cfg.SkipWhenBusy = !tc.disabled
			cfg.RunnerActorPrefix = tc.prefix
			cfg.MaxIdleRunners = tc.maxIdle
			cfg.MaxTagAge = tc.maxTagAge
			var logs bytes.Buffer
			rec, err := New(cfg, startFakeControl(t, fake), router.URL, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
			if err != nil {
				t.Fatal(err)
			}
			rec.nowFn = func() time.Time { return now }

			res, err := rec.Run(t.Context())
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			wantSkip := tc.wantActive > 0
			if res.Skipped != wantSkip || (len(fake.createdActors) == 0) != wantSkip {
				t.Fatalf("skipped=%v created actors=%d, want skip=%v", res.Skipped, len(fake.createdActors), wantSkip)
			}
			if !wantSkip {
				return
			}
			if fake.resumeCalls != 0 || !strings.Contains(res.SkipReason, "runner pool busy") {
				t.Fatalf("resumeCalls=%d reason=%q", fake.resumeCalls, res.SkipReason)
			}
			var entry map[string]any
			if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &entry); err != nil {
				t.Fatalf("want exactly one log line, got %q: %v", logs.String(), err)
			}
			if entry["skipped"] != true || entry["reason"] != res.SkipReason ||
				entry["active_runners"] != float64(tc.wantActive) || entry["max_idle_runners"] != float64(tc.maxIdle) ||
				entry["tag_age"] != float64(tc.tagAge) || entry["max_tag_age"] != float64(tc.maxTagAge) {
				t.Fatalf("unexpected skip log fields: %v", entry)
			}
		})
	}
}

func TestColdQueueGateCountsWholePool(t *testing.T) {
	const okBody = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000000,"%s"]}]}}`
	now := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		local        int
		status       int    // 0 = Prometheus unreachable
		body         string // Prometheus response
		pool         string
		noProm       bool
		viaPreflight bool
		wantActive   int // 0 = gate open
		wantQuery    bool
		wantWarn     bool
	}{
		{name: "sibling runners make the pool busy", status: 200, body: fmt.Sprintf(okBody, "3"), pool: "pool", wantActive: 3, wantQuery: true},
		{name: "local and sibling runners sum together", local: 2, status: 200, body: fmt.Sprintf(okBody, "2"), pool: "pool", wantActive: 4, wantQuery: true},
		{name: "preflight URL is the default", status: 200, body: fmt.Sprintf(okBody, "3"), pool: "pool", viaPreflight: true, wantActive: 3, wantQuery: true},
		{name: "fractional count rounds up", status: 200, body: fmt.Sprintf(okBody, "1.2"), pool: "pool", wantActive: 2, wantQuery: true},
		{name: "scrape lag does not lower the local count", local: 2, status: 200, body: fmt.Sprintf(okBody, "0"), pool: "pool", wantActive: 2, wantQuery: true},
		{name: "idle pool opens the gate", status: 200, body: fmt.Sprintf(okBody, "1"), pool: "pool", wantQuery: true},
		{name: "query failure uses the local count", local: 2, status: 503, body: "restarting", pool: "pool", wantActive: 2, wantQuery: true, wantWarn: true},
		{name: "query failure with idle local runners opens the gate", status: 503, body: "restarting", pool: "pool", wantQuery: true, wantWarn: true},
		{name: "unreachable prometheus uses the local count", local: 2, pool: "pool", wantActive: 2, wantWarn: true},
		{name: "empty result uses the local count", local: 2, status: 200, body: `{"status":"success","data":{"resultType":"vector","result":[]}}`, pool: "pool", wantActive: 2, wantQuery: true, wantWarn: true},
		{name: "negative value uses the local count", local: 2, status: 200, body: fmt.Sprintf(okBody, "-5"), pool: "pool", wantActive: 2, wantQuery: true, wantWarn: true},
		{name: "non-finite value uses the local count", local: 2, status: 200, body: fmt.Sprintf(okBody, "+Inf"), pool: "pool", wantActive: 2, wantQuery: true, wantWarn: true},
		{name: "no pool name means local only", local: 2, status: 200, body: fmt.Sprintf(okBody, "9"), wantActive: 2},
		{name: "no prometheus means local only", local: 2, pool: "pool", noProm: true, wantActive: 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var queries []string
			prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				queries = append(queries, r.URL.Query().Get("query"))
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer prom.Close()
			if tc.status == 0 {
				prom.Close()
			}

			fake := newFakeControl()
			for i := range tc.local {
				name := fmt.Sprintf("gh-%d", i)
				fake.actors[name] = &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: name},
					Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
				}
			}
			cfg := DefaultConfig()
			cfg.Revision = "bbbbbbbbbbbb"
			cfg.AllowInsecure = true
			cfg.RunnerActorPrefix = "gh-"
			cfg.MaxIdleRunners = 1
			cfg.PoolNamespace = `n"s`
			cfg.PoolName = tc.pool
			switch {
			case tc.noProm:
			case tc.viaPreflight:
				cfg.PreflightPromURL = prom.URL + "/"
			default:
				cfg.ColdQueuePromURL = prom.URL
				cfg.PreflightPromURL = "http://preflight.invalid"
			}
			var logs bytes.Buffer
			rec, err := New(cfg, startFakeControl(t, fake), "http://router", nil, slog.New(slog.NewJSONHandler(&logs, nil)))
			if err != nil {
				t.Fatal(err)
			}
			tag := &ateapi.Tag{Metadata: &ateapi.ResourceMetadata{Name: "t", CreateTime: timestamppb.New(now.Add(-time.Minute))}}

			reason, err := rec.checkColdQueue(t.Context(), tag, false, now)
			if err != nil {
				t.Fatalf("checkColdQueue: %v", err)
			}
			if tc.wantActive == 0 && reason != "" {
				t.Errorf("gate must be open, got %q", reason)
			}
			if tc.wantActive > 0 && !strings.Contains(reason, fmt.Sprintf("active=%d ", tc.wantActive)) {
				t.Errorf("reason = %q, want active=%d", reason, tc.wantActive)
			}
			var wantQueries []string
			if tc.wantQuery {
				wantQueries = []string{`sum(max by (atespace, scale_set) (ate_ci_runner_actors_active{pool_namespace="n\"s",pool="pool",atespace!="ci-runners"})) or vector(0)`}
			}
			if !slices.Equal(queries, wantQueries) {
				t.Errorf("queries = %q, want %q", queries, wantQueries)
			}
			if got := strings.Contains(logs.String(), `"level":"WARN"`); got != tc.wantWarn {
				t.Errorf("warning logged = %v, want %v: %s", got, tc.wantWarn, logs.String())
			}
		})
	}
}

func TestIsRunnerActorWithOverlappingPrefixes(t *testing.T) {
	r := &Reconciler{cfg: Config{RunnerActorPrefix: "ci-", MaintActorPrefix: "ci-refresh-"}}
	if !r.isRunnerActor("ci-abc") || r.isRunnerActor("ci-refresh-abc") {
		t.Error("the longer maintenance prefix must exclude maintenance actors")
	}
	r.cfg.RunnerActorPrefix, r.cfg.MaintActorPrefix = "ci-bazel-", "ci-"
	if !r.isRunnerActor("ci-bazel-abc") || r.isRunnerActor("ci-abc") {
		t.Error("a shorter maintenance prefix must not hide runner actors")
	}
}

func TestNewRejectsNegativeColdQueueSettings(t *testing.T) {
	for _, mutate := range []func(*Config){
		func(c *Config) { c.MaxIdleRunners = -1 },
		func(c *Config) { c.MaxTagAge = -time.Second },
	} {
		cfg := DefaultConfig()
		cfg.Revision = "abcdef012345"
		cfg.AllowInsecure = true
		mutate(&cfg)
		if _, err := New(cfg, nil, "http://router", nil, nil); err == nil {
			t.Error("expected negative cold-queue setting to be rejected")
		}
	}
}

func TestIsRunnerActorExcludesRemoteSessions(t *testing.T) {
	r := &Reconciler{cfg: Config{RunnerActorPrefix: "ci-", MaintActorPrefix: "tag-refresh-", ExcludeActorPrefix: "ci-remote-"}}
	if !r.isRunnerActor("ci-abc") || r.isRunnerActor("ci-remote-abc") {
		t.Error("the excluded prefix must hide only the sessions")
	}
}
