package tagrefresh

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
