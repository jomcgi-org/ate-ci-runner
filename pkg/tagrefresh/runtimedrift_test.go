package tagrefresh

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

// sandboxRT builds a runtime; attrs are key, value pairs.
func sandboxRT(class, schema string, attrs ...string) *ateapi.ActorSandboxRuntime {
	version := &ateapi.VersionedSandboxCompat{SchemaVersion: schema}
	for i := 0; i < len(attrs); i += 2 {
		version.Attributes = append(version.Attributes, &ateapi.AttributeEntry{Key: attrs[i], Value: attrs[i+1]})
	}
	return &ateapi.ActorSandboxRuntime{SandboxClass: class, Version: version}
}

func assignedActor(name string, state ateapi.ActorState, rt *ateapi.ActorSandboxRuntime) *ateapi.Actor {
	return &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Name: name},
		Status:   &ateapi.ActorStatus{State: state, WorkerAssignment: &ateapi.WorkerAssignment{SandboxRuntime: rt}},
	}
}

func TestSandboxRuntimeCompatible(t *testing.T) {
	base := sandboxRT("gvisor", "v1", "architecture", "amd64", "sandbox_bundle_hash", "h7")
	for _, tc := range []struct {
		name  string
		other *ateapi.ActorSandboxRuntime
		want  bool
	}{
		{"same attributes in another order", sandboxRT("gvisor", "v1", "sandbox_bundle_hash", "h7", "architecture", "amd64"), true},
		{"other class", sandboxRT("microvm", "v1", "architecture", "amd64", "sandbox_bundle_hash", "h7"), false},
		{"other schema version", sandboxRT("gvisor", "v2", "architecture", "amd64", "sandbox_bundle_hash", "h7"), false},
		{"other attribute value", sandboxRT("gvisor", "v1", "architecture", "amd64", "sandbox_bundle_hash", "h9"), false},
		{"missing attribute", sandboxRT("gvisor", "v1", "architecture", "amd64"), false},
		{"nil", nil, false},
		{"worker only attribute", sandboxRT("gvisor", "v1", "architecture", "amd64", "sandbox_bundle_hash", "h7", "extra", "1"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sandboxRuntimeCompatible(base, tc.other); got != tc.want {
				t.Errorf("compatible = %v, want %v", got, tc.want)
			}
		})
	}
	if got, want := sandboxRuntimeSummary(sandboxRT("gvisor", "v1", "b", "2", "a", "1")), "gvisor/v1{a=1,b=2}"; got != want {
		t.Errorf("summary = %q, want %q", got, want)
	}
	if got := sandboxRuntimeSummary(nil); got != "unset" {
		t.Errorf("nil summary = %q", got)
	}
}

func TestReconcilerRefreshesOnRuntimeDrift(t *testing.T) {
	const (
		running   = ateapi.ActorState_ACTOR_STATE_RUNNING
		completed = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		sameRev   = "aaaaaaaaaaaa"
		newRev    = "bbbbbbbbbbbb"
	)
	now := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	oldRT := sandboxRT("gvisor", "v1", "architecture", "amd64", "sandbox_bundle_hash", "h7")
	oldReordered := sandboxRT("gvisor", "v1", "sandbox_bundle_hash", "h7", "architecture", "amd64")
	newRT := sandboxRT("gvisor", "v1", "architecture", "amd64", "sandbox_bundle_hash", "h9")
	tagName, err := FormatTagName("ci-runner-t-", 1, sameRev, now.Add(-5*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	fromTag := func(name string, state ateapi.ActorState, rt *ateapi.ActorSandboxRuntime) *ateapi.Actor {
		actor := assignedActor(name, state, rt)
		actor.SourceTag = &ateapi.ObjectRef{Name: tagName}
		return actor
	}
	deleted := fromTag("gh-1", running, newRT)
	deleted.Metadata.DeleteTime = timestamppb.New(now)

	for _, tc := range []struct {
		name       string
		tagRT      *ateapi.ActorSandboxRuntime
		actors     []*ateapi.Actor
		listErr    error
		rev        string
		busyGate   bool
		wantReason string // empty = refresh
		wantDrift  bool
	}{
		{name: "worker gains features and attributes", tagRT: sandboxRT("gvisor", "v1", "cpu_features", "05"), actors: []*ateapi.Actor{fromTag("gh-1", running, sandboxRT("gvisor", "v1", "cpu_features", "f", "extra", "1"))}, rev: sameRev, wantReason: "revision unchanged"},
		{name: "worker lacks feature", tagRT: sandboxRT("gvisor", "v1", "cpu_features", "05"), actors: []*ateapi.Actor{fromTag("gh-1", running, sandboxRT("gvisor", "v1", "cpu_features", "b"))}, rev: sameRev, wantDrift: true},
		{name: "drift refreshes an unchanged revision", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, newRT)}, rev: sameRev, wantDrift: true},
		{name: "one drifted actor of several is enough", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, oldRT), fromTag("gh-2", running, newRT)}, rev: sameRev, wantDrift: true},
		{name: "drift bypasses the busy gate for an unchanged revision", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, newRT)}, rev: sameRev, busyGate: true, wantDrift: true},
		{name: "drift bypasses the busy gate for a new revision", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, newRT)}, rev: newRev, busyGate: true, wantDrift: true},
		{name: "matching runtime keeps the busy gate", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, oldReordered)}, rev: newRev, busyGate: true, wantReason: "runner pool busy"},
		{name: "matching runtime in another attribute order skips", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, oldReordered)}, rev: sameRev, wantReason: "revision unchanged"},
		{name: "tag without a runtime skips", actors: []*ateapi.Actor{fromTag("gh-1", running, newRT)}, rev: sameRev, wantReason: "revision unchanged"},
		{name: "actor without a runtime skips", tagRT: oldRT, actors: []*ateapi.Actor{fromTag("gh-1", running, nil)}, rev: sameRev, wantReason: "revision unchanged"},
		{
			name: "inactive actors do not count", tagRT: oldRT, rev: sameRev, wantReason: "revision unchanged",
			actors: []*ateapi.Actor{deleted, fromTag("gh-2", ateapi.ActorState_ACTOR_STATE_SUSPENDED, newRT)},
		},
		{name: "list failure counts as no drift", tagRT: oldRT, listErr: status.Error(codes.Unavailable, "down"), rev: sameRev, wantReason: "revision unchanged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeControl()
			fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", now.Add(-time.Hour))}
			tag := testTag(tagName, "tpl-uid-1", now.Add(-5*time.Minute), completed)
			tag.Status.Snapshot.SandboxRuntime = tc.tagRT
			fake.tags[tagName] = tag
			for _, actor := range tc.actors {
				fake.actors[actor.GetMetadata().GetName()] = actor
			}
			fake.listActorsErr = tc.listErr
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			defer router.Close()

			cfg := DefaultConfig()
			cfg.Revision = tc.rev
			cfg.PollInterval = time.Millisecond
			cfg.SkipVerify = true
			cfg.AllowInsecure = true
			cfg.SkipWhenBusy = tc.busyGate
			cfg.RunnerActorPrefix = "gh-"
			cfg.MaxTagAge = 45 * time.Minute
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
			if res.Skipped != (tc.wantReason != "") || !strings.Contains(res.SkipReason, tc.wantReason) {
				t.Errorf("skipped=%v reason=%q, want reason %q", res.Skipped, res.SkipReason, tc.wantReason)
			}
			if !res.Skipped && res.ParentTag != tagName {
				t.Errorf("parent tag = %q, want %q", res.ParentTag, tagName)
			}
			if got := strings.Contains(logs.String(), "newest ready tag sandbox runtime differs from active workers; refreshing"); got != tc.wantDrift {
				t.Errorf("drift logged = %v, want %v: %s", got, tc.wantDrift, logs.String())
			}
			if got := strings.Contains(logs.String(), "has a drifted sandbox runtime; refreshing anyway"); got != (tc.wantDrift && tc.busyGate) {
				t.Errorf("busy bypass logged = %v: %s", got, logs.String())
			}
		})
	}
}

func TestVerifyTagRestoreChecksSandboxRuntime(t *testing.T) {
	oldRT := sandboxRT("gvisor", "v1", "a", "1", "sandbox_bundle_hash", "h7")
	newRT := sandboxRT("gvisor", "v1", "a", "1", "sandbox_bundle_hash", "h9")
	for _, tc := range []struct {
		name    string
		tagRT   *ateapi.ActorSandboxRuntime
		actorRT *ateapi.ActorSandboxRuntime
		getErr  error
		wantErr string // empty = tag is promoted
	}{
		{name: "worker gains features and attributes", tagRT: sandboxRT("gvisor", "v1", "cpu_features", "05"), actorRT: sandboxRT("gvisor", "v1", "cpu_features", "f", "extra", "1")},
		{name: "worker lacks feature", tagRT: sandboxRT("gvisor", "v1", "cpu_features", "05"), actorRT: sandboxRT("gvisor", "v1", "cpu_features", "b"), wantErr: "fell back to rootfs"},
		{name: "matching", tagRT: newRT, actorRT: sandboxRT("gvisor", "v1", "sandbox_bundle_hash", "h9", "a", "1")},
		{name: "mismatched", tagRT: oldRT, actorRT: newRT, wantErr: "fell back to rootfs"},
		{name: "tag runtime unset", actorRT: newRT},
		{name: "actor runtime unset", tagRT: newRT},
		{name: "GetActor unimplemented", tagRT: newRT, getErr: status.Error(codes.Unimplemented, "no GetActor")},
		{name: "GetActor fails", tagRT: newRT, getErr: status.Error(codes.Internal, "boom"), wantErr: "boom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeControl()
			fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", time.Now())}
			fake.tagRuntime = tc.tagRT
			fake.actorRuntimeFn = func(name string) (*ateapi.ActorSandboxRuntime, error) {
				if !strings.HasPrefix(name, "tag-refresh-v-") {
					return nil, nil
				}
				return tc.actorRT, tc.getErr
			}
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"ok":true,"runner_started":false}`))
			}))
			defer router.Close()

			cfg := DefaultConfig()
			cfg.Revision = "abcdef012345"
			cfg.PollInterval = time.Millisecond
			cfg.AllowInsecure = true
			rec, err := New(cfg, startFakeControl(t, fake), router.URL, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := rec.Run(t.Context())
			if len(fake.actors) != 0 {
				t.Errorf("actors left behind: %v", fake.actors)
			}
			if tc.wantErr == "" {
				if err != nil || fake.tags[res.TagName] == nil {
					t.Fatalf("tag not promoted: result=%+v err=%v", res, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want %q", err, tc.wantErr)
			}
			if len(fake.tags) != 0 {
				t.Errorf("tags left behind: %v", fake.tags)
			}
			assertOnlyStagingTagsCreated(t, fake, cfg.TagPrefix)
			if len(fake.createdActors) != 2 {
				t.Errorf("created %d actors, want 1 maintenance and 1 verify actor without a retry", len(fake.createdActors))
			}
		})
	}
}

func TestCPUFeatureCompatibility(t *testing.T) {
	for _, tc := range []struct {
		snapshot, worker string
		want             bool
	}{
		{"10000000000000001", "30000000000000001", true},
		{"10000000000000001", "ffffffffffffffff", false},
		{"unknown", "unknown", true},
		{"unknown", "f", false},
		{"1", "unknown", false},
		{"", "", true},
		{"", "0", false},
	} {
		snapshot := sandboxRT("gvisor", "v1", "cpu_features", tc.snapshot)
		worker := sandboxRT("gvisor", "v1", "cpu_features", tc.worker)
		if got := sandboxRuntimeCompatible(snapshot, worker); got != tc.want {
			t.Errorf("snapshot %q, worker %q: compatible = %v, want %v", tc.snapshot, tc.worker, got, tc.want)
		}
	}
}
