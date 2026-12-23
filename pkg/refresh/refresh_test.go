package refresh

import (
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

func TestBuildTemplateFingerprintIncludesConfig(t *testing.T) {
	cfg1 := DefaultConfig()
	cfg1.ImageRepo = "jomcgi-org/example/seed"
	cfg1.ContainerEnv = map[string]string{"WARMUP_CMD": "bazel build --nobuild //..."}
	digest := "sha256:" + strings.Repeat("a", 64)

	tpl1, name1, err := BuildTemplate(cfg1, digest)
	if err != nil {
		t.Fatalf("BuildTemplate: %v", err)
	}
	if tpl1.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() != ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED {
		t.Fatalf("expected GOLDEN_SNAPSHOT_MODE_ENABLED")
	}

	// Changing memory must change template fingerprint/name (M1).
	cfg2 := cfg1
	cfg2.MemoryBytes = 8 * 1024 * 1024 * 1024
	_, name2, err := BuildTemplate(cfg2, digest)
	if err != nil {
		t.Fatalf("BuildTemplate 2: %v", err)
	}
	if name1 == name2 {
		t.Fatalf("expected different template names on memory change, both %q", name1)
	}
}

func TestSelectStaleForRolloverExcludesDeletingAndKeepsNewestReady(t *testing.T) {
	t1 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	t3 := t2.Add(time.Hour)

	byName := map[string]*ateapi.ActorTemplate{
		"ci-runner-gs-old": {
			Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-old", CreateTime: timestamppb.New(t1)},
			Status:   &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "t1"}}},
		},
		"ci-runner-gs-mid": {
			Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-mid", CreateTime: timestamppb.New(t2)},
			Status:   &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "t2"}}},
		},
		"ci-runner-gs-deleting": {
			Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-deleting", CreateTime: timestamppb.New(t3), DeleteTime: timestamppb.New(t3)},
			Status:   &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "t3"}}},
		},
		"ci-runner-gs-broken": {
			Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-broken", CreateTime: timestamppb.New(t3)},
			Status:   &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{ErrorMessage: "boom"}},
		},
	}

	pruneNow, retireAfter := SelectStaleForRollover(byName, []string{
		"ci-runner-gs-broken", "ci-runner-gs-deleting", "ci-runner-gs-mid", "ci-runner-gs-old",
	})
	if !slices.Equal(retireAfter, []string{"ci-runner-gs-mid"}) {
		t.Fatalf("expected ci-runner-gs-mid kept for blue/green rollover, got %v", retireAfter)
	}
	if len(pruneNow) != 2 || !slices.Contains(pruneNow, "ci-runner-gs-old") || !slices.Contains(pruneNow, "ci-runner-gs-broken") {
		t.Fatalf("unexpected pruneNow: %v", pruneNow)
	}
}

func TestMatchesWorkerPoolChecksNamespacePoolAndWorkload(t *testing.T) {
	cfg := Config{PoolNamespace: "ns-a", PoolName: "pool-a", WorkloadLabel: "wl-a"}
	good := &ateapi.Worker{
		WorkerNamespace: "ns-a",
		WorkerPool:      "pool-a",
		Labels:          map[string]string{"workload": "wl-a"},
	}
	if !matchesWorkerPool(good, cfg) {
		t.Fatal("expected match")
	}
	wrongNS := &ateapi.Worker{
		WorkerNamespace: "ns-b",
		WorkerPool:      "pool-a",
		Labels:          map[string]string{"workload": "wl-a"},
	}
	if matchesWorkerPool(wrongNS, cfg) {
		t.Fatal("expected namespace mismatch")
	}
}

func TestPolicyWithEditorIdempotent(t *testing.T) {
	member := "user:system:serviceaccount:ate-system:ate-ci-runner"
	doc, changed := policyWithEditor(nil, member)
	if !changed || doc == nil {
		t.Fatal("expected initial policy creation")
	}
	existing := &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default", Uid: "u1", Version: 3},
		Bindings: []*ateapi.Binding{{Role: "editor", Members: []string{member}}},
	}
	if _, changed := policyWithEditor(existing, member); changed {
		t.Fatal("expected idempotent no-op when member already present")
	}
}

func TestBuildTemplateSnapshotFidelityAndGoldenMode(t *testing.T) {
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	def := DefaultConfig()
	def.ImageRepo = "org/repo/seed"
	tplDef, nameDef, err := BuildTemplate(def, digest)
	if err != nil {
		t.Fatal(err)
	}
	if tplDef.GetSnapshotConfig().GetPreferredFidelity() != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		t.Fatalf("unexpected default fidelity: %v", tplDef.GetSnapshotConfig().GetPreferredFidelity())
	}

	micro := def
	micro.SnapshotFidelity = "volumes"
	micro.GoldenSnapshotMode = "disabled"
	tplMicro, nameMicro, err := BuildTemplate(micro, digest)
	if err != nil {
		t.Fatal(err)
	}
	if tplMicro.GetSnapshotConfig().GetPreferredFidelity() != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES {
		t.Fatalf("unexpected microvm fidelity: %v", tplMicro.GetSnapshotConfig().GetPreferredFidelity())
	}
	if tplMicro.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() != ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
		t.Fatalf("unexpected microvm golden mode: %v", tplMicro.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode())
	}
	if nameMicro == nameDef {
		t.Fatalf("expected fingerprint to change when snapshot fidelity/mode changes, both %q", nameDef)
	}
}

func TestBuildTemplateDurableDirs(t *testing.T) {
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	base := DefaultConfig()
	base.ImageRepo = "org/repo/seed"
	_, nameBase, err := BuildTemplate(base, digest)
	if err != nil {
		t.Fatal(err)
	}

	withDirs := base
	withDirs.DurableDirs = map[string]string{
		"build-cache": "/var/cache/build",
		"workspace":   "/ws",
	}
	tpl, nameDirs, err := BuildTemplate(withDirs, digest)
	if err != nil {
		t.Fatalf("BuildTemplate with durable dirs: %v", err)
	}
	if nameDirs == nameBase {
		t.Fatalf("expected fingerprint to change when durable dirs are added, both %q", nameBase)
	}
	if len(tpl.GetVolumes()) != 3 || len(tpl.GetContainers()[0].GetVolumeMounts()) != 3 {
		t.Fatalf("expected 3 volumes and 3 mounts, got volumes=%d mounts=%d",
			len(tpl.GetVolumes()), len(tpl.GetContainers()[0].GetVolumeMounts()))
	}
	if tpl.GetVolumes()[1].GetName() != "build-cache" || tpl.GetVolumes()[1].GetDurableDir() == nil {
		t.Fatalf("expected sorted DurableDir volume build-cache, got %+v", tpl.GetVolumes()[1])
	}
	if tpl.GetContainers()[0].GetVolumeMounts()[2].GetMountPath() != "/ws" {
		t.Fatalf("expected /ws mount, got %+v", tpl.GetContainers()[0].GetVolumeMounts()[2])
	}
}
