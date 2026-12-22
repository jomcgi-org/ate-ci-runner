package refresh

import (
	"slices"
	"strings"
	"testing"
)

func TestBuildTemplateGoldenSnapshot(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ImageRepo = "jomcgi-org/example/seed"
	cfg.ContainerEnv = map[string]string{"WARMUP_CMD": "bazel build --nobuild //..."}
	digest := "sha256:" + strings.Repeat("a", 64)

	doc, name, err := BuildTemplate(cfg, digest)
	if err != nil {
		t.Fatalf("BuildTemplate: %v", err)
	}
	if name != "ci-runner-gs-aaaaaaaaaaaa" {
		t.Fatalf("unexpected template name: %q", name)
	}
	sc := doc["snapshotConfig"].(map[string]any)
	gsc := sc["goldenSnapshotConfig"].(map[string]any)
	if gsc["mode"] != "GOLDEN_SNAPSHOT_MODE_ENABLED" {
		t.Fatalf("expected GOLDEN_SNAPSHOT_MODE_ENABLED, got %v", gsc["mode"])
	}
}

func TestSelectStaleForRolloverKeepsNewestReady(t *testing.T) {
	byName := map[string]map[string]any{
		"ci-runner-gs-old": {
			"metadata": map[string]any{"name": "ci-runner-gs-old", "createTime": "2026-12-01T00:00:00Z"},
			"status":   map[string]any{"goldenSnapshotStatus": map[string]any{"goldenTag": map[string]any{"name": "t1"}}},
		},
		"ci-runner-gs-mid": {
			"metadata": map[string]any{"name": "ci-runner-gs-mid", "createTime": "2026-12-02T00:00:00Z"},
			"status":   map[string]any{"goldenSnapshotStatus": map[string]any{"goldenTag": map[string]any{"name": "t2"}}},
		},
		"ci-runner-gs-broken": {
			"metadata": map[string]any{"name": "ci-runner-gs-broken", "createTime": "2026-12-03T00:00:00Z"},
			"status":   map[string]any{"goldenSnapshotStatus": map[string]any{"errorMessage": "boom"}},
		},
	}

	pruneNow, retireAfter := SelectStaleForRollover(byName, []string{"ci-runner-gs-broken", "ci-runner-gs-mid", "ci-runner-gs-old"})
	if !slices.Equal(retireAfter, []string{"ci-runner-gs-mid"}) {
		t.Fatalf("expected ci-runner-gs-mid kept for blue/green rollover, got %v", retireAfter)
	}
	if len(pruneNow) != 2 || !slices.Contains(pruneNow, "ci-runner-gs-old") || !slices.Contains(pruneNow, "ci-runner-gs-broken") {
		t.Fatalf("unexpected pruneNow: %v", pruneNow)
	}
}

func TestPolicyWithEditorIdempotent(t *testing.T) {
	member := "user:system:serviceaccount:ate-system:ate-ci-runner"
	doc, changed := policyWithEditor(nil, member)
	if !changed || doc == nil {
		t.Fatal("expected initial policy creation")
	}

	existing := map[string]any{
		"metadata": map[string]any{"uid": "u1", "version": 3},
		"bindings": []any{
			map[string]any{"role": "editor", "members": []any{member}},
		},
	}
	if _, changed := policyWithEditor(existing, member); changed {
		t.Fatal("expected idempotent no-op when member already present")
	}
}
