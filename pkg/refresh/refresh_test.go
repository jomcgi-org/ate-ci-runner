package refresh

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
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

	// Changing memory must change template fingerprint/name.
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

func TestImageVolumeFingerprintAndMounts(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ImageRepo = "org/repo/seed"
	cfg.DurableDirs = map[string]string{"workspace": "/ws"}
	digest := "sha256:" + strings.Repeat("a", 64)
	// Captured before image volume support. An empty list must not roll existing templates.
	for _, empty := range [][]ImageVolume{nil, {}} {
		cfg.ImageVolumes = empty
		if got := TemplateFingerprint(cfg, digest); got != "5f6d4970c567" {
			t.Fatalf("legacy template fingerprint changed: %s", got)
		}
	}

	cfg.ImageVolumes = []ImageVolume{
		{Name: "tools", MountPath: "/opt/tools", Reference: "ghcr.io/org/tools@" + digest},
		{Name: "data", MountPath: "/data", Reference: "ghcr.io/org/data@" + digest},
	}
	tpl, original, err := BuildTemplate(cfg, digest)
	if err != nil {
		t.Fatal(err)
	}
	vols, mounts := tpl.GetVolumes(), tpl.GetContainers()[0].GetVolumeMounts()
	if len(vols) != 4 || len(mounts) != 4 {
		t.Fatalf("got %d volumes and %d mounts", len(vols), len(mounts))
	}
	slices.Reverse(cfg.ImageVolumes)
	for i, v := range cfg.ImageVolumes {
		vol, mount := vols[i+2], mounts[i+2]
		if vol.GetName() != v.Name || vol.GetImage().GetReference() != v.Reference || vol.GetDurableDir() != nil ||
			mount.GetName() != v.Name || mount.GetMountPath() != v.MountPath {
			t.Errorf("unexpected volume %v or mount %v", vol, mount)
		}
	}
	if _, reordered, err := BuildTemplate(cfg, digest); err != nil || reordered != original {
		t.Fatalf("reordering changed %s to %s: %v", original, reordered, err)
	}
	cfg.ImageVolumes[0].Reference = "ghcr.io/org/data@sha256:" + strings.Repeat("b", 64)
	if _, changed, err := BuildTemplate(cfg, digest); err != nil || changed == original {
		t.Fatalf("new volume digest did not roll %s: %v", original, err)
	}
}

func TestImageVolumeValidation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ImageRepo = "org/seed"
	cfg.DurableDirs = map[string]string{"workspace": "/ws"}
	ref := "ghcr.io/org/tools@sha256:" + strings.Repeat("a", 64)
	for _, v := range []ImageVolume{
		{"", "/tools", ref}, {"bad.name", "/tools", ref}, {"A", "/tools", ref},
		{"-bad", "/tools", ref}, {"bad-", "/tools", ref}, {strings.Repeat("a", 64), "/tools", ref},
		{"egress-mitm-ca", "/tools", ref}, {"workspace", "/tools", ref}, {"data", "/tools", ref},
		{"tools", "/ws", ref}, {"tools", "/data", ref}, {"tools", "relative", ref},
		{"tools", "/", ref}, {"tools", "/etc/substrate/ca", ref}, {"tools", "/opt/../ws", ref},
		{"tools", "/tools", "ghcr.io/org/../tools:latest"}, {"tools", "/tools", ""}, {"tools", "/tools", "bad ref"}, {"tools", "/tools", "ghcr.io/org/tools"},
		{"tools", "/tools", "ghcr.io/org/tools@sha256:abc"}, {"tools", "/tools", "ghcr.io/org/tools@sha512:" + strings.Repeat("a", 128)},
	} {
		cfg.ImageVolumes = []ImageVolume{{"data", "/data", ref}, v}
		if _, err := New(cfg, nil, nil); err == nil {
			t.Errorf("accepted invalid volume %+v", v)
		}
	}
	cfg.ImageVolumes = []ImageVolume{{"tools", "/tools", "ghcr.io/org/tools:stable"}}
	if _, _, err := BuildTemplate(cfg, "sha256:"+strings.Repeat("a", 64)); err == nil {
		t.Fatal("BuildTemplate accepted a mutable tag")
	}
	cfg.ImageVolumes = nil
	cfg.DurableDirs["other"] = "/ws"
	if _, err := New(cfg, nil, nil); err == nil {
		t.Fatal("accepted duplicate durable mount paths")
	}
}

func TestRunResolvesImageVolumesEachRefresh(t *testing.T) {
	seedDigest := "sha256:" + strings.Repeat("a", 64)
	var toolsDigest atomic.Value
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/" {
			return
		}
		if user, pass, ok := r.BasicAuth(); !ok || user != "reader" || pass != "test" {
			t.Errorf("missing registry credentials for %s", r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var digest string
		switch r.Method + " " + r.URL.Path {
		case "HEAD /v2/org/seed/manifests/main":
			digest = seedDigest
		case "HEAD /v2/org/tools/manifests/stable":
			digest = toolsDigest.Load().(string)
		default:
			t.Errorf("unexpected registry request %s %s", r.Method, r.URL.Path)
		}
		if digest == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		w.Header().Set("Content-Length", "100")
		w.Header().Set("Docker-Content-Digest", digest)
	}))
	defer registry.Close()
	cfg := DefaultConfig()
	cfg.RegistryHost = strings.TrimPrefix(registry.URL, "http://")
	cfg.InsecureRegistry = true
	cfg.ImageRepo = "org/seed"
	cfg.DockerConfigFile = filepath.Join(t.TempDir(), "config.json")
	config := fmt.Sprintf(`{"auths":{%q:{"username":"reader","password":"test"}}}`, cfg.RegistryHost)
	if err := os.WriteFile(cfg.DockerConfigFile, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cfg.ImageVolumes = []ImageVolume{
		{"tools", "/tools", cfg.RegistryHost + "/org/tools:stable"},
		{"pinned", "/data", cfg.RegistryHost + "/org/data@" + seedDigest},
	}
	fake := &fakeRefreshControl{templates: make(map[string]*ateapi.ActorTemplate)}
	rec, err := New(cfg, startFakeRefreshControl(t, fake), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, hex := range []string{"b", "c"} {
		digest := "sha256:" + strings.Repeat(hex, 64)
		toolsDigest.Store(digest)
		if err := rec.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		want := cfg
		want.ImageVolumes = slices.Clone(cfg.ImageVolumes)
		want.ImageVolumes[0].Reference = cfg.RegistryHost + "/org/tools@" + digest
		key := cfg.GoldenTemplatePrefix + TemplateFingerprint(want, seedDigest)
		if len(fake.templates) != 1 || fake.templates[key] == nil || rec.cfg.ImageVolumes[0].Reference != cfg.RegistryHost+"/org/tools:stable" {
			t.Fatalf("wanted only resolved template %s, got %v", key, fake.templates)
		}
	}
	toolsDigest.Store("")
	if err := rec.Run(t.Context()); !errors.Is(err, ErrImageNotPublished) || len(fake.templates) != 1 {
		t.Fatalf("missing volume must fail before changing templates, got %v, %v", err, fake.templates)
	}
}

func TestImageVolumeDoesNotSendSeedCredentialsToOtherRegistry(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("seed credentials sent to unrelated registry")
		}
		if r.URL.Path == "/v2/" {
			return
		}
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		w.Header().Set("Content-Length", "100")
		w.Header().Set("Docker-Content-Digest", digest)
	}))
	defer registry.Close()
	cfg := DefaultConfig()
	cfg.ImageRepo = "org/seed"
	cfg.DockerConfigFile = filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(cfg.DockerConfigFile, []byte(`{"auths":{"ghcr.io":{"username":"seed","password":"private"}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	repo := strings.TrimPrefix(registry.URL, "http://") + "/org/data"
	cfg.ImageVolumes = []ImageVolume{{"data", "/data", repo + ":main"}}
	rec, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := rec.resolveImageVolumes(t.Context())
	if err != nil || len(got) != 1 || got[0].Reference != repo+"@"+digest {
		t.Fatalf("resolve anonymous image: got %v, %v", got, err)
	}
}

func TestSetImage(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	for raw, want := range map[string][4]string{
		"ghcr.io/org/repo/seed:main":           {"ghcr.io", "org/repo/seed", "main", ""},
		"ghcr.io/org/seed":                     {"ghcr.io", "org/seed", "latest", ""},
		"localhost:5000/org/seed:v1":           {"localhost:5000", "org/seed", "v1", ""},
		"localhost:5000/seed":                  {"localhost:5000", "seed", "latest", ""},
		"ghcr.io/org/seed@" + digest:           {"ghcr.io", "org/seed", "", digest},
		"ghcr.io/org/seed:main@" + digest:      {"ghcr.io", "org/seed", "", digest},
		"docker.io/org/seed:main":              {"index.docker.io", "org/seed", "main", ""},
		"org/seed:main":                        {"index.docker.io", "org/seed", "main", ""},
		"\tghcr.io/org/repo/seed:from-stdin\n": {"ghcr.io", "org/repo/seed", "from-stdin", ""},
	} {
		cfg := DefaultConfig()
		if err := cfg.SetImage(raw); err != nil {
			t.Errorf("%q: %v", raw, err)
			continue
		}
		if got := [4]string{cfg.RegistryHost, cfg.ImageRepo, cfg.ImageTag, cfg.ImageDigest}; got != want {
			t.Errorf("%q: got %q, want %q", raw, got, want)
		}
	}
	for _, raw := range []string{"", "ghcr.io/", "https://ghcr.io/org/seed", "ghcr.io/org/seed@sha256:abc", "ghcr.io/org/../seed:main", "ghcr.io/Org/seed:main"} {
		cfg := DefaultConfig()
		if err := cfg.SetImage(raw); err == nil {
			t.Errorf("expected %q to be rejected, got %+v", raw, cfg)
		}
	}
}

// A switch from the split settings to one reference must not roll the template.
func TestSetImageKeepsTemplateFingerprint(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	split, single := DefaultConfig(), DefaultConfig()
	split.ImageRepo = "org/repo/seed"
	if err := single.SetImage("ghcr.io/org/repo/seed:main"); err != nil {
		t.Fatal(err)
	}
	if a, b := TemplateFingerprint(split, digest), TemplateFingerprint(single, digest); a != b {
		t.Errorf("fingerprint changed from %s to %s", a, b)
	}
}

func TestPinnedSeedImageSkipsRegistry(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	cfg := DefaultConfig()
	// Nothing listens on this port.
	if err := cfg.SetImage("127.0.0.1:1/org/seed@" + digest); err != nil {
		t.Fatal(err)
	}
	fake := &fakeRefreshControl{templates: make(map[string]*ateapi.ActorTemplate)}
	rec, err := New(cfg, startFakeRefreshControl(t, fake), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := rec.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if key := cfg.GoldenTemplatePrefix + TemplateFingerprint(cfg, digest); fake.templates[key] == nil {
		t.Errorf("template %s is missing in %v", key, fake.templates)
	}
}
