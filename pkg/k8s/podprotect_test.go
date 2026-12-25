package k8s

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPodProtectorAnnotatesBusyAndIdleAndSkipsUnchangedAndTerminating(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("tok-v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	patches := map[string]string{}
	var seenAuth []string
	var seenSelector string

	delTS := "2026-12-23T05:00:00Z"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenAuth = append(seenAuth, r.Header.Get("Authorization"))
		mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/substrate-ci/pods":
			mu.Lock()
			seenSelector = r.URL.Query().Get("labelSelector")
			mu.Unlock()
			resp := podList{
				Items: []podItem{
					{Metadata: podMetadata{Name: "worker-busy-new"}},
					{Metadata: podMetadata{Name: "worker-busy-already", Annotations: map[string]string{
						DeletionCostAnnotation:                   "1",
						BusyLeaseAnnotationPrefix + "ci-runners": strconv.FormatInt(time.Now().Add(80*time.Second).Unix(), 10),
					}}},
					{Metadata: podMetadata{Name: "worker-now-idle", Annotations: map[string]string{DeletionCostAnnotation: "1"}}},
					{Metadata: podMetadata{Name: "worker-idle-already", Annotations: map[string]string{DeletionCostAnnotation: "0"}}},
					{Metadata: podMetadata{Name: "worker-terminating", DeletionTimestamp: &delTS}},
				},
			}
			_ = json.NewEncoder(w).Encode(resp)

		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/substrate-ci/pods/"):
			if ct := r.Header.Get("Content-Type"); ct != "application/merge-patch+json" {
				t.Errorf("unexpected Content-Type %q", ct)
			}
			body, _ := io.ReadAll(r.Body)
			var parsed struct {
				Metadata struct {
					Annotations map[string]string `json:"annotations"`
				} `json:"metadata"`
			}
			if err := json.Unmarshal(body, &parsed); err != nil {
				t.Fatalf("unmarshal patch body: %v", err)
			}
			podName := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/substrate-ci/pods/")
			mu.Lock()
			patches[podName] = parsed.Metadata.Annotations[DeletionCostAnnotation]
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p, err := NewPodProtector(PodProtectorConfig{
		APIBaseURL: srv.URL,
		Namespace:  "substrate-ci",
		PoolName:   "ci-runners",
		TokenFile:  tokenPath,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewPodProtector: %v", err)
	}

	busy := map[string]struct{}{
		"worker-busy-new":     {},
		"worker-busy-already": {},
		"worker-terminating":  {},
	}
	if err := p.ProtectBusyWorkers(context.Background(), busy); err != nil {
		t.Fatalf("ProtectBusyWorkers: %v", err)
	}

	if seenSelector != "ate.dev/worker-pool=ci-runners" {
		t.Fatalf("unexpected labelSelector %q", seenSelector)
	}
	if len(patches) != 2 {
		t.Fatalf("expected exactly 2 patches (skipping unchanged and terminating), got %+v", patches)
	}
	if patches["worker-busy-new"] != "1" {
		t.Fatalf("expected worker-busy-new=1, got %q", patches["worker-busy-new"])
	}
	if patches["worker-now-idle"] != "0" {
		t.Fatalf("expected worker-now-idle=0, got %q", patches["worker-now-idle"])
	}
	for _, auth := range seenAuth {
		if auth != "Bearer tok-v1" {
			t.Fatalf("expected Bearer tok-v1, got %q", auth)
		}
	}

	// Verify rotated token is picked up on subsequent pass.
	if err := os.WriteFile(tokenPath, []byte("tok-v2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	seenAuth = nil
	mu.Unlock()
	if err := p.ProtectBusyWorkers(context.Background(), nil); err != nil {
		t.Fatalf("second ProtectBusyWorkers: %v", err)
	}
	if len(seenAuth) == 0 || seenAuth[0] != "Bearer tok-v2" {
		t.Fatalf("expected rotated Bearer tok-v2, got %+v", seenAuth)
	}
}

func TestPodProtectorContinuesPastSinglePatchFailureAndIgnoresNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			resp := podList{
				Items: []podItem{
					{Metadata: podMetadata{Name: "pod-fail"}},
					{Metadata: podMetadata{Name: "pod-gone"}},
					{Metadata: podMetadata{Name: "pod-ok"}},
				},
			}
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/pod-fail"):
			http.Error(w, "conflict", http.StatusConflict)
		case strings.HasSuffix(r.URL.Path, "/pod-gone"):
			http.NotFound(w, r)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	p, err := NewPodProtector(PodProtectorConfig{
		APIBaseURL: srv.URL,
		Namespace:  "ns",
		PoolName:   "pool",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewPodProtector: %v", err)
	}

	err = p.ProtectBusyWorkers(context.Background(), map[string]struct{}{
		"pod-fail": {},
		"pod-gone": {},
		"pod-ok":   {},
	})
	if err == nil || !strings.Contains(err.Error(), "pod-fail") {
		t.Fatalf("expected error mentioning pod-fail only, got %v", err)
	}
	if strings.Contains(err.Error(), "pod-gone") || strings.Contains(err.Error(), "pod-ok") {
		t.Fatalf("unexpected error for pod-gone or pod-ok: %v", err)
	}
}

// fakePodAPI is a minimal Kubernetes pods API: list, get, and merge-patch of annotations
// with resourceVersion preconditions.
type fakePodAPI struct {
	t           *testing.T
	mu          sync.Mutex
	pods        map[string]*podItem
	patches     int
	beforePatch func(pod *podItem) // runs once, to simulate a concurrent writer
}

func newFakePodAPI(t *testing.T, pods map[string]map[string]string) (*fakePodAPI, *httptest.Server) {
	t.Helper()
	f := &fakePodAPI{t: t, pods: map[string]*podItem{}}
	for name, ann := range pods {
		if ann == nil {
			ann = map[string]string{}
		}
		f.pods[name] = &podItem{Metadata: podMetadata{Name: name, ResourceVersion: "1", Annotations: ann}}
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakePodAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/ns/pods"), "/")
	if name == "" {
		var list podList
		for _, pod := range f.pods {
			list.Items = append(list.Items, *pod)
		}
		_ = json.NewEncoder(w).Encode(list)
		return
	}
	pod := f.pods[name]
	if pod == nil {
		http.NotFound(w, r)
		return
	}
	if r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(pod)
		return
	}
	var patch struct {
		Metadata struct {
			ResourceVersion string             `json:"resourceVersion"`
			Annotations     map[string]*string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
		f.t.Errorf("decode patch: %v", err)
	}
	if f.beforePatch != nil {
		f.beforePatch(pod)
		f.beforePatch = nil
	}
	if patch.Metadata.ResourceVersion != pod.Metadata.ResourceVersion {
		http.Error(w, "the object has been modified", http.StatusConflict)
		return
	}
	f.patches++
	pod.Metadata.ResourceVersion += "1"
	for k, v := range patch.Metadata.Annotations {
		if v == nil {
			delete(pod.Metadata.Annotations, k)
		} else {
			pod.Metadata.Annotations[k] = *v
		}
	}
}

func (f *fakePodAPI) takePatches() int {
	n := f.patches
	f.patches = 0
	return n
}

func (f *fakePodAPI) wantPod(name, cost string, leaseOwners ...string) {
	f.t.Helper()
	ann := f.pods[name].Metadata.Annotations
	if ann[DeletionCostAnnotation] != cost {
		f.t.Errorf("%s: pod-deletion-cost = %q, want %q (annotations %v)", name, ann[DeletionCostAnnotation], cost, ann)
	}
	leases := 0
	for k := range ann {
		if strings.HasPrefix(k, BusyLeaseAnnotationPrefix) {
			leases++
		}
	}
	if leases != len(leaseOwners) {
		f.t.Errorf("%s: got %d leases, want owners %v (annotations %v)", name, leases, leaseOwners, ann)
	}
	for _, owner := range leaseOwners {
		if ann[BusyLeaseAnnotationPrefix+owner] == "" {
			f.t.Errorf("%s: missing lease of %s (annotations %v)", name, owner, ann)
		}
	}
}

type testClock struct{ t time.Time }

func (c *testClock) now() time.Time          { return c.t }
func (c *testClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestProtector(t *testing.T, srv *httptest.Server, owner string, clock *testClock) *PodProtector {
	t.Helper()
	p, err := NewPodProtector(PodProtectorConfig{
		APIBaseURL: srv.URL,
		Namespace:  "ns",
		PoolName:   "pool",
		Owner:      owner,
		LeaseTTL:   90 * time.Second,
		HTTPClient: srv.Client(),
		Now:        clock.now,
	})
	if err != nil {
		t.Fatalf("NewPodProtector: %v", err)
	}
	return p
}

func protect(t *testing.T, p *PodProtector, busy ...string) {
	t.Helper()
	set := map[string]struct{}{}
	for _, name := range busy {
		set[name] = struct{}{}
	}
	if err := p.ProtectBusyWorkers(t.Context(), set); err != nil {
		t.Fatalf("ProtectBusyWorkers(%v): %v", busy, err)
	}
}

func TestPodProtectorSiblingControllersShareOnePool(t *testing.T) {
	api, srv := newFakePodAPI(t, map[string]map[string]string{"w1": nil, "w2": nil, "w3": nil})
	clock := &testClock{t: time.Unix(1_800_000_000, 0)}
	a := newTestProtector(t, srv, "repo-a", clock)
	b := newTestProtector(t, srv, "repo-b", clock)

	// Each controller sees only its own actors; w2 runs jobs of both.
	for range 3 {
		protect(t, a, "w1", "w2")
		api.wantPod("w1", "1", "repo-a")
		protect(t, b, "w2")
		api.wantPod("w1", "1", "repo-a")
		api.wantPod("w2", "1", "repo-a", "repo-b")
		api.wantPod("w3", "0")
		clock.advance(30 * time.Second)
	}

	// The job of repo-a on w2 ends: the lease of repo-b keeps the pod protected.
	protect(t, a, "w1")
	api.wantPod("w2", "1", "repo-b")
	protect(t, b)
	api.wantPod("w1", "1", "repo-a")
	api.wantPod("w2", "0")
}

func TestPodProtectorExpiredAndInvalidLeasesSelfHeal(t *testing.T) {
	clock := &testClock{t: time.Unix(1_800_000_000, 0)}
	api, srv := newFakePodAPI(t, map[string]map[string]string{
		"garbage": {DeletionCostAnnotation: "1", BusyLeaseAnnotationPrefix + "x": "soon", "keep": "me"},
		"dead":    nil,
	})
	a := newTestProtector(t, srv, "repo-a", clock)
	b := newTestProtector(t, srv, "repo-b", clock)

	protect(t, b, "dead") // repo-b is uninstalled after this pass
	protect(t, a)
	api.wantPod("garbage", "0")
	if api.pods["garbage"].Metadata.Annotations["keep"] != "me" {
		t.Error("unrelated annotations must be preserved")
	}
	api.wantPod("dead", "1", "repo-b")

	clock.advance(89 * time.Second)
	protect(t, a)
	api.wantPod("dead", "1", "repo-b")
	clock.advance(time.Second)
	protect(t, a)
	api.wantPod("dead", "0")
}

func TestPodProtectorSteadyStateAvoidsPatches(t *testing.T) {
	api, srv := newFakePodAPI(t, map[string]map[string]string{"busy": nil, "idle": nil})
	clock := &testClock{t: time.Unix(1_800_000_000, 0)}
	a := newTestProtector(t, srv, "repo-a", clock)

	protect(t, a, "busy")
	if n := api.takePatches(); n != 2 {
		t.Fatalf("first pass: got %d patches, want 2", n)
	}
	// 60s and then 45s remain: only the second is within half of the 90s TTL.
	for _, step := range []struct {
		advance time.Duration
		want    int
	}{{30 * time.Second, 0}, {15 * time.Second, 1}, {30 * time.Second, 0}, {0, 0}} {
		clock.advance(step.advance)
		protect(t, a, "busy")
		if n := api.takePatches(); n != step.want {
			t.Fatalf("after %s: got %d patches, want %d", step.advance, n, step.want)
		}
	}
	// Another writer reset the cost: repair it although the lease is fresh.
	api.pods["busy"].Metadata.Annotations[DeletionCostAnnotation] = "0"
	protect(t, a, "busy")
	api.wantPod("busy", "1", "repo-a")
}

func TestPodProtectorRereadsPodAfterConcurrentSiblingWrite(t *testing.T) {
	clock := &testClock{t: time.Unix(1_800_000_000, 0)}
	fresh := strconv.FormatInt(clock.t.Add(90*time.Second).Unix(), 10)
	api, srv := newFakePodAPI(t, map[string]map[string]string{
		"w1": {DeletionCostAnnotation: "1", BusyLeaseAnnotationPrefix + "repo-a": fresh},
	})
	// repo-b writes its lease after repo-a listed the pods and before repo-a patches.
	api.beforePatch = func(pod *podItem) {
		pod.Metadata.ResourceVersion = "2"
		pod.Metadata.Annotations[BusyLeaseAnnotationPrefix+"repo-b"] = fresh
	}
	protect(t, newTestProtector(t, srv, "repo-a", clock))
	api.wantPod("w1", "1", "repo-b")
}

func TestPodProtectorLeaseOwnerKey(t *testing.T) {
	long := strings.Repeat("a", 70)
	valid := regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`)
	seen := map[string]string{}
	for owner, want := range map[string]string{
		"repo-a":        "repo-a",
		"repo_a":        "",
		"Repo-A":        "",
		" My_Org/Repo ": "",
		"--x.y--":       "",
		"":              "pool",
		"___":           "pool",
		long + "1":      "",
		long + "2":      "",
	} {
		p, err := NewPodProtector(PodProtectorConfig{Namespace: "ns", PoolName: "pool", Owner: owner, HTTPClient: http.DefaultClient})
		if err != nil {
			t.Fatalf("owner %q: %v", owner, err)
		}
		got := strings.TrimPrefix(p.leaseKey, BusyLeaseAnnotationPrefix)
		_, namePart, _ := strings.Cut(p.leaseKey, "/")
		if (want != "" && got != want) || len(namePart) > 63 || !valid.MatchString(got) {
			t.Errorf("owner %q: got key suffix %q, want %q", owner, got, want)
		}
		if owner != "" && owner != "___" {
			if prev, dup := seen[got]; dup {
				t.Errorf("distinct owners %q and %q collided on key suffix %q", prev, owner, got)
			}
			seen[got] = owner
		}
	}
	if _, err := NewPodProtector(PodProtectorConfig{Namespace: "ns", PoolName: "_", HTTPClient: http.DefaultClient}); err == nil {
		t.Error("expected an error when neither owner nor pool name is usable")
	}
}

func TestPodProtectorCustomLeasePrefix(t *testing.T) {
	const prefix = "workers.example.org/CI_busy-"
	now := time.Unix(1_800_000_000, 0)
	p, err := NewPodProtector(PodProtectorConfig{
		Namespace: "ns", PoolName: "pool", Owner: "runner",
		LeaseAnnotationPrefix: prefix, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	fresh := strconv.FormatInt(now.Add(defaultLeaseTTL).Unix(), 10)
	if got := p.annotationChanges(nil, true); got[prefix+"runner"] != fresh {
		t.Fatalf("custom lease not renewed: %v", got)
	}
	changes := p.annotationChanges(map[string]string{
		prefix + "sibling":                      fresh,
		prefix + "expired":                      "0",
		BusyLeaseAnnotationPrefix + "unrelated": "0",
	}, false)
	if v, ok := changes[prefix+"expired"]; !ok || v != nil || changes[DeletionCostAnnotation] != "1" || len(changes) != 2 {
		t.Fatalf("expected only expired custom lease removal and sibling protection: %v", changes)
	}
}

func TestPodProtectorLeasePrefixValidation(t *testing.T) {
	cfg := PodProtectorConfig{Namespace: "ns", PoolName: "pool", Owner: strings.Repeat("x", 70)}
	for _, prefix := range []string{
		"busy-", "/busy-", "example.org/", "example.org/-bad", "example.org/a/b",
		"example.org/bad!", "Bad.domain/busy-", "a..b/busy-", "example.org/" + strings.Repeat("a", 56),
	} {
		cfg.LeaseAnnotationPrefix = prefix
		if _, err := NewPodProtector(cfg); err == nil {
			t.Errorf("accepted invalid prefix %q", prefix)
		}
	}
	for _, n := range []int{1, 30, 55} {
		cfg.LeaseAnnotationPrefix = "example.org/" + strings.Repeat("a", n)
		p, err := NewPodProtector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, name, _ := strings.Cut(p.leaseKey, "/")
		if len(name) != 63 || !strings.HasPrefix(p.leaseKey, cfg.LeaseAnnotationPrefix) {
			t.Errorf("unexpected lease key %q", p.leaseKey)
		}
	}
}
