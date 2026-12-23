package k8s

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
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
					{Metadata: podMetadata{Name: "worker-busy-already", Annotations: map[string]string{DeletionCostAnnotation: "1"}}},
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
