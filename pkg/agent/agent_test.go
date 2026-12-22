package agent

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

func TestAgentHealthzAndSingleUseDispatch(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-runner.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	exited := make(chan int, 1)
	cfg := DefaultConfig()
	cfg.DefaultWorkDir = filepath.Join("/tmp", "ate-ci-runner-test-work")
	t.Cleanup(func() { _ = os.RemoveAll(cfg.DefaultWorkDir) })
	srv := New(cfg, nil)
	srv.exitFn = func(code int) { exited <- code }

	// 1. /healthz returns 200
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("healthz status = %d", rr.Code)
	}

	// 2. First /dispatch starts runner and returns 202
	body, _ := json.Marshal(provider.Bootstrap{
		RunnerName: "ci-runner-test1",
		Command:    []string{script},
		WorkDir:    cfg.DefaultWorkDir,
	})
	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/dispatch", bytes.NewReader(body)))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("dispatch status = %d, body = %s", rr.Code, rr.Body.String())
	}

	// 3. Second /dispatch is rejected with 409 Conflict
	rr2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr2, httptest.NewRequest(http.MethodPost, "/dispatch", bytes.NewReader(body)))
	if rr2.Code != http.StatusConflict {
		t.Fatalf("expected 409 on second dispatch, got %d", rr2.Code)
	}

	select {
	case code := <-exited:
		if code != 0 {
			t.Fatalf("expected exit 0, got %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runner exit callback")
	}
}

func TestAgentRejectsWorkDirOutsideTmp(t *testing.T) {
	srv := New(DefaultConfig(), nil)
	body, _ := json.Marshal(provider.Bootstrap{
		RunnerName: "ci-runner-bad",
		Command:    []string{"/bin/true"},
		WorkDir:    "/etc/escape",
	})
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/dispatch", bytes.NewReader(body)))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-/tmp work_dir, got %d", rr.Code)
	}
}

func TestAgentRunJITValidation(t *testing.T) {
	srv := New(DefaultConfig(), nil)
	badPayload := `{"jit_config":"not-base64!!!"}`
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/run-jit", bytes.NewBufferString(badPayload)))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid base64 jit_config, got %d", rr.Code)
	}

	goodJIT := base64.StdEncoding.EncodeToString([]byte(`{"runner":"ok"}`))
	cfg := DefaultConfig()
	cfg.RunnerBinary = filepath.Join(t.TempDir(), "missing-runner")
	srv2 := New(cfg, nil)
	okPayload := `{"jit_config":"` + goodJIT + `","runner_name":"ci-runner-1"}`
	rr2 := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(rr2, httptest.NewRequest(http.MethodPost, "/run-jit", bytes.NewBufferString(okPayload)))
	if rr2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when runner binary missing, got %d", rr2.Code)
	}
}
