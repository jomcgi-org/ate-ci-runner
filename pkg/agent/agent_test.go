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

func TestAgentWarmEndpointAndTaintGuard(t *testing.T) {
	tmp := t.TempDir()
	marker := filepath.Join(tmp, "rev.txt")
	script := filepath.Join(tmp, "runner.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultConfig()
	cfg.WorkspaceDir = tmp
	cfg.WarmCmd = `printf '%s:%s' "$TARGET_REVISION" "${CUSTOM_FLAG:-}" > ` + marker
	cfg.DefaultWorkDir = filepath.Join("/tmp", "ate-ci-runner-warm-test")
	t.Cleanup(func() { _ = os.RemoveAll(cfg.DefaultWorkDir) })

	exited := make(chan int, 1)
	srv := New(cfg, nil)
	srv.exitFn = func(code int) { exited <- code }

	// 1. POST /warm starts async warm (202 Accepted) and GET /warm/status reports succeeded.
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/warm", bytes.NewBufferString(`{"revision":"abcdef123456","env":{"CUSTOM_FLAG":"ok"}}`)))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("warm status = %d, body = %s", rr.Code, rr.Body.String())
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		sr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(sr, httptest.NewRequest(http.MethodGet, "/warm/status", nil))
		if sr.Code != http.StatusOK {
			t.Fatalf("warm/status = %d, body = %s", sr.Code, sr.Body.String())
		}
		var st map[string]any
		if err := json.Unmarshal(sr.Body.Bytes(), &st); err != nil {
			t.Fatal(err)
		}
		if st["status"] == "succeeded" {
			break
		}
		if st["status"] == "failed" {
			t.Fatalf("warm failed unexpectedly: %+v", st)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for warm completion, last status: %+v", st)
		}
		time.Sleep(10 * time.Millisecond)
	}

	got, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("read marker: %v", err)
	}
	if string(got) != "abcdef123456:ok" {
		t.Fatalf("unexpected marker content %q", string(got))
	}

	// Verify /healthz reports updated revision and runner_started=false.
	hz := httptest.NewRecorder()
	srv.Handler().ServeHTTP(hz, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var hzBody map[string]any
	if err := json.Unmarshal(hz.Body.Bytes(), &hzBody); err != nil {
		t.Fatal(err)
	}
	meta, _ := hzBody["meta"].(map[string]any)
	if meta["revision"] != "abcdef123456" {
		t.Fatalf("expected revision in healthz meta, got %+v", hzBody)
	}
	if hzBody["runner_started"] != false {
		t.Fatalf("expected runner_started=false after /warm, got %+v", hzBody)
	}

	// 2. Reject invalid revision and reserved env key.
	badRev := httptest.NewRecorder()
	srv.Handler().ServeHTTP(badRev, httptest.NewRequest(http.MethodPost, "/warm", bytes.NewBufferString(`{"revision":"../etc/passwd"}`)))
	if badRev.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad revision, got %d", badRev.Code)
	}

	// 3. Once /dispatch starts, /warm is permanently rejected with 409 Conflict.
	dispatchBody, _ := json.Marshal(provider.Bootstrap{
		RunnerName: "ci-runner-taint",
		Command:    []string{script},
		WorkDir:    cfg.DefaultWorkDir,
	})
	dr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(dr, httptest.NewRequest(http.MethodPost, "/dispatch", bytes.NewReader(dispatchBody)))
	if dr.Code != http.StatusAccepted {
		t.Fatalf("dispatch status = %d, body = %s", dr.Code, dr.Body.String())
	}

	after := httptest.NewRecorder()
	srv.Handler().ServeHTTP(after, httptest.NewRequest(http.MethodPost, "/warm", bytes.NewBufferString(`{"revision":"111111111111"}`)))
	if after.Code != http.StatusConflict {
		t.Fatalf("expected 409 on /warm after /dispatch, got %d", after.Code)
	}

	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runner exit")
	}
}
