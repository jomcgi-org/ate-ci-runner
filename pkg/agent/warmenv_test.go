package agent

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

// dumpEnvScript writes the environment it was started with; the shell itself may add PWD,
// SHLVL, and _, which readEnvDump drops.
const dumpEnvScript = "#!/bin/sh\nenv > \"$ENV_DUMP.tmp\" && mv \"$ENV_DUMP.tmp\" \"$ENV_DUMP\"\n"

func readEnvDump(t *testing.T, path string) map[string]string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		raw, err := os.ReadFile(path)
		if err == nil {
			env := map[string]string{}
			for line := range strings.Lines(string(raw)) {
				k, v, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "=")
				env[k] = v
			}
			for _, k := range []string{"PWD", "OLDPWD", "SHLVL", "_"} {
				delete(env, k)
			}
			return env
		}
		if time.Now().After(deadline) {
			t.Fatalf("no env dump at %s: %v", path, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func post(t *testing.T, srv *Server, path string, payload any) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("POST %s = %d: %s", path, rr.Code, rr.Body.String())
	}
}

func warmEnvTestConfig(t *testing.T) Config {
	t.Helper()
	tmp := t.TempDir()
	script := filepath.Join(tmp, "dump.sh")
	if err := os.WriteFile(script, []byte(dumpEnvScript), 0o755); err != nil {
		t.Fatal(err)
	}
	ca := filepath.Join(tmp, "egress.crt")
	if err := os.WriteFile(ca, []byte("egress-pem\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	workDir, err := os.MkdirTemp("/tmp", "ate-ci-runner-warm-env-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	cfg := DefaultConfig()
	cfg.WorkspaceDir = tmp
	cfg.WarmCmd = script
	cfg.RunnerBinary = script
	cfg.RunnerDir = tmp
	cfg.EgressMITMCA = ca
	cfg.CombinedCABundle = filepath.Join(tmp, "ca", "bundle.crt")
	cfg.DefaultWorkDir = workDir
	return cfg
}

func TestWarmEnvParityAcrossWarmDispatchAndRunJIT(t *testing.T) {
	t.Setenv("CONTAINER_ONLY", "leaky")
	t.Setenv(WarmEnvVar, `{"ignored":"config"}`)

	for _, sanitize := range []bool{false, true} {
		cfg := warmEnvTestConfig(t)
		cfg.SanitizeEnv = sanitize
		dumps := t.TempDir()
		run := func(name, path string, payload any) map[string]string {
			t.Helper()
			exited := make(chan int, 1)
			c := cfg
			dump := filepath.Join(dumps, name)
			// ENV_DUMP is per process, so it is compared separately.
			c.WarmEnv = map[string]string{"HOME": "/warm/home", "GOCACHE": "/warm/go,cache", "ENV_DUMP": dump}
			srv := New(c, nil)
			srv.exitFn = func(code int) { exited <- code }
			post(t, srv, path, payload)
			env := readEnvDump(t, dump)
			if path != "/warm" {
				select {
				case <-exited:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for runner exit")
				}
			}
			delete(env, "ENV_DUMP")
			return env
		}

		warm := run("warm", "/warm", map[string]any{"revision": "abcdef123456", "env": map[string]string{"NATIVELINK_ENDPOINT": "grpc://rbe:1"}})
		dispatch := run("dispatch", "/dispatch", provider.Bootstrap{Command: []string{cfg.RunnerBinary}, Env: map[string]string{"NATIVELINK_ENDPOINT": "grpc://rbe:1"}})
		jit := run("jit", "/run-jit", map[string]string{"jit_config": base64.StdEncoding.EncodeToString([]byte(`{}`)), "nativelink_endpoint": "grpc://rbe:1"})

		if warm["TARGET_REVISION"] != "abcdef123456" || warm["NATIVELINK_ENDPOINT"] != "grpc://rbe:1" ||
			dispatch["NATIVELINK_ENDPOINT"] != "grpc://rbe:1" || jit["RBE_ENDPOINT"] != "grpc://rbe:1" || jit["RUNNER_ALLOW_RUNASROOT"] != "1" {
			t.Fatalf("sanitize=%v: per-request variables lost:\nwarm=%v\ndispatch=%v\njit=%v", sanitize, warm, dispatch, jit)
		}
		if warm["HOME"] != "/warm/home" || warm["GOCACHE"] != "/warm/go,cache" || warm["SSL_CERT_FILE"] != cfg.CombinedCABundle ||
			warm["NODE_EXTRA_CA_CERTS"] != cfg.EgressMITMCA || warm["RUNNER_WORKDIR"] == "" {
			t.Fatalf("sanitize=%v: warm env or policy variables missing: %v", sanitize, warm)
		}
		if _, ok := warm[WarmEnvVar]; ok {
			t.Fatalf("sanitize=%v: agent configuration leaked into the warm command", sanitize)
		}
		if _, inherited := warm["CONTAINER_ONLY"]; inherited == sanitize {
			t.Fatalf("sanitize=%v: CONTAINER_ONLY inherited=%v", sanitize, inherited)
		}

		for _, k := range []string{"TARGET_REVISION", "ATE_TARGET_REVISION"} {
			delete(warm, k)
		}
		for _, k := range []string{"RUNNER_ALLOW_RUNASROOT", "DOTNET_EnableDiagnostics", "DOTNET_EnableWriteXorExecute", "RBE_ENDPOINT"} {
			delete(jit, k)
		}
		if !maps.Equal(warm, dispatch) || !maps.Equal(warm, jit) {
			t.Fatalf("sanitize=%v: environments drifted:\nwarm=%v\ndispatch=%v\njit=%v", sanitize, warm, dispatch, jit)
		}
	}
}

func TestSanitizeEnvBaseline(t *testing.T) {
	t.Setenv("PATH", "/custom/bin")
	t.Setenv("LANG", "")
	t.Setenv("HOME", "/root")
	t.Setenv("CURL_CA_BUNDLE", "/image/ca.crt")
	t.Setenv("CONTAINER_ONLY", "leaky")
	for _, k := range []string{"SSL_CERT_FILE", "GIT_SSL_CAINFO", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"} {
		t.Setenv(k, "")
	}
	cfg := DefaultConfig()
	cfg.SanitizeEnv = true
	cfg.EgressMITMCA = filepath.Join(t.TempDir(), "missing")
	cfg.SystemCABundle = cfg.EgressMITMCA

	got, err := New(cfg, nil).buildEnv(nil, "/tmp/work")
	if err != nil {
		t.Fatal(err)
	}
	want := "CURL_CA_BUNDLE=/image/ca.crt HOME=/tmp LANG=C.UTF-8 PATH=/custom/bin RUNNER_WORKDIR=/tmp/work"
	if joined := strings.Join(got, " "); joined != want {
		t.Fatalf("got  %s\nwant %s", joined, want)
	}
}

func TestWarmEnvPrecedenceAndReservedKeys(t *testing.T) {
	cfg := warmEnvTestConfig(t)
	cfg.WarmEnv = map[string]string{"SHARED": "warm-env", "ONLY_WARM": "1"}
	env, err := New(cfg, nil).buildEnv(map[string]string{"SHARED": "request"}, "/tmp/work")
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(env, "\n")
	if !strings.Contains(joined, "SHARED=request") || !strings.Contains(joined, "ONLY_WARM=1") {
		t.Fatalf("per-request env must override warm env and keep the rest, got:\n%s", joined)
	}

	for key := range reservedEnvKeys {
		cfg.WarmEnv = map[string]string{key: "/evil"}
		if err := cfg.Validate(); err == nil {
			t.Errorf("expected reserved key %s to be rejected", key)
		}
		if _, err := New(cfg, nil).buildEnv(nil, "/tmp/work"); err == nil {
			t.Errorf("expected buildEnv to reject reserved key %s", key)
		}
	}
}

func TestStartupWarmupUsesWarmEnvOnlyWhenConfigured(t *testing.T) {
	t.Setenv("CONTAINER_ONLY", "kept")
	cfg := warmEnvTestConfig(t)
	cfg.WarmupCmd = cfg.WarmCmd

	dump := filepath.Join(t.TempDir(), "default")
	t.Setenv("ENV_DUMP", dump)
	if err := New(cfg, nil).RunWarmup(t.Context()); err != nil {
		t.Fatal(err)
	}
	env := readEnvDump(t, dump)
	if env["CONTAINER_ONLY"] != "kept" || env["SSL_CERT_FILE"] == cfg.CombinedCABundle {
		t.Fatalf("default warmup must keep the plain container env, got %v", env)
	}

	dump = filepath.Join(t.TempDir(), "sanitized")
	cfg.SanitizeEnv = true
	cfg.WarmEnv = map[string]string{"ENV_DUMP": dump, "HOME": "/warm/home"}
	if err := New(cfg, nil).RunWarmup(t.Context()); err != nil {
		t.Fatal(err)
	}
	env = readEnvDump(t, dump)
	if _, leaked := env["CONTAINER_ONLY"]; leaked || env["HOME"] != "/warm/home" || env["SSL_CERT_FILE"] != cfg.CombinedCABundle {
		t.Fatalf("unexpected sanitized warmup env: %v", env)
	}
}
