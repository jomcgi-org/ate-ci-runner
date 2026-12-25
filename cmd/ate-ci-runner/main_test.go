package main

import (
	"log/slog"
	"maps"
	"strings"
	"testing"
)

func TestParseEnvPairs(t *testing.T) {
	got, err := parseEnvPairs([]string{"WARMUP_CMD=bazel build --nobuild //...", "FOO=bar=baz"})
	if err != nil {
		t.Fatalf("parseEnvPairs: %v", err)
	}
	if got["WARMUP_CMD"] != "bazel build --nobuild //..." || got["FOO"] != "bar=baz" {
		t.Fatalf("unexpected env map: %+v", got)
	}
	if _, err := parseEnvPairs([]string{"INVALID"}); err == nil {
		t.Fatal("expected error for missing =")
	}
	if _, err := parseEnvPairs([]string{"=value"}); err == nil {
		t.Fatal("expected error for empty key")
	}
}

func TestParseAgentConfigWarmEnv(t *testing.T) {
	t.Setenv("AGENT_WARM_ENV", `{"HOME":"/env/home","GOFLAGS":"-a,-b"}`)
	t.Setenv("AGENT_SANITIZE_ENV", "true")
	cfg, err := parseAgentConfig([]string{"--warm-env=HOME=/flag/home", "--warm-env", "USER=ci"})
	if err != nil {
		t.Fatalf("parseAgentConfig: %v", err)
	}
	want := map[string]string{"HOME": "/flag/home", "GOFLAGS": "-a,-b", "USER": "ci"}
	if !maps.Equal(cfg.WarmEnv, want) || !cfg.SanitizeEnv {
		t.Fatalf("got warm env %v sanitize=%v, want %v sanitize=true", cfg.WarmEnv, cfg.SanitizeEnv, want)
	}
	if cfg, err = parseAgentConfig([]string{"--sanitize-env=false"}); err != nil || cfg.SanitizeEnv {
		t.Fatalf("expected flag to override AGENT_SANITIZE_ENV, got sanitize=%v err=%v", cfg.SanitizeEnv, err)
	}
}

func TestParseAgentConfigDefaultsAndRejections(t *testing.T) {
	t.Setenv("AGENT_WARM_ENV", "")
	t.Setenv("AGENT_SANITIZE_ENV", "")
	cfg, err := parseAgentConfig(nil)
	if err != nil || len(cfg.WarmEnv) != 0 || cfg.SanitizeEnv {
		t.Fatalf("expected warm env and sanitize off by default, got %+v err=%v", cfg, err)
	}
	for _, arg := range []string{"--warm-env=SSL_CERT_FILE=/evil", "--warm-env=RUNNER_WORKDIR=/x", "--warm-env=LD_PRELOAD=/x", "--warm-env=BAD-KEY=1", "--warm-env=NOVALUE"} {
		if _, err := parseAgentConfig([]string{arg}); err == nil {
			t.Errorf("expected %q to be rejected", arg)
		}
	}
	for _, raw := range []string{`{"GIT_SSL_CAINFO":"/evil"}`, `{"A":1}`, `not json`} {
		t.Setenv("AGENT_WARM_ENV", raw)
		if _, err := parseAgentConfig(nil); err == nil {
			t.Errorf("expected AGENT_WARM_ENV=%q to be rejected", raw)
		}
	}
	t.Setenv("AGENT_WARM_ENV", "")
	t.Setenv("AGENT_SANITIZE_ENV", "maybe")
	if _, err := parseAgentConfig(nil); err == nil {
		t.Error("expected invalid AGENT_SANITIZE_ENV to be rejected")
	}
}

func TestRunRefreshRejectsReservedWarmEnv(t *testing.T) {
	err := runRefresh([]string{`--env=AGENT_WARM_ENV={"SSL_CERT_FILE":"/evil"}`}, slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "SSL_CERT_FILE") {
		t.Fatalf("expected reserved warm env key to fail the refresh, got %v", err)
	}
}

func TestRunServeRejectsUnsafeTriggerConfig(t *testing.T) {
	for _, args := range [][]string{
		{"--trigger-addr=0.0.0.0:8080", "--trigger-tag-refresh-cronjob=x"},
		{"--trigger-addr=:8080", "--trigger-tag-refresh-cronjob=x"},
		{"--trigger-addr=localhost:8080", "--trigger-tag-refresh-cronjob=x"},
		{"--trigger-addr=127.0.0.1:8080"},
	} {
		err := runServe(args, slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), "--trigger-addr") {
			t.Errorf("runServe(%v): expected a --trigger-addr error, got %v", args, err)
		}
	}
}
