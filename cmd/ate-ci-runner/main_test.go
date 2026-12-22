package main

import (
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
