package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunTriggerRejectsBadFlags(t *testing.T) {
	const ns, job = "--namespace=ci", "--tag-refresh-cronjob=x"
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{ns, job, "--addr=0.0.0.0:8080"}, "--addr"},
		{[]string{ns, job, "--addr=:8080"}, "--addr"},
		{[]string{ns, job, "--addr=localhost:8080"}, "--addr"},
		{[]string{ns, job, "--addr=127.0.0.1:0"}, "--addr"},
		{[]string{"--check", "--addr=10.0.0.1:8080"}, "--addr"},
		{[]string{job}, "--namespace"},
		{[]string{ns}, "--tag-refresh-cronjob"},
		{[]string{ns, job, "--k8s-ca-file=/missing"}, "/missing"},
	} {
		err := runTrigger(t.Context(), tc.args, slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("runTrigger(%v) = %v, want an error with %q", tc.args, err, tc.want)
		}
	}
}

func TestTriggerCheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/healthz" {
			t.Errorf("unexpected probe %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	addr := srv.Listener.Addr().String()
	check := func() error {
		return runTrigger(t.Context(), []string{"--check", "--addr=" + addr}, slog.New(slog.DiscardHandler))
	}
	if err := check(); err != nil {
		t.Fatalf("healthy server: %v", err)
	}
	for _, status = range []int{http.StatusNoContent, http.StatusServiceUnavailable} {
		if err := check(); err == nil {
			t.Errorf("expected HTTP %d to fail the check", status)
		}
	}
	srv.Close()
	if err := check(); err == nil {
		t.Error("expected a closed port to fail the check")
	}
}

func TestRunTriggerServesUntilStopped(t *testing.T) {
	created := false
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Header.Get("Authorization") != "Bearer tok":
			w.WriteHeader(http.StatusUnauthorized)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/batch/v1/namespaces/ci/cronjobs/tags":
			_, _ = io.WriteString(w, `{"metadata":{"name":"tags","uid":"u"},"spec":{"jobTemplate":{"spec":{}}}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/batch/v1/namespaces/ci/jobs":
			_, _ = io.WriteString(w, `{"items":[]}`)
		case r.Method == http.MethodPost && r.URL.Path == "/apis/batch/v1/namespaces/ci/jobs":
			created = true
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"metadata":{"name":"tags-manual"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	logger := slog.New(slog.DiscardHandler)
	done := make(chan error, 1)
	go func() {
		done <- runTrigger(ctx, []string{"--addr=" + addr, "--namespace=ci", "--tag-refresh-cronjob=tags",
			"--k8s-api-url=" + api.URL, "--k8s-token-file=" + token, "--k8s-ca-file="}, logger)
	}()
	for deadline := time.Now().Add(10 * time.Second); runTrigger(ctx, []string{"--check", "--addr=" + addr}, logger) != nil; {
		if time.Now().After(deadline) {
			t.Fatal("the trigger did not become healthy")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for path, want := range map[string]int{"/trigger/tag-refresh": http.StatusCreated, "/trigger/seed-refresh": http.StatusNotFound} {
		resp, err := http.Post("http://"+addr+path, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("POST %s = %d, want %d", path, resp.StatusCode, want)
		}
	}
	if !created {
		t.Error("no Job was created")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("a requested stop must not be an error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the trigger did not stop")
	}
}
