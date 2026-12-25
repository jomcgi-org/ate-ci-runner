package trigger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jomcgi-org/ate-ci-runner/pkg/k8s"
)

func TestValidateLoopbackAddr(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:8080", "127.0.0.2:1", "[::1]:8080"} {
		if err := ValidateLoopbackAddr(addr); err != nil {
			t.Errorf("%q rejected: %v", addr, err)
		}
	}
	for _, addr := range []string{
		"", ":8080", "0.0.0.0:8080", "[::]:8080", "10.0.0.1:8080", "[fd00::1]:8080",
		"localhost:8080", "*:8080", "127.0.0.1", "127.0.0.1:", "127.0.0.1:0", "127.0.0.1:http", "127.0.0.1:70000",
	} {
		if err := ValidateLoopbackAddr(addr); err == nil {
			t.Errorf("%q accepted", addr)
		}
	}
}

type fakeRunner struct {
	calls []string
	job   string
	err   error
}

func (f *fakeRunner) Run(_ context.Context, cronJobName string) (string, error) {
	f.calls = append(f.calls, cronJobName)
	return f.job, f.err
}

func TestHandler(t *testing.T) {
	both := Config{TagRefreshCronJob: "ci-tag-refresh", SeedRefreshCronJob: "ci-refresh"}
	tests := []struct {
		name, method, target string
		cfg                  Config
		header               map[string]string
		runErr               error
		wantCode             int
		wantBody             map[string]string // nil = not checked
		wantCall             string
	}{
		{name: "healthz", method: "GET", target: "/healthz", cfg: both, wantCode: 200, wantBody: map[string]string{"status": "ok"}},
		{name: "tag refresh ignores query", method: "POST", target: "/trigger/tag-refresh?cronjob=evil", cfg: both, wantCode: 201,
			wantBody: map[string]string{"cronjob": "ci-tag-refresh", "job": "job-1"}, wantCall: "ci-tag-refresh"},
		{name: "seed refresh", method: "POST", target: "/trigger/seed-refresh", cfg: both, wantCode: 201,
			wantBody: map[string]string{"cronjob": "ci-refresh", "job": "job-1"}, wantCall: "ci-refresh"},
		{name: "active job", method: "POST", target: "/trigger/tag-refresh", cfg: both, runErr: fmt.Errorf("wrapped: %w", &k8s.ActiveJobError{JobName: "job-0"}), wantCode: 409,
			wantBody: map[string]string{"error": "job already active", "cronjob": "ci-tag-refresh", "active_job": "job-0"}, wantCall: "ci-tag-refresh"},
		{name: "missing cronjob", method: "POST", target: "/trigger/tag-refresh", cfg: both, runErr: k8s.ErrCronJobNotFound, wantCode: 404, wantCall: "ci-tag-refresh"},
		{name: "api failure", method: "POST", target: "/trigger/tag-refresh", cfg: both, runErr: errors.New("boom"), wantCode: 502, wantCall: "ci-tag-refresh"},
		{name: "unconfigured target", method: "POST", target: "/trigger/seed-refresh", cfg: Config{TagRefreshCronJob: "ci-tag-refresh"}, wantCode: 404},
		{name: "unknown target", method: "POST", target: "/trigger/other", cfg: both, wantCode: 404},
		{name: "unknown path", method: "GET", target: "/metrics", cfg: both, wantCode: 404},
		{name: "wrong method", method: "GET", target: "/trigger/tag-refresh", cfg: both, wantCode: 405},
		{name: "wrong method on unconfigured target", method: "DELETE", target: "/trigger/seed-refresh", cfg: Config{TagRefreshCronJob: "x"}, wantCode: 405},
		{name: "cross-origin browser request", method: "POST", target: "/trigger/tag-refresh", cfg: both, header: map[string]string{"Origin": "https://evil.example"}, wantCode: 403},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runner := &fakeRunner{job: "job-1", err: tc.runErr}
			// A body larger than the drain cap must neither be parsed nor rejected.
			req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(strings.Repeat("x", 2*maxDrainBytes)))
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			rr := httptest.NewRecorder()
			NewHandler(tc.cfg, runner, nil).ServeHTTP(rr, req)
			if rr.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d: %s", rr.Code, tc.wantCode, rr.Body)
			}
			if tc.wantCode == http.StatusMethodNotAllowed && rr.Header().Get("Allow") != http.MethodPost {
				t.Errorf("Allow = %q", rr.Header().Get("Allow"))
			}
			if tc.wantBody != nil {
				var got map[string]string
				if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil || !maps.Equal(got, tc.wantBody) {
					t.Errorf("body = %v (%v), want %v", got, err, tc.wantBody)
				}
			}
			if got := strings.Join(runner.calls, ","); got != tc.wantCall {
				t.Errorf("runner calls = %q, want %q", got, tc.wantCall)
			}
		})
	}
}
