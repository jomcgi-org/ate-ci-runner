package tagrefresh

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestParsePreflightCheck(t *testing.T) {
	chk, err := ParsePreflightCheck(`ate-free=21474836480:min(node_filesystem_avail_bytes{mountpoint="/var/lib/ate",fstype=~"ext4|xfs"})`)
	if err != nil {
		t.Fatalf("ParsePreflightCheck: %v", err)
	}
	if chk.Name != "ate-free" {
		t.Fatalf("unexpected name %q", chk.Name)
	}
	if chk.MinValue != 21474836480 {
		t.Fatalf("unexpected min value %v", chk.MinValue)
	}
	if chk.Query != `min(node_filesystem_avail_bytes{mountpoint="/var/lib/ate",fstype=~"ext4|xfs"})` {
		t.Fatalf("unexpected query %q", chk.Query)
	}

	for _, bad := range []string{
		"",
		"noequals",
		"=10:up",
		"name=10",
		"name=notanumber:up",
		"name=NaN:up",
		"name=Inf:up",
		"name=10:",
	} {
		if _, err := ParsePreflightCheck(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestReconcilerPreflightGuards(t *testing.T) {
	baseTime := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		statusCode     int
		body           string
		minValue       float64
		wantSkipped    bool
		wantActors     int
		wantReasonPart string
	}{
		{
			name:       "vector above threshold allows refresh",
			statusCode: http.StatusOK,
			body:       `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"node":"a"},"value":[1700000000,"25000000000"]}]}}`,
			minValue:   20000000000,
			wantActors: 1, // maint actor (SkipVerify=true)
		},
		{
			name:       "scalar above threshold allows refresh",
			statusCode: http.StatusOK,
			body:       `{"status":"success","data":{"resultType":"scalar","result":[1700000000,"0.25"]}}`,
			minValue:   0.15,
			wantActors: 1,
		},
		{
			name:           "vector below threshold skips without creating actor",
			statusCode:     http.StatusOK,
			body:           `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"node":"a"},"value":[1700000000,"10000000000"]}]}}`,
			minValue:       20000000000,
			wantSkipped:    true,
			wantActors:     0,
			wantReasonPart: "below minimum",
		},
		{
			name:           "empty vector fails closed without creating actor",
			statusCode:     http.StatusOK,
			body:           `{"status":"success","data":{"resultType":"vector","result":[]}}`,
			minValue:       1,
			wantSkipped:    true,
			wantActors:     0,
			wantReasonPart: "returned no series",
		},
		{
			name:           "prometheus HTTP 503 fails closed without creating actor",
			statusCode:     http.StatusServiceUnavailable,
			body:           `service unavailable`,
			minValue:       1,
			wantSkipped:    true,
			wantActors:     0,
			wantReasonPart: "HTTP 503",
		},
		{
			name:           "prometheus query error fails closed without creating actor",
			statusCode:     http.StatusOK,
			body:           `{"status":"error","errorType":"bad_data","error":"parse error"}`,
			minValue:       1,
			wantSkipped:    true,
			wantActors:     0,
			wantReasonPart: "parse error",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeControl()
			fake.templates = append(fake.templates, readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime))
			conn := startFakeControl(t, fake)

			promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/query" {
					http.NotFound(w, r)
					return
				}
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(promSrv.Close)

			routerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/warm":
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(`{"ok":true,"status":"running"}`))
				case "/warm/status":
					_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(routerSrv.Close)

			cfg := DefaultConfig()
			cfg.Atespace = "bazel-rbe"
			cfg.TemplatePrefix = "ci-runner-gs-"
			cfg.TagPrefix = "ci-runner-t-"
			cfg.Revision = "abcdef0123456789abcdef0123456789abcdef01"
			cfg.SkipVerify = true
			cfg.AllowInsecure = true
			cfg.PollInterval = time.Millisecond
			cfg.PreflightPromURL = promSrv.URL
			cfg.PreflightTimeout = 2 * time.Second
			cfg.PreflightChecks = []PreflightCheck{
				{Name: "ate-free", Query: `min(node_filesystem_avail_bytes{mountpoint="/var/lib/ate"})`, MinValue: tc.minValue},
			}

			rec, err := New(cfg, conn, routerSrv.URL, nil, nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			res, err := rec.Run(context.Background())
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if res.Skipped != tc.wantSkipped {
				t.Fatalf("Skipped=%v want %v (reason=%q)", res.Skipped, tc.wantSkipped, res.SkipReason)
			}
			if tc.wantReasonPart != "" && !strings.Contains(res.SkipReason, tc.wantReasonPart) {
				t.Fatalf("SkipReason=%q want substring %q", res.SkipReason, tc.wantReasonPart)
			}
			if got := len(fake.createdActors); got != tc.wantActors {
				t.Fatalf("createdActors=%d want %d", got, tc.wantActors)
			}
		})
	}
}
