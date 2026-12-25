package k8s

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

const testCronJob = `{
  "metadata": {"name": "ci-tag-refresh", "uid": "cron-uid"},
  "spec": {
    "schedule": "*/5 * * * *",
    "jobTemplate": {
      "metadata": {"labels": {"tpl": "label"}, "annotations": {"tpl": "annotation"}},
      "spec": {
        "backoffLimit": 0,
        "activeDeadlineSeconds": 2100,
        "someFutureField": {"big": 9007199254740993, "op": "a<b&&c"},
        "template": {"metadata": {"labels": {"app": "ci", "component": "tag-refresh"}}, "spec": {"restartPolicy": "Never"}}
      }
    }
  }
}`

// fakeBatchAPI serves one CronJob and a list of Jobs, and records created Jobs.
type fakeBatchAPI struct {
	mu       sync.Mutex
	cronJob  string
	jobPages []string
	created  []map[string]any
	listFail bool
}

func (f *fakeBatchAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer tok" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	const base = "/apis/batch/v1/namespaces/ate-system"
	switch r.Method + " " + r.URL.Path {
	case "GET " + base + "/cronjobs/ci-tag-refresh":
		if f.cronJob == "" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, f.cronJob)
	case "GET " + base + "/jobs":
		if f.listFail {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		page := 0
		if r.URL.Query().Get("continue") != "" {
			page = 1
		}
		if page >= len(f.jobPages) {
			_, _ = io.WriteString(w, `{"items":[]}`)
			return
		}
		cont := ""
		if page+1 < len(f.jobPages) {
			cont = "next"
		}
		_, _ = io.WriteString(w, `{"metadata":{"continue":"`+cont+`"},"items":[`+f.jobPages[page]+`]}`)
	case "POST " + base + "/jobs":
		var body map[string]any
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if err := dec.Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.created = append(f.created, body)
		// The API server reports no status on a Job it has just accepted.
		f.jobPages = []string{`{"metadata":{"name":"ci-tag-refresh-manual-abcde","ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]}}`}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"metadata":{"name":"ci-tag-refresh-manual-abcde"}}`)
	default:
		http.NotFound(w, r)
	}
}

func newTestRunner(t *testing.T, api http.Handler) *CronJobRunner {
	t.Helper()
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := NewCronJobRunner(CronJobRunnerConfig{APIBaseURL: srv.URL, Namespace: "ate-system", TokenFile: tokenFile, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestCronJobRunnerCopiesJobTemplateVerbatim(t *testing.T) {
	const owned = `"ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]`
	api := &fakeBatchAPI{cronJob: testCronJob, jobPages: []string{
		`{"metadata":{"name":"done",` + owned + `},"status":{"conditions":[{"type":"Complete","status":"True"}]}},
		 {"metadata":{"name":"failed",` + owned + `},"status":{"conditions":[{"type":"Failed","status":"True"}]}},
		 {"metadata":{"name":"other","labels":{"app":"ci","component":"seed-refresh"},"ownerReferences":[{"kind":"CronJob","name":"ci-refresh"}]},"status":{"active":1}}`,
	}}
	name, err := newTestRunner(t, api).Run(t.Context(), "ci-tag-refresh")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if name != "ci-tag-refresh-manual-abcde" || len(api.created) != 1 {
		t.Fatalf("name=%q created=%d", name, len(api.created))
	}

	var cj map[string]any
	dec := json.NewDecoder(strings.NewReader(testCronJob))
	dec.UseNumber()
	if err := dec.Decode(&cj); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"generateName": "ci-tag-refresh-manual-",
			"namespace":    "ate-system",
			"labels":       map[string]any{"tpl": "label"},
			"annotations":  map[string]any{"tpl": "annotation", "cronjob.kubernetes.io/instantiate": "manual"},
			"ownerReferences": []any{map[string]any{
				"apiVersion": "batch/v1", "kind": "CronJob", "name": "ci-tag-refresh", "uid": "cron-uid", "controller": true,
			}},
		},
		"spec": cj["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"],
	}
	if !reflect.DeepEqual(api.created[0], want) {
		t.Fatalf("created job mismatch:\ngot  %v\nwant %v", api.created[0], want)
	}
}

func TestCronJobRunnerSingleFlight(t *testing.T) {
	noTplLabels := strings.Replace(testCronJob, `"labels": {"tpl": "label"}, `, "", 1)
	const finished = `{"metadata":{"name":"done","ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]},"status":{"conditions":[{"type":"Complete","status":"True"}]}}`
	tests := []struct {
		name, cronJob string
		pages         []string
	}{
		{"owned with active pods", testCronJob, []string{`{"metadata":{"name":"x","ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]},"status":{"active":1}}`}},
		{"owned without status yet", testCronJob, []string{`{"metadata":{"name":"x","ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]}}`}},
		{"failed condition but pods still active", testCronJob, []string{`{"metadata":{"name":"x","ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]},"status":{"active":1,"conditions":[{"type":"Failed","status":"True"}]}}`}},
		{"template labels without owner", testCronJob, []string{`{"metadata":{"name":"x","labels":{"tpl":"label"}},"status":{"active":1}}`}},
		{"pod template labels without owner", noTplLabels, []string{`{"metadata":{"name":"x","labels":{"app":"ci","component":"tag-refresh","extra":"1"}},"status":{"active":1}}`}},
		{"active job on second page", testCronJob, []string{finished, `{"metadata":{"name":"x","ownerReferences":[{"kind":"CronJob","name":"ci-tag-refresh"}]},"status":{"active":1}}`}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			api := &fakeBatchAPI{cronJob: tc.cronJob, jobPages: tc.pages}
			_, err := newTestRunner(t, api).Run(t.Context(), "ci-tag-refresh")
			var activeErr *ActiveJobError
			if !errors.As(err, &activeErr) || activeErr.JobName != "x" {
				t.Fatalf("expected ActiveJobError for x, got %v", err)
			}
			if len(api.created) != 0 {
				t.Fatalf("created %d jobs while one was active", len(api.created))
			}
		})
	}
}

func TestCronJobRunnerConcurrentRunsCreateOneJob(t *testing.T) {
	api := &fakeBatchAPI{cronJob: testCronJob}
	runner := newTestRunner(t, api)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { _, _ = runner.Run(t.Context(), "ci-tag-refresh") })
	}
	wg.Wait()
	if len(api.created) != 1 {
		t.Fatalf("expected exactly one job, got %d", len(api.created))
	}
}

func TestCronJobRunnerErrors(t *testing.T) {
	if _, err := newTestRunner(t, &fakeBatchAPI{}).Run(t.Context(), "ci-tag-refresh"); !errors.Is(err, ErrCronJobNotFound) {
		t.Fatalf("expected ErrCronJobNotFound, got %v", err)
	}
	api := &fakeBatchAPI{cronJob: testCronJob, listFail: true}
	if _, err := newTestRunner(t, api).Run(t.Context(), "ci-tag-refresh"); err == nil || len(api.created) != 0 {
		t.Fatalf("a failed job list must not create a job: err=%v created=%d", err, len(api.created))
	}
	if _, err := NewCronJobRunner(CronJobRunnerConfig{}); err == nil {
		t.Fatal("expected empty namespace to be rejected")
	}
}
