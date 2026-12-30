package tagrefresh

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInvokeWarmSendsRepoURL(t *testing.T) {
	const gitURL = "https://github.com/example/repo.git"
	for name, tc := range map[string]struct {
		gitURL      string
		extra, want map[string]string
	}{
		"injected":            {gitURL, map[string]string{"A": "1"}, map[string]string{"A": "1", "REPO_URL": gitURL}},
		"without extraEnv":    {gitURL, nil, map[string]string{"REPO_URL": gitURL}},
		"extraEnv wins":       {gitURL, map[string]string{"REPO_URL": "https://mirror.example/repo.git"}, map[string]string{"REPO_URL": "https://mirror.example/repo.git"}},
		"explicitly empty":    {gitURL, map[string]string{"REPO_URL": ""}, map[string]string{"REPO_URL": ""}},
		"no git URL":          {"", map[string]string{"A": "1"}, map[string]string{"A": "1"}},
		"credentials removed": {"https://user:secret@github.com/example/repo.git", nil, map[string]string{"REPO_URL": gitURL}},
		"newline credentials": {"https://user:secret@github.com/example/repo.git\n", nil, map[string]string{"REPO_URL": gitURL}},
		"malformed omitted":   {"https://user:secret@github.com/example/repo.git\x00", map[string]string{"A": "1"}, map[string]string{"A": "1"}},
		"scp user omitted":    {"user:secret@github.com:example/repo.git", map[string]string{"A": "1"}, map[string]string{"A": "1"}},
	} {
		t.Run(name, func(t *testing.T) {
			var got struct {
				Revision string            `json:"revision"`
				Env      map[string]string `json:"env"`
			}
			router := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Error(err)
				}
			}))
			defer router.Close()

			before := maps.Clone(tc.extra)
			r := &Reconciler{
				cfg:             Config{GitURL: tc.gitURL, ExtraEnv: tc.extra},
				routerBaseURL:   router.URL,
				checkHTTPClient: router.Client(),
			}
			if err := r.invokeWarm(context.Background(), "actor", "abcdef123456"); err != nil {
				t.Fatal(err)
			}
			if got.Revision != "abcdef123456" || !maps.Equal(got.Env, tc.want) {
				t.Fatalf("got %+v, want env %v", got, tc.want)
			}
			if !maps.Equal(tc.extra, before) {
				t.Fatalf("ExtraEnv changed to %v", tc.extra)
			}
		})
	}
}
