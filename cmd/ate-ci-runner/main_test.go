package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jomcgi-org/ate-ci-runner/pkg/agent"
	"github.com/jomcgi-org/ate-ci-runner/pkg/doctor"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/github"
	"github.com/jomcgi-org/ate-ci-runner/pkg/remote"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
	"github.com/jomcgi-org/ate-ci-runner/pkg/tagrefresh"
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

func TestParseAgentConfigWarmGitSync(t *testing.T) {
	t.Setenv("AGENT_WARM_GIT_SYNC", "")
	t.Setenv("AGENT_WARM_GIT_DEPTH", "")
	cfg, err := parseAgentConfig(nil)
	if err != nil || cfg.WarmGitSync || cfg.WarmGitDepth != 50 {
		t.Fatalf("defaults: sync=%v depth=%d err=%v", cfg.WarmGitSync, cfg.WarmGitDepth, err)
	}
	t.Setenv("AGENT_WARM_GIT_SYNC", "true")
	t.Setenv("AGENT_WARM_GIT_DEPTH", "7")
	if cfg, err = parseAgentConfig(nil); err != nil || !cfg.WarmGitSync || cfg.WarmGitDepth != 7 {
		t.Fatalf("environment: sync=%v depth=%d err=%v", cfg.WarmGitSync, cfg.WarmGitDepth, err)
	}
	if cfg, err = parseAgentConfig([]string{"--warm-git-sync=false", "--warm-git-depth=1"}); err != nil || cfg.WarmGitSync || cfg.WarmGitDepth != 1 {
		t.Fatalf("flags: sync=%v depth=%d err=%v", cfg.WarmGitSync, cfg.WarmGitDepth, err)
	}
	if _, err = parseAgentConfig([]string{"--warm-git-depth=0"}); err == nil {
		t.Error("expected depth 0 to be rejected")
	}
	for name, raw := range map[string]string{"AGENT_WARM_GIT_SYNC": "maybe", "AGENT_WARM_GIT_DEPTH": "deep"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, raw)
			if _, err := parseAgentConfig(nil); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("expected %s=%s to be rejected, got %v", name, raw, err)
			}
		})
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

func TestRunServeRejectsUnsafeRemoteConfig(t *testing.T) {
	for _, tc := range []struct{ arg, want string }{
		{"--remote-invalidate-on-new-tag=sometimes", "invalidation policy"},
		{"--remote-max-body-mb=0", "MiB"},
		{"--remote-idle-suspend=0s", "idle suspend"},
		{"--remote-max-suspended=-1", "limits"},
		{"--actor-prefix=", "actor prefix"},
		{"--remote-groups-header=X-Groups", "identity header"},
		{"--remote-oidc-issuer=https://idp.example", "audience is required"},
		{"--remote-max-active-per-user=1", "limits per user"},
		{"--remote-max-suspended-per-user=1", "limits per user"},
		{"--remote-allowed-users=alice", "identity header"},
		{"--remote-allowed-users=", "the list is empty"},
		{"--remote-admin-groups= ,", "the list is empty"},
	} {
		err := runServe([]string{"--provider=remote", tc.arg}, slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want an error with %q", tc.arg, err, tc.want)
		}
	}
}

func TestRemoteFlagDefaults(t *testing.T) {
	for _, tc := range []struct {
		args   []string
		max    int
		prefix string
	}{
		{nil, 2, remoteActorPrefix},
		{[]string{"--max-runners=4", "--actor-prefix=ci-runner-"}, 4, "ci-runner-"},
	} {
		fs := flag.NewFlagSet("serve", flag.ContinueOnError)
		maxRunners, prefix := fs.Int("max-runners", 4, ""), fs.String("actor-prefix", "ci-runner-", "")
		cfg := remoteFlags(fs)
		if err := fs.Parse(append([]string{"--remote-max-body-mb=3"}, tc.args...)); err != nil {
			t.Fatal(err)
		}
		applyRemoteDefaults(fs, maxRunners, prefix)
		if *maxRunners != tc.max || *prefix != tc.prefix || cfg.MaxBodyBytes != 3<<20 {
			t.Errorf("%v: max=%d prefix=%q body=%d", tc.args, *maxRunners, *prefix, cfg.MaxBodyBytes)
		}
	}
}

func TestRemoteAuthFlags(t *testing.T) {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	cfg := remoteFlags(fs)
	err := fs.Parse([]string{
		"--remote-identity-header=X-User", "--remote-groups-header=X-Groups",
		"--remote-oidc-issuer=https://idp.example", "--remote-oidc-audience=ate", "--remote-oidc-jwks-url=https://idp.example/keys",
		"--remote-oidc-user-claim=email", "--remote-oidc-groups-claim=groups", "--remote-oidc-ca-file=/ca.pem",
		"--remote-allowed-users=a, b", "--remote-allowed-groups=c", "--remote-admin-users=d", "--remote-admin-groups=e",
		"--remote-max-active-per-user=1", "--remote-max-suspended-per-user=2",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := remote.DefaultConfig()
	want.IdentityHeader, want.GroupsHeader = "X-User", "X-Groups"
	want.OIDCIssuer, want.OIDCAudience, want.OIDCJWKSURL = "https://idp.example", "ate", "https://idp.example/keys"
	want.OIDCUserClaim, want.OIDCGroupsClaim, want.OIDCCAFile = "email", "groups", "/ca.pem"
	want.AllowedUsers, want.AllowedGroups = []string{"a", "b"}, []string{"c"}
	want.AdminUsers, want.AdminGroups = []string{"d"}, []string{"e"}
	want.MaxActivePerUser, want.MaxSuspendedPerUser = 1, 2
	if !reflect.DeepEqual(*cfg, want) {
		t.Errorf("got %+v, want %+v", *cfg, want)
	}
}

func TestWarnSharedInternalEgress(t *testing.T) {
	const org, repo = "https://github.com/my-org", "https://github.com/my-org/my-repo"
	httpRule := substrate.EgressConfig{HTTPRules: []substrate.HTTPEgressRule{{Hostnames: []string{"rbe.svc"}, Ports: []int32{50051}}}}
	httpsRule := substrate.EgressConfig{HTTPSRules: []substrate.HTTPSEgressRule{{Hostnames: []string{"ghcr.io"}}}}
	for _, tc := range []struct {
		name, url, group string
		egress           substrate.EgressConfig
		want             bool
	}{
		{"org default group with HTTP rule", org, "default", httpRule, true},
		{"org default group with HTTPS rule", org, "default", httpsRule, true},
		{"dedicated group", org, "internal-ci", httpRule, false},
		{"repository URL", repo, "default", httpRule, false},
		{"no internal rules", org, "default", substrate.EgressConfig{AllowedHosts: []string{"example.com"}}, false},
	} {
		var logs bytes.Buffer
		warnSharedInternalEgress(slog.New(slog.NewJSONHandler(&logs, nil)), github.Config{RegistrationURL: tc.url, RunnerGroup: tc.group}, tc.egress)
		if got := strings.Contains(logs.String(), `"level":"WARN"`); got != tc.want {
			t.Errorf("%s: warned = %v, want %v: %s", tc.name, got, tc.want, logs.String())
		}
	}
}

func TestRunDoctorReportsEachCheck(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	egress := filepath.Join(dir, "egress.yaml")
	if err := os.WriteFile(egress, []byte("presets: [corp]\nextraPresets: {corp: [a.example.com]}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{
		"--format=json", "--timeout=1s", "--provider=webhook", "--github-secret-dir=" + dir, "--egress-config=" + egress,
		"--ate-api-endpoint=127.0.0.1:1", "--router-cert-file=" + dir + "/missing",
		"--protect-busy-pods", "--k8s-token-file=" + dir + "/token", "--k8s-ca-file=" + dir + "/missing",
	}
	var out bytes.Buffer
	if err := runDoctor(args, &out); !errors.Is(err, errChecksFailed) {
		t.Fatalf("got %v, want errChecksFailed", err)
	}
	var report doctor.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("stdout must be one JSON document: %v\n%s", err, out.String())
	}
	got := map[string]doctor.Status{}
	for _, res := range report.Checks {
		got[res.Name] = res.Status
	}
	want := map[string]doctor.Status{
		"provider": "pass", "egress": "pass", "substrate-api": "fail", "substrate-router": "fail", "kubernetes-rbac": "fail",
	}
	if report.OK || !maps.Equal(got, want) {
		t.Fatalf("ok=%v checks=%v, want %v", report.OK, got, want)
	}
	for _, bad := range []string{"--format=yaml", "--provider=gitlab"} {
		if err := runDoctor([]string{bad}, &out); err == nil || errors.Is(err, errChecksFailed) {
			t.Errorf("%s: got %v, want a usage error", bad, err)
		}
	}
}

func TestRunDoctorRemoteAuth(t *testing.T) {
	provider := func(args ...string) doctor.Result {
		t.Helper()
		var out bytes.Buffer
		args = append([]string{"--format=json", "--timeout=1s", "--provider=remote", "--github-secret-dir=/missing", "--ate-api-endpoint=127.0.0.1:1"}, args...)
		if err := runDoctor(args, &out); !errors.Is(err, errChecksFailed) {
			t.Fatalf("got %v, want errChecksFailed", err)
		}
		var report doctor.Report
		if err := json.Unmarshal(out.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		return report.Checks[0]
	}
	for _, tc := range []struct {
		args   []string
		status doctor.Status
		want   string
	}{
		{nil, doctor.StatusFail, "no token or hmac-secret"},
		{[]string{"--remote-identity-header=X-User"}, doctor.StatusFail, "no token or hmac-secret"},
		{[]string{"--remote-identity-header=X-User", "--remote-allow-unauthenticated"}, doctor.StatusWarn, "X-User"},
		{[]string{"--remote-oidc-issuer=https://idp.example"}, doctor.StatusFail, "audience is required"},
		{[]string{"--remote-oidc-issuer=http://127.0.0.1:1", "--remote-oidc-audience=ate"}, doctor.StatusFail, "OIDC discovery"},
	} {
		if res := provider(tc.args...); res.Name != "provider" || res.Status != tc.status || !strings.Contains(res.Message, tc.want) {
			t.Errorf("%v: %+v", tc.args, res)
		}
	}
}

func TestRunCleanupScaleSetRequiresConfig(t *testing.T) {
	err := runCleanupScaleSet([]string{"--github-url=https://github.com/my-org"}, slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "scale set name") {
		t.Fatalf("got %v, want a missing scale set name error", err)
	}
}

func TestRefreshImageVolumes(t *testing.T) {
	for _, ref := range []string{"registry.example:5000/org/tools:stable", "ghcr.io/org/tools@sha256:" + strings.Repeat("b", 64)} {
		v, err := parseImageVolume("tools=/opt/tools=" + ref)
		if err != nil || v.Name != "tools" || v.MountPath != "/opt/tools" || v.Reference != ref {
			t.Fatalf("parseImageVolume: got %+v, %v", v, err)
		}
	}
	for _, raw := range []string{"missing", "tools=/tools", "=/tools=ref", "tools==ref", "tools=/tools="} {
		err := runRefresh([]string{"--image-volume=first=/first=ghcr.io/example/first:main", "--image-volume=" + raw}, slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), "NAME=MOUNT_PATH=IMAGE_REF") {
			t.Errorf("expected second --image-volume %q to fail, got %v", raw, err)
		}
	}
}

func TestRefreshRetainsRepeatedImageVolumes(t *testing.T) {
	err := runRefresh([]string{
		"--image-repo=example/seed",
		"--image-volume=tools=/tools=ghcr.io/example/tools:main",
		"--image-volume=tools=/other=ghcr.io/example/other:main",
	}, slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "duplicate volume name") {
		t.Fatalf("expected both mounts to reach validation, got %v", err)
	}
}

func TestRunRefreshRejectsImageWithSplitFlags(t *testing.T) {
	for _, extra := range []string{"--registry=ghcr.io", "--image-repo=org/seed", "--image-tag=main"} {
		err := runRefresh([]string{"--image=ghcr.io/org/seed:main", extra}, slog.New(slog.DiscardHandler))
		if name, _, _ := strings.Cut(extra, "="); err == nil || !strings.Contains(err.Error(), "only one of --image or "+name) {
			t.Errorf("%s: got %v", extra, err)
		}
	}
	if err := runRefresh([]string{"--image=ghcr.io/org/seed:"}, slog.New(slog.DiscardHandler)); err == nil || !strings.Contains(err.Error(), "seed image") {
		t.Errorf("expected an invalid --image to fail, got %v", err)
	}
}

func TestTagRefreshEgressIncludesGitHost(t *testing.T) {
	for _, tc := range []struct {
		name, gitURL string
		egress       substrate.EgressConfig
		want         []string
	}{
		{"no other hosts", "https://github.com/org/repo.git", substrate.EgressConfig{}, []string{"github.com"}},
		{"already allowed", "https://github.com/org/repo.git", substrate.EgressConfig{AllowedHosts: []string{"github.com", "a.example"}}, []string{"a.example", "github.com"}},
		{"in-cluster host", "https://git.forge.svc/org/repo.git", substrate.EgressConfig{}, []string{"git.forge.svc.cluster.local"}},
		{"not https", "http://git.example/org/repo.git", substrate.EgressConfig{}, []string{}},
	} {
		cfg := tagrefresh.Config{GitURL: tc.gitURL}
		if err := applyTagRefreshEgress(&cfg, tc.egress, "cluster.local"); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !slices.Equal(cfg.TLSHosts, tc.want) {
			t.Errorf("%s: got %q, want %q", tc.name, cfg.TLSHosts, tc.want)
		}
	}
}

func TestParseAgentConfigFileRoots(t *testing.T) {
	t.Setenv(agent.AllowFileRootsEnvVar, `["/bazel-out"]`)
	cfg, err := parseAgentConfig([]string{"--allow-file-root=/data", "--allow-file-root=/cache"})
	if want := []string{"/bazel-out", "/data", "/cache"}; err != nil || !slices.Equal(cfg.AllowedFileRoots, want) {
		t.Errorf("roots = %q, %v", cfg.AllowedFileRoots, err)
	}
	for _, root := range []string{"/", "out", "/out/", "/a/../b"} {
		if _, err := parseAgentConfig([]string{"--allow-file-root=" + root}); err == nil {
			t.Errorf("--allow-file-root=%s was accepted", root)
		}
	}
	t.Setenv(agent.AllowFileRootsEnvVar, `["/"]`)
	if _, err := parseAgentConfig(nil); err == nil {
		t.Error("the root directory was accepted")
	}
}
