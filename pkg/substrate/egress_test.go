package substrate

import (
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestResolveTLSHostsExtraPresets(t *testing.T) {
	const raw = `
presets: [internal-artifacts, npm, pypi]
extraPresets:
  internal-artifacts:
    - " Artifacts.Corp.example.com "
    - "*.cdn.corp.example.com"
  npm:
    - npm.corp.example.com
  unused:
    - unused.example.com
allowedHosts: [extra.example.com]
`
	var cfg EgressConfig
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	got, err := ResolveTLSHosts(cfg, []string{"github.com"})
	if err != nil {
		t.Fatalf("ResolveTLSHosts: %v", err)
	}
	// The custom npm preset replaces registry.npmjs.org; pypi stays built in.
	want := []string{
		"*.cdn.corp.example.com", "artifacts.corp.example.com", "extra.example.com",
		"files.pythonhosted.org", "github.com", "npm.corp.example.com", "pypi.org",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if !slices.Equal(EgressPresets["npm"], []string{"registry.npmjs.org"}) {
		t.Errorf("built-in presets must not change, got %v", EgressPresets["npm"])
	}
}

func TestResolveTLSHostsRejectsBadPresets(t *testing.T) {
	if _, err := ResolveTLSHosts(EgressConfig{
		Presets:      []string{"missing"},
		ExtraPresets: map[string][]string{"other": {"a.example.com"}},
	}, nil); err == nil || !strings.Contains(err.Error(), `unknown egress preset "missing"`) {
		t.Errorf("unknown preset: got %v", err)
	}
	for _, host := range []string{
		"", "https://a.example.com", "a.example.com:443", "a.example.com/path", "*", "*.", "a.*.com",
		"*a.example.com", "a..example.com", "-a.example.com", "a b.example.com", "a.example.com.",
		strings.Repeat("a", 64) + ".example.com", strings.Repeat("a.", 127) + "com",
	} {
		// The preset is not selected: definitions are checked anyway.
		_, err := ResolveTLSHosts(EgressConfig{ExtraPresets: map[string][]string{"mine": {host}}}, nil)
		if err == nil || !strings.Contains(err.Error(), `extraPresets "mine"`) {
			t.Errorf("host %q: got %v, want an extraPresets error", host, err)
		}
	}
}

func TestQualifyEgressConfigExtraPresets(t *testing.T) {
	in := EgressConfig{ExtraPresets: map[string][]string{"cache": {"cache.build.svc", "cache.example.com"}}}
	out := QualifyEgressConfig(in, "cluster.local")
	if want := []string{"cache.build.svc.cluster.local", "cache.example.com"}; !slices.Equal(out.ExtraPresets["cache"], want) {
		t.Errorf("got %v, want %v", out.ExtraPresets["cache"], want)
	}
	if in.ExtraPresets["cache"][0] != "cache.build.svc" {
		t.Error("the input config must not change")
	}
}
