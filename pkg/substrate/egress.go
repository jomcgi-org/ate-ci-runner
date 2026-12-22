package substrate

import (
	"fmt"
	"slices"
	"strings"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

// EgressPresets maps opt-in preset names to transparent, auditable TLS host allowlists.
// Users choose which presets to enable in Helm values or CLI flags rather than relying on
// hidden defaults.
var EgressPresets = map[string][]string{
	"github-actions": {
		"github.com",
		"api.github.com",
		"*.actions.githubusercontent.com",
		"*.blob.core.windows.net",
		"objects.githubusercontent.com",
		"codeload.github.com",
		"release-assets.githubusercontent.com",
		"raw.githubusercontent.com",
	},
	"bazel-bcr": {
		"bcr.bazel.build",
		"bcr.cloudflaremirrors.com",
		"mirror.bazel.build",
		"releases.bazel.build",
		"dl.google.com",
	},
	"oci-registries": {
		"ghcr.io",
		"pkg-containers.githubusercontent.com",
		"index.docker.io",
		"registry-1.docker.io",
		"auth.docker.io",
		"production.cloudflare.docker.com",
		"production.cloudfront.docker.com",
		"gcr.io",
		"storage.googleapis.com",
	},
	"go-proxy": {
		"proxy.golang.org",
		"sum.golang.org",
	},
	"pypi": {
		"pypi.org",
		"files.pythonhosted.org",
	},
	"npm": {
		"registry.npmjs.org",
	},
	"alpine": {
		"dl-cdn.alpinelinux.org",
	},
}

// HTTPEgressRule allows plaintext HTTP/h2c egress (for example in-cluster RBE endpoints
// such as NativeLink, BuildBuddy, or Buildbarn).
type HTTPEgressRule struct {
	Hostnames []string `yaml:"hostnames"`
	Ports     []int32  `yaml:"ports"`
}

// EgressConfig configures the per-actor default-deny Substrate EgressPolicy.
type EgressConfig struct {
	Presets      []string         `yaml:"presets"`
	AllowedHosts []string         `yaml:"allowedHosts"`
	HTTPRules    []HTTPEgressRule `yaml:"httpRules"`
}

// ResolveTLSHosts expands preset names, provider defaults (if includeProviderDefaults is true),
// and explicit allowed hosts into a sorted, deduplicated hostname slice.
func ResolveTLSHosts(cfg EgressConfig, providerDefaults []string) ([]string, error) {
	seen := make(map[string]struct{})
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" {
			return
		}
		seen[h] = struct{}{}
	}

	for _, h := range providerDefaults {
		add(h)
	}
	for _, preset := range cfg.Presets {
		preset = strings.TrimSpace(preset)
		if preset == "" {
			continue
		}
		hosts, ok := EgressPresets[preset]
		if !ok {
			return nil, fmt.Errorf("unknown egress preset %q", preset)
		}
		for _, h := range hosts {
			add(h)
		}
	}
	for _, h := range cfg.AllowedHosts {
		add(h)
	}

	out := make([]string, 0, len(seen))
	for h := range seen {
		out = append(out, h)
	}
	slices.Sort(out)
	return out, nil
}

// BuildEgressPolicy constructs the per-actor Substrate EgressPolicy from resolved HTTP
// and TLS-passthrough rules.
func BuildEgressPolicy(atespace string, httpRules []HTTPEgressRule, tlsHosts []string) *ateapi.EgressPolicy {
	rules := make([]*ateapi.EgressRule, 0, len(httpRules)+1)
	for _, hr := range httpRules {
		if len(hr.Hostnames) == 0 || len(hr.Ports) == 0 {
			continue
		}
		rules = append(rules, &ateapi.EgressRule{
			Http: &ateapi.HttpRule{
				Hostnames: append([]string(nil), hr.Hostnames...),
				Ports:     &ateapi.Ports{Numbers: append([]int32(nil), hr.Ports...)},
			},
		})
	}
	if len(tlsHosts) > 0 {
		rules = append(rules, &ateapi.EgressRule{
			TlsPassthrough: &ateapi.TlsPassthroughRule{
				Hostnames: append([]string(nil), tlsHosts...),
				Ports:     &ateapi.Ports{Numbers: []int32{443}},
			},
		})
	}
	return &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: atespace,
			Name:     egressPolicyName,
		},
		Rules: rules,
	}
}
