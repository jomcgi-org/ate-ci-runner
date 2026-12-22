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

// ActorJWTConfig configures Substrate-minted actor JWT injection on an HTTP or HTTPS egress rule.
type ActorJWTConfig struct {
	Audiences         []string `yaml:"audiences,omitempty"`
	ExpirationSeconds int64    `yaml:"expirationSeconds,omitempty"`
}

// CredentialHeaderConfig injects a credential or Substrate actor JWT into a request header
// at the Substrate egress gateway without exposing static secrets inside the sandbox.
type CredentialHeaderConfig struct {
	Header        string          `yaml:"header"`
	Prefix        string          `yaml:"prefix,omitempty"`
	CredentialURI string          `yaml:"credentialUri,omitempty"`
	ActorJWT      *ActorJWTConfig `yaml:"actorJwt,omitempty"`
}

// HTTPEgressEffects defines request mutations applied by the Substrate egress gateway.
type HTTPEgressEffects struct {
	ReplaceHeaders []CredentialHeaderConfig `yaml:"replaceHeaders,omitempty"`
}

// HTTPEgressRule allows cleartext HTTP/h2c egress (for example in-cluster RBE or cache
// endpoints such as NativeLink, BuildBuddy, or Buildbarn) with optional gateway effects.
type HTTPEgressRule struct {
	Hostnames []string           `yaml:"hostnames"`
	Ports     []int32            `yaml:"ports"`
	Effects   *HTTPEgressEffects `yaml:"effects,omitempty"`
}

// HTTPSEgressRule allows MITM-intercepted HTTPS egress with optional gateway header injection
// (for example Substrate actor JWTs or credential-provider headers).
type HTTPSEgressRule struct {
	Hostnames []string           `yaml:"hostnames"`
	Ports     []int32            `yaml:"ports,omitempty"`
	Effects   *HTTPEgressEffects `yaml:"effects,omitempty"`
}

// EgressConfig configures the per-actor default-deny Substrate EgressPolicy.
type EgressConfig struct {
	Presets      []string          `yaml:"presets"`
	AllowedHosts []string          `yaml:"allowedHosts"`
	HTTPRules    []HTTPEgressRule  `yaml:"httpRules"`
	HTTPSRules   []HTTPSEgressRule `yaml:"httpsRules,omitempty"`
}

// ResolveTLSHosts expands preset names, provider defaults, and explicit allowed hosts
// into a sorted, deduplicated hostname slice.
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

func buildRuleEffects(eff *HTTPEgressEffects) *ateapi.HttpRuleEffects {
	if eff == nil || len(eff.ReplaceHeaders) == 0 {
		return nil
	}
	headers := make([]*ateapi.CredentialHeader, 0, len(eff.ReplaceHeaders))
	for _, rh := range eff.ReplaceHeaders {
		if strings.TrimSpace(rh.Header) == "" {
			continue
		}
		ch := &ateapi.CredentialHeader{
			Header:        rh.Header,
			Prefix:        rh.Prefix,
			CredentialUri: rh.CredentialURI,
		}
		if rh.ActorJWT != nil {
			ch.ActorJwt = &ateapi.ActorJwtSource{
				Audiences:         append([]string(nil), rh.ActorJWT.Audiences...),
				ExpirationSeconds: rh.ActorJWT.ExpirationSeconds,
			}
		}
		headers = append(headers, ch)
	}
	if len(headers) == 0 {
		return nil
	}
	return &ateapi.HttpRuleEffects{ReplaceHeaders: headers}
}

// BuildEgressPolicy constructs the per-actor Substrate EgressPolicy from resolved HTTP,
// intercepted HTTPS, and TLS-passthrough rules.
func BuildEgressPolicy(atespace string, httpRules []HTTPEgressRule, httpsRules []HTTPSEgressRule, tlsHosts []string) *ateapi.EgressPolicy {
	rules := make([]*ateapi.EgressRule, 0, len(httpRules)+len(httpsRules)+1)
	for _, hr := range httpRules {
		if len(hr.Hostnames) == 0 || len(hr.Ports) == 0 {
			continue
		}
		rules = append(rules, &ateapi.EgressRule{
			Http: &ateapi.HttpRule{
				Hostnames: append([]string(nil), hr.Hostnames...),
				Ports:     &ateapi.Ports{Numbers: append([]int32(nil), hr.Ports...)},
				Effects:   buildRuleEffects(hr.Effects),
			},
		})
	}
	for _, sr := range httpsRules {
		if len(sr.Hostnames) == 0 {
			continue
		}
		ports := sr.Ports
		if len(ports) == 0 {
			ports = []int32{443}
		}
		rules = append(rules, &ateapi.EgressRule{
			Https: &ateapi.HttpsRule{
				Hostnames: append([]string(nil), sr.Hostnames...),
				Ports:     &ateapi.Ports{Numbers: append([]int32(nil), ports...)},
				Effects:   buildRuleEffects(sr.Effects),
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
