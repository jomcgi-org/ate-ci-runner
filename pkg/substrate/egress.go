package substrate

import (
	"fmt"
	"maps"
	"regexp"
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
		"go.dev",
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
	"rust": {
		"static.rust-lang.org",
		"crates.io",
		"static.crates.io",
		"index.crates.io",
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

// HTTPEgressRule allows cleartext HTTP/h2c egress with optional gateway effects.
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
	Presets []string `yaml:"presets"`
	// ExtraPresets defines presets by name. They can be listed in Presets, where they take
	// precedence over a built-in preset with the same name.
	ExtraPresets map[string][]string `yaml:"extraPresets,omitempty"`
	AllowedHosts []string            `yaml:"allowedHosts"`
	HTTPRules    []HTTPEgressRule    `yaml:"httpRules"`
	HTTPSRules   []HTTPSEgressRule   `yaml:"httpsRules,omitempty"`
}

const dnsLabelPattern = `[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?`

var tlsHostRe = regexp.MustCompile(`^(\*\.)?(` + dnsLabelPattern + `\.)*` + dnsLabelPattern + `$`)

// IsDNSHostname reports whether host is a lowercase DNS name without a wildcard.
func IsDNSHostname(host string) bool {
	return len(host) <= 253 && !strings.HasPrefix(host, "*.") && tlsHostRe.MatchString(host)
}

// normalizePresetHost lowercases a custom preset entry and rejects anything that is not a
// DNS hostname with an optional leading "*." wildcard, such as a URL or a host:port pair.
func normalizePresetHost(host string) (string, error) {
	host = strings.ToLower(strings.TrimSpace(host))
	if len(host) > 253 || !tlsHostRe.MatchString(host) {
		return "", fmt.Errorf("invalid hostname %q (want a DNS name such as cache.example.com or *.example.com)", host)
	}
	return host, nil
}

// normalizeExtraPresets validates every custom preset, also those that no config selects, so
// a mistake is found when the preset is written.
func normalizeExtraPresets(extra map[string][]string) (map[string][]string, error) {
	out := make(map[string][]string, len(extra))
	for _, name := range slices.Sorted(maps.Keys(extra)) {
		hosts := make([]string, len(extra[name]))
		for i, raw := range extra[name] {
			host, err := normalizePresetHost(raw)
			if err != nil {
				return nil, fmt.Errorf("egress extraPresets %q: %w", name, err)
			}
			hosts[i] = host
		}
		out[name] = hosts
	}
	return out, nil
}

// ResolveTLSHosts expands preset names (custom presets first, then built-in ones), provider
// defaults, and explicit allowed hosts into a sorted, deduplicated hostname slice.
func ResolveTLSHosts(cfg EgressConfig, providerDefaults []string) ([]string, error) {
	extraPresets, err := normalizeExtraPresets(cfg.ExtraPresets)
	if err != nil {
		return nil, err
	}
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
		hosts, ok := extraPresets[preset]
		if !ok {
			hosts, ok = EgressPresets[preset]
		}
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

// QualifyClusterServiceHost appends ".<clusterDomain>" to a short Kubernetes ".svc"
// hostname (e.g. "cache.ci.svc" -> "cache.ci.svc.cluster.local")
// so sandboxes without Kubernetes DNS search domains can resolve in-cluster Services.
func QualifyClusterServiceHost(host, clusterDomain string) string {
	host = strings.TrimSpace(host)
	clusterDomain = strings.Trim(strings.TrimSpace(clusterDomain), ".")
	if clusterDomain == "" || !strings.HasSuffix(host, ".svc") {
		return host
	}
	return host + "." + clusterDomain
}

// QualifyClusterEndpoint appends ".<clusterDomain>" to the host portion of a URL
// (e.g. "grpc://cache.ci.svc:50051") when its host ends in ".svc".
func QualifyClusterEndpoint(rawURL, clusterDomain string) string {
	trimmed := strings.TrimSpace(rawURL)
	clusterDomain = strings.Trim(strings.TrimSpace(clusterDomain), ".")
	if trimmed == "" || clusterDomain == "" {
		return rawURL
	}
	scheme, rest, ok := strings.Cut(trimmed, "://")
	if !ok || scheme == "" {
		return rawURL
	}
	hostPort, suffix, hasPath := strings.Cut(rest, "/")
	host, port, hasPort := strings.Cut(hostPort, ":")
	qualified := QualifyClusterServiceHost(host, clusterDomain)
	if qualified == host {
		return rawURL
	}
	out := scheme + "://" + qualified
	if hasPort {
		out += ":" + port
	}
	if hasPath {
		out += "/" + suffix
	}
	return out
}

// QualifyExtraEnv expands short ".svc" URL hostnames in extraEnv values using
// clusterDomain, leaving non-URL values and non-".svc" URLs unchanged.
func QualifyExtraEnv(extra map[string]string, clusterDomain string) map[string]string {
	clusterDomain = strings.Trim(strings.TrimSpace(clusterDomain), ".")
	if len(extra) == 0 || clusterDomain == "" {
		return extra
	}
	out := make(map[string]string, len(extra))
	for k, v := range extra {
		out[k] = QualifyClusterEndpoint(v, clusterDomain)
	}
	return out
}

// QualifyEgressConfig expands short ".svc" hostnames in egress rules, allowed hosts, and
// custom presets using clusterDomain so in-sandbox DNS lookups match the Substrate EgressPolicy.
func QualifyEgressConfig(cfg EgressConfig, clusterDomain string) EgressConfig {
	clusterDomain = strings.Trim(strings.TrimSpace(clusterDomain), ".")
	if clusterDomain == "" {
		return cfg
	}
	out := cfg
	if len(cfg.HTTPRules) > 0 {
		out.HTTPRules = make([]HTTPEgressRule, len(cfg.HTTPRules))
		for i, r := range cfg.HTTPRules {
			r.Hostnames = qualifyHosts(r.Hostnames, clusterDomain)
			out.HTTPRules[i] = r
		}
	}
	if len(cfg.HTTPSRules) > 0 {
		out.HTTPSRules = make([]HTTPSEgressRule, len(cfg.HTTPSRules))
		for i, r := range cfg.HTTPSRules {
			r.Hostnames = qualifyHosts(r.Hostnames, clusterDomain)
			out.HTTPSRules[i] = r
		}
	}
	if len(cfg.AllowedHosts) > 0 {
		out.AllowedHosts = qualifyHosts(cfg.AllowedHosts, clusterDomain)
	}
	if len(cfg.ExtraPresets) > 0 {
		out.ExtraPresets = make(map[string][]string, len(cfg.ExtraPresets))
		for name, hosts := range cfg.ExtraPresets {
			out.ExtraPresets[name] = qualifyHosts(hosts, clusterDomain)
		}
	}
	return out
}

func qualifyHosts(hosts []string, clusterDomain string) []string {
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = QualifyClusterServiceHost(h, clusterDomain)
	}
	return out
}

// BuildEgressPolicy constructs the per-actor Substrate EgressPolicy from resolved HTTP,
// intercepted HTTPS, and TLS-passthrough rules. Any hostname intercepted by an HTTPS rule
// on port 443 is automatically omitted from the TLS-passthrough list so presets such as
// oci-registries can be combined with an HTTPS credential-injection rule for ghcr.io
// without emitting conflicting rules on port 443.
func BuildEgressPolicy(atespace string, httpRules []HTTPEgressRule, httpsRules []HTTPSEgressRule, tlsHosts []string) *ateapi.EgressPolicy {
	rules := make([]*ateapi.EgressRule, 0, len(httpRules)+len(httpsRules)+1)
	https443 := make(map[string]struct{})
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
		if slices.Contains(ports, 443) {
			for _, h := range sr.Hostnames {
				https443[strings.ToLower(strings.TrimSpace(h))] = struct{}{}
			}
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
		filtered := make([]string, 0, len(tlsHosts))
		for _, h := range tlsHosts {
			if _, intercepted := https443[strings.ToLower(strings.TrimSpace(h))]; intercepted {
				continue
			}
			filtered = append(filtered, h)
		}
		if len(filtered) > 0 {
			rules = append(rules, &ateapi.EgressRule{
				TlsPassthrough: &ateapi.TlsPassthroughRule{
					Hostnames: filtered,
					Ports:     &ateapi.Ports{Numbers: []int32{443}},
				},
			})
		}
	}
	return &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: atespace,
			Name:     egressPolicyName,
		},
		Rules: rules,
	}
}
