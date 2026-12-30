// Package doctor runs read-only checks of the credentials, configuration, and Agent Substrate
// connections that the CI runner controller depends on.
package doctor

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/actions/scaleset"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/github"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
	"github.com/jomcgi-org/ate-ci-runner/pkg/remote"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// Status is the result of one check. Only StatusFail makes a report fail.
type Status string

// Check results.
const (
	StatusPass Status = "pass"
	StatusWarn Status = "warn"
	StatusFail Status = "fail"
)

// Result describes one completed check. Details holds values that an operator may need to
// copy, such as the SPIFFE ID, and is set for failed checks too.
type Result struct {
	Name    string            `json:"name"`
	Status  Status            `json:"status"`
	Message string            `json:"message"`
	Details map[string]string `json:"details,omitempty"`
}

func (r *Result) detail(key, value string) {
	if r.Details == nil {
		r.Details = map[string]string{}
	}
	r.Details[key] = value
}

func (r *Result) warn(format string, args ...any) {
	r.Status = StatusWarn
	if r.Message != "" {
		r.Message += "; "
	}
	r.Message += fmt.Sprintf(format, args...)
}

// Check is one diagnostic. Run fills in the Result; an error makes the check fail.
type Check struct {
	Name string
	Run  func(ctx context.Context, res *Result) error
}

// Report holds all results in the order of the checks.
type Report struct {
	OK     bool     `json:"ok"`
	Checks []Result `json:"checks"`
}

// Run executes all checks concurrently, each with its own timeout.
func Run(ctx context.Context, timeout time.Duration, checks []Check) Report {
	report := Report{OK: true, Checks: make([]Result, len(checks))}
	var wg sync.WaitGroup
	for i, check := range checks {
		wg.Go(func() {
			checkCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			res := Result{Name: check.Name, Status: StatusPass}
			if err := check.Run(checkCtx, &res); err != nil {
				res.Status = StatusFail
				res.Message = sanitizeErrorMessage(err.Error())
			}
			report.Checks[i] = res
		})
	}
	wg.Wait()
	for _, res := range report.Checks {
		report.OK = report.OK && res.Status != StatusFail
	}
	return report
}

// Write renders the report as "text" or "json".
func (r Report) Write(w io.Writer, format string) error {
	if format == "json" {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(r)
	}
	var b strings.Builder
	for _, res := range r.Checks {
		fmt.Fprintf(&b, "[%s] %s: %s\n", strings.ToUpper(string(res.Status)), res.Name, res.Message)
		for _, key := range slices.Sorted(maps.Keys(res.Details)) {
			fmt.Fprintf(&b, "       %s: %s\n", key, res.Details[key])
		}
	}
	verdict := "all checks passed"
	if !r.OK {
		verdict = "one or more checks failed"
	}
	fmt.Fprintf(&b, "\n%s\n", verdict)
	_, err := io.WriteString(w, b.String())
	return err
}

// ScaleSetFinder looks up a GitHub runner group and scale set.
type ScaleSetFinder interface {
	FindScaleSet(ctx context.Context) (runnerGroupID int, found *scaleset.RunnerScaleSet, err error)
}

// GitHubProvider checks the GitHub credentials, runner group, and scale set.
func GitHubProvider(cfg github.Config) Check {
	return githubCheck(cfg, func() (ScaleSetFinder, error) { return github.New(cfg, nil, nil) })
}

func githubCheck(cfg github.Config, newFinder func() (ScaleSetFinder, error)) Check {
	return Check{Name: "provider", Run: func(ctx context.Context, res *Result) error {
		finder, err := newFinder()
		if err != nil {
			return err
		}
		groupID, found, err := finder.FindScaleSet(ctx)
		if err != nil {
			return err
		}
		res.detail("registration_url", github.SanitizeURL(cfg.RegistrationURL))
		res.detail("runner_group", fmt.Sprintf("%s (id %d)", cfg.RunnerGroup, groupID))
		if found == nil {
			res.Message = fmt.Sprintf("GitHub credentials are valid; scale set %q does not exist yet and serve will create it", cfg.ScaleSetName)
			return nil
		}
		res.Message = fmt.Sprintf("GitHub credentials are valid; found scale set %q (id %d)", found.Name, found.ID)
		if !cfg.LabelsMatch(found) {
			res.warn("its labels differ from the configuration, and serve updates them when it starts")
		}
		return nil
	}}
}

// WebhookProvider checks that the webhook secret directory holds usable credentials.
func WebhookProvider(secretDir string) Check {
	return secretCheck("webhook", secretDir)
}

// RemoteProvider checks the authentication settings of the remote session API. For OIDC, it fetches
// the signing keys of the issuer.
func RemoteProvider(cfg remote.Config) Check {
	return Check{Name: "provider", Run: func(ctx context.Context, res *Result) error {
		if err := cfg.ValidateAuth(); err != nil {
			return err
		}
		if cfg.OIDCIssuer != "" {
			res.detail("issuer", cfg.OIDCIssuer)
			res.detail("audience", cfg.OIDCAudience)
			jwksURL, keys, err := remote.CheckOIDC(ctx, cfg)
			if jwksURL != "" {
				res.detail("jwks_url", jwksURL)
			}
			if err != nil {
				return err
			}
			res.Message = fmt.Sprintf("remote OIDC signing keys are reachable; usable signing keys: %d", keys)
			return nil
		}
		if cfg.IdentityHeader != "" {
			res.detail("identity_header", cfg.IdentityHeader)
		}
		if !cfg.AllowUnauthenticated {
			if err := secretCheck("remote", cfg.SecretDir).Run(ctx, res); err != nil {
				return err
			}
			if cfg.IdentityHeader != "" {
				res.Message += " for the proxy that sets the identity header " + cfg.IdentityHeader
			}
			return nil
		}
		if cfg.IdentityHeader != "" {
			res.Message = "remote session API trusts the identity header " + cfg.IdentityHeader + " without credentials"
			res.warn("every client that reaches the API can act as any user; limit its network access to the proxy")
			return nil
		}
		res.Message = "remote session API runs without credentials"
		res.warn("every client that reaches the API can run commands; limit its network access")
		return nil
	}}
}

func secretCheck(provider, secretDir string) Check {
	return Check{Name: "provider", Run: func(_ context.Context, res *Result) error {
		auth, err := webhook.LoadAuth(secretDir)
		if err != nil {
			return err
		}
		var modes []string
		if auth.HMACSecret != "" {
			modes = append(modes, "HMAC-SHA256")
		}
		if auth.BearerToken != "" {
			modes = append(modes, "bearer token")
		}
		res.Message = provider + " secret supports " + strings.Join(modes, " and ")
		return nil
	}}
}

// EgressOptions configures the Egress check.
type EgressOptions struct {
	Load          func() (substrate.EgressConfig, error)
	ClusterDomain string
	ProviderHosts []string
	// SharedRunnerGroup is true if every repository of an organization can use the runners.
	SharedRunnerGroup bool
}

// Egress checks that the egress config parses and resolves to a policy.
func Egress(opts EgressOptions) Check {
	return Check{Name: "egress", Run: func(_ context.Context, res *Result) error {
		cfg, err := opts.Load()
		if err != nil {
			return err
		}
		cfg = substrate.QualifyEgressConfig(cfg, opts.ClusterDomain)
		tlsHosts, err := substrate.ResolveTLSHosts(cfg, opts.ProviderHosts)
		if err != nil {
			return err
		}
		res.Message = fmt.Sprintf("%d TLS hosts, %d HTTP rules, %d HTTPS rules", len(tlsHosts), len(cfg.HTTPRules), len(cfg.HTTPSRules))

		hosts := tlsHosts
		for _, rule := range cfg.HTTPRules {
			hosts = append(hosts, rule.Hostnames...)
		}
		for _, rule := range cfg.HTTPSRules {
			hosts = append(hosts, rule.Hostnames...)
		}
		var short []string
		for _, host := range hosts {
			if strings.HasSuffix(host, ".svc") {
				short = append(short, host)
			}
		}
		if len(short) > 0 {
			res.warn("sandboxes cannot resolve short hostnames %s without --cluster-domain", strings.Join(short, ", "))
		}
		if opts.SharedRunnerGroup && len(cfg.HTTPRules)+len(cfg.HTTPSRules) > 0 {
			res.warn("HTTP/HTTPS rules are open to every repository of the default runner group; use a dedicated runner group")
		}
		return nil
	}}
}

// SeedSource returns the active ActorTemplate and warm tag.
type SeedSource interface {
	ActiveSeed(ctx context.Context) (substrate.SeedRef, error)
}

// ControlPlane checks that ate-api-server answers and has a ready template. connect runs
// inside the check, so that a connection problem is reported like any other failure.
func ControlPlane(endpoint string, connect func() (SeedSource, func(), error), tagPrefix string, now func() time.Time) Check {
	return Check{Name: "substrate-api", Run: func(ctx context.Context, res *Result) error {
		res.detail("endpoint", endpoint)
		src, closeConn, err := connect()
		if err != nil {
			return err
		}
		defer closeConn()
		seed, err := src.ActiveSeed(ctx)
		if err != nil {
			return err
		}
		res.Message = fmt.Sprintf("active template %s", seed.TemplateName)
		res.detail("template", seed.TemplateName)
		switch {
		case seed.SourceTag != "":
			age := now().Sub(seed.TagCreateTime).Round(time.Second)
			res.Message += fmt.Sprintf(", warm tag %s is %s old", seed.SourceTag, age)
			res.detail("warm_tag", seed.SourceTag)
			res.detail("warm_tag_age", age.String())
		case tagPrefix != "":
			res.warn("no ready warm tag with prefix %q, so runners start from the base snapshot", tagPrefix)
		}
		return nil
	}}
}

// RouterOptions configures the Router check.
type RouterOptions struct {
	URL        string
	ServerName string
	CAFile     string
	CertFile   string
}

// rejectionWait is how long the Router check waits for the router to refuse the client
// certificate. In TLS 1.3 that refusal arrives only after the client's handshake is complete.
const rejectionWait = 500 * time.Millisecond

// Router checks the CA bundle and client certificate, and does a TLS handshake with
// atenet-router. It reports the client's SPIFFE ID, which the router must allow.
func Router(opts RouterOptions) Check {
	return Check{Name: "substrate-router", Run: func(ctx context.Context, res *Result) error {
		cert, err := tls.LoadX509KeyPair(opts.CertFile, opts.CertFile)
		if err != nil {
			return fmt.Errorf("load client certificate %s: %w", opts.CertFile, err)
		}
		spiffeID := spiffeID(cert.Leaf)
		if spiffeID != "" {
			res.detail("spiffe_id", spiffeID)
		}
		res.detail("client_cert_expires", cert.Leaf.NotAfter.UTC().Format(time.RFC3339))

		caPEM, err := os.ReadFile(opts.CAFile)
		if err != nil {
			return fmt.Errorf("load CA bundle: %w", err)
		}
		if !x509.NewCertPool().AppendCertsFromPEM(caPEM) {
			return fmt.Errorf("load CA bundle %s: no valid PEM certificates", opts.CAFile)
		}

		if err := substrate.ValidateRouterEndpoint(opts.URL, opts.ServerName); err != nil {
			return err
		}
		u, err := url.Parse(opts.URL)
		if err != nil {
			return err
		}
		port := u.Port()
		if port == "" {
			port = "443"
		}
		addr := net.JoinHostPort(u.Hostname(), port)
		dialer := tls.Dialer{Config: substrate.NewTLSSource(opts.CAFile, opts.CertFile).Config(opts.ServerName, true)}
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return fmt.Errorf("TLS handshake with %s: %w", addr, err)
		}
		defer conn.Close()
		if err := conn.SetReadDeadline(time.Now().Add(rejectionWait)); err != nil {
			return err
		}
		var timeout net.Error
		_, err = conn.Read(make([]byte, 1))
		if err != nil && !errors.Is(err, io.EOF) && !(errors.As(err, &timeout) && timeout.Timeout()) {
			return fmt.Errorf("%s refused the client certificate: %w", addr, err)
		}

		res.Message = fmt.Sprintf("TLS handshake with %s succeeded", addr)
		if spiffeID == "" {
			res.warn("the client certificate has no SPIFFE ID for atenet-router to allow")
		} else {
			res.Message += "; atenet-router must list this SPIFFE ID in ingressAllowedSPIFFEIDs"
		}
		return nil
	}}
}

func spiffeID(cert *x509.Certificate) string {
	for _, uri := range cert.URIs {
		if strings.EqualFold(uri.Scheme, "spiffe") {
			return uri.String()
		}
	}
	return ""
}

// PodCounter counts the pods of the WorkerPool.
type PodCounter interface {
	CountWorkerPods(ctx context.Context) (int, error)
}

// Kubernetes checks that the controller may list the pods of its WorkerPool.
func Kubernetes(connect func() (PodCounter, error), namespace, pool string) Check {
	return Check{Name: "kubernetes-rbac", Run: func(ctx context.Context, res *Result) error {
		pods, err := connect()
		if err != nil {
			return err
		}
		n, err := pods.CountWorkerPods(ctx)
		if err != nil {
			return err
		}
		res.Message = fmt.Sprintf("listed %d pods of WorkerPool %s/%s", n, namespace, pool)
		return nil
	}}
}

var (
	urlTokenPattern    = regexp.MustCompile(`https?://[^\s"'<>]+`)
	bearerTokenPattern = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+`)
)

// sanitizeErrorMessage strips embedded URL credentials/query parameters and Bearer tokens
// from diagnostic error messages before rendering them to text or JSON.
func sanitizeErrorMessage(msg string) string {
	msg = urlTokenPattern.ReplaceAllStringFunc(msg, func(raw string) string {
		trimmed := strings.TrimRight(raw, ".,;:)")
		trail := raw[len(trimmed):]
		u, err := url.Parse(trimmed)
		if err != nil || u.Host == "" {
			return raw
		}
		if u.User == nil && u.RawQuery == "" && u.Fragment == "" {
			return raw
		}
		u.User = nil
		u.RawQuery = ""
		u.Fragment = ""
		return u.String() + trail
	})
	return bearerTokenPattern.ReplaceAllString(msg, "Bearer [REDACTED]")
}
