package doctor

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/github"
	"github.com/jomcgi-org/ate-ci-runner/pkg/remote"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

func runOne(t *testing.T, check Check) Result {
	t.Helper()
	return Run(t.Context(), 5*time.Second, []Check{check}).Checks[0]
}

func wantResult(t *testing.T, res Result, status Status, messageParts ...string) {
	t.Helper()
	if res.Status != status {
		t.Errorf("status = %s, want %s (%+v)", res.Status, status, res)
	}
	for _, part := range messageParts {
		if !strings.Contains(res.Message, part) {
			t.Errorf("message %q does not contain %q", res.Message, part)
		}
	}
}

func TestRunReportsInOrderAndTimesOut(t *testing.T) {
	report := Run(t.Context(), 20*time.Millisecond, []Check{
		{Name: "slow", Run: func(ctx context.Context, res *Result) error {
			res.detail("k", "v")
			<-ctx.Done()
			return ctx.Err()
		}},
		{Name: "fine", Run: func(_ context.Context, res *Result) error { res.Message = "ok"; return nil }},
		{Name: "odd", Run: func(_ context.Context, res *Result) error { res.Message = "ok"; res.warn("but %d", 1); return nil }},
	})
	var text, js bytes.Buffer
	if err := report.Write(&text, "text"); err != nil {
		t.Fatal(err)
	}
	want := "[FAIL] slow: context deadline exceeded\n       k: v\n[PASS] fine: ok\n[WARN] odd: ok; but 1\n\none or more checks failed\n"
	if report.OK || text.String() != want {
		t.Errorf("ok=%v text:\n%s\nwant:\n%s", report.OK, text.String(), want)
	}
	if err := report.Write(&js, "json"); err != nil {
		t.Fatal(err)
	}
	var decoded Report
	if err := json.Unmarshal(js.Bytes(), &decoded); err != nil || len(decoded.Checks) != 3 || decoded.Checks[2].Status != StatusWarn {
		t.Errorf("json round trip: err=%v report=%+v", err, decoded)
	}

	// A warning alone does not fail the report.
	if !Run(t.Context(), time.Second, []Check{{Name: "w", Run: func(_ context.Context, res *Result) error { res.warn("w"); return nil }}}).OK {
		t.Error("warnings must not fail the report")
	}
}

type fakeFinder struct {
	found *scaleset.RunnerScaleSet
	err   error
}

func (f fakeFinder) FindScaleSet(context.Context) (int, *scaleset.RunnerScaleSet, error) {
	return 7, f.found, f.err
}

func TestGitHubProviderCheck(t *testing.T) {
	cfg := github.Config{RegistrationURL: "https://github.com/my-org", ScaleSetName: "runners", RunnerGroup: "ci"}
	check := func(f fakeFinder, newErr error) Result {
		return runOne(t, githubCheck(cfg, func() (ScaleSetFinder, error) { return f, newErr }))
	}
	matching := &scaleset.RunnerScaleSet{ID: 42, Name: "runners", Labels: []scaleset.Label{{Name: "runners"}}}
	wantResult(t, check(fakeFinder{found: matching}, nil), StatusPass, "id 42")
	wantResult(t, check(fakeFinder{found: &scaleset.RunnerScaleSet{ID: 42, Name: "runners"}}, nil), StatusWarn, "labels differ")
	wantResult(t, check(fakeFinder{}, nil), StatusPass, "does not exist yet")
	wantResult(t, check(fakeFinder{err: errors.New("no runner group")}, nil), StatusFail, "no runner group")
	wantResult(t, check(fakeFinder{}, errors.New("no credentials")), StatusFail, "no credentials")

	// The real constructor reads the secret directory.
	cfg.SecretDir = t.TempDir()
	wantResult(t, runOne(t, GitHubProvider(cfg)), StatusFail, "credentials")

	// Embedded credentials in errors or URLs must never leak into reports.
	leaked := runOne(t, Check{Name: "leak", Run: func(context.Context, *Result) error {
		return errors.New("GET https://alice:supersecret@ghes.example.com/org?token=tok123 failed: Authorization Bearer ghp_secret999")
	}})
	if strings.Contains(leaked.Message, "supersecret") || strings.Contains(leaked.Message, "tok123") || strings.Contains(leaked.Message, "ghp_secret999") {
		t.Fatalf("sanitized error leaked secret: %q", leaked.Message)
	}
	if !strings.Contains(leaked.Message, "https://ghes.example.com/org") || !strings.Contains(leaked.Message, "Bearer [REDACTED]") {
		t.Fatalf("unexpected sanitized message: %q", leaked.Message)
	}
}

func TestWebhookProviderCheck(t *testing.T) {
	dir := t.TempDir()
	wantResult(t, runOne(t, WebhookProvider(dir)), StatusFail, "no token or hmac-secret")
	if err := os.WriteFile(filepath.Join(dir, "hmac-secret"), []byte("very-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	res := runOne(t, WebhookProvider(dir))
	wantResult(t, res, StatusPass, "HMAC-SHA256")
	if strings.Contains(res.Message, "very-secret") {
		t.Error("the report must not contain secrets")
	}
}

func TestRemoteProviderCheck(t *testing.T) {
	wantResult(t, runOne(t, RemoteProvider(remote.Config{SecretDir: t.TempDir()})), StatusFail, "no token or hmac-secret")
	wantResult(t, runOne(t, RemoteProvider(remote.Config{AllowUnauthenticated: true})), StatusWarn, "without credentials")

	header := remote.Config{SecretDir: t.TempDir(), IdentityHeader: "X-User"}
	wantResult(t, runOne(t, RemoteProvider(header)), StatusFail, "no token or hmac-secret")
	if err := os.WriteFile(filepath.Join(header.SecretDir, "token"), []byte("very-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantResult(t, runOne(t, RemoteProvider(header)), StatusPass, "bearer token", "identity header X-User")
	header.AllowUnauthenticated = true
	wantResult(t, runOne(t, RemoteProvider(header)), StatusWarn, "X-User without credentials", "act as any user")
	wantResult(t, runOne(t, RemoteProvider(remote.Config{AllowUnauthenticated: true, AllowedUsers: []string{"a"}})), StatusFail, "require an identity header")
}

func TestRemoteProviderOIDCCheck(t *testing.T) {
	keys := `{"keys":[{"kty":"OKP","crv":"Ed25519","x":"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"}]}`
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/keys" {
			_, _ = io.WriteString(w, keys)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": srv.URL, "jwks_uri": srv.URL + "/keys"})
	}))
	defer srv.Close()
	// SecretDir is not used in this mode.
	cfg := remote.Config{SecretDir: "/missing", OIDCIssuer: srv.URL, OIDCAudience: "ate"}
	res := runOne(t, RemoteProvider(cfg))
	wantResult(t, res, StatusPass, "signing keys are reachable", "usable signing keys: 1")
	if res.Details["issuer"] != srv.URL || res.Details["jwks_url"] != srv.URL+"/keys" || res.Details["audience"] != "ate" {
		t.Errorf("details = %v", res.Details)
	}
	// Keys whose declared algorithm the verifier refuses do not count as usable.
	keys = `{"keys":[{"kty":"OKP","crv":"Ed25519","alg":"HS256","x":"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"}]}`
	wantResult(t, runOne(t, RemoteProvider(cfg)), StatusFail, "no usable signing key")
	keys = `{"keys":[]}`
	wantResult(t, runOne(t, RemoteProvider(cfg)), StatusFail, "no usable signing key")
	cfg.OIDCAudience = ""
	wantResult(t, runOne(t, RemoteProvider(cfg)), StatusFail, "audience is required")
	srv.Close()
	cfg.OIDCAudience = "ate"
	wantResult(t, runOne(t, RemoteProvider(cfg)), StatusFail, "OIDC discovery")
}

func TestEgressCheck(t *testing.T) {
	rule := []substrate.HTTPEgressRule{{Hostnames: []string{"rbe.build.svc"}, Ports: []int32{50051}}}
	check := func(cfg substrate.EgressConfig, loadErr error, mutate func(*EgressOptions)) Result {
		opts := EgressOptions{
			Load:          func() (substrate.EgressConfig, error) { return cfg, loadErr },
			ClusterDomain: "cluster.local",
			ProviderHosts: []string{"github.com"},
		}
		if mutate != nil {
			mutate(&opts)
		}
		return runOne(t, Egress(opts))
	}
	good := substrate.EgressConfig{Presets: []string{"corp"}, ExtraPresets: map[string][]string{"corp": {"a.example.com"}}, HTTPRules: rule}
	wantResult(t, check(good, nil, nil), StatusPass, "2 TLS hosts, 1 HTTP rules, 0 HTTPS rules")
	wantResult(t, check(good, nil, func(o *EgressOptions) { o.ClusterDomain = "" }), StatusWarn, "rbe.build.svc", "--cluster-domain")
	wantResult(t, check(good, nil, func(o *EgressOptions) { o.SharedRunnerGroup = true }), StatusWarn, "dedicated runner group")
	wantResult(t, check(substrate.EgressConfig{}, nil, func(o *EgressOptions) { o.SharedRunnerGroup = true }), StatusPass)
	wantResult(t, check(substrate.EgressConfig{Presets: []string{"nope"}}, nil, nil), StatusFail, `unknown egress preset "nope"`)
	wantResult(t, check(substrate.EgressConfig{}, errors.New("yaml: bad"), nil), StatusFail, "yaml: bad")
}

type fakeSeed struct {
	seed substrate.SeedRef
	err  error
}

func (f fakeSeed) ActiveSeed(context.Context) (substrate.SeedRef, error) { return f.seed, f.err }

func TestControlPlaneCheck(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	check := func(f fakeSeed, tagPrefix string) Result {
		closed := false
		res := runOne(t, ControlPlane("api:443", func() (SeedSource, func(), error) {
			return f, func() { closed = true }, nil
		}, tagPrefix, func() time.Time { return now }))
		if !closed {
			t.Error("the connection must be closed")
		}
		return res
	}
	res := check(fakeSeed{seed: substrate.SeedRef{TemplateName: "gs-1", SourceTag: "t-1", TagCreateTime: now.Add(-90 * time.Second)}}, "t-")
	wantResult(t, res, StatusPass, "gs-1", "t-1 is 1m30s old")
	if res.Details["warm_tag_age"] != "1m30s" || res.Details["endpoint"] != "api:443" {
		t.Errorf("unexpected details %v", res.Details)
	}
	wantResult(t, check(fakeSeed{seed: substrate.SeedRef{TemplateName: "gs-1"}}, "t-"), StatusWarn, "no ready warm tag")
	wantResult(t, check(fakeSeed{seed: substrate.SeedRef{TemplateName: "gs-1"}}, ""), StatusPass, "gs-1")
	wantResult(t, check(fakeSeed{err: errors.New("no ready actor template")}, ""), StatusFail, "no ready actor template")
	wantResult(t, runOne(t, ControlPlane("api:443", func() (SeedSource, func(), error) {
		return nil, nil, errors.New("dial failed")
	}, "", time.Now)), StatusFail, "dial failed")
}

type fakeCounter struct{ err error }

func (f fakeCounter) CountWorkerPods(context.Context) (int, error) { return 3, f.err }

func TestKubernetesCheck(t *testing.T) {
	check := func(err error) Result {
		return runOne(t, Kubernetes(func() (PodCounter, error) { return fakeCounter{err}, nil }, "ns", "pool"))
	}
	wantResult(t, check(nil), StatusPass, "listed 3 pods of WorkerPool ns/pool")
	wantResult(t, check(errors.New("HTTP 403")), StatusFail, "HTTP 403")
}

// testCA issues certificates for the router tests.
type testCA struct {
	t    *testing.T
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T) *testCA {
	ca := &testCA{t: t}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if ca.cert, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	ca.key = key
	return ca
}

func (ca *testCA) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
}

func (ca *testCA) issue(dnsName, uri string) []byte {
	ca.t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		ca.t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if dnsName != "" {
		tpl.DNSNames = []string{dnsName}
	}
	if uri != "" {
		u, err := url.Parse(uri)
		if err != nil {
			ca.t.Fatal(err)
		}
		tpl.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		ca.t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		ca.t.Fatal(err)
	}
	return append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...)
}

func TestRouterCheck(t *testing.T) {
	const (
		serverName = "atenet-router.ate-system.svc"
		spiffe     = "spiffe://cluster.local/ns/ate-system/sa/ate-ci-runner"
	)
	ca, otherCA := newTestCA(t), newTestCA(t)
	serverBundle := ca.issue(serverName, "")
	serverCert, err := tls.X509KeyPair(serverBundle, serverBundle)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AddCert(ca.cert)
	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAs,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn) // handshakes, then waits like an HTTP server
			}(conn)
		}
	}()

	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := RouterOptions{
		URL:        "https://" + lis.Addr().String(),
		ServerName: serverName,
		CAFile:     write("ca.pem", ca.pem()),
		CertFile:   write("client.pem", ca.issue("", spiffe)),
	}
	check := func(mutate func(*RouterOptions)) Result {
		opts := good
		mutate(&opts)
		return runOne(t, Router(opts))
	}

	res := check(func(*RouterOptions) {})
	wantResult(t, res, StatusPass, "succeeded", "ingressAllowedSPIFFEIDs")
	if res.Details["spiffe_id"] != spiffe {
		t.Errorf("spiffe_id = %q, want %q", res.Details["spiffe_id"], spiffe)
	}

	// The operator needs the SPIFFE ID most when the router refuses the certificate.
	res = check(func(o *RouterOptions) { o.CertFile = write("other.pem", otherCA.issue("", spiffe)) })
	wantResult(t, res, StatusFail, "refused the client certificate")
	if res.Details["spiffe_id"] != spiffe {
		t.Errorf("failed check: spiffe_id = %q, want %q", res.Details["spiffe_id"], spiffe)
	}

	wantResult(t, check(func(o *RouterOptions) { o.CertFile = write("no-id.pem", ca.issue("", "")) }), StatusWarn, "no SPIFFE ID")
	wantResult(t, check(func(o *RouterOptions) { o.CAFile = write("other-ca.pem", otherCA.pem()) }), StatusFail, "TLS handshake")
	wantResult(t, check(func(o *RouterOptions) { o.ServerName = "wrong.example.com" }), StatusFail, "TLS handshake")
	wantResult(t, check(func(o *RouterOptions) { o.CAFile = write("empty.pem", nil) }), StatusFail, "CA bundle")
	wantResult(t, check(func(o *RouterOptions) { o.CertFile = "/missing" }), StatusFail, "client certificate")
	wantResult(t, check(func(o *RouterOptions) { o.URL = "http://router" }), StatusFail, "https")
}
