package remote

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func b64(raw []byte) string { return base64.RawURLEncoding.EncodeToString(raw) }

// jwkOf returns the JWK of a public key.
func jwkOf(t *testing.T, kid string, key crypto.PublicKey) map[string]any {
	t.Helper()
	jwk := map[string]any{"kid": kid, "use": "sig"}
	switch k := key.(type) {
	case *rsa.PublicKey:
		jwk["kty"], jwk["n"], jwk["e"] = "RSA", b64(k.N.Bytes()), b64(big.NewInt(int64(k.E)).Bytes())
	case *ecdsa.PublicKey:
		point, err := k.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		half := len(point) / 2
		jwk["kty"], jwk["crv"], jwk["x"], jwk["y"] = "EC", k.Params().Name, b64(point[1:1+half]), b64(point[1+half:])
	case ed25519.PublicKey:
		jwk["kty"], jwk["crv"], jwk["x"] = "OKP", "Ed25519", b64(k)
	}
	return jwk
}

// idp is an OIDC issuer.
type idp struct {
	t   *testing.T
	srv *httptest.Server

	mu        sync.Mutex
	keys      []map[string]any
	issuer    string // in the discovery document
	jwksURI   string
	status    int
	fetches   int
	discovers int
}

func (p *idp) set(change func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change()
}

func (p *idp) counts() (discovers, fetches int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.discovers, p.fetches
}

func newIDP(t *testing.T, start func(http.Handler) *httptest.Server) *idp {
	t.Helper()
	p := &idp{t: t, status: http.StatusOK}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.discovers++
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": p.issuer, "jwks_uri": p.jwksURI})
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.fetches++
		w.WriteHeader(p.status)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": p.keys})
	})
	mux.Handle("GET /moved", http.RedirectHandler("/keys", http.StatusFound))
	mux.HandleFunc("GET /large", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"keys":[],"x":"` + strings.Repeat("x", maxOIDCResponse) + `"}`))
	})
	p.srv = start(mux)
	t.Cleanup(p.srv.Close)
	p.issuer, p.jwksURI = p.srv.URL, p.srv.URL+"/keys"
	return p
}

func (p *idp) config() Config {
	return Config{OIDCIssuer: p.srv.URL, OIDCAudience: "ate"}
}

// claims returns valid claims with changes on top. A nil value removes a claim.
func (p *idp) claims(changes jwt.MapClaims) jwt.MapClaims {
	c := jwt.MapClaims{"iss": p.srv.URL, "aud": "ate", "sub": "alice", "exp": time.Now().Add(time.Hour).Unix()}
	for k, v := range changes {
		if v == nil {
			delete(c, k)
		} else {
			c[k] = v
		}
	}
	return c
}

func sign(t *testing.T, method jwt.SigningMethod, kid string, key any, claims jwt.MapClaims, header ...string) string {
	t.Helper()
	token := jwt.NewWithClaims(method, claims)
	if kid != "" {
		token.Header["kid"] = kid
	}
	for _, name := range header {
		token.Header[name] = []string{"x"}
	}
	raw, err := token.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func bearerRequest(token string) *http.Request {
	return &http.Request{Header: http.Header{"Authorization": {"Bearer " + token}}}
}

func newVerifier(t *testing.T, cfg Config) *oidcVerifier {
	t.Helper()
	if err := cfg.ValidateAuth(); err != nil {
		t.Fatal(err)
	}
	v, err := newOIDCVerifier(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func ecKey(t *testing.T, curve elliptic.Curve) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func rsaKey(t *testing.T, bits int) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestOIDCAlgorithms(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	rsaPriv := rsaKey(t, 2048)
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p256, p384, p521 := ecKey(t, elliptic.P256()), ecKey(t, elliptic.P384()), ecKey(t, elliptic.P521())
	pinned := jwkOf(t, "pinned", &rsaPriv.PublicKey)
	pinned["alg"] = "RS256"
	encryption := jwkOf(t, "enc", &rsaPriv.PublicKey)
	encryption["use"] = "enc"
	wrapping := jwkOf(t, "wrap", &rsaPriv.PublicKey)
	wrapping["key_ops"] = []string{"wrapKey"}
	p.keys = []map[string]any{
		{"kty": "future"}, {"kty": 7}, {"kty": "oct", "kid": "oct", "k": b64([]byte("secret"))}, pinned, encryption, wrapping,
		jwkOf(t, "rsa", &rsaPriv.PublicKey), jwkOf(t, "ed", edPub),
		jwkOf(t, "p256", &p256.PublicKey), jwkOf(t, "p384", &p384.PublicKey), jwkOf(t, "p521", &p521.PublicKey),
	}
	v := newVerifier(t, p.config())

	for _, tc := range []struct {
		method jwt.SigningMethod
		kid    string
		key    any
	}{
		{jwt.SigningMethodRS256, "rsa", rsaPriv}, {jwt.SigningMethodRS384, "rsa", rsaPriv}, {jwt.SigningMethodRS512, "rsa", rsaPriv},
		{jwt.SigningMethodPS256, "rsa", rsaPriv}, {jwt.SigningMethodPS384, "rsa", rsaPriv}, {jwt.SigningMethodPS512, "rsa", rsaPriv},
		{jwt.SigningMethodES256, "p256", p256}, {jwt.SigningMethodES384, "p384", p384}, {jwt.SigningMethodES512, "p521", p521},
		{jwt.SigningMethodEdDSA, "ed", edPriv}, {jwt.SigningMethodRS256, "pinned", rsaPriv},
		{jwt.SigningMethodES256, "", p256}, // without a key ID, any key that fits
	} {
		got, err := v.identify(bearerRequest(sign(t, tc.method, tc.kid, tc.key, p.claims(nil))))
		if err != nil || got.id != "alice" {
			t.Errorf("%s with key %q: %+v, %v", tc.method.Alg(), tc.kid, got, err)
		}
	}

	pubDER, err := x509.MarshalPKIXPublicKey(&rsaPriv.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
	good := sign(t, jwt.SigningMethodRS256, "rsa", rsaPriv, p.claims(nil))
	parts := strings.Split(good, ".")
	forged, _ := json.Marshal(p.claims(jwt.MapClaims{"sub": "root"}))
	for name, token := range map[string]string{
		"none":                     sign(t, jwt.SigningMethodNone, "rsa", jwt.UnsafeAllowNoneSignatureType, p.claims(nil)),
		"none with a signature":    b64([]byte(`{"alg":"none","kid":"rsa"}`)) + "." + parts[1] + "." + parts[2],
		"HMAC with the PEM key":    sign(t, jwt.SigningMethodHS256, "rsa", pubPEM, p.claims(nil)),
		"HMAC with the modulus":    sign(t, jwt.SigningMethodHS256, "rsa", rsaPriv.N.Bytes(), p.claims(nil)),
		"HMAC with a set key":      sign(t, jwt.SigningMethodHS256, "oct", []byte("secret"), p.claims(nil)),
		"algorithm the key bans":   sign(t, jwt.SigningMethodPS256, "pinned", rsaPriv, p.claims(nil)),
		"encryption key":           sign(t, jwt.SigningMethodRS256, "enc", rsaPriv, p.claims(nil)),
		"wrapping key":             sign(t, jwt.SigningMethodRS256, "wrap", rsaPriv, p.claims(nil)),
		"key of another type":      sign(t, jwt.SigningMethodES256, "rsa", p256, p.claims(nil)),
		"key of another curve":     sign(t, jwt.SigningMethodES256, "p384", p256, p.claims(nil)),
		"key of someone else":      sign(t, jwt.SigningMethodES256, "p256", ecKey(t, elliptic.P256()), p.claims(nil)),
		"changed claims":           parts[0] + "." + b64(forged) + "." + parts[2],
		"no signature":             parts[0] + "." + parts[1] + ".",
		"critical extension":       sign(t, jwt.SigningMethodRS256, "rsa", rsaPriv, p.claims(nil), "crit"),
		"key ID that is no string": sign(t, jwt.SigningMethodRS256, "", rsaPriv, p.claims(nil), "kid"),
		"garbage":                  "a.b.c",
		"empty":                    "",
	} {
		if got, err := v.identify(bearerRequest(token)); err == nil {
			t.Errorf("%s: accepted as %+v", name, got)
		}
	}
	for name, header := range map[string][]string{
		"no header": nil, "two headers": {"Bearer " + good, "Bearer " + good}, "basic": {"Basic " + good}, "bare token": {good},
	} {
		if _, err := v.identify(&http.Request{Header: http.Header{"Authorization": header}}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestOIDCClaims(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	key := ecKey(t, elliptic.P256())
	p.keys = []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	now := time.Now()
	for _, tc := range []struct {
		name   string
		user   string // claim
		claims jwt.MapClaims
		want   string // user ID, or "" if refused
	}{
		{"valid", "", nil, "alice"},
		{"several audiences", "", jwt.MapClaims{"aud": []string{"x", "ate"}}, "alice"},
		{"within the leeway", "", jwt.MapClaims{"exp": now.Add(-10 * time.Second).Unix(), "nbf": now.Add(10 * time.Second).Unix()}, "alice"},
		{"email", "email", jwt.MapClaims{"email": "a@example.com"}, "a@example.com"},
		{"verified email", "email", jwt.MapClaims{"email": "a@example.com", "email_verified": true}, "a@example.com"},
		{"unverified email", "email", jwt.MapClaims{"email": "a@example.com", "email_verified": false}, ""},
		{"wrong issuer", "", jwt.MapClaims{"iss": "https://evil.example"}, ""},
		{"issuer with a slash", "", jwt.MapClaims{"iss": p.srv.URL + "/"}, ""},
		{"no issuer", "", jwt.MapClaims{"iss": nil}, ""},
		{"wrong audience", "", jwt.MapClaims{"aud": "other"}, ""},
		{"no audience", "", jwt.MapClaims{"aud": nil}, ""},
		{"expired", "", jwt.MapClaims{"exp": now.Add(-time.Minute).Unix()}, ""},
		{"no expiry", "", jwt.MapClaims{"exp": nil}, ""},
		{"not valid yet", "", jwt.MapClaims{"nbf": now.Add(time.Minute).Unix()}, ""},
		{"no user", "", jwt.MapClaims{"sub": nil}, ""},
		{"empty user", "", jwt.MapClaims{"sub": ""}, ""},
		{"blank user", "", jwt.MapClaims{"sub": " "}, ""},
		{"numeric user", "", jwt.MapClaims{"sub": 7}, ""},
		{"control character", "", jwt.MapClaims{"sub": "a\nb"}, ""},
		{"long user", "", jwt.MapClaims{"sub": strings.Repeat("a", 257)}, ""},
		{"other claim missing", "email", nil, ""},
		{"email by pointer", "/email", jwt.MapClaims{"email": "a@example.com"}, "a@example.com"},
		{"unverified email by pointer", "/email", jwt.MapClaims{"email": "a@example.com", "email_verified": false}, ""},
		{"nested user", "/a~1b/id", jwt.MapClaims{"a/b": map[string]any{"id": "bob"}}, "bob"},
		{"nested user missing", "/a~1b/id", jwt.MapClaims{"a/b": map[string]any{}}, ""},
		{"nested user of a wrong type", "/a~1b", jwt.MapClaims{"a/b": map[string]any{"id": "bob"}}, ""},
		{"groups of a wrong type", "", jwt.MapClaims{"groups": 7}, ""},
		{"group of a wrong type", "", jwt.MapClaims{"groups": []any{"dev", 1}}, ""},
	} {
		cfg := p.config()
		cfg.OIDCUserClaim, cfg.OIDCGroupsClaim = tc.user, "groups"
		got, err := newVerifier(t, cfg).identify(bearerRequest(sign(t, jwt.SigningMethodES256, "k", key, p.claims(tc.claims))))
		if got.id != tc.want || (err == nil) != (tc.want != "") {
			t.Errorf("%s: %+v, %v, want %q", tc.name, got, err, tc.want)
		}
	}
}

func TestLookupClaim(t *testing.T) {
	claims := map[string]any{
		"sub": "alice", "a.b": "dotted", "null": nil,
		"actor.ate.dev": map[string]any{"atespace": "factory", "deep": map[string]any{"x": 1.0}},
		"a/b":           map[string]any{"c~d": "both"},
		"~1":            "tilde one", "/": "slash",
		"list": []any{"x"},
	}
	for _, tc := range []struct {
		path string
		want any
		ok   bool
	}{
		{"sub", "alice", true},
		{"a.b", "dotted", true},
		{"a/b/c~d", nil, false}, // no pointer without the leading slash
		{"actor.ate.dev/atespace", nil, false},
		{"", nil, false},
		{"/sub", "alice", true},
		{"/null", nil, true},
		{"/actor.ate.dev/atespace", "factory", true},
		{"/actor.ate.dev/deep/x", 1.0, true},
		{"/a~1b/c~0d", "both", true},
		{"/~01", "tilde one", true}, // ~1 is unescaped first
		{"/~1", "slash", true},
		{"/actor.ate.dev/missing", nil, false},
		{"/missing/atespace", nil, false},
		{"/sub/x", nil, false},
		{"/null/x", nil, false},
		{"/list/0", nil, false},
		{"/", nil, false},
		{"/sub~2", nil, false},
	} {
		if got, ok := lookupClaim(claims, tc.path); got != tc.want || ok != tc.ok {
			t.Errorf("%q: %v, %v, want %v, %v", tc.path, got, ok, tc.want, tc.ok)
		}
	}
}

func TestOIDCGroups(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	key := ecKey(t, elliptic.P256())
	p.keys = []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	for _, tc := range []struct {
		name, claim string
		claims      jwt.MapClaims
		want        []string
		ok          bool
	}{
		{"list", "groups", jwt.MapClaims{"groups": []string{"a", "b"}}, []string{"a", "b"}, true},
		{"empty list", "groups", jwt.MapClaims{"groups": []string{}}, nil, true},
		{"missing", "groups", nil, nil, true},
		{"not configured", "", jwt.MapClaims{"groups": 7}, nil, true},
		{"one string", "groups", jwt.MapClaims{"groups": "a"}, []string{"a"}, true},
		{"one exact string", "groups", jwt.MapClaims{"groups": " a,b "}, []string{" a,b "}, true},
		{"nested list", "/realm_access/roles", jwt.MapClaims{"realm_access": map[string]any{"roles": []string{"a"}}}, []string{"a"}, true},
		{"nested string", "/a/b", jwt.MapClaims{"a": map[string]any{"b": "c"}}, []string{"c"}, true},
		{"nested missing", "/a/b", jwt.MapClaims{"a": map[string]any{}}, nil, true},
		{"empty string", "groups", jwt.MapClaims{"groups": ""}, nil, false},
		{"nested empty string", "/a/b", jwt.MapClaims{"a": map[string]any{"b": ""}}, nil, false},
		{"number", "groups", jwt.MapClaims{"groups": 7}, nil, false},
		{"bool", "groups", jwt.MapClaims{"groups": true}, nil, false},
		{"object", "groups", jwt.MapClaims{"groups": map[string]any{"a": "b"}}, nil, false},
		{"null", "/a/b", jwt.MapClaims{"a": map[string]any{"b": nil}}, nil, false},
		{"mixed list", "groups", jwt.MapClaims{"groups": []any{"a", 1}}, nil, false},
	} {
		cfg := p.config()
		cfg.OIDCGroupsClaim = tc.claim
		got, err := newVerifier(t, cfg).identify(bearerRequest(sign(t, jwt.SigningMethodES256, "k", key, p.claims(tc.claims))))
		if !slices.Equal(got.groups, tc.want) || (err == nil) != tc.ok {
			t.Errorf("%s: %q, %v, want %q", tc.name, got.groups, err, tc.want)
		}
	}
}

// Agent Substrate signs the tokens of actors, and of workers that act for them, with the same keys.
func TestOIDCSubstrateActorTokens(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	key := ecKey(t, elliptic.P256())
	p.keys = []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	identity := func(atespace string) map[string]any {
		return map[string]any{"atespace": atespace, "actorName": "agent-1", "actorUID": "4f9c3a1e"}
	}
	headers := func(claims jwt.MapClaims) http.Header {
		claims["aud"] = []string{"ate"}
		return http.Header{"Authorization": {"Bearer " + sign(t, jwt.SigningMethodES256, "k", key, p.claims(claims))}}
	}
	actor := headers(jwt.MapClaims{"sub": "actor/factory/agent-1", "actor.ate.dev": identity("factory")})
	other := headers(jwt.MapClaims{"sub": "actor/other/agent-1", "actor.ate.dev": identity("other")})
	worker := headers(jwt.MapClaims{"sub": "worker-for-actor/factory/agent-1", "worker-for-actor.ate.dev": identity("factory")})
	for name, limit := range map[string]func(*Config){
		"allowed": func(c *Config) { c.AllowedGroups = []string{"factory"} },
		"admin":   func(c *Config) { c.AdminGroups, c.AllowedUsers = []string{"factory"}, []string{"root"} },
	} {
		h := newHarness(t, func(c *Config) {
			c.AllowUnauthenticated = false
			c.OIDCIssuer, c.OIDCAudience, c.OIDCGroupsClaim = p.srv.URL, "ate", "/actor.ate.dev/atespace"
			limit(c)
		})
		for _, call := range []struct {
			who     string
			headers http.Header
			want    int
		}{{"actor", actor, 200}, {"actor of another atespace", other, 403}, {"worker for the actor", worker, 403}} {
			if status, body := h.call(http.MethodGet, "/v1/sessions", call.headers); status != call.want {
				t.Errorf("%s: %s: %d %s, want %d", name, call.who, status, body, call.want)
			}
		}
	}
}

// All pods of a ServiceAccount have the same sub claim. The pod name separates them.
func TestOIDCProjectedServiceAccountTokens(t *testing.T) {
	const issuer = "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE"
	p := newIDP(t, httptest.NewServer)
	key := rsaKey(t, 2048)
	p.keys = []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	h := newHarness(t, func(c *Config) {
		c.AllowUnauthenticated = false
		c.OIDCIssuer, c.OIDCJWKSURL, c.OIDCAudience = issuer, p.jwksURI, "ate-ci-runner"
		c.OIDCUserClaim, c.OIDCGroupsClaim = "/kubernetes.io/pod/name", "/kubernetes.io/namespace"
		c.AllowedGroups = []string{"coder"}
		c.MaxActive, c.MaxActivePerUser = 4, 1
	})
	pod := func(namespace, name string) http.Header {
		now := time.Now()
		return http.Header{"Authorization": {"Bearer " + sign(t, jwt.SigningMethodRS256, "k", key, jwt.MapClaims{
			"iss": issuer, "aud": []string{"ate-ci-runner"}, "sub": "system:serviceaccount:" + namespace + ":coder-workspace",
			"iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(), "jti": "1a2b",
			"kubernetes.io": map[string]any{
				"namespace":      namespace,
				"node":           map[string]any{"name": "ip-10-0-0-1", "uid": "n1"},
				"pod":            map[string]any{"name": name, "uid": "uid-" + name},
				"serviceaccount": map[string]any{"name": "coder-workspace", "uid": "s1"},
			},
		})}}
	}
	exec := func(headers http.Header, id string) (int, string) {
		t.Helper()
		status, _, body := h.do(h.request(id, echo("x")), headers)
		return status, body
	}
	a, b := pod("coder", "ws-a"), pod("coder", "ws-b")
	for _, headers := range []http.Header{a, b} {
		if status, body := exec(headers, "s1"); status != http.StatusOK {
			t.Fatalf("exec = %d %s", status, body)
		}
	}
	h.wantCalls("create a1 tag-1", "create a2 tag-1")
	if h.stateOf("ws-a", "s1") != StateRunning || h.stateOf("ws-b", "s1") != StateRunning {
		t.Error("the pods have no separate sessions")
	}
	if status, body := h.call(http.MethodGet, "/v1/sessions", a); status != http.StatusOK || !strings.Contains(body, `"owner":"ws-a"`) || strings.Contains(body, "ws-b") {
		t.Errorf("list = %d %s", status, body)
	}
	if status, body := h.call(http.MethodDelete, "/v1/sessions/s1?owner=ws-b", a); status != http.StatusForbidden {
		t.Errorf("delete of another pod's session = %d %s", status, body)
	}

	// Each pod has its own limit of one active session.
	h.hangWith("ws-a", "s1", a)
	if status, body := exec(a, "s2"); status != http.StatusTooManyRequests || !strings.Contains(body, "of this user are busy (limit 1)") {
		t.Errorf("second session = %d %s", status, body)
	}
	if status, body := exec(b, "s1"); status != http.StatusOK {
		t.Errorf("exec of the other pod = %d %s", status, body)
	}

	if status, body := exec(pod("default", "ws-a"), "s1"); status != http.StatusForbidden {
		t.Errorf("pod of another namespace = %d %s, want 403", status, body)
	}
}

func TestOIDCKeyCacheAndRotation(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	first, second := ecKey(t, elliptic.P256()), ecKey(t, elliptic.P256())
	p.keys = []map[string]any{jwkOf(t, "1", &first.PublicKey)}
	v := newVerifier(t, p.config())
	now := time.Now()
	v.now = func() time.Time { return now }
	exp := jwt.MapClaims{"exp": now.Add(24 * time.Hour).Unix()}
	use := func(kid string, key *ecdsa.PrivateKey) error {
		_, err := v.identify(bearerRequest(sign(t, jwt.SigningMethodES256, kid, key, p.claims(exp))))
		return err
	}
	step := func(name string, err error, wantErr error, wantFetches int) {
		t.Helper()
		if !errors.Is(err, wantErr) || (err == nil) != (wantErr == nil) {
			t.Errorf("%s: got %v, want %v", name, err, wantErr)
		}
		if _, fetches := p.counts(); fetches != wantFetches {
			t.Errorf("%s: %d fetches, want %d", name, fetches, wantFetches)
		}
	}
	step("first token", use("1", first), nil, 1)
	step("cached", use("1", first), nil, 1)

	p.set(func() { p.keys = []map[string]any{jwkOf(t, "2", &second.PublicKey)} })
	step("rotated within the refresh interval", use("2", second), errUnknownKey, 1)
	step("old key", use("1", first), nil, 1)
	now = now.Add(jwksRefreshInterval)
	step("rotated", use("2", second), nil, 2)
	step("withdrawn key", use("1", first), errUnknownKey, 2)
	for range 20 {
		step("made-up key ID", use("x", first), errUnknownKey, 2)
	}

	now = now.Add(jwksTTL)
	step("expired cache", use("2", second), nil, 3)

	// Without the issuer, the keys end with their TTL.
	p.set(func() { p.status = http.StatusInternalServerError })
	now = now.Add(jwksTTL - time.Second)
	step("issuer down, cached", use("2", second), nil, 3)
	step("issuer down, unknown key", use("x", second), errIdentityProvider, 4)
	step("issuer down, still cached", use("2", second), nil, 4)
	now = now.Add(time.Second)
	step("issuer down, cache expired", use("2", second), errIdentityProvider, 4)
	p.set(func() { p.status = http.StatusOK })
	now = now.Add(jwksRefreshInterval)
	step("issuer back", use("2", second), nil, 5)
}

func TestOIDCConcurrentRequestsFetchOnce(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	key := ecKey(t, elliptic.P256())
	p.keys = []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	v := newVerifier(t, p.config())
	token := sign(t, jwt.SigningMethodES256, "k", key, p.claims(nil))
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if _, err := v.identify(bearerRequest(token)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if discovers, fetches := p.counts(); discovers != 1 || fetches != 1 {
		t.Errorf("%d discoveries and %d fetches, want 1", discovers, fetches)
	}
}

func TestOIDCDiscoveryAndKeySet(t *testing.T) {
	p := newIDP(t, httptest.NewTLSServer)
	key := ecKey(t, elliptic.P256())
	good := []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	weak := jwkOf(t, "weak", &rsa.PublicKey{N: new(big.Int).Lsh(big.NewInt(1), 1023), E: 65537})
	offCurve := maps.Clone(good[0])
	offCurve["y"] = offCurve["x"]
	badEC := jwkOf(t, "bad-ec", &ecKey(t, elliptic.P256()).PublicKey)
	badEC["alg"] = "ES384"
	badRSA := jwkOf(t, "bad-rsa", &rsaKey(t, 2048).PublicKey)
	badRSA["alg"] = "HS256"
	for name, tc := range map[string]struct {
		config func(*Config)
		idp    func()
		want   string // "" if the check passes
	}{
		"discovery":            {nil, nil, ""},
		"explicit URL":         {func(c *Config) { c.OIDCJWKSURL = p.srv.URL + "/keys" }, func() { p.issuer = "unused" }, ""},
		"unknown CA":           {func(c *Config) { c.OIDCCAFile = "" }, nil, "certificate"},
		"other issuer":         {nil, func() { p.issuer = "https://evil.example" }, "is for issuer"},
		"insecure jwks_uri":    {nil, func() { p.jwksURI = "http://idp.example/keys" }, "https"},
		"no jwks_uri":          {nil, func() { p.jwksURI = "" }, "https"},
		"redirect":             {nil, func() { p.jwksURI = p.srv.URL + "/moved" }, "302"},
		"large response":       {nil, func() { p.jwksURI = p.srv.URL + "/large" }, "larger than"},
		"error status":         {nil, func() { p.status = 500 }, "500"},
		"no keys":              {nil, func() { p.keys = nil }, "no usable signing key"},
		"weak RSA key":               {nil, func() { p.keys = []map[string]any{weak} }, "no usable signing key"},
		"point off the curve":        {nil, func() { p.keys = []map[string]any{offCurve} }, "no usable signing key"},
		"unsupported key algorithms": {nil, func() { p.keys = []map[string]any{badEC, badRSA} }, "no usable signing key"},
		"missing CA file":            {func(c *Config) { c.OIDCCAFile = "/missing" }, nil, "CA bundle"},
		"CA file with no cert": {func(c *Config) { c.OIDCCAFile = os.DevNull }, nil, "no valid PEM"},
	} {
		p.issuer, p.jwksURI, p.status, p.keys = p.srv.URL, p.srv.URL+"/keys", http.StatusOK, good
		cfg := p.config()
		cfg.OIDCCAFile = caFile
		if tc.config != nil {
			tc.config(&cfg)
		}
		if tc.idp != nil {
			tc.idp()
		}
		url, keys, err := CheckOIDC(t.Context(), cfg)
		if tc.want == "" && (err != nil || keys != 1 || url != p.srv.URL+"/keys") {
			t.Errorf("%s: %q %d %v", name, url, keys, err)
		}
		if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: got %v, want %q", name, err, tc.want)
		}
	}
	if _, err := newOIDCVerifier(Config{OIDCCAFile: "/missing"}); err == nil {
		t.Error("the server would start without its CA bundle")
	}
}

func TestOIDCRequests(t *testing.T) {
	p := newIDP(t, httptest.NewServer)
	key := ecKey(t, elliptic.P256())
	p.keys = []map[string]any{jwkOf(t, "k", &key.PublicKey)}
	h := newHarness(t, func(c *Config) {
		c.AllowUnauthenticated = false
		c.SecretDir = "/missing" // not used
		c.OIDCIssuer, c.OIDCAudience, c.OIDCGroupsClaim = p.srv.URL, "ate", "groups"
		c.AllowedGroups, c.AdminUsers = []string{"dev"}, []string{"root"}
	})
	user := func(changes jwt.MapClaims) http.Header {
		return http.Header{"Authorization": {"Bearer " + sign(t, jwt.SigningMethodES256, "k", key, p.claims(changes))}}
	}
	alice, bob := user(jwt.MapClaims{"groups": []string{"dev"}}), user(jwt.MapClaims{"sub": "bob", "groups": []string{"dev"}})
	for _, headers := range []http.Header{alice, bob} {
		if status, _, body := h.do(h.request("s1", echo("x")), headers); status != http.StatusOK {
			t.Fatalf("exec = %d %s", status, body)
		}
	}
	if h.stateOf("alice", "s1") != StateRunning || h.stateOf("bob", "s1") != StateRunning {
		t.Error("the users have no separate sessions")
	}
	spoofed := alice.Clone()
	spoofed.Set(userHeader, "bob")
	for _, tc := range []struct {
		name, path string
		headers    http.Header
		want       int
		body       string
	}{
		{"own", "/v1/sessions", alice, 200, `"owner":"alice"`},
		{"identity header is ignored", "/v1/sessions", spoofed, 200, `"owner":"alice"`},
		{"of another user", "/v1/sessions/s1?owner=bob", alice, 403, "another user"},
		{"admin", "/v1/sessions/s1?owner=bob", user(jwt.MapClaims{"sub": "root"}), 200, `"owner":"bob"`},
		{"no group", "/v1/sessions", user(nil), 403, `user \"alice\" is not allowed`},
		{"no token", "/v1/sessions", nil, 401, "unauthorized"},
		{"expired", "/v1/sessions", user(jwt.MapClaims{"exp": 1}), 401, "expired"},
	} {
		if status, body := h.call(http.MethodGet, tc.path, tc.headers); status != tc.want || !strings.Contains(body, tc.body) {
			t.Errorf("%s: %d %s, want %d %s", tc.name, status, body, tc.want, tc.body)
		}
	}
	if owners := slices.Collect(maps.Keys(h.c.sessions)); len(owners) != 2 {
		t.Errorf("sessions = %v", owners)
	}

	down := newHarness(t, func(c *Config) {
		c.AllowUnauthenticated = false
		c.OIDCIssuer, c.OIDCAudience = "http://127.0.0.1:1", "ate"
	})
	if status, body := down.call(http.MethodGet, "/v1/sessions", alice); status != http.StatusServiceUnavailable || strings.Contains(body, "127.0.0.1") {
		t.Errorf("issuer down: %d %s", status, body)
	}
}
