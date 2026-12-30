package remote

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	oidcLeeway = 30 * time.Second
	// jwksTTL also limits how long a key that the issuer withdrew stays valid.
	jwksTTL = 15 * time.Minute
	// jwksRefreshInterval keeps tokens with made-up key IDs from flooding the issuer.
	jwksRefreshInterval = 30 * time.Second
	oidcFetchTimeout    = 10 * time.Second
	maxOIDCResponse     = 1 << 20
	minRSAKeyBits       = 2048
	defaultUserClaim    = "sub"
)

var (
	errIdentityProvider = errors.New("the identity provider is not available")
	errTokenExpired     = jwt.ErrTokenExpired
	errUnknownKey       = errors.New("no key of the issuer matches the token")
)

// oidcAlgorithms has only asymmetric algorithms. With an HMAC algorithm, a client could sign a
// token with the public key.
var oidcAlgorithms = []string{
	"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA",
}

// signingKey is a public key of the issuer.
type signingKey struct {
	id, alg string // alg is empty if the key set does not restrict it
	key     crypto.PublicKey
}

func (k signingKey) supports(alg string) bool {
	if k.alg != "" && k.alg != alg {
		return false
	}
	switch key := k.key.(type) {
	case *rsa.PublicKey:
		return strings.HasPrefix(alg, "RS") || strings.HasPrefix(alg, "PS")
	case *ecdsa.PublicKey:
		return alg == map[elliptic.Curve]string{elliptic.P256(): "ES256", elliptic.P384(): "ES384", elliptic.P521(): "ES512"}[key.Curve]
	case ed25519.PublicKey:
		return alg == "EdDSA"
	}
	return false
}

// oidcVerifier checks the JWT bearer tokens of one issuer.
type oidcVerifier struct {
	cfg    Config
	parser *jwt.Parser
	now    func() time.Time

	refreshing sync.Mutex // held during a fetch; guards triedAt and fetchErr
	triedAt    time.Time
	fetchErr   error // of the last fetch

	mu        sync.Mutex
	keys      []signingKey
	fetchedAt time.Time
}

func newOIDCVerifier(cfg Config) (*oidcVerifier, error) {
	if cfg.OIDCUserClaim == "" {
		cfg.OIDCUserClaim = defaultUserClaim
	}
	if _, err := oidcClient(cfg.OIDCCAFile); err != nil {
		return nil, err
	}
	v := &oidcVerifier{cfg: cfg, now: time.Now}
	v.parser = jwt.NewParser(
		jwt.WithValidMethods(oidcAlgorithms),
		jwt.WithIssuer(cfg.OIDCIssuer),
		jwt.WithAudience(cfg.OIDCAudience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(oidcLeeway),
		jwt.WithTimeFunc(func() time.Time { return v.now() }),
	)
	return v, nil
}

// identify verifies the bearer token of a request and reads the user from its claims.
func (v *oidcVerifier) identify(r *http.Request) (principal, error) {
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 {
		return principal{}, fmt.Errorf("%d Authorization headers, want 1", len(auth))
	}
	scheme, raw, _ := strings.Cut(strings.TrimSpace(auth[0]), " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return principal{}, errors.New("no bearer token")
	}
	claims := jwt.MapClaims{}
	if _, err := v.parser.ParseWithClaims(strings.TrimSpace(raw), claims, v.keyFor); err != nil {
		return principal{}, err
	}

	value, _ := lookupClaim(claims, v.cfg.OIDCUserClaim)
	id, ok := value.(string)
	if !ok {
		return principal{}, fmt.Errorf("the token has no string claim %q", v.cfg.OIDCUserClaim)
	}
	if err := checkUserID(id); err != nil {
		return principal{}, err
	}
	// At many issuers, users can enter any address until they verify it.
	isEmail := strings.TrimPrefix(v.cfg.OIDCUserClaim, "/") == "email"
	if verified, ok := claims["email_verified"]; ok && isEmail && verified != true {
		return principal{}, errors.New("the email address in the token is not verified")
	}
	p := principal{id: id}
	if v.cfg.OIDCGroupsClaim == "" {
		return p, nil
	}
	if value, ok := lookupClaim(claims, v.cfg.OIDCGroupsClaim); ok {
		if p.groups, ok = parseGroups(value); !ok {
			return principal{}, fmt.Errorf("the token claim %q is not a list of strings or a non-empty string", v.cfg.OIDCGroupsClaim)
		}
	}
	return p, nil
}

// lookupClaim returns the claim at path: the name of a top-level claim, or an RFC 6901 JSON
// Pointer if path starts with "/". A pointer goes only through objects, not through lists.
func lookupClaim(claims map[string]any, path string) (any, bool) {
	if !strings.HasPrefix(path, "/") {
		value, ok := claims[path]
		return value, ok
	}
	segments, err := parseClaimPointer(path)
	if err != nil {
		return nil, false
	}
	var value any = claims
	for _, segment := range segments {
		object, ok := value.(map[string]any)
		if !ok {
			return nil, false
		}
		if value, ok = object[segment]; !ok {
			return nil, false
		}
	}
	return value, true
}

// parseClaimPointer splits an RFC 6901 JSON Pointer into its unescaped segments. Unlike the RFC, it
// refuses empty segments, which are more likely a mistake than a claim with an empty name.
func parseClaimPointer(pointer string) ([]string, error) {
	rest, ok := strings.CutPrefix(pointer, "/")
	if !ok {
		return nil, errors.New("a JSON Pointer must start with /")
	}
	segments := strings.Split(rest, "/")
	for i, segment := range segments {
		if segment == "" {
			return nil, errors.New("a JSON Pointer must not have empty segments")
		}
		// Without the valid escapes, no ~ may be left.
		if strings.Contains(strings.NewReplacer("~0", "", "~1", "").Replace(segment), "~") {
			return nil, errors.New("a JSON Pointer may have ~ only in the escapes ~0 and ~1")
		}
		// In this order, so that ~01 becomes ~1 and not /.
		segments[i] = strings.ReplaceAll(strings.ReplaceAll(segment, "~1", "/"), "~0", "~")
	}
	return segments, nil
}

// parseGroups reads a list of groups, or a string that names one group.
func parseGroups(value any) ([]string, bool) {
	switch value := value.(type) {
	case string:
		return []string{value}, value != ""
	case []any:
		var groups []string
		for _, item := range value {
			group, ok := item.(string)
			if !ok {
				return nil, false
			}
			groups = append(groups, group)
		}
		return groups, true
	}
	return nil, false
}

func (v *oidcVerifier) keyFor(token *jwt.Token) (any, error) {
	if _, ok := token.Header["crit"]; ok {
		return nil, errors.New("the token has critical header extensions")
	}
	kid, isString := token.Header["kid"].(string)
	if _, ok := token.Header["kid"]; ok && !isString {
		return nil, errors.New("the key ID of the token is not a string")
	}
	alg := token.Method.Alg()
	if keys, ok := v.cached(kid, alg); ok {
		return keys, nil
	}

	v.refreshing.Lock()
	defer v.refreshing.Unlock()
	// Another request may have fetched the keys during the wait.
	if keys, ok := v.cached(kid, alg); ok {
		return keys, nil
	}
	if now := v.now(); now.Sub(v.triedAt) >= jwksRefreshInterval {
		v.triedAt = now
		v.fetchErr = v.refresh()
	}
	if v.fetchErr != nil {
		return nil, fmt.Errorf("%w: %w", errIdentityProvider, v.fetchErr)
	}
	if keys, ok := v.cached(kid, alg); ok {
		return keys, nil
	}
	return nil, errUnknownKey
}

// cached returns the current keys that can verify a token. A token without a key ID may match
// several keys.
func (v *oidcVerifier) cached(kid, alg string) (jwt.VerificationKeySet, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var set jwt.VerificationKeySet
	if v.now().Sub(v.fetchedAt) >= jwksTTL {
		return set, false
	}
	for _, k := range v.keys {
		if (kid == "" || k.id == kid) && k.supports(alg) {
			set.Keys = append(set.Keys, k.key)
		}
	}
	return set, len(set.Keys) > 0
}

// refresh does not use the context of the request: a client that disconnects must not spend the
// one attempt per jwksRefreshInterval.
func (v *oidcVerifier) refresh() error {
	ctx, cancel := context.WithTimeout(context.Background(), oidcFetchTimeout)
	defer cancel()
	_, keys, err := fetchSigningKeys(ctx, v.cfg)
	if err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.keys, v.fetchedAt = keys, v.now()
	return nil
}

// CheckOIDC fetches the key set of the issuer. It returns the URL of the set and the number of
// keys that can verify tokens.
func CheckOIDC(ctx context.Context, cfg Config) (jwksURL string, keys int, err error) {
	jwksURL, found, err := fetchSigningKeys(ctx, cfg)
	return jwksURL, len(found), err
}

func fetchSigningKeys(ctx context.Context, cfg Config) (string, []signingKey, error) {
	// A new client for each fetch picks up a rotated CA bundle.
	client, err := oidcClient(cfg.OIDCCAFile)
	if err != nil {
		return "", nil, err
	}
	jwksURL := cfg.OIDCJWKSURL
	if jwksURL == "" {
		var discovery struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		if err := getJSON(ctx, client, strings.TrimSuffix(cfg.OIDCIssuer, "/")+"/.well-known/openid-configuration", &discovery); err != nil {
			return "", nil, fmt.Errorf("OIDC discovery: %w", err)
		}
		if discovery.Issuer != cfg.OIDCIssuer {
			return "", nil, fmt.Errorf("OIDC discovery: the document is for issuer %q, want %q", discovery.Issuer, cfg.OIDCIssuer)
		}
		if _, err := parseOIDCURL(discovery.JWKSURI); err != nil {
			return "", nil, fmt.Errorf("OIDC discovery: jwks_uri %w", err)
		}
		jwksURL = discovery.JWKSURI
	}
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := getJSON(ctx, client, jwksURL, &set); err != nil {
		return jwksURL, nil, fmt.Errorf("fetch OIDC signing keys: %w", err)
	}
	var keys []signingKey
	for _, raw := range set.Keys {
		// The set may also have keys for encryption, or of a type from the future.
		if key, err := parseJWK(raw); err == nil {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return jwksURL, nil, errors.New("the OIDC key set has no usable signing key")
	}
	return jwksURL, keys, nil
}

// oidcClient trusts only the CAs in caFile if it is set, and otherwise those of the system.
func oidcClient(caFile string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true // the client is used only once
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("load OIDC CA bundle: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("load OIDC CA bundle %s: no valid PEM certificates", caFile)
		}
		transport.TLSClientConfig.RootCAs = pool
	}
	return &http.Client{
		Transport: transport,
		// A redirect could leave https.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

func getJSON(ctx context.Context, client *http.Client, url string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s returned %d", url, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOIDCResponse+1))
	if err != nil {
		return fmt.Errorf("read %s: %w", url, err)
	}
	if len(body) > maxOIDCResponse {
		return fmt.Errorf("the response of %s is larger than %d bytes", url, maxOIDCResponse)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decode %s: %w", url, err)
	}
	return nil
}

// parseJWK decodes a public signing key (RFC 7517, RFC 7518, RFC 8037).
func parseJWK(raw []byte) (signingKey, error) {
	var jwk struct {
		Kty    string   `json:"kty"`
		Kid    string   `json:"kid"`
		Use    string   `json:"use"`
		KeyOps []string `json:"key_ops"`
		Alg    string   `json:"alg"`
		Crv    string   `json:"crv"`
		N      string   `json:"n"`
		E      string   `json:"e"`
		X      string   `json:"x"`
		Y      string   `json:"y"`
	}
	if err := json.Unmarshal(raw, &jwk); err != nil {
		return signingKey{}, err
	}
	if (jwk.Use != "" && jwk.Use != "sig") || (jwk.KeyOps != nil && !slices.Contains(jwk.KeyOps, "verify")) {
		return signingKey{}, errors.New("not a signing key")
	}
	key := signingKey{id: jwk.Kid, alg: jwk.Alg}
	var err error
	switch {
	case jwk.Kty == "RSA":
		key.key, err = parseRSAKey(jwk.N, jwk.E)
	case jwk.Kty == "EC":
		key.key, err = parseECKey(jwk.Crv, jwk.X, jwk.Y)
	case jwk.Kty == "OKP" && jwk.Crv == "Ed25519":
		var x []byte
		if x, err = base64.RawURLEncoding.DecodeString(jwk.X); err == nil && len(x) != ed25519.PublicKeySize {
			err = errors.New("invalid Ed25519 key size")
		}
		key.key = ed25519.PublicKey(x)
	default:
		err = fmt.Errorf("unsupported key type %q", jwk.Kty)
	}
	if err == nil && !slices.ContainsFunc(oidcAlgorithms, key.supports) {
		return signingKey{}, fmt.Errorf("unsupported signing algorithm %q", key.alg)
	}
	return key, err
}

func parseRSAKey(n, e string) (*rsa.PublicKey, error) {
	modulus, err := base64.RawURLEncoding.DecodeString(n)
	if err != nil {
		return nil, err
	}
	exponent, err := base64.RawURLEncoding.DecodeString(e)
	if err != nil {
		return nil, err
	}
	key := &rsa.PublicKey{N: new(big.Int).SetBytes(modulus)}
	exp := new(big.Int).SetBytes(exponent)
	if key.N.BitLen() < minRSAKeyBits || exp.BitLen() > 31 || exp.Int64() < 3 || exp.Bit(0) == 0 {
		return nil, errors.New("weak or invalid RSA key")
	}
	key.E = int(exp.Int64())
	return key, nil
}

func parseECKey(crv, x, y string) (*ecdsa.PublicKey, error) {
	curve, ok := map[string]elliptic.Curve{"P-256": elliptic.P256(), "P-384": elliptic.P384(), "P-521": elliptic.P521()}[crv]
	if !ok {
		return nil, fmt.Errorf("unsupported curve %q", crv)
	}
	size := (curve.Params().BitSize + 7) / 8
	point := []byte{4} // uncompressed
	for _, coordinate := range []string{x, y} {
		raw, err := base64.RawURLEncoding.DecodeString(coordinate)
		if err != nil {
			return nil, err
		}
		if len(raw) > size {
			return nil, errors.New("invalid EC key size")
		}
		// Some issuers drop leading zeros.
		point = append(append(point, bytes.Repeat([]byte{0}, size-len(raw))...), raw...)
	}
	return ecdsa.ParseUncompressedPublicKey(curve, point)
}
