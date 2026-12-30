package remote

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
)

const maxUserIDBytes = 256

var headerNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

// principal is the caller of a request.
type principal struct {
	id     string // owner of its sessions; "" without per-user authentication
	groups []string
	admin  bool // may see and delete the sessions of every owner
}

// perUser reports whether requests carry the identity of a user.
func (c Config) perUser() bool { return c.IdentityHeader != "" || c.OIDCIssuer != "" }

// ValidateAuth rejects authentication settings that conflict or have no effect.
func (c Config) ValidateAuth() error {
	switch {
	case c.IdentityHeader != "" && c.OIDCIssuer != "":
		return errors.New("remote identity header and OIDC issuer are mutually exclusive")
	case c.GroupsHeader != "" && c.IdentityHeader == "":
		return errors.New("remote groups header requires an identity header")
	case c.OIDCIssuer == "" && (c.OIDCAudience != "" || c.OIDCJWKSURL != "" || c.OIDCGroupsClaim != "" || c.OIDCCAFile != ""):
		return errors.New("remote OIDC settings require an OIDC issuer")
	case !c.perUser() && len(c.AllowedUsers)+len(c.AllowedGroups)+len(c.AdminUsers)+len(c.AdminGroups) > 0:
		return errors.New("remote allowed and admin users or groups require an identity header or an OIDC issuer")
	case c.perUser() && c.GroupsHeader == "" && c.OIDCGroupsClaim == "" && len(c.AllowedGroups)+len(c.AdminGroups) > 0:
		return errors.New("remote allowed and admin groups require a groups header or an OIDC groups claim")
	}
	if c.IdentityHeader != "" {
		for _, name := range []string{c.IdentityHeader, c.GroupsHeader} {
			if name != "" && (!headerNameRe.MatchString(name) || strings.EqualFold(name, "Authorization")) {
				return fmt.Errorf("invalid remote identity or groups header name %q", name)
			}
		}
		if strings.EqualFold(c.IdentityHeader, c.GroupsHeader) {
			return errors.New("remote identity header and groups header must differ")
		}
	}
	if c.OIDCIssuer != "" {
		if c.AllowUnauthenticated {
			return errors.New("remote OIDC authentication cannot be combined with unauthenticated access")
		}
		if c.OIDCAudience == "" {
			return errors.New("remote OIDC audience is required with an OIDC issuer")
		}
		if u, err := parseOIDCURL(c.OIDCIssuer); err != nil {
			return fmt.Errorf("remote OIDC issuer: %w", err)
		} else if u.RawQuery != "" {
			return errors.New("remote OIDC issuer must not have a query")
		}
		if c.OIDCJWKSURL != "" {
			if _, err := parseOIDCURL(c.OIDCJWKSURL); err != nil {
				return fmt.Errorf("remote OIDC JWKS URL: %w", err)
			}
		}
		for _, claim := range []string{c.OIDCUserClaim, c.OIDCGroupsClaim} {
			if strings.HasPrefix(claim, "/") {
				if _, err := parseClaimPointer(claim); err != nil {
					return fmt.Errorf("remote OIDC user or groups claim %q: %w", claim, err)
				}
			}
		}
	}
	return nil
}

// parseOIDCURL accepts https URLs, and http URLs of the local host for development.
func parseOIDCURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("not a valid URL")
	}
	loopback := slices.Contains([]string{"127.0.0.1", "localhost", "::1"}, u.Hostname())
	if u.Hostname() == "" || (u.Scheme != "https" && !(u.Scheme == "http" && loopback)) {
		return nil, errors.New("must be an https URL")
	}
	if u.User != nil || u.Fragment != "" {
		return nil, errors.New("must not have credentials or a fragment")
	}
	return u, nil
}

// checkUserID rejects names that are not safe to compare, log, or show.
func checkUserID(id string) error {
	switch {
	case id == "" || id != strings.TrimSpace(id):
		return errors.New("the user name is empty or has surrounding spaces")
	case len(id) > maxUserIDBytes:
		return fmt.Errorf("the user name is longer than %d bytes", maxUserIDBytes)
	case !utf8.ValidString(id) || strings.ContainsFunc(id, unicode.IsControl):
		return errors.New("the user name has invalid characters")
	}
	return nil
}

// authError is a refused request. The client gets status and msg; reason is only for the log.
type authError struct {
	status int
	msg    string
	reason error // nil without per-user authentication
}

func unauthorized(reason error) *authError {
	return &authError{status: http.StatusUnauthorized, msg: "unauthorized", reason: reason}
}

// authenticator resolves the caller of a request.
type authenticator struct {
	cfg Config
	// shared checks the credentials that all clients, or the proxy in front of them, share. It
	// is nil with AllowUnauthenticated or OIDC.
	shared *webhook.Authenticator
	oidc   *oidcVerifier // nil without an OIDC issuer
}

func newAuthenticator(cfg Config) (*authenticator, error) {
	a := &authenticator{cfg: cfg}
	switch {
	case cfg.OIDCIssuer != "":
		var err error
		if a.oidc, err = newOIDCVerifier(cfg); err != nil {
			return nil, err
		}
	case !cfg.AllowUnauthenticated:
		auth, err := webhook.LoadAuth(cfg.SecretDir)
		if err != nil {
			return nil, fmt.Errorf("load remote API credentials: %w", err)
		}
		a.shared = webhook.NewAuthenticator(auth)
	}
	return a, nil
}

// identify resolves the caller from the headers alone, so that a refused request costs no upload.
// An HMAC signature is only complete after Authorize of the shared authenticator.
func (a *authenticator) identify(r *http.Request) (principal, *authError) {
	if a.shared != nil && !a.shared.Precheck(r) {
		if !a.cfg.perUser() {
			return principal{}, unauthorized(nil)
		}
		return principal{}, unauthorized(errors.New("no valid proxy credentials"))
	}
	var p principal
	var err error
	switch {
	case a.oidc != nil:
		p, err = a.oidc.identify(r)
	case a.cfg.IdentityHeader != "":
		p, err = a.fromHeaders(r)
	default:
		return principal{admin: true}, nil
	}
	if err != nil {
		denied := unauthorized(err)
		switch {
		case errors.Is(err, errIdentityProvider):
			denied.status, denied.msg = http.StatusServiceUnavailable, errIdentityProvider.Error()
		case errors.Is(err, errTokenExpired):
			denied.msg = "unauthorized: the token is expired"
		}
		return principal{}, denied
	}
	in := func(users, groups []string) bool {
		return slices.Contains(users, p.id) || slices.ContainsFunc(p.groups, func(g string) bool { return slices.Contains(groups, g) })
	}
	p.admin = in(a.cfg.AdminUsers, a.cfg.AdminGroups)
	if len(a.cfg.AllowedUsers)+len(a.cfg.AllowedGroups) > 0 && !p.admin && !in(a.cfg.AllowedUsers, a.cfg.AllowedGroups) {
		return p, &authError{
			status: http.StatusForbidden,
			msg:    fmt.Sprintf("user %q is not allowed to use this server", p.id),
			reason: errors.New("not an allowed user or group"),
		}
	}
	return p, nil
}

// fromHeaders reads the identity that the proxy in front of this API sets.
func (a *authenticator) fromHeaders(r *http.Request) (principal, error) {
	// A second value could come from a client whose header the proxy did not remove.
	ids := r.Header.Values(a.cfg.IdentityHeader)
	if len(ids) != 1 {
		return principal{}, fmt.Errorf("%d values in the identity header, want 1", len(ids))
	}
	p := principal{id: strings.TrimSpace(ids[0])}
	if err := checkUserID(p.id); err != nil {
		return principal{}, err
	}
	if a.cfg.GroupsHeader != "" {
		for group := range strings.SplitSeq(strings.Join(r.Header.Values(a.cfg.GroupsHeader), ","), ",") {
			if group = strings.TrimSpace(group); group != "" {
				p.groups = append(p.groups, group)
			}
		}
	}
	return p, nil
}
