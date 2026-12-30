package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
)

const (
	userHeader   = "X-Forwarded-User"
	groupsHeader = "X-Forwarded-Groups"
)

func perUser(change func(*Config)) func(*Config) {
	return func(c *Config) {
		c.IdentityHeader, c.GroupsHeader = userHeader, groupsHeader
		if change != nil {
			change(c)
		}
	}
}

// do sends a request with the given headers and returns the status and the body.
func (h *harness) do(req *http.Request, headers http.Header) (int, http.Header, string) {
	h.t.Helper()
	for name, values := range headers {
		req.Header[name] = values
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(body)
}

func (h *harness) call(method, path string, headers http.Header) (int, string) {
	h.t.Helper()
	req, err := http.NewRequest(method, h.srv.URL+path, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	status, _, body := h.do(req, headers)
	return status, body
}

func (h *harness) execAs(user, id string, meta execapi.Meta) (int, http.Header, string) {
	h.t.Helper()
	return h.do(h.request(id, meta), as(user))
}

func (h *harness) mustExecAs(user, id string) {
	h.t.Helper()
	if status, _, body := h.execAs(user, id, echo(id)); status != http.StatusOK || !strings.Contains(body, `"code":0`) {
		h.t.Fatalf("exec of %s in %s = %d %s", user, id, status, body)
	}
}

// hangAs starts a command that runs until the test ends.
func (h *harness) hangAs(user, id string) {
	h.t.Helper()
	h.hangWith(user, id, as(user))
}

func (h *harness) hangWith(user, id string, headers http.Header) {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h.t.Cleanup(cancel)
	req := h.request(id, execapi.Meta{Command: []string{"hang"}}).WithContext(ctx)
	maps.Copy(req.Header, headers)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		h.t.Fatalf("hang of %s = %v %v", user, resp, err)
	}
	h.t.Cleanup(func() { resp.Body.Close() })
	for deadline := time.Now().Add(10 * time.Second); h.stateOf(user, id) != StateExecuting; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			h.t.Fatalf("session %s of %s is %q", id, user, h.stateOf(user, id))
		}
	}
}

func (h *harness) stateOf(owner, id string) State {
	h.c.mu.Lock()
	defer h.c.mu.Unlock()
	if s := h.c.sessions[sessionKey{owner, id}]; s != nil {
		return s.state
	}
	return ""
}

func as(user string, groups ...string) http.Header {
	h := http.Header{userHeader: {user}}
	if groups != nil {
		h[groupsHeader] = groups
	}
	return h
}

func TestAuthConfigValidation(t *testing.T) {
	oidc := func(c *Config) { c.OIDCIssuer, c.OIDCAudience = "https://idp.example", "ate" }
	header := func(c *Config) { c.IdentityHeader = userHeader }
	for name, tc := range map[string]struct {
		base, change func(*Config)
		want         string // "" if valid
	}{
		"header":                          {header, nil, ""},
		"header without credentials":      {header, func(c *Config) { c.AllowUnauthenticated = true }, ""},
		"OIDC":                            {oidc, nil, ""},
		"OIDC on loopback":                {oidc, func(c *Config) { c.OIDCIssuer = "http://[::1]:5556/dex" }, ""},
		"limits":                          {header, func(c *Config) { c.MaxActivePerUser, c.MaxSuspendedPerUser = 2, 4 }, ""},
		"both modes":                      {oidc, header, "mutually exclusive"},
		"groups header alone":             {nil, func(c *Config) { c.GroupsHeader = groupsHeader }, "requires an identity header"},
		"groups header with OIDC":         {oidc, func(c *Config) { c.GroupsHeader = groupsHeader }, "requires an identity header"},
		"same header":                     {header, func(c *Config) { c.GroupsHeader = "x-forwarded-user" }, "must differ"},
		"malformed header":                {nil, func(c *Config) { c.IdentityHeader = "X User" }, "header name"},
		"blank header":                    {nil, func(c *Config) { c.IdentityHeader = " " }, "header name"},
		"credentials as identity":         {nil, func(c *Config) { c.IdentityHeader = "authorization" }, "header name"},
		"no audience":                     {oidc, func(c *Config) { c.OIDCAudience = "" }, "audience is required"},
		"OIDC without authentication":     {oidc, func(c *Config) { c.AllowUnauthenticated = true }, "unauthenticated"},
		"http issuer":                     {oidc, func(c *Config) { c.OIDCIssuer = "http://idp.example" }, "https"},
		"http issuer named like loopback": {oidc, func(c *Config) { c.OIDCIssuer = "http://localhost.example" }, "https"},
		"issuer without a scheme":         {oidc, func(c *Config) { c.OIDCIssuer = "idp.example" }, "https"},
		"issuer with credentials":         {oidc, func(c *Config) { c.OIDCIssuer = "https://u:p@idp.example" }, "credentials"},
		"http JWKS URL":                   {oidc, func(c *Config) { c.OIDCJWKSURL = "http://idp.example/keys" }, "https"},
		"nested claims":                   {oidc, func(c *Config) { c.OIDCUserClaim, c.OIDCGroupsClaim = "/a~1b/~0c", "/actor.ate.dev/atespace" }, ""},
		"tilde in a top-level claim":      {oidc, func(c *Config) { c.OIDCGroupsClaim = "a~2/" }, ""},
		"user claim of only a slash":      {oidc, func(c *Config) { c.OIDCUserClaim = "/" }, "empty segments"},
		"groups claim of only a slash":    {oidc, func(c *Config) { c.OIDCGroupsClaim = "/" }, "empty segments"},
		"claim with an empty segment":     {oidc, func(c *Config) { c.OIDCGroupsClaim = "/a//b" }, "empty segments"},
		"claim with a slash at the end":   {oidc, func(c *Config) { c.OIDCGroupsClaim = "/a/" }, "empty segments"},
		"user claim with a bad escape":    {oidc, func(c *Config) { c.OIDCUserClaim = "/a~2b" }, "escapes"},
		"groups claim with a bad escape":  {oidc, func(c *Config) { c.OIDCGroupsClaim = "/a/~b" }, "escapes"},
		"claim with a tilde at the end":   {oidc, func(c *Config) { c.OIDCGroupsClaim = "/a~" }, "escapes"},
		"claim with a split escape":       {oidc, func(c *Config) { c.OIDCGroupsClaim = "/a~~00" }, "escapes"},
		"audience without issuer":         {nil, func(c *Config) { c.OIDCAudience = "ate" }, "require an OIDC issuer"},
		"allowed users alone":             {nil, func(c *Config) { c.AllowedUsers = []string{"a"} }, "require an identity header"},
		"admin groups alone":              {nil, func(c *Config) { c.AdminGroups = []string{"a"} }, "require an identity header"},
		"groups without a source":         {header, func(c *Config) { c.AllowedGroups = []string{"a"} }, "require a groups header"},
		"limit alone":                     {nil, func(c *Config) { c.MaxActivePerUser = 1 }, "limits per user"},
		"suspended limit alone":           {nil, func(c *Config) { c.MaxSuspendedPerUser = 1 }, "limits per user"},
		"negative limit":                  {header, func(c *Config) { c.MaxActivePerUser = -1 }, "limits per user"},
		"negative suspended limit":        {header, func(c *Config) { c.MaxSuspendedPerUser = -1 }, "limits per user"},
		"limit above total":               {header, func(c *Config) { c.MaxActivePerUser = 3 }, "limits per user"},
		"suspended limit above total":     {header, func(c *Config) { c.MaxSuspendedPerUser = 5 }, "limits per user"},
		"suspended limit without any":     {header, func(c *Config) { c.MaxSuspended, c.MaxSuspendedPerUser = 0, 1 }, "limits per user"},
	} {
		cfg := DefaultConfig()
		cfg.ActorPrefix = "remote-"
		for _, change := range []func(*Config){tc.base, tc.change} {
			if change != nil {
				change(&cfg)
			}
		}
		err := cfg.Validate()
		if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: got %v, want %q", name, err, tc.want)
		}
	}
}

func TestIdentityHeader(t *testing.T) {
	h := newHarness(t, perUser(nil))
	for name, tc := range map[string]struct {
		headers http.Header
		want    int
	}{
		"user":             {as("alice@example.com"), 200},
		"longest name":     {as(strings.Repeat("a", 256)), 200},
		"missing":          {nil, 401},
		"empty":            {as(""), 401},
		"spaces":           {as("  "), 401},
		"two values":       {http.Header{userHeader: {"alice", "mallory"}}, 401},
		"same value twice": {http.Header{userHeader: {"alice", "alice"}}, 401},
		"too long":         {as(strings.Repeat("a", 257)), 401},
		"tab":              {as("alice\tbob"), 401},
		"invalid UTF-8":    {as("alice\xff"), 401},
		"C1 control":       {as("alice\u0085bob"), 401},
	} {
		for _, path := range []string{"/v1/sessions", "/v1/sessions/none"} {
			want := tc.want
			if want == 200 && path != "/v1/sessions" {
				want = 404
			}
			if got, body := h.call(http.MethodGet, path, tc.headers); got != want {
				t.Errorf("%s: %s = %d %s, want %d", name, path, got, body, want)
			}
		}
		if got, _, _ := h.do(h.request("s1", echo("x")), tc.headers); got != tc.want {
			t.Errorf("%s: exec = %d, want %d", name, got, tc.want)
		}
	}
	// net/http does not send or accept other control characters, so check them directly.
	for _, id := range []string{"a\nb", "a\x00b", "a\x7f", " a", "a "} {
		if checkUserID(id) == nil {
			t.Errorf("user ID %q was accepted", id)
		}
	}
}

// failingBody fails the test if the server asks for the upload.
type failingBody struct{ t *testing.T }

func (b failingBody) Read([]byte) (int, error) {
	b.t.Error("the server read the body of a refused request")
	return 0, io.EOF
}

func TestIdentityHeaderNeedsProxyCredentials(t *testing.T) {
	secrets := t.TempDir()
	for name, value := range map[string]string{"token": "tok", "hmac-secret": "key"} {
		if err := os.WriteFile(filepath.Join(secrets, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	change := perUser(func(c *Config) {
		c.AllowUnauthenticated, c.SecretDir, c.AllowedUsers = false, secrets, []string{"alice"}
	})
	h := newHarness(t, change)
	bearer := func(headers http.Header, token string) http.Header {
		headers.Set("Authorization", "Bearer "+token)
		return headers
	}
	for name, tc := range map[string]struct {
		headers http.Header
		want    int
	}{
		"both":                {bearer(as("alice"), "tok"), 200},
		"identity only":       {as("alice"), 401},
		"wrong token":         {bearer(as("alice"), "nope"), 401},
		"credentials only":    {bearer(http.Header{}, "tok"), 401},
		"user not allowed":    {bearer(as("mallory"), "tok"), 403},
		"not allowed, no tok": {as("mallory"), 401},
	} {
		if got, body := h.call(http.MethodGet, "/v1/sessions", tc.headers); got != tc.want {
			t.Errorf("%s: %d %s, want %d", name, got, body, tc.want)
		}
	}

	// The signature is checked against the body, after the identity.
	const path = "/v1/sessions"
	ts := time.Now().UTC().Format(time.RFC3339)
	signed := func(user, delivery, key string) http.Header {
		headers := as(user)
		headers.Set("X-Timestamp", ts)
		headers.Set("X-Delivery-Id", delivery)
		headers.Set("X-Signature-256", webhook.ComputeSignature(key, http.MethodGet, path, ts, delivery, nil))
		return headers
	}
	for _, tc := range []struct {
		headers http.Header
		want    int
	}{
		{signed("alice", "d1", "other"), 401},
		{signed("alice", "d1", "key"), 200},
		{signed("alice", "d1", "key"), 409},
		{signed("mallory", "d2", "key"), 403},
	} {
		if got, body := h.call(http.MethodGet, path, tc.headers); got != tc.want {
			t.Errorf("signed request of %s = %d %s, want %d", tc.headers.Get(userHeader), got, body, tc.want)
		}
	}

	cfg := DefaultConfig()
	cfg.ActorPrefix = "remote-"
	change(&cfg)
	cfg.SecretDir = t.TempDir()
	if _, err := New(cfg, newFakeRuntime(), nil, nil); err == nil {
		t.Error("the identity header was accepted without proxy credentials")
	}
}

func TestRefusedRequestsAreNotUploaded(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) { c.AllowedUsers = []string{"alice"} }))
	for user, want := range map[string]int{"": 401, "mallory": 403} {
		req, err := http.NewRequest(http.MethodPost, h.srv.URL+"/v1/sessions/s1/exec", failingBody{t})
		if err != nil {
			t.Fatal(err)
		}
		req.ContentLength = 100 << 20
		req.Header.Set("Content-Type", "multipart/form-data; boundary=x")
		req.Header.Set("Expect", "100-continue")
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.ExpectContinueTimeout = time.Minute
		if user != "" {
			req.Header.Set(userHeader, user)
		}
		resp, err := (&http.Client{Transport: transport}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		transport.CloseIdleConnections()
		if resp.StatusCode != want {
			t.Errorf("user %q: %d, want %d", user, resp.StatusCode, want)
		}
	}
}

func TestAllowlistsAndAdmins(t *testing.T) {
	lists := func(allowedUsers, allowedGroups, adminUsers, adminGroups string) Config {
		split := func(s string) []string { return strings.Fields(s) }
		return Config{
			IdentityHeader: userHeader, GroupsHeader: groupsHeader, AllowUnauthenticated: true,
			AllowedUsers: split(allowedUsers), AllowedGroups: split(allowedGroups),
			AdminUsers: split(adminUsers), AdminGroups: split(adminGroups),
		}
	}
	for _, tc := range []struct {
		name    string
		cfg     Config
		headers http.Header
		allowed bool
		admin   bool
	}{
		{"no lists", lists("", "", "", ""), as("alice"), true, false},
		{"allowed user", lists("bob alice", "", "", ""), as("alice"), true, false},
		{"other user", lists("bob", "", "", ""), as("alice"), false, false},
		{"case differs", lists("Alice", "", "", ""), as("alice"), false, false},
		{"part of a name", lists("alice", "", "", ""), as("alice2"), false, false},
		{"allowed group", lists("bob", "dev", "", ""), as("alice", "ops, dev"), true, false},
		{"group on a second line", lists("", "dev", "", ""), as("alice", "ops", " dev ,"), true, false},
		{"other group", lists("", "dev", "", ""), as("alice", "devs"), false, false},
		{"no groups", lists("", "dev", "", ""), as("alice"), false, false},
		{"user named like a group", lists("", "dev", "", "ops"), as("dev", "x"), false, false},
		{"group named like a user", lists("alice", "", "root", ""), as("bob", "alice,root"), false, false},
		{"admin user", lists("", "", "alice", ""), as("alice"), true, true},
		{"admin group", lists("", "", "", "ops"), as("alice", "ops"), true, true},
		{"admin outside the allowlist", lists("bob", "", "alice", ""), as("alice"), true, true},
		{"admins do not limit others", lists("", "", "root", ""), as("alice"), true, false},
	} {
		if err := tc.cfg.ValidateAuth(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		a, err := newAuthenticator(tc.cfg)
		if err != nil {
			t.Fatal(err)
		}
		p, denied := a.identify(&http.Request{Header: tc.headers})
		if (denied == nil) != tc.allowed || p.admin != tc.admin {
			t.Errorf("%s: principal = %+v, denied = %+v", tc.name, p, denied)
		}
		if denied != nil && denied.status != http.StatusForbidden {
			t.Errorf("%s: status %d, want 403", tc.name, denied.status)
		}
	}
}

func TestSessionsAreIsolatedPerUser(t *testing.T) {
	var logs bytes.Buffer
	h := newHarness(t, perUser(func(c *Config) { c.MaxActive, c.AdminUsers = 4, []string{"root"} }))
	h.c.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	h.mustExecAs("bob", "s1")
	h.mustExecAs("alice", "s1")
	h.mustExecAs("alice", "s0")
	h.mustExecAs("alice", "s1")
	h.wantCalls("create a1 tag-1", "create a2 tag-1", "create a3 tag-1")

	type view struct{ ID, Owner, Actor string }
	list := func(user, query string) (views []view) {
		t.Helper()
		status, body := h.call(http.MethodGet, "/v1/sessions"+query, as(user))
		var res struct{ Sessions []view }
		if err := json.Unmarshal([]byte(body), &res); err != nil || status != http.StatusOK {
			t.Fatalf("list of %s = %d %s", user, status, body)
		}
		return res.Sessions
	}
	names := func(views []view) string {
		var out []string
		for _, v := range views {
			out = append(out, v.Owner+"/"+v.ID)
		}
		return strings.Join(out, " ")
	}
	for _, tc := range []struct{ user, query, want string }{
		{"alice", "", "alice/s0 alice/s1"},
		{"alice", "?owner=alice", "alice/s0 alice/s1"},
		{"bob", "", "bob/s1"},
		{"carol", "", ""},
		{"root", "", "alice/s0 alice/s1 bob/s1"},
		{"root", "?owner=bob", "bob/s1"},
		{"root", "?owner=root", ""},
	} {
		if got := names(list(tc.user, tc.query)); got != tc.want {
			t.Errorf("list%s of %s = %q, want %q", tc.query, tc.user, got, tc.want)
		}
	}
	all := list("root", "")
	if all[1].Actor == all[2].Actor {
		t.Error("two users share an actor")
	}

	for _, tc := range []struct {
		method, path, user string
		want               int
	}{
		{http.MethodGet, "/v1/sessions?owner=bob", "alice", 403},
		{http.MethodGet, "/v1/sessions/s1?owner=bob", "alice", 403},
		{http.MethodDelete, "/v1/sessions/s1?owner=bob", "alice", 403},
		// The answer does not show whether the session exists.
		{http.MethodGet, "/v1/sessions/none?owner=bob", "alice", 403},
		{http.MethodGet, "/v1/sessions/s0", "bob", 404},
		{http.MethodDelete, "/v1/sessions/s0", "bob", 404},
		{http.MethodGet, "/v1/sessions/s1?owner=alice", "alice", 200},
		{http.MethodGet, "/v1/sessions/s1", "root", 404},
		{http.MethodGet, "/v1/sessions/s1?owner=bob", "root", 200},
		{http.MethodDelete, "/v1/sessions/s1", "root", 404},
		// A broken or empty parameter must not select the session of the caller.
		{http.MethodDelete, "/v1/sessions/s1?owner=bob;x", "alice", 400},
		{http.MethodDelete, "/v1/sessions/s1?owner=alice&owner=bob", "alice", 400},
		{http.MethodGet, "/v1/sessions?owner=", "alice", 400},
		{http.MethodGet, "/v1/sessions/s1?owner=", "alice", 400},
		{http.MethodDelete, "/v1/sessions/s1?owner=", "root", 400},
		{http.MethodPost, "/v1/sessions/s1/exec?owner=", "alice", 400},
		{http.MethodPost, "/v1/sessions/s1/exec?owner=bob", "alice", 403},
		{http.MethodPost, "/v1/sessions/s1/exec?owner=bob", "root", 403},
		{http.MethodDelete, "/v1/sessions/s1?owner=alice", "root", 200},
		{http.MethodDelete, "/v1/sessions/s1", "bob", 200},
	} {
		if got, body := h.call(tc.method, tc.path, as(tc.user)); got != tc.want {
			t.Errorf("%s %s of %s = %d %s, want %d", tc.method, tc.path, tc.user, got, body, tc.want)
		}
	}
	h.wantCalls("delete a2", "delete a1")
	if got := names(list("root", "")); got != "alice/s0" {
		t.Errorf("sessions left: %q", got)
	}

	// An admin gets a session of their own with the same ID.
	h.mustExecAs("root", "s0")
	if h.stateOf("root", "s0") != StateRunning || h.stateOf("alice", "s0") != StateRunning {
		t.Error("the exec of the admin did not get a separate session")
	}
	for _, want := range []string{`"msg":"remote exec finished","session":"s0","owner":"alice"`, `"msg":"remote request denied"`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("no log with %s:\n%s", want, logs.String())
		}
	}
	if strings.Contains(h.metrics(), "alice") {
		t.Error("the metrics contain a user name")
	}
}

func TestSingleTenantOutputHasNoOwner(t *testing.T) {
	var logs bytes.Buffer
	h := newHarness(t, nil)
	h.c.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	h.exec("s1", echo("x"))
	// Without per-user authentication, the headers of a user mean nothing.
	for _, path := range []string{"/v1/sessions", "/v1/sessions/s1"} {
		if status, body := h.call(http.MethodGet, path, as("alice")); status != http.StatusOK || !strings.Contains(body, `"id":"s1"`) || strings.Contains(body, "owner") {
			t.Errorf("%s = %d %s", path, status, body)
		}
	}
	// An empty ?owner= parameter is also invalid in single-tenant mode.
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/v1/sessions?owner="},
		{http.MethodGet, "/v1/sessions/s1?owner="},
		{http.MethodDelete, "/v1/sessions/s1?owner="},
		{http.MethodPost, "/v1/sessions/s1/exec?owner="},
	} {
		if status, body := h.call(tc.method, tc.path, nil); status != http.StatusBadRequest {
			t.Errorf("%s %s = %d %s, want 400", tc.method, tc.path, status, body)
		}
	}
	if strings.Contains(logs.String(), "owner") || strings.Contains(logs.String(), `"":`) {
		t.Errorf("logs = %s", logs.String())
	}
}

func TestActiveLimitPerUser(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) { c.MaxActive, c.MaxActivePerUser = 4, 2 }))
	h.mustExecAs("bob", "s1") // the least recently used session of all
	h.advance(time.Second)
	for _, id := range []string{"s1", "s2", "s3"} {
		h.mustExecAs("alice", id)
		h.advance(time.Second)
	}
	// A slot was free, but alice had to give up one of her own.
	h.wantCalls("create a1 tag-1", "create a2 tag-1", "create a3 tag-1", "suspend a2", "create a4 tag-1")
	if h.stateOf("bob", "s1") != StateRunning || h.stateOf("alice", "s1") != StateSuspended {
		t.Errorf("bob = %s, alice = %s", h.stateOf("bob", "s1"), h.stateOf("alice", "s1"))
	}

	h.hangAs("alice", "s2")
	h.hangAs("alice", "s3")
	h.rt.take()
	for _, id := range []string{"s1", "s4"} { // a suspended session and a new one
		status, header, body := h.execAs("alice", id, echo("x"))
		if status != http.StatusTooManyRequests || header.Get("Retry-After") != "5" || !strings.Contains(body, "of this user are busy (limit 2)") {
			t.Errorf("exec in %s = %d %v %s", id, status, header, body)
		}
	}
	h.wantCalls()
	if !strings.Contains(h.metrics(), `reason="max_runners",scale_set="remote"} 0`) {
		t.Error("the limit of a user was reported as missing capacity of the server")
	}
	h.mustExecAs("bob", "s2")
	h.wantCalls("create a5 tag-1")
}

func TestActiveLimitPerUserCountsUnconfirmedDeletions(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) { c.MaxActive, c.MaxActivePerUser = 3, 1 }))
	h.mustExecAs("alice", "s1")
	h.rt.set(func() { h.rt.deleteErr = context.DeadlineExceeded })
	if status, _ := h.call(http.MethodDelete, "/v1/sessions/s1", as("alice")); status != http.StatusBadGateway {
		t.Fatalf("delete = %d", status)
	}
	if status, _, body := h.execAs("alice", "s2", echo("x")); status != http.StatusTooManyRequests {
		t.Errorf("exec next to an undeleted actor = %d %s", status, body)
	}
	h.mustExecAs("bob", "s1")
	h.rt.set(func() { h.rt.deleteErr = nil })
	h.c.Reap(t.Context())
	h.mustExecAs("alice", "s2")
}

func TestServerLimitStillAppliesBelowUserLimit(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) { c.MaxActive, c.MaxActivePerUser = 2, 2 }))
	h.hangAs("alice", "s1")
	h.hangAs("alice", "s2")
	status, _, body := h.execAs("bob", "s1", echo("x"))
	if status != http.StatusTooManyRequests || strings.Contains(body, "of this user") {
		t.Errorf("exec = %d %s", status, body)
	}
}

func TestSuspendedLimitPerUser(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) {
		c.MaxActive, c.MaxSuspended, c.MaxSuspendedPerUser = 5, 3, 1
	}))
	h.mustExecAs("bob", "s1") // older than every session of alice
	h.advance(time.Second)
	for _, id := range []string{"s1", "s2", "s3"} {
		h.mustExecAs("alice", id)
		h.advance(time.Second)
	}
	h.advance(5 * time.Minute)
	h.c.Reap(t.Context())
	want := map[string]State{"bob/s1": StateSuspended, "alice/s1": "", "alice/s2": "", "alice/s3": StateSuspended}
	for key, state := range want {
		owner, id, _ := strings.Cut(key, "/")
		if got := h.stateOf(owner, id); got != state {
			t.Errorf("%s = %q, want %q", key, got, state)
		}
	}

	// The limit of all users still applies.
	for _, user := range []string{"carol", "dave"} {
		h.mustExecAs(user, "s1")
		h.advance(time.Second)
	}
	h.advance(5 * time.Minute)
	h.c.Reap(t.Context())
	var left []string
	h.c.mu.Lock()
	for key := range h.c.sessions {
		left = append(left, key.owner)
	}
	h.c.mu.Unlock()
	slices.Sort(left)
	if !slices.Equal(left, []string{"alice", "carol", "dave"}) {
		t.Errorf("sessions left of %q", left)
	}
}

func TestFailedResumeEnforcesSuspendedLimitPerUser(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) {
		c.MaxActive, c.MaxActivePerUser = 2, 1
		c.MaxSuspended, c.MaxSuspendedPerUser = 2, 1
	}))
	h.mustExecAs("alice", "s1")
	h.advance(time.Second)
	// Starting s2 suspends s1 (now 1 active s2, 1 suspended s1).
	h.mustExecAs("alice", "s2")
	h.advance(time.Second)
	if h.stateOf("alice", "s1") != StateSuspended || h.stateOf("alice", "s2") != StateRunning {
		t.Fatalf("states = s1:%s s2:%s", h.stateOf("alice", "s1"), h.stateOf("alice", "s2"))
	}

	// Resuming s1 suspends s2 as the victim, then hits capacity and fails its replacement fork.
	// Re-parking s1 must evict the older suspended session immediately without waiting for Reap.
	h.rt.set(func() {
		h.rt.resumeErr = status.Error(codes.ResourceExhausted, "no free worker")
		h.rt.createErr = status.Error(codes.ResourceExhausted, "no free worker")
	})
	if code, _, body := h.execAs("alice", "s1", echo("x")); code != http.StatusOK || !strings.Contains(body, `"code":125`) {
		t.Fatalf("failed resume = %d %s", code, body)
	}
	h.c.mu.Lock()
	suspended := 0
	for key, s := range h.c.sessions {
		if key.owner == "alice" && s.state == StateSuspended {
			suspended++
		}
	}
	h.c.mu.Unlock()
	if suspended != 1 {
		t.Errorf("suspended sessions for alice = %d, want 1 (s1=%s s2=%s)", suspended, h.stateOf("alice", "s1"), h.stateOf("alice", "s2"))
	}
	if h.stateOf("alice", "s1") != "" || h.stateOf("alice", "s2") != StateSuspended {
		t.Errorf("expected older s1 evicted and newer s2 kept: s1=%q s2=%q", h.stateOf("alice", "s1"), h.stateOf("alice", "s2"))
	}
}
