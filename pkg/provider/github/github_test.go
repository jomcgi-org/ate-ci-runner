package github

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/actions/scaleset"
)

func testRSAPEM(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))
}

func TestConfigValidate(t *testing.T) {
	valid := Config{
		RegistrationURL: "https://github.com/example/repo",
		ScaleSetName:    "ci-runners",
		SecretDir:       "/var/run/ci-secret",
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}

	for _, badURL := range []string{
		"http://github.com/example/repo",
		"https://user:secret-pass@github.com/example/repo",
		"https://github.com/example/repo?token=secret-query",
		"https://github.com/example/repo#secret-frag",
	} {
		bad := valid
		bad.RegistrationURL = badURL
		err := bad.Validate()
		if err == nil {
			t.Fatalf("expected error for %q", badURL)
		}
		if strings.Contains(err.Error(), "secret-") {
			t.Fatalf("validation error leaked secret: %v", err)
		}
	}

	labels := valid.EffectiveLabels()
	if len(labels) != 1 || labels[0].Name != "ci-runners" {
		t.Fatalf("unexpected default labels: %+v", labels)
	}
}

func TestLoadCredentialsAppAndPAT(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "client-id"), []byte("Iv1.test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "installation-id"), []byte("12345\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "private-key"), []byte(testRSAPEM(t)), 0o600); err != nil {
		t.Fatal(err)
	}

	creds, err := LoadCredentials(dir)
	if err != nil {
		t.Fatalf("LoadCredentials app: %v", err)
	}
	if creds.App == nil || creds.App.ClientID != "Iv1.test" || creds.App.InstallationID != 12345 {
		t.Fatalf("unexpected app creds: %+v", creds)
	}

	patDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(patDir, "token"), []byte("ghp_example\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	patCreds, err := LoadCredentials(patDir)
	if err != nil {
		t.Fatalf("LoadCredentials pat: %v", err)
	}
	if patCreds.Token != "ghp_example" {
		t.Fatalf("unexpected pat: %+v", patCreds)
	}
}

// fakeClient records scale set writes. Unimplemented methods panic through the nil interface.
type fakeClient struct {
	ClientSubset
	existing  *scaleset.RunnerScaleSet
	groupErr  error
	updateErr error
	created   []scaleset.RunnerScaleSet
	updated   map[int]scaleset.RunnerScaleSet
	deleted   []int
	lookedUp  int // runner group ID of the last scale set lookup
	info      scaleset.SystemInfo
}

func (f *fakeClient) GetRunnerGroupByName(_ context.Context, name string) (*scaleset.RunnerGroup, error) {
	return &scaleset.RunnerGroup{ID: 7, Name: name}, f.groupErr
}

func (f *fakeClient) GetRunnerScaleSet(_ context.Context, groupID int, _ string) (*scaleset.RunnerScaleSet, error) {
	f.lookedUp = groupID
	return f.existing, nil
}

func (f *fakeClient) CreateRunnerScaleSet(_ context.Context, s *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error) {
	f.created = append(f.created, *s)
	out := *s
	out.ID = 99
	return &out, nil
}

func (f *fakeClient) UpdateRunnerScaleSet(_ context.Context, id int, s *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error) {
	f.updated = map[int]scaleset.RunnerScaleSet{id: *s}
	return s, f.updateErr
}

func (f *fakeClient) DeleteRunnerScaleSet(_ context.Context, id int) error {
	f.deleted = append(f.deleted, id)
	return nil
}

func (f *fakeClient) SetSystemInfo(info scaleset.SystemInfo) { f.info = info }

func testProvider(client ClientSubset, labels ...string) *Provider {
	return &Provider{
		cfg: Config{
			RegistrationURL: "https://github.com/my-org",
			ScaleSetName:    "runners",
			RunnerGroup:     "ci",
			Labels:          labels,
		},
		client: client,
		logger: slog.New(slog.DiscardHandler),
	}
}

func existingScaleSet(labels ...string) *scaleset.RunnerScaleSet {
	s := &scaleset.RunnerScaleSet{
		ID:            42,
		Name:          "runners",
		RunnerGroupID: 7,
		RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
	}
	for _, l := range labels {
		s.Labels = append(s.Labels, scaleset.Label{Type: "System", Name: l})
	}
	return s
}

func TestEnsureScaleSetReconcilesLabelDrift(t *testing.T) {
	client := &fakeClient{existing: existingScaleSet("old")}
	id, err := testProvider(client, "linux", "x64").EnsureScaleSet(t.Context())
	if err != nil || id != 42 {
		t.Fatalf("got id=%d err=%v, want 42", id, err)
	}
	want := map[int]scaleset.RunnerScaleSet{42: {
		Name:          "runners",
		RunnerGroupID: 7,
		Labels:        []scaleset.Label{{Name: "linux"}, {Name: "x64"}},
		RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
	}}
	if !reflect.DeepEqual(client.updated, want) || len(client.created) != 0 {
		t.Fatalf("updated=%+v created=%+v, want update %+v", client.updated, client.created, want)
	}
	if client.info.ScaleSetID != 42 {
		t.Errorf("system info scale set ID = %d, want 42", client.info.ScaleSetID)
	}

	client.updateErr = errors.New("forbidden")
	if _, err := testProvider(client, "linux").EnsureScaleSet(t.Context()); !errors.Is(err, client.updateErr) {
		t.Errorf("got %v, want the update error", err)
	}
}

func TestEnsureScaleSetSkipsUpdateWhenLabelsMatch(t *testing.T) {
	for name, tc := range map[string]struct{ existing, configured []string }{
		"same set in another order and case": {[]string{"X64", "linux"}, []string{"linux", "x64", "Linux"}},
		"default label is the name":          {[]string{"runners"}, nil},
	} {
		client := &fakeClient{existing: existingScaleSet(tc.existing...)}
		if id, err := testProvider(client, tc.configured...).EnsureScaleSet(t.Context()); err != nil || id != 42 {
			t.Fatalf("%s: got id=%d err=%v, want 42", name, id, err)
		}
		if client.updated != nil {
			t.Errorf("%s: unexpected update %+v", name, client.updated)
		}
	}
}

func TestEnsureScaleSetCreatesMissing(t *testing.T) {
	client := &fakeClient{}
	id, err := testProvider(client).EnsureScaleSet(t.Context())
	if err != nil || id != 99 || len(client.created) != 1 || client.created[0].RunnerGroupID != 7 {
		t.Fatalf("got id=%d err=%v created=%+v", id, err, client.created)
	}
}

func TestDeleteScaleSet(t *testing.T) {
	client := &fakeClient{existing: existingScaleSet("runners")}
	if err := testProvider(client).DeleteScaleSet(t.Context()); err != nil || !slices.Equal(client.deleted, []int{42}) {
		t.Fatalf("present: err=%v deleted=%v, want [42]", err, client.deleted)
	}
	if client.lookedUp != 7 {
		t.Errorf("looked up runner group %d, want 7", client.lookedUp)
	}

	client = &fakeClient{}
	if err := testProvider(client).DeleteScaleSet(t.Context()); err != nil || client.deleted != nil {
		t.Fatalf("absent: err=%v deleted=%v, want a no-op", err, client.deleted)
	}

	// Do not report success if the runner group could not be read.
	client = &fakeClient{groupErr: errors.New("unauthorized")}
	if err := testProvider(client).DeleteScaleSet(t.Context()); !errors.Is(err, client.groupErr) {
		t.Fatalf("got %v, want the runner group error", err)
	}
}

func TestDefaultEgressHostsAllowsEnterpriseServer(t *testing.T) {
	for rawURL, want := range map[string][]string{
		"https://github.com/my-org":              nil,
		"https://GitHub.com/my-org/my-repo":      nil,
		"https://GHES.Example.com:8443/my-org":   {"ghes.example.com"},
		"https://my-company.ghe.com/my-org/repo": {"my-company.ghe.com"},
	} {
		p := &Provider{cfg: Config{RegistrationURL: rawURL}}
		if got := p.DefaultEgressHosts(); !slices.Equal(got, slices.Concat(DefaultEgressHosts, want)) {
			t.Errorf("%s: got %v, want defaults plus %v", rawURL, got, want)
		}
	}
	if slices.Contains(DefaultEgressHosts, "ghes.example.com") {
		t.Error("the shared default list must not change")
	}
}

func TestIsOrgRegistrationURL(t *testing.T) {
	for rawURL, want := range map[string]bool{
		"https://github.com/my-org":                   true,
		"https://github.com/my-org/":                  true,
		"https://ghes.example.com//my-org":            true,
		"https://github.com/my-org/my-repo":           false,
		"https://github.com/enterprises/my-company":   false,
		"https://github.com/":                         false,
		"https://github.com":                          false,
		"my-org":                                      false,
		"":                                            false,
		"https://github.com/my-org/my-repo/unrelated": false,
		"://bad": false,
	} {
		if got := IsOrgRegistrationURL(rawURL); got != want {
			t.Errorf("IsOrgRegistrationURL(%q) = %v, want %v", rawURL, got, want)
		}
	}
	for group, want := range map[string]bool{"default": true, "Default": true, "DEFAULT": true, "": true, "internal-ci": false} {
		cfg := Config{RegistrationURL: "https://github.com/my-org", RunnerGroup: group}
		if got := cfg.UsesOrgDefaultRunnerGroup(); got != want {
			t.Errorf("group %q: UsesOrgDefaultRunnerGroup() = %v, want %v", group, got, want)
		}
	}
}
