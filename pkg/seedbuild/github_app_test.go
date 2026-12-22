package seedbuild

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMintGitHubAppTokenScopesReadOnlyRepoAccess(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(priv),
	})

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "app-id"), []byte("123456\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "installation-id"), []byte("987654\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "private-key"), pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	var gotAuth string
	var gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"token":"ghs_ephemeral_test_token"}`))
	}))
	defer srv.Close()

	tok, err := mintGitHubAppToken(context.Background(), dir, srv.URL, "https://github.com/my-org/my-repo.git", srv.Client())
	if err != nil {
		t.Fatalf("mintGitHubAppToken: %v", err)
	}
	if tok != "ghs_ephemeral_test_token" {
		t.Fatalf("want ghs_ephemeral_test_token, got %q", tok)
	}
	if gotPath != "/app/installations/987654/access_tokens" {
		t.Fatalf("unexpected path %q", gotPath)
	}
	if !strings.HasPrefix(gotAuth, "Bearer ") || strings.Count(gotAuth, ".") != 2 {
		t.Fatalf("expected RS256 Bearer JWT, got %q", gotAuth)
	}
	perms, _ := gotBody["permissions"].(map[string]any)
	if perms["contents"] != "read" {
		t.Fatalf("expected contents:read permission, got %+v", gotBody)
	}
	repos, _ := gotBody["repositories"].([]any)
	if len(repos) != 1 || repos[0] != "my-repo" {
		t.Fatalf("expected repositories=[my-repo], got %+v", gotBody)
	}
}

func TestValidateRejectsBothGitTokenAndGitHubApp(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Phase = PhaseCheckout
	cfg.WorkDir = "/work"
	cfg.GitURL = "https://github.com/org/repo"
	cfg.GitTokenFile = "/var/run/git/token"
	cfg.GitAppDir = "/var/run/git-app"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when both GitTokenFile and GitAppDir are set")
	}
}
