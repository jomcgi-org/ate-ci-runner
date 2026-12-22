package github

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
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

	bad := valid
	bad.RegistrationURL = "http://github.com/example/repo"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected error for non-https URL")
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
