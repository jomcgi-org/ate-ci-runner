package seedbuild

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const defaultGitHubAPIURL = "https://api.github.com"

type githubAppSecret struct {
	ClientID       string
	InstallationID int64
	PrivateKey     *rsa.PrivateKey
}

func loadGitHubAppSecret(dir string) (*githubAppSecret, error) {
	readField := func(names ...string) (string, error) {
		for _, n := range names {
			p := filepath.Join(dir, n)
			b, err := os.ReadFile(p)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return "", fmt.Errorf("read %s: %w", p, err)
			}
			if v := strings.TrimSpace(string(b)); v != "" {
				return v, nil
			}
		}
		return "", nil
	}

	clientID, err := readField("client-id", "client_id", "app-id", "app_id")
	if err != nil {
		return nil, err
	}
	installStr, err := readField("installation-id", "installation_id")
	if err != nil {
		return nil, err
	}
	keyPEM, err := readField("private-key", "private_key")
	if err != nil {
		return nil, err
	}
	if clientID == "" || installStr == "" || keyPEM == "" {
		return nil, errors.New("incomplete GitHub App secret: require client-id (or app-id), installation-id, and private-key")
	}
	installID, err := strconv.ParseInt(installStr, 10, 64)
	if err != nil || installID <= 0 {
		return nil, fmt.Errorf("invalid installation-id %q", installStr)
	}
	privKey, err := parseRSAPrivateKey([]byte(keyPEM))
	if err != nil {
		return nil, fmt.Errorf("parse GitHub App private key: %w", err)
	}
	return &githubAppSecret{
		ClientID:       clientID,
		InstallationID: installID,
		PrivateKey:     privKey,
	}, nil
}

func parseRSAPrivateKey(pemBytes []byte) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("no PEM block found")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("unsupported private key format (expected RSA PKCS#1 or PKCS#8): %w", err)
	}
	rsaKey, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("expected RSA private key, got %T", parsed)
	}
	return rsaKey, nil
}

func signGitHubAppJWT(clientID string, key *rsa.PrivateKey, now time.Time) (string, error) {
	headerJSON, _ := json.Marshal(map[string]string{
		"alg": "RS256",
		"typ": "JWT",
	})
	claimsJSON, _ := json.Marshal(map[string]any{
		"iat": now.Add(-60 * time.Second).Unix(),
		"exp": now.Add(9 * time.Minute).Unix(),
		"iss": clientID,
	})
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(headerJSON) + "." + enc.EncodeToString(claimsJSON)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign GitHub App JWT: %w", err)
	}
	return signingInput + "." + enc.EncodeToString(sig), nil
}

// extractRepoName parses the repository name (without .git suffix) from an https:// git URL
// so installation access tokens can be scoped down to a single repository when possible.
func extractRepoName(gitURL string) string {
	u, err := url.Parse(gitURL)
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) < 2 {
		return ""
	}
	return strings.TrimSuffix(parts[len(parts)-1], ".git")
}

// MintGitHubAppToken exchanges a mounted GitHub App secret for a short-lived
// contents:read installation access token scoped to the target repository.
func MintGitHubAppToken(ctx context.Context, secretDir, apiBaseURL, gitURL string, httpClient *http.Client) (string, error) {
	return mintGitHubAppToken(ctx, secretDir, apiBaseURL, gitURL, httpClient)
}

// mintGitHubAppToken exchanges a mounted GitHub App secret for a short-lived
// contents:read installation access token scoped to the target repository.
func mintGitHubAppToken(ctx context.Context, secretDir, apiBaseURL, gitURL string, httpClient *http.Client) (string, error) {
	app, err := loadGitHubAppSecret(secretDir)
	if err != nil {
		return "", err
	}
	jwtStr, err := signGitHubAppJWT(app.ClientID, app.PrivateKey, time.Now())
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(apiBaseURL) == "" {
		apiBaseURL = defaultGitHubAPIURL
	}
	endpoint := fmt.Sprintf("%s/app/installations/%d/access_tokens", strings.TrimRight(apiBaseURL, "/"), app.InstallationID)

	payload := map[string]any{
		"permissions": map[string]string{
			"contents": "read",
		},
	}
	if repoName := extractRepoName(gitURL); repoName != "" {
		payload["repositories"] = []string{repoName}
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+jwtStr)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "ate-ci-runner")

	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("request GitHub App installation token: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return "", fmt.Errorf("read GitHub App token response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("GitHub App token request failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var parsed struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil || strings.TrimSpace(parsed.Token) == "" {
		return "", errors.New("GitHub App token response omitted token")
	}
	return strings.TrimSpace(parsed.Token), nil
}
