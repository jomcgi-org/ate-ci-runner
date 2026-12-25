// Package k8s holds the few Kubernetes API calls ate-ci-runner needs, over plain net/http
// so the binary does not depend on k8s.io/client-go.
package k8s

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

// resolveAPIBaseURL defaults raw to https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT
// (or https://kubernetes.default.svc:443 when env vars are absent).
func resolveAPIBaseURL(raw string) string {
	if baseURL := strings.TrimRight(strings.TrimSpace(raw), "/"); baseURL != "" {
		return baseURL
	}
	host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
	if host == "" {
		return "https://kubernetes.default.svc:443"
	}
	port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
	if port == "" {
		port = "443"
	}
	return "https://" + net.JoinHostPort(host, port)
}

// newHTTPClient returns override when set, or a client trusting only caFile (the system
// roots when caFile is empty).
func newHTTPClient(override *http.Client, caFile string) (*http.Client, error) {
	if override != nil {
		return override, nil
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caPath := strings.TrimSpace(caFile); caPath != "" {
		pemBytes, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("read k8s CA file %q: %w", caPath, err)
		}
		poolCAs := x509.NewCertPool()
		if !poolCAs.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse k8s CA file %q: no valid PEM certificates", caPath)
		}
		tlsCfg.RootCAs = poolCAs
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:     tlsCfg,
			MaxIdleConns:        4,
			IdleConnTimeout:     60 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second,
		},
	}, nil
}

// readToken reads a projected ServiceAccount token; an empty path means no token.
func readToken(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read k8s service account token %q: %w", path, err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("k8s service account token file %q is empty", path)
	}
	return tok, nil
}
