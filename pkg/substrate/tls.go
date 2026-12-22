// Package substrate implements the Agent Substrate gRPC + mTLS router client and TLS rotation.
package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

const (
	previewHeader    = "ate-preview-allowed"
	roundRobinConfig = `{"loadBalancingConfig": [{"round_robin":{}}]}`
)

// fileCache re-reads a projected file when its modification time or size changes.
// kubelet rotates projected pod certificates and trust bundles in place.
type fileCache[T any] struct {
	path  string
	parse func([]byte) (T, error)

	mu    sync.Mutex
	mtime time.Time
	size  int64
	value T
	ok    bool
}

func (c *fileCache[T]) get() (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	info, err := os.Stat(c.path)
	if err != nil {
		var zero T
		return zero, err
	}
	if c.ok && info.ModTime().Equal(c.mtime) && info.Size() == c.size {
		return c.value, nil
	}
	data, err := os.ReadFile(c.path)
	if err != nil {
		var zero T
		return zero, err
	}
	v, err := c.parse(data)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("%s: %w", c.path, err)
	}
	c.value, c.mtime, c.size, c.ok = v, info.ModTime(), info.Size(), true
	return v, nil
}

func parsePool(data []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, errors.New("no certificate in trust bundle")
	}
	return pool, nil
}

func parseKeyPair(data []byte) (*tls.Certificate, error) {
	cert, err := tls.X509KeyPair(data, data)
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

// TLSSource builds TLS client configurations backed by rotating projected files.
type TLSSource struct {
	ca   *fileCache[*x509.CertPool]
	cert *fileCache[*tls.Certificate]
	now  func() time.Time
}

// NewTLSSource creates a TLSSource reading CA roots from caFile and the pod client
// certificate bundle from certFile.
func NewTLSSource(caFile, certFile string) *TLSSource {
	return &TLSSource{
		ca:   &fileCache[*x509.CertPool]{path: caFile, parse: parsePool},
		cert: &fileCache[*tls.Certificate]{path: certFile, parse: parseKeyPair},
		now:  time.Now,
	}
}

// Config returns a client TLS config that verifies server certificates against the
// freshly loaded trust bundle and serverName on every handshake.
func (s *TLSSource) Config(serverName string, withClientCert bool) *tls.Config {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		// Verification happens in VerifyConnection against the rotating trust bundle.
		InsecureSkipVerify: true, //nolint:gosec // verified in VerifyConnection
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("server sent no certificate")
			}
			pool, err := s.ca.get()
			if err != nil {
				return err
			}
			inter := x509.NewCertPool()
			for _, c := range cs.PeerCertificates[1:] {
				inter.AddCert(c)
			}
			_, err = cs.PeerCertificates[0].Verify(x509.VerifyOptions{
				DNSName:       serverName,
				Roots:         pool,
				Intermediates: inter,
				CurrentTime:   s.now(),
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			})
			return err
		},
	}
	if withClientCert {
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return s.cert.get()
		}
	}
	return cfg
}

type bearerFile struct {
	path       string
	requireTLS bool
}

func (b bearerFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	data, err := os.ReadFile(b.path)
	if err != nil {
		return nil, fmt.Errorf("read token file: %w", err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return nil, errors.New("token file is empty")
	}
	return map[string]string{"authorization": "Bearer " + token}, nil
}

func (b bearerFile) RequireTransportSecurity() bool { return b.requireTLS }

// DialATEAPI dials Agent Substrate's ate-api-server using rotating trust roots,
// projected ServiceAccount bearer auth, round-robin load balancing, and the preview header.
func DialATEAPI(endpoint, serverName, tokenFile string, tlsSrc *TLSSource) (*grpc.ClientConn, error) {
	if endpoint == "" || serverName == "" || tokenFile == "" {
		return nil, errors.New("ate API endpoint, server name, and token file are required")
	}
	return grpc.NewClient(endpoint,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsSrc.Config(serverName, false))),
		grpc.WithPerRPCCredentials(bearerFile{path: tokenFile, requireTLS: true}),
		grpc.WithDefaultServiceConfig(roundRobinConfig),
		grpc.WithChainUnaryInterceptor(previewInterceptor),
	)
}

func previewInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return invoker(metadata.AppendToOutgoingContext(ctx, previewHeader, "true"), method, req, reply, cc, opts...)
}
