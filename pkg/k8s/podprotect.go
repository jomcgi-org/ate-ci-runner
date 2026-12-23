package k8s

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	// DeletionCostAnnotation is read by Kubernetes ReplicaSet controllers during
	// scale-down: pods with lower deletion cost are removed before pods with higher cost.
	DeletionCostAnnotation = "controller.kubernetes.io/pod-deletion-cost"

	// WorkerPoolLabel identifies pods managed by an Agent Substrate WorkerPool.
	WorkerPoolLabel = "ate.dev/worker-pool"
)

// PodProtectorConfig configures a lightweight in-cluster Kubernetes PodProtector
// that annotates busy Substrate worker pods with controller.kubernetes.io/pod-deletion-cost="1"
// and idle worker pods with "0".
type PodProtectorConfig struct {
	// APIBaseURL defaults to https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT
	// (or https://kubernetes.default.svc:443 when env vars are absent).
	APIBaseURL string
	// Namespace is the Kubernetes namespace holding the Substrate WorkerPool pods.
	Namespace string
	// PoolName is the WorkerPool name matched via label ate.dev/worker-pool=<PoolName>.
	PoolName string
	// TokenFile is the path to a projected ServiceAccount bearer token, re-read on every pass.
	TokenFile string
	// CAFile is the path to the Kubernetes API server CA bundle PEM (e.g. kube-root-ca.crt).
	CAFile string
	// HTTPClient optionally overrides the HTTP client (primarily for unit tests).
	HTTPClient *http.Client
}

// PodProtector updates controller.kubernetes.io/pod-deletion-cost annotations on WorkerPool pods
// so HPA/KEDA scale-downs evict idle workers before workers hosting active CI or refresh actors.
type PodProtector struct {
	apiBaseURL string
	namespace  string
	poolName   string
	tokenFile  string
	client     *http.Client
}

// NewPodProtector constructs a PodProtector targeting a single WorkerPool namespace and name.
func NewPodProtector(cfg PodProtectorConfig) (*PodProtector, error) {
	ns := strings.TrimSpace(cfg.Namespace)
	pool := strings.TrimSpace(cfg.PoolName)
	if ns == "" || pool == "" {
		return nil, errors.New("pod protector requires non-empty namespace and pool name")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/")
	if baseURL == "" {
		host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
		port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
		if host != "" {
			if port == "" {
				port = "443"
			}
			baseURL = "https://" + net.JoinHostPort(host, port)
		} else {
			baseURL = "https://kubernetes.default.svc:443"
		}
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caPath := strings.TrimSpace(cfg.CAFile); caPath != "" {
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
		httpClient = &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig:     tlsCfg,
				MaxIdleConns:        4,
				IdleConnTimeout:     60 * time.Second,
				TLSHandshakeTimeout: 5 * time.Second,
			},
		}
	}

	return &PodProtector{
		apiBaseURL: baseURL,
		namespace:  ns,
		poolName:   pool,
		tokenFile:  strings.TrimSpace(cfg.TokenFile),
		client:     httpClient,
	}, nil
}

type podList struct {
	Items []podItem `json:"items"`
}

type podItem struct {
	Metadata podMetadata `json:"metadata"`
}

type podMetadata struct {
	Name              string            `json:"name"`
	DeletionTimestamp *string           `json:"deletionTimestamp"`
	Annotations       map[string]string `json:"annotations"`
}

// ProtectBusyWorkers lists all non-terminating WorkerPool pods and sets
// controller.kubernetes.io/pod-deletion-cost to "1" on pods present in busyPods
// and "0" on idle pods, skipping pods that already carry the desired annotation.
func (p *PodProtector) ProtectBusyWorkers(ctx context.Context, busyPods map[string]struct{}) error {
	token, err := p.readToken()
	if err != nil {
		return err
	}

	pods, err := p.listWorkerPods(ctx, token)
	if err != nil {
		return err
	}

	var errs []error
	for i := range pods {
		pod := &pods[i]
		if pod.Metadata.DeletionTimestamp != nil {
			continue
		}
		want := "0"
		if _, busy := busyPods[pod.Metadata.Name]; busy {
			want = "1"
		}
		if pod.Metadata.Annotations[DeletionCostAnnotation] == want {
			continue
		}
		if err := p.patchDeletionCost(ctx, token, pod.Metadata.Name, want); err != nil {
			errs = append(errs, fmt.Errorf("annotate %s/%s=%s: %w", p.namespace, pod.Metadata.Name, want, err))
		}
	}
	return errors.Join(errs...)
}

func (p *PodProtector) readToken() (string, error) {
	if p.tokenFile == "" {
		return "", nil
	}
	b, err := os.ReadFile(p.tokenFile)
	if err != nil {
		return "", fmt.Errorf("read k8s service account token %q: %w", p.tokenFile, err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("k8s service account token file %q is empty", p.tokenFile)
	}
	return tok, nil
}

func (p *PodProtector) listWorkerPods(ctx context.Context, token string) ([]podItem, error) {
	q := url.Values{}
	q.Set("labelSelector", WorkerPoolLabel+"="+p.poolName)
	endpoint := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?%s",
		p.apiBaseURL, url.PathEscape(p.namespace), q.Encode())

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build list pods request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("list worker pods in %s: %w", p.namespace, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("read list worker pods response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("list worker pods in %s: HTTP %d: %s", p.namespace, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var list podList
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode worker pod list: %w", err)
	}
	return list.Items, nil
}

func (p *PodProtector) patchDeletionCost(ctx context.Context, token, podName, cost string) error {
	endpoint := fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s",
		p.apiBaseURL, url.PathEscape(p.namespace), url.PathEscape(podName))
	payload := map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{
				DeletionCostAnnotation: cost,
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build patch pod request: %w", err)
	}
	req.Header.Set("Content-Type", "application/merge-patch+json")
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("patch pod %s: %w", podName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		// Pod disappeared between list and patch; ignore cleanly.
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("patch pod %s: HTTP %d: %s", podName, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
