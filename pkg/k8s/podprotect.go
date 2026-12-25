package k8s

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// DeletionCostAnnotation is read by Kubernetes ReplicaSet controllers during
	// scale-down: pods with lower deletion cost are removed before pods with higher cost.
	DeletionCostAnnotation = "controller.kubernetes.io/pod-deletion-cost"

	// WorkerPoolLabel identifies pods managed by an Agent Substrate WorkerPool.
	WorkerPoolLabel = "ate.dev/worker-pool"

	// BusyLeaseAnnotationPrefix prefixes the per-owner lease annotations on worker pods.
	// The value is the Unix time in seconds at which the lease expires.
	BusyLeaseAnnotationPrefix = "ate-ci-runner.io/busy-"

	defaultLeaseTTL = 90 * time.Second

	leaseOwnerHashBytes = 4

	// patchAttempts bounds the re-reads after another writer changed the pod.
	patchAttempts = 3
)

var (
	errConflict      = errors.New("pod changed since it was read")
	leaseDomainLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	leaseNamePrefix  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)
)

// PodProtectorConfig configures a lightweight in-cluster Kubernetes PodProtector.
//
// Several controllers can share one WorkerPool, and each sees only the actors in its own
// atespace. So each controller records what it knows as its own expiring lease annotation,
// and derives controller.kubernetes.io/pod-deletion-cost from the leases of all owners:
// "1" while any lease is live, "0" otherwise.
type PodProtectorConfig struct {
	// APIBaseURL defaults to https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT
	// (or https://kubernetes.default.svc:443 when env vars are absent).
	APIBaseURL string
	// Namespace is the Kubernetes namespace holding the Substrate WorkerPool pods.
	Namespace string
	// PoolName is the WorkerPool name matched via label ate.dev/worker-pool=<PoolName>.
	PoolName string
	// Owner identifies this controller among those that share the pool, normally its
	// Substrate atespace. Defaults to PoolName.
	Owner string
	// LeaseAnnotationPrefix defaults to BusyLeaseAnnotationPrefix. All controllers
	// sharing a pool must use the same prefix and leave room for an 8-digit owner hash.
	LeaseAnnotationPrefix string
	// LeaseTTL is how long a busy lease outlives its last refresh (default 90s). It must be
	// longer than the interval between ProtectBusyWorkers calls.
	LeaseTTL time.Duration
	// TokenFile is the path to a projected ServiceAccount bearer token, re-read on every pass.
	TokenFile string
	// CAFile is the path to the Kubernetes API server CA bundle PEM (e.g. kube-root-ca.crt).
	CAFile string
	// HTTPClient optionally overrides the HTTP client (primarily for unit tests).
	HTTPClient *http.Client
	// Now optionally overrides the clock (primarily for unit tests).
	Now func() time.Time
}

// PodProtector updates busy leases and pod-deletion-cost annotations on WorkerPool pods
// so HPA/KEDA scale-downs evict idle workers before workers hosting active CI or refresh actors.
type PodProtector struct {
	apiBaseURL  string
	namespace   string
	poolName    string
	leasePrefix string
	leaseKey    string
	leaseTTL    time.Duration
	tokenFile   string
	client      *http.Client
	now         func() time.Time
}

// NewPodProtector constructs a PodProtector targeting a single WorkerPool namespace and name.
func NewPodProtector(cfg PodProtectorConfig) (*PodProtector, error) {
	ns := strings.TrimSpace(cfg.Namespace)
	pool := strings.TrimSpace(cfg.PoolName)
	if ns == "" || pool == "" {
		return nil, errors.New("pod protector requires non-empty namespace and pool name")
	}
	prefix := cfg.LeaseAnnotationPrefix
	if prefix == "" {
		prefix = BusyLeaseAnnotationPrefix
	}
	domain, name, ok := strings.Cut(prefix, "/")
	if !ok || len(domain) > 253 || !leaseNamePrefix.MatchString(name) {
		return nil, fmt.Errorf("invalid lease annotation prefix %q: expected domain/name", prefix)
	}
	for label := range strings.SplitSeq(domain, ".") {
		if !leaseDomainLabel.MatchString(label) {
			return nil, fmt.Errorf("invalid lease annotation domain %q", domain)
		}
	}
	// Kubernetes limits the name after "/" to 63 characters.
	maxLeaseOwnerLen := 63 - len(name)
	if maxLeaseOwnerLen < hex.EncodedLen(leaseOwnerHashBytes) {
		return nil, fmt.Errorf("lease annotation prefix %q leaves too little space for the owner hash", prefix)
	}
	owner := sanitizeLeaseOwner(cfg.Owner, maxLeaseOwnerLen)
	if owner == "" {
		owner = sanitizeLeaseOwner(pool, maxLeaseOwnerLen)
	}
	if owner == "" {
		return nil, fmt.Errorf("pod protector owner %q and pool name %q have no valid annotation characters", cfg.Owner, pool)
	}
	ttl := cfg.LeaseTTL
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	httpClient, err := newHTTPClient(cfg.HTTPClient, cfg.CAFile)
	if err != nil {
		return nil, err
	}

	return &PodProtector{
		apiBaseURL:  resolveAPIBaseURL(cfg.APIBaseURL),
		namespace:   ns,
		poolName:    pool,
		leasePrefix: prefix,
		leaseKey:    prefix + owner,
		leaseTTL:    ttl,
		tokenFile:   strings.TrimSpace(cfg.TokenFile),
		client:      httpClient,
		now:         now,
	}, nil
}

// sanitizeLeaseOwner maps owner to a valid annotation key suffix. Whenever normalization
// alters owner (e.g. case folding, punctuation replacement, trimming) or truncates it,
// a short hash of the full owner distinguishes otherwise identical suffixes.
func sanitizeLeaseOwner(owner string, maxLeaseOwnerLen int) string {
	clean := strings.Trim(strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '.' {
			return r
		}
		return '-'
	}, strings.ToLower(strings.TrimSpace(owner))), "-.")
	if clean == "" {
		return ""
	}
	if clean == owner && len(clean) <= maxLeaseOwnerLen {
		return clean
	}
	sum := sha256.Sum256([]byte(owner))
	hash := hex.EncodeToString(sum[:leaseOwnerHashBytes])
	keep := maxLeaseOwnerLen - len(hash) - 1
	if keep <= 0 {
		return hash
	}
	prefix := strings.TrimRight(clean[:min(keep, len(clean))], "-.")
	return prefix + "-" + hash
}

type podList struct {
	Items []podItem `json:"items"`
}

type podItem struct {
	Metadata podMetadata `json:"metadata"`
}

type podMetadata struct {
	Name              string            `json:"name"`
	ResourceVersion   string            `json:"resourceVersion"`
	DeletionTimestamp *string           `json:"deletionTimestamp"`
	Annotations       map[string]string `json:"annotations"`
}

// ProtectBusyWorkers renews this owner's lease on pods in busyPods, removes it from other
// pods, drops expired leases of any owner, and updates pod-deletion-cost to match the leases
// that remain. Terminating pods and pods that need no change are skipped.
func (p *PodProtector) ProtectBusyWorkers(ctx context.Context, busyPods map[string]struct{}) error {
	token, err := readToken(p.tokenFile)
	if err != nil {
		return err
	}

	pods, err := p.listWorkerPods(ctx, token)
	if err != nil {
		return err
	}

	var errs []error
	for _, pod := range pods {
		_, busy := busyPods[pod.Metadata.Name]
		if err := p.reconcilePod(ctx, token, pod.Metadata, busy); err != nil {
			errs = append(errs, fmt.Errorf("annotate %s/%s busy=%t: %w", p.namespace, pod.Metadata.Name, busy, err))
		}
	}
	return errors.Join(errs...)
}

// CountWorkerPods lists the WorkerPool pods and returns how many exist. It changes nothing.
func (p *PodProtector) CountWorkerPods(ctx context.Context) (int, error) {
	token, err := readToken(p.tokenFile)
	if err != nil {
		return 0, err
	}
	pods, err := p.listWorkerPods(ctx, token)
	return len(pods), err
}

// reconcilePod patches one pod if needed. The patch applies only to the pod version it was
// computed from: a sibling controller that wrote its lease in between causes a re-read
// instead of a pod-deletion-cost that ignores that lease.
func (p *PodProtector) reconcilePod(ctx context.Context, token string, meta podMetadata, busy bool) error {
	name := meta.Name
	for attempt := 1; ; attempt++ {
		if meta.DeletionTimestamp != nil {
			return nil
		}
		changes := p.annotationChanges(meta.Annotations, busy)
		if len(changes) == 0 {
			return nil
		}
		err := p.patchAnnotations(ctx, token, name, meta.ResourceVersion, changes)
		if !errors.Is(err, errConflict) || attempt == patchAttempts {
			return err
		}
		var found bool
		if meta, found, err = p.getPod(ctx, token, name); err != nil || !found {
			return err
		}
	}
}

// annotationChanges returns the JSON merge-patch annotations for one pod; nil values delete.
func (p *PodProtector) annotationChanges(current map[string]string, busy bool) map[string]any {
	now := p.now()
	changes := map[string]any{}
	protected := busy
	for key, value := range current {
		if !strings.HasPrefix(key, p.leasePrefix) || key == p.leaseKey {
			continue
		}
		if leaseRemaining(value, now) > 0 {
			protected = true
		} else {
			changes[key] = nil
		}
	}

	cost := "0"
	if protected {
		cost = "1"
	}
	costChanged := current[DeletionCostAnnotation] != cost
	if costChanged {
		changes[DeletionCostAnnotation] = cost
	}

	own, held := current[p.leaseKey]
	switch {
	case busy && (costChanged || leaseRemaining(own, now) <= p.leaseTTL/2):
		changes[p.leaseKey] = strconv.FormatInt(now.Add(p.leaseTTL).Unix(), 10)
	case !busy && held:
		changes[p.leaseKey] = nil
	}
	return changes
}

// leaseRemaining returns the time until a lease expires, or 0 if it has expired or is invalid.
func leaseRemaining(value string, now time.Time) time.Duration {
	expiry, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0
	}
	return max(0, time.Unix(expiry, 0).Sub(now))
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

func (p *PodProtector) podURL(name string) string {
	return fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s",
		p.apiBaseURL, url.PathEscape(p.namespace), url.PathEscape(name))
}

func (p *PodProtector) getPod(ctx context.Context, token, name string) (meta podMetadata, found bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.podURL(name), nil)
	if err != nil {
		return meta, false, fmt.Errorf("build get pod request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return meta, false, fmt.Errorf("get pod %s: %w", name, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return meta, false, fmt.Errorf("read pod %s: %w", name, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return meta, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return meta, false, fmt.Errorf("get pod %s: HTTP %d: %s", name, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var pod podItem
	if err := json.Unmarshal(body, &pod); err != nil {
		return meta, false, fmt.Errorf("decode pod %s: %w", name, err)
	}
	return pod.Metadata, true, nil
}

func (p *PodProtector) patchAnnotations(ctx context.Context, token, podName, resourceVersion string, annotations map[string]any) error {
	meta := map[string]any{"annotations": annotations}
	if resourceVersion != "" {
		meta["resourceVersion"] = resourceVersion
	}
	raw, err := json.Marshal(map[string]any{"metadata": meta})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, p.podURL(podName), bytes.NewReader(raw))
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
	if resp.StatusCode == http.StatusConflict {
		return fmt.Errorf("patch pod %s: HTTP 409: %w", podName, errConflict)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("patch pod %s: HTTP %d: %s", podName, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
