package k8s

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

const (
	// ManualInstantiateAnnotation marks a Job created on demand from a CronJob, as
	// `kubectl create job --from=cronjob/...` does.
	ManualInstantiateAnnotation = "cronjob.kubernetes.io/instantiate"

	jobListPageSize  = "250"
	maxResponseBytes = 16 << 20
)

// ErrCronJobNotFound reports that the configured CronJob does not exist.
var ErrCronJobNotFound = errors.New("cronjob not found")

// ActiveJobError reports that a Job of the CronJob has not finished yet.
type ActiveJobError struct {
	JobName string
}

func (e *ActiveJobError) Error() string {
	return fmt.Sprintf("job %s is still active", e.JobName)
}

// CronJobRunnerConfig configures a CronJobRunner.
type CronJobRunnerConfig struct {
	// APIBaseURL defaults to the in-cluster API server, as in PodProtectorConfig.
	APIBaseURL string
	// Namespace holds the CronJobs and their Jobs.
	Namespace string
	// TokenFile is the path to a projected ServiceAccount bearer token, re-read on every run.
	TokenFile string
	// CAFile is the path to the Kubernetes API server CA bundle PEM (e.g. kube-root-ca.crt).
	CAFile string
	// HTTPClient optionally overrides the HTTP client (primarily for unit tests).
	HTTPClient *http.Client
}

// CronJobRunner starts a Job from a CronJob's jobTemplate on demand.
type CronJobRunner struct {
	batchURL  string
	namespace string
	tokenFile string
	client    *http.Client

	// mu makes the active-Job check and the create one step for this process.
	mu sync.Mutex
}

// NewCronJobRunner constructs a CronJobRunner for one namespace.
func NewCronJobRunner(cfg CronJobRunnerConfig) (*CronJobRunner, error) {
	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		return nil, errors.New("cronjob runner requires a non-empty namespace")
	}
	httpClient, err := newHTTPClient(cfg.HTTPClient, cfg.CAFile)
	if err != nil {
		return nil, err
	}
	return &CronJobRunner{
		batchURL:  resolveAPIBaseURL(cfg.APIBaseURL) + "/apis/batch/v1/namespaces/" + url.PathEscape(ns),
		namespace: ns,
		tokenFile: strings.TrimSpace(cfg.TokenFile),
		client:    httpClient,
	}, nil
}

type ownerReference struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Controller bool   `json:"controller,omitempty"`
}

type objectMeta struct {
	Name            string            `json:"name,omitempty"`
	GenerateName    string            `json:"generateName,omitempty"`
	Namespace       string            `json:"namespace,omitempty"`
	UID             string            `json:"uid,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
	Annotations     map[string]string `json:"annotations,omitempty"`
	OwnerReferences []ownerReference  `json:"ownerReferences,omitempty"`
}

type cronJob struct {
	Metadata objectMeta `json:"metadata"`
	Spec     struct {
		JobTemplate struct {
			Metadata objectMeta `json:"metadata"`
			// Spec stays raw so the Job gets fields this package does not know about.
			Spec json.RawMessage `json:"spec"`
		} `json:"jobTemplate"`
	} `json:"spec"`
}

type job struct {
	APIVersion string          `json:"apiVersion,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	Metadata   objectMeta      `json:"metadata"`
	Spec       json.RawMessage `json:"spec,omitempty"`
}

type jobList struct {
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []jobItem `json:"items"`
}

type jobItem struct {
	Metadata objectMeta `json:"metadata"`
	Status   struct {
		Active     int `json:"active"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
	} `json:"status"`
}

// active also covers a new Job that the Job controller has not reported on yet.
func (j jobItem) active() bool {
	if j.Status.Active > 0 {
		return true
	}
	for _, c := range j.Status.Conditions {
		if (c.Type == "Complete" || c.Type == "Failed") && c.Status == "True" {
			return false
		}
	}
	return true
}

// belongsTo matches Jobs owned by the CronJob, and Jobs carrying all labels its Jobs get.
func (j jobItem) belongsTo(cronJobName string, labels map[string]string) bool {
	for _, ref := range j.Metadata.OwnerReferences {
		if ref.Kind == "CronJob" && ref.Name == cronJobName {
			return true
		}
	}
	if len(labels) == 0 {
		return false
	}
	for k, v := range labels {
		if got, ok := j.Metadata.Labels[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// Run creates a Job from the CronJob's jobTemplate and returns its name. It returns an
// *ActiveJobError, and creates nothing, while a Job of the same CronJob is unfinished.
func (c *CronJobRunner) Run(ctx context.Context, cronJobName string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	token, err := readToken(c.tokenFile)
	if err != nil {
		return "", err
	}

	var cj cronJob
	status, err := c.do(ctx, token, http.MethodGet, "/cronjobs/"+url.PathEscape(cronJobName), nil, &cj)
	if status == http.StatusNotFound {
		return "", fmt.Errorf("%w: %s/%s", ErrCronJobNotFound, c.namespace, cronJobName)
	}
	if err != nil {
		return "", fmt.Errorf("get cronjob %s/%s: %w", c.namespace, cronJobName, err)
	}
	tpl := cj.Spec.JobTemplate
	if cj.Metadata.UID == "" || len(tpl.Spec) == 0 {
		return "", fmt.Errorf("cronjob %s/%s has no uid or jobTemplate spec", c.namespace, cronJobName)
	}

	labels, err := jobLabels(tpl.Metadata.Labels, tpl.Spec)
	if err != nil {
		return "", fmt.Errorf("decode cronjob %s/%s jobTemplate: %w", c.namespace, cronJobName, err)
	}
	activeName, err := c.findActiveJob(ctx, token, cronJobName, labels)
	if err != nil {
		return "", err
	}
	if activeName != "" {
		return "", &ActiveJobError{JobName: activeName}
	}

	annotations := map[string]string{}
	maps.Copy(annotations, tpl.Metadata.Annotations)
	annotations[ManualInstantiateAnnotation] = "manual"
	var created job
	if _, err := c.do(ctx, token, http.MethodPost, "/jobs", job{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Metadata: objectMeta{
			GenerateName: cronJobName + "-manual-",
			Namespace:    c.namespace,
			Labels:       tpl.Metadata.Labels,
			Annotations:  annotations,
			// blockOwnerDeletion stays unset: it would need update permission on
			// cronjobs/finalizers where OwnerReferencesPermissionEnforcement is on.
			OwnerReferences: []ownerReference{{
				APIVersion: "batch/v1",
				Kind:       "CronJob",
				Name:       cronJobName,
				UID:        cj.Metadata.UID,
				Controller: true,
			}},
		},
		Spec: tpl.Spec,
	}, &created); err != nil {
		return "", fmt.Errorf("create job from cronjob %s/%s: %w", c.namespace, cronJobName, err)
	}
	return created.Metadata.Name, nil
}

// jobLabels returns the labels a Job from this template gets: the API server copies the
// pod template labels when the Job sets none.
func jobLabels(tplLabels map[string]string, rawSpec json.RawMessage) (map[string]string, error) {
	if len(tplLabels) > 0 {
		return tplLabels, nil
	}
	var spec struct {
		Template struct {
			Metadata objectMeta `json:"metadata"`
		} `json:"template"`
	}
	if err := json.Unmarshal(rawSpec, &spec); err != nil {
		return nil, err
	}
	return spec.Template.Metadata.Labels, nil
}

func (c *CronJobRunner) findActiveJob(ctx context.Context, token, cronJobName string, labels map[string]string) (string, error) {
	q := url.Values{"limit": {jobListPageSize}}
	for {
		var list jobList
		if _, err := c.do(ctx, token, http.MethodGet, "/jobs?"+q.Encode(), nil, &list); err != nil {
			return "", fmt.Errorf("list jobs in %s: %w", c.namespace, err)
		}
		for _, item := range list.Items {
			if item.belongsTo(cronJobName, labels) && item.active() {
				return item.Metadata.Name, nil
			}
		}
		if list.Metadata.Continue == "" {
			return "", nil
		}
		q.Set("continue", list.Metadata.Continue)
	}
}

// do sends one batch/v1 request and decodes a 2xx response into out. The status code is
// 0 when no response arrived.
func (c *CronJobRunner) do(ctx context.Context, token, method, path string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.batchURL+path, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(out); err != nil {
		return resp.StatusCode, fmt.Errorf("decode response: %w", err)
	}
	return resp.StatusCode, nil
}
