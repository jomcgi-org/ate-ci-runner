// Package refresh resolves a mutable seed OCI image tag to its immutable digest and
// performs blue/green golden-snapshot ActorTemplate rollovers on Agent Substrate.
package refresh

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

const manifestAccept = "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json"

var digestRe = regexp.MustCompile(`^sha256:([0-9a-f]{64})$`)

// ErrImageNotPublished indicates the registry returned HTTP 404 for the target tag.
var ErrImageNotPublished = errors.New("seed image not published")

// Config configures the golden-snapshot reconciler.
type Config struct {
	ATEBin               string
	ATEEndpoint          string
	ATETokenFile         string
	DockerConfigFile     string
	WorkDir              string
	RegistryHost         string
	ImageRepo            string
	ImageTag             string
	Atespace             string
	WorkloadLabel        string
	TemplatePrefix       string
	GoldenTemplatePrefix string
	BridgeEditor         string
	ContainerName        string
	ContainerCommand     []string
	ContainerEnv         map[string]string
	CPUMillicores        int
	MemoryBytes          int64
	WakeupProbeTimeoutS  int
	WorkerWait           time.Duration
	SeedWait             time.Duration
	PollInterval         time.Duration
	RequireImage         bool
}

// DefaultConfig returns sensible defaults for golden-snapshot seed refreshes.
func DefaultConfig() Config {
	return Config{
		ATEBin:               "/cli/ko-app/kubectl-ate",
		ATEEndpoint:          "api.ate-system.svc:443",
		ATETokenFile:         "/var/run/ate/token",
		DockerConfigFile:     "/var/run/registry/.dockerconfigjson",
		WorkDir:              "/tmp",
		RegistryHost:         "ghcr.io",
		ImageTag:             "main",
		Atespace:             "ci-runners",
		WorkloadLabel:        "ci-runners",
		TemplatePrefix:       "ci-runner-",
		GoldenTemplatePrefix: "ci-runner-gs-",
		ContainerName:        "runner",
		ContainerCommand:     []string{"/usr/local/bin/ate-ci-runner", "agent"},
		CPUMillicores:        2000,
		MemoryBytes:          4294967296,
		WakeupProbeTimeoutS:  300,
		WorkerWait:           5 * time.Minute,
		SeedWait:             7 * time.Minute,
		PollInterval:         3 * time.Second,
	}
}

// CLIRunner executes kubectl-ate subcommands (injectable for tests).
type CLIRunner interface {
	Run(ctx context.Context, args ...string) (stdout, stderr string, exitCode int, err error)
}

type execRunner struct {
	bin       string
	endpoint  string
	tokenFile string
}

func (r execRunner) Run(ctx context.Context, args ...string) (string, string, int, error) {
	full := append([]string{"--endpoint", r.endpoint, "--token-file", r.tokenFile, "--preview"}, args...)
	cmd := exec.CommandContext(ctx, r.bin, full...)
	var outBuf, errBuf strings.Builder
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return outBuf.String(), errBuf.String(), exitErr.ExitCode(), nil
	}
	return outBuf.String(), errBuf.String(), -1, err
}

// Reconciler reconciles the active golden-snapshot ActorTemplate against an OCI image tag.
type Reconciler struct {
	cfg        Config
	httpClient *http.Client
	cli        CLIRunner
	logger     *slog.Logger
}

// New constructs a Reconciler.
func New(cfg Config, logger *slog.Logger) *Reconciler {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Reconciler{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		cli: execRunner{
			bin:       cfg.ATEBin,
			endpoint:  cfg.ATEEndpoint,
			tokenFile: cfg.ATETokenFile,
		},
		logger: logger,
	}
}

// ReadRegistryBasicAuth reads Basic auth credentials for registryHost from a dockerconfigjson file.
func ReadRegistryBasicAuth(path, registryHost string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var cfg struct {
		Auths map[string]struct {
			Auth     string `json:"auth"`
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return ""
	}
	for _, host := range []string{registryHost, "https://" + registryHost, "https://" + registryHost + "/v2/"} {
		entry, ok := cfg.Auths[host]
		if !ok {
			continue
		}
		if entry.Auth != "" {
			return "Basic " + entry.Auth
		}
		if entry.Username != "" && entry.Password != "" {
			raw := entry.Username + ":" + entry.Password
			return "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
		}
	}
	return ""
}

// ResolveImageDigest resolves registry/repo:tag to its immutable sha256 digest via OCI Registry v2.
func (r *Reconciler) ResolveImageDigest(ctx context.Context) (string, error) {
	basicAuth := ReadRegistryBasicAuth(r.cfg.DockerConfigFile, r.cfg.RegistryHost)
	token, err := r.fetchRegistryToken(ctx, basicAuth)
	if err != nil {
		return "", err
	}
	manifestURL := fmt.Sprintf("https://%s/v2/%s/manifests/%s", r.cfg.RegistryHost, r.cfg.ImageRepo, r.cfg.ImageTag)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Accept", manifestAccept)

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("fetch manifest: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode == http.StatusNotFound {
		return "", fmt.Errorf("%w: %s/%s:%s", ErrImageNotPublished, r.cfg.RegistryHost, r.cfg.ImageRepo, r.cfg.ImageTag)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("manifest fetch HTTP %d for %s:%s", resp.StatusCode, r.cfg.ImageRepo, r.cfg.ImageTag)
	}

	digest := strings.TrimSpace(resp.Header.Get("Docker-Content-Digest"))
	if digest == "" {
		sum := sha256.Sum256(body)
		digest = "sha256:" + hex.EncodeToString(sum[:])
	}
	if !digestRe.MatchString(digest) {
		return "", fmt.Errorf("invalid digest from registry: %q", digest)
	}
	return digest, nil
}

func (r *Reconciler) fetchRegistryToken(ctx context.Context, basicAuth string) (string, error) {
	q := url.Values{}
	q.Set("scope", fmt.Sprintf("repository:%s:pull", r.cfg.ImageRepo))
	tokenURL := fmt.Sprintf("https://%s/token?%s", r.cfg.RegistryHost, q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokenURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	if basicAuth != "" {
		req.Header.Set("Authorization", basicAuth)
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("registry token request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("registry token HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", fmt.Errorf("decode registry token: %w", err)
	}
	tok := payload.Token
	if tok == "" {
		tok = payload.AccessToken
	}
	if tok == "" {
		return "", errors.New("registry token response omitted token")
	}
	return tok, nil
}

// BuildTemplate builds the protojson ActorTemplate document for a digest-pinned golden snapshot.
func BuildTemplate(cfg Config, digest string) (map[string]any, string, error) {
	m := digestRe.FindStringSubmatch(digest)
	if m == nil {
		return nil, "", fmt.Errorf("invalid digest %q", digest)
	}
	name := cfg.GoldenTemplatePrefix + m[1][:12]
	image := fmt.Sprintf("%s/%s@%s", cfg.RegistryHost, cfg.ImageRepo, digest)

	envKeys := make([]string, 0, len(cfg.ContainerEnv))
	for k := range cfg.ContainerEnv {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)
	envList := []map[string]string{
		{"name": "HOME", "value": "/tmp"},
		{"name": "NODE_EXTRA_CA_CERTS", "value": "/etc/substrate/ca/egress-mitm.crt"},
	}
	for _, k := range envKeys {
		envList = append(envList, map[string]string{"name": k, "value": cfg.ContainerEnv[k]})
	}

	doc := map[string]any{
		"metadata": map[string]any{
			"atespace": cfg.Atespace,
			"name":     name,
		},
		"workerSelector": map[string]any{
			"matchLabels": map[string]any{
				"workload": cfg.WorkloadLabel,
			},
		},
		"containers": []map[string]any{
			{
				"name":    cfg.ContainerName,
				"image":   image,
				"command": cfg.ContainerCommand,
				"env":     envList,
				"volumeMounts": []map[string]any{
					{
						"name":      "egress-mitm-ca",
						"mountPath": "/etc/substrate/ca",
					},
				},
				"wakeupProbe": map[string]any{
					"httpGet":        map[string]any{"path": "/healthz", "port": 80},
					"timeoutSeconds": cfg.WakeupProbeTimeoutS,
				},
			},
		},
		"volumes": []map[string]any{
			{
				"name": "egress-mitm-ca",
				"systemInfo": map[string]any{
					"dataSources": []map[string]any{
						{
							"trustBundle": map[string]any{
								"names": []string{"egress-mitm.ate.dev"},
								"path":  "egress-mitm.crt",
							},
						},
					},
				},
			},
		},
		"resources": map[string]any{
			"limits": map[string]any{
				"cpuMillicores": cfg.CPUMillicores,
				"memoryBytes":   cfg.MemoryBytes,
			},
		},
		"snapshotConfig": map[string]any{
			"preferredFidelity": "SNAPSHOT_FIDELITY_MEMORY",
			"goldenSnapshotConfig": map[string]any{
				"mode": "GOLDEN_SNAPSHOT_MODE_ENABLED",
			},
		},
	}
	return doc, name, nil
}

// GoldenStatus extracts (goldenTagName, errorMessage) from an ActorTemplate JSON object.
func GoldenStatus(doc map[string]any) (string, string) {
	st, _ := doc["status"].(map[string]any)
	gs, _ := st["goldenSnapshotStatus"].(map[string]any)
	if gs == nil {
		return "", ""
	}
	tag, _ := gs["goldenTag"].(map[string]any)
	tagName, _ := tag["name"].(string)
	errMsg, _ := gs["errorMessage"].(string)
	return tagName, errMsg
}

// SelectStaleForRollover splits stale templates into (pruneNow, retireAfter), keeping at most
// one newest ready golden-snapshot template alive during blue/green rollover.
func SelectStaleForRollover(byName map[string]map[string]any, stale []string) ([]string, []string) {
	if len(stale) == 0 {
		return nil, nil
	}
	type readyEntry struct {
		created string
		name    string
	}
	var ready []readyEntry
	for _, name := range stale {
		doc := byName[name]
		tag, errMsg := GoldenStatus(doc)
		if tag != "" && errMsg == "" {
			meta, _ := doc["metadata"].(map[string]any)
			created, _ := meta["createTime"].(string)
			ready = append(ready, readyEntry{created: created, name: name})
		}
	}
	var keep string
	if len(ready) > 0 {
		sort.Slice(ready, func(i, j int) bool {
			if ready[i].created != ready[j].created {
				return ready[i].created < ready[j].created
			}
			return ready[i].name < ready[j].name
		})
		keep = ready[len(ready)-1].name
	}
	var pruneNow, retireAfter []string
	for _, name := range stale {
		if name == keep {
			retireAfter = append(retireAfter, name)
		} else {
			pruneNow = append(pruneNow, name)
		}
	}
	return pruneNow, retireAfter
}

// Run executes one blue/green golden-snapshot reconciliation cycle.
func (r *Reconciler) Run(ctx context.Context) error {
	start := time.Now()
	digest, err := r.ResolveImageDigest(ctx)
	if err != nil {
		if errors.Is(err, ErrImageNotPublished) && !r.cfg.RequireImage {
			r.logger.Info("seed image not yet published; skipping", slog.String("detail", err.Error()))
			return nil
		}
		return err
	}

	desiredDoc, desiredName, err := BuildTemplate(r.cfg, digest)
	if err != nil {
		return err
	}
	r.logger.Info("resolved seed image", slog.String("digest", digest), slog.String("template", desiredName))

	if err := r.ensureAtespace(ctx); err != nil {
		return err
	}
	if r.cfg.BridgeEditor != "" {
		if err := r.ensureAccessPolicy(ctx, r.cfg.BridgeEditor); err != nil {
			return err
		}
	}

	templates, err := r.listTemplates(ctx)
	if err != nil {
		return err
	}
	byName := make(map[string]map[string]any, len(templates))
	for _, t := range templates {
		if meta, ok := t["metadata"].(map[string]any); ok {
			if name, ok := meta["name"].(string); ok && name != "" {
				byName[name] = t
			}
		}
	}
	var stale []string
	for name := range byName {
		if strings.HasPrefix(name, r.cfg.TemplatePrefix) && name != desiredName {
			stale = append(stale, name)
		}
	}
	sort.Strings(stale)

	if existing, ok := byName[desiredName]; ok {
		tag, errMsg := GoldenStatus(existing)
		if tag != "" && errMsg == "" && len(stale) == 0 {
			r.logger.Info("golden snapshot up to date",
				slog.String("template", desiredName),
				slog.String("golden_tag", tag),
				slog.Duration("elapsed", time.Since(start)),
			)
			return nil
		}
		if errMsg != "" {
			r.logger.Warn("recreating failed template", slog.String("template", desiredName), slog.String("error", errMsg))
			if err := r.deleteTemplate(ctx, desiredName); err != nil {
				return err
			}
			delete(byName, desiredName)
		}
	}

	if err := r.waitFor(ctx, "active worker", r.cfg.WorkerWait, func() (bool, error) {
		return r.hasActiveWorker(ctx)
	}); err != nil {
		return err
	}

	pruneNow, retireAfter := SelectStaleForRollover(byName, stale)
	for _, old := range pruneNow {
		if err := r.deleteTemplate(ctx, old); err != nil {
			return err
		}
		r.logger.Info("pruned excess stale template", slog.String("template", old))
	}

	if _, ok := byName[desiredName]; !ok {
		raw, err := json.MarshalIndent(desiredDoc, "", "  ")
		if err != nil {
			return err
		}
		manifestPath := filepath.Join(r.cfg.WorkDir, desiredName+".json")
		if err := os.WriteFile(manifestPath, append(raw, '\n'), 0o600); err != nil {
			return err
		}
		if _, err := r.ateOK(ctx, "create", "actor-template", "-f", manifestPath); err != nil {
			return err
		}
		r.logger.Info("created golden-snapshot template", slog.String("template", desiredName))
	}

	if err := r.waitFor(ctx, "golden snapshot "+desiredName, r.cfg.SeedWait, func() (bool, error) {
		doc, err := r.getJSON(ctx, "get", "actor-template", desiredName, "-a", r.cfg.Atespace)
		if err != nil {
			return false, err
		}
		tag, errMsg := GoldenStatus(doc)
		if errMsg != "" {
			return false, fmt.Errorf("golden snapshot build failed for %s: %s", desiredName, errMsg)
		}
		return tag != "", nil
	}); err != nil {
		return err
	}

	for _, old := range retireAfter {
		if err := r.deleteTemplate(ctx, old); err != nil {
			return err
		}
		r.logger.Info("retired previous template", slog.String("template", old))
	}

	r.logger.Info("seed refresh complete",
		slog.String("template", desiredName),
		slog.Int("pruned", len(pruneNow)),
		slog.Int("retired", len(retireAfter)),
		slog.Duration("elapsed", time.Since(start)),
	)
	return nil
}

func (r *Reconciler) ateOK(ctx context.Context, args ...string) (string, error) {
	stdout, stderr, code, err := r.cli.Run(ctx, args...)
	if err != nil {
		return "", err
	}
	if code != 0 {
		msg := strings.TrimSpace(stderr)
		if msg == "" {
			msg = strings.TrimSpace(stdout)
		}
		return "", fmt.Errorf("kubectl-ate %s: exit %d: %s", strings.Join(args, " "), code, msg)
	}
	return stdout, nil
}

func (r *Reconciler) getJSON(ctx context.Context, args ...string) (map[string]any, error) {
	out, err := r.ateOK(ctx, append(args, "-o", "json")...)
	if err != nil {
		return nil, err
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		return nil, fmt.Errorf("parse JSON from kubectl-ate %s: %w", strings.Join(args, " "), err)
	}
	return parsed, nil
}

func (r *Reconciler) ensureAtespace(ctx context.Context) error {
	_, _, code, err := r.cli.Run(ctx, "get", "atespace", r.cfg.Atespace, "-o", "json")
	if err != nil {
		return err
	}
	if code == 0 {
		return nil
	}
	_, err = r.ateOK(ctx, "create", "atespace", r.cfg.Atespace)
	return err
}

func (r *Reconciler) ensureAccessPolicy(ctx context.Context, member string) error {
	stdout, stderr, code, err := r.cli.Run(ctx, "get", "access-policy", "-a", r.cfg.Atespace, "-o", "json")
	if err != nil {
		return err
	}
	var current map[string]any
	if code == 0 && strings.TrimSpace(stdout) != "" {
		if err := json.Unmarshal([]byte(stdout), &current); err != nil {
			return fmt.Errorf("parse access policy: %w", err)
		}
	} else {
		lower := strings.ToLower(stderr + "\n" + stdout)
		if !strings.Contains(lower, "not found") && !strings.Contains(lower, "notfound") && !strings.Contains(lower, "has no access policy") {
			return fmt.Errorf("get access-policy: %s", strings.TrimSpace(stderr))
		}
	}

	manifest, changed := policyWithEditor(current, member)
	if !changed {
		return nil
	}
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	policyPath := filepath.Join(r.cfg.WorkDir, "access-policy-"+r.cfg.Atespace+".json")
	if err := os.WriteFile(policyPath, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	verb := "create"
	if current != nil {
		verb = "update"
	}
	_, err = r.ateOK(ctx, verb, "access-policy", "-a", r.cfg.Atespace, "-f", policyPath)
	return err
}

func policyWithEditor(current map[string]any, member string) (map[string]any, bool) {
	type binding struct {
		Role    string   `json:"role"`
		Members []string `json:"members"`
	}
	var bindings []binding
	if current != nil {
		if rawList, ok := current["bindings"].([]any); ok {
			for _, item := range rawList {
				bMap, ok := item.(map[string]any)
				if !ok {
					continue
				}
				role, _ := bMap["role"].(string)
				if role == "" {
					continue
				}
				var members []string
				if rawMembers, ok := bMap["members"].([]any); ok {
					for _, m := range rawMembers {
						if s, ok := m.(string); ok {
							members = append(members, s)
						}
					}
				}
				bindings = append(bindings, binding{Role: role, Members: members})
			}
		}
	}
	for i := range bindings {
		if bindings[i].Role == "editor" {
			for _, m := range bindings[i].Members {
				if m == member {
					return nil, false
				}
			}
			bindings[i].Members = append(bindings[i].Members, member)
			goto build
		}
	}
	bindings = append(bindings, binding{Role: "editor", Members: []string{member}})

build:
	manifest := map[string]any{"bindings": bindings}
	if current != nil {
		if meta, ok := current["metadata"].(map[string]any); ok {
			if uid, ok := meta["uid"].(string); ok && uid != "" {
				manifest["metadata"] = map[string]any{
					"uid":     uid,
					"version": meta["version"],
				}
			}
		}
	}
	return manifest, true
}

func (r *Reconciler) listTemplates(ctx context.Context) ([]map[string]any, error) {
	data, err := r.getJSON(ctx, "get", "actor-templates", "-a", r.cfg.Atespace)
	if err != nil {
		return nil, err
	}
	for _, key := range []string{"actorTemplates", "items", "templates"} {
		if items, ok := data[key].([]any); ok {
			out := make([]map[string]any, 0, len(items))
			for _, item := range items {
				if m, ok := item.(map[string]any); ok {
					out = append(out, m)
				}
			}
			return out, nil
		}
	}
	return nil, nil
}

func (r *Reconciler) hasActiveWorker(ctx context.Context) (bool, error) {
	data, err := r.getJSON(ctx, "get", "workers", "--sandbox-class", "gvisor")
	if err != nil {
		return false, err
	}
	workers, _ := data["workers"].([]any)
	for _, w := range workers {
		wm, ok := w.(map[string]any)
		if !ok {
			continue
		}
		if wm["workerPool"] != r.cfg.WorkloadLabel {
			continue
		}
		if st, ok := wm["status"].(map[string]any); ok && st["state"] == "WORKER_STATE_ACTIVE" {
			return true, nil
		}
	}
	return false, nil
}

func (r *Reconciler) deleteTemplate(ctx context.Context, name string) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		stdout, stderr, code, err := r.cli.Run(ctx, "delete", "actor-template", name, "-a", r.cfg.Atespace)
		if err != nil {
			return err
		}
		if code == 0 {
			return nil
		}
		combined := stderr + "\n" + stdout
		if strings.Contains(strings.ToLower(combined), "not found") || strings.Contains(combined, "NotFound") {
			return nil
		}
		transient := strings.Contains(combined, "another operation is in progress") || strings.Contains(combined, "code = Aborted")
		if transient && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(r.cfg.PollInterval):
			}
			continue
		}
		return fmt.Errorf("delete actor-template %s: %s", name, strings.TrimSpace(combined))
	}
}

func (r *Reconciler) waitFor(ctx context.Context, what string, limit time.Duration, check func() (bool, error)) error {
	deadline := time.Now().Add(limit)
	for {
		ok, err := check()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: timed out after %s", what, limit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.cfg.PollInterval):
		}
	}
}
