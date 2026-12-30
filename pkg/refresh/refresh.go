// Package refresh resolves a mutable seed OCI image tag to its immutable digest via
// google/go-containerregistry and performs blue/green golden-snapshot ActorTemplate
// rollovers directly over Agent Substrate's gRPC Control API (zero kubectl-ate binary
// and zero Kubernetes API RBAC required).
package refresh

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

var digestRe = regexp.MustCompile(`^sha256:([0-9a-f]{64})$`)

// ErrImageNotPublished indicates the OCI registry returned HTTP 404 for the target tag.
var ErrImageNotPublished = errors.New("image not published")

// ImageVolume mounts an OCI image read-only. Refresh pins tags before building the template.
type ImageVolume struct {
	Name      string
	MountPath string
	Reference string
}

// Config configures the golden-snapshot gRPC reconciler.
type Config struct {
	DockerConfigFile     string
	InsecureRegistry     bool
	RegistryHost         string
	ImageRepo            string
	ImageTag             string
	ImageDigest          string // pins the seed and turns off the ImageTag lookup
	Atespace             string
	PoolNamespace        string
	PoolName             string
	WorkloadLabel        string
	GoldenTemplatePrefix string
	TagPrefix            string
	BridgeEditor         string
	ContainerName        string
	ContainerCommand     []string
	ContainerEnv         map[string]string
	DurableDirs          map[string]string // volume name -> mount path (host-backed DurableDir volumes)
	ImageVolumes         []ImageVolume
	CPUMillicores        int64
	MemoryBytes          int64
	WakeupProbeTimeoutS  int32
	SnapshotFidelity     string // "memory" (default), "rootfs", or "volumes"
	GoldenSnapshotMode   string // "enabled" (default) or "disabled"
	WorkerWait           time.Duration
	SeedWait             time.Duration
	PollInterval         time.Duration
	RequireImage         bool
}

// DefaultConfig returns sensible defaults for golden-snapshot seed refreshes.
func DefaultConfig() Config {
	return Config{
		RegistryHost:         "ghcr.io",
		ImageTag:             "main",
		Atespace:             "ci-runners",
		PoolNamespace:        "substrate-ci-runners",
		PoolName:             "ci-runners",
		WorkloadLabel:        "ci-runners",
		GoldenTemplatePrefix: "ci-runner-gs-",
		ContainerName:        "runner",
		ContainerCommand:     []string{"/usr/local/bin/ate-ci-runner", "agent"},
		CPUMillicores:        2000,
		MemoryBytes:          4294967296,
		WakeupProbeTimeoutS:  300,
		SnapshotFidelity:     "memory",
		GoldenSnapshotMode:   "enabled",
		WorkerWait:           5 * time.Minute,
		SeedWait:             7 * time.Minute,
		PollInterval:         3 * time.Second,
	}
}

// SetImage sets the registry, repository, and tag or digest from one OCI reference such as
// "localhost:5000/org/seed:main". The tag defaults to "latest" and the registry to Docker Hub.
func (c *Config) SetImage(raw string) error {
	ref, err := name.ParseReference(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("parse seed image: %w", err)
	}
	repo := ref.Context().RepositoryStr()
	// The OCI parser allows empty and relative path components.
	if path.Clean("/"+repo) != "/"+repo {
		return fmt.Errorf("invalid repository path %q in seed image %q", repo, raw)
	}
	c.RegistryHost, c.ImageRepo, c.ImageTag, c.ImageDigest = ref.Context().RegistryStr(), repo, "", ""
	if d, pinned := ref.(name.Digest); pinned {
		if !digestRe.MatchString(d.DigestStr()) {
			return fmt.Errorf("invalid digest in seed image %q", raw)
		}
		c.ImageDigest = d.DigestStr()
	} else {
		c.ImageTag = ref.Identifier()
	}
	return nil
}

// DigestResolver resolves an OCI reference to its immutable sha256 digest (injectable for tests).
type DigestResolver func(ctx context.Context) (string, error)

// Reconciler reconciles the active golden-snapshot ActorTemplate against an OCI image tag
// directly via Agent Substrate's gRPC Control API.
type Reconciler struct {
	cfg           Config
	control       ateapi.ControlClient
	resolveDigest DigestResolver
	volumeRefs    []name.Reference
	logger        *slog.Logger
}

// New constructs a gRPC-backed Reconciler.
func New(cfg Config, conn grpc.ClientConnInterface, logger *slog.Logger) (*Reconciler, error) {
	if strings.TrimSpace(cfg.ImageRepo) == "" {
		return nil, errors.New("image repo is required")
	}
	if strings.TrimSpace(cfg.Atespace) == "" {
		return nil, errors.New("atespace is required")
	}
	if strings.TrimSpace(cfg.GoldenTemplatePrefix) == "" {
		return nil, errors.New("golden template prefix is required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 3 * time.Second
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	refs, err := validateVolumes(cfg, true)
	if err != nil {
		return nil, err
	}
	r := &Reconciler{
		volumeRefs: refs,
		cfg:        cfg,
		control:    ateapi.NewControlClient(conn),
		logger:     logger,
	}
	r.resolveDigest = r.resolveOCIDigest
	return r, nil
}

func (r *Reconciler) resolveOCIDigest(ctx context.Context) (string, error) {
	if r.cfg.ImageDigest != "" {
		return r.cfg.ImageDigest, nil
	}
	refStr := fmt.Sprintf("%s/%s:%s", r.cfg.RegistryHost, r.cfg.ImageRepo, r.cfg.ImageTag)
	var nameOpts []name.Option
	if r.cfg.InsecureRegistry {
		nameOpts = append(nameOpts, name.Insecure)
	}
	ref, err := name.ParseReference(refStr, nameOpts...)
	if err != nil {
		return "", fmt.Errorf("parse image ref %q: %w", refStr, err)
	}

	return r.lookupDigest(ctx, ref)
}

func (r *Reconciler) lookupDigest(ctx context.Context, ref name.Reference) (string, error) {
	refStr := ref.String()
	kc, err := loadKeychain(r.cfg.DockerConfigFile)
	if err != nil {
		return "", err
	}
	desc, err := remote.Head(ref, remote.WithContext(ctx), remote.WithAuthFromKeychain(kc))
	if err != nil {
		var terr *transport.Error
		if errors.As(err, &terr) && terr.StatusCode == http.StatusNotFound {
			return "", fmt.Errorf("%w: %s", ErrImageNotPublished, refStr)
		}
		return "", fmt.Errorf("resolve OCI digest for %s: %w", refStr, err)
	}
	digest := desc.Digest.String()
	if !digestRe.MatchString(digest) {
		return "", fmt.Errorf("invalid digest from registry: %q", digest)
	}
	return digest, nil
}

var volumeName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// Substrate requires a clean absolute Unix path outside its reserved filesystems.
func validMountPath(mount string) bool {
	if !path.IsAbs(mount) || path.Clean(mount) != mount || mount == "/" || mount == "/dev" ||
		len(mount) > 4096 || strings.Contains(mount, ":") || strings.IndexFunc(mount, unicode.IsControl) >= 0 {
		return false
	}
	for _, reserved := range []string{"/dev/pts", "/proc", "/sys"} {
		if mount == reserved || strings.HasPrefix(mount, reserved+"/") {
			return false
		}
	}
	return true
}

// validateVolumes checks the shared mount namespace before any registry or control calls.
// Only the reconciler accepts tags. BuildTemplate must never publish a mutable reference.
func validateVolumes(cfg Config, allowTags bool) ([]name.Reference, error) {
	names := map[string]bool{"egress-mitm-ca": true}
	paths := map[string]bool{"/etc/substrate/ca": true}
	check := func(n, mount string) error {
		if !volumeName.MatchString(n) || names[n] {
			return fmt.Errorf("invalid or duplicate volume name %q", n)
		}
		if !validMountPath(mount) || paths[mount] {
			return fmt.Errorf("invalid or duplicate mount path %q for volume %q", mount, n)
		}
		names[n], paths[mount] = true, true
		return nil
	}
	for n, mount := range cfg.DurableDirs {
		if err := check(n, strings.TrimSpace(mount)); err != nil {
			return nil, err
		}
	}
	opts := []name.Option{name.StrictValidation}
	if cfg.InsecureRegistry {
		opts = append(opts, name.Insecure)
	}
	refs := make([]name.Reference, 0, len(cfg.ImageVolumes))
	for _, v := range cfg.ImageVolumes {
		if err := check(v.Name, v.MountPath); err != nil {
			return nil, err
		}
		ref, err := name.ParseReference(v.Reference, opts...)
		if err != nil {
			return nil, fmt.Errorf("image volume %q: %w", v.Name, err)
		}
		// The OCI parser allows empty and relative path components.
		if repo := ref.Context().RepositoryStr(); path.Clean("/"+repo) != "/"+repo {
			return nil, fmt.Errorf("invalid repository path %q for image volume %q", repo, v.Name)
		}
		if d, pinned := ref.(name.Digest); pinned {
			if !digestRe.MatchString(d.DigestStr()) || len(v.Reference) > 512 {
				return nil, fmt.Errorf("invalid image volume digest reference %q for %q", v.Reference, v.Name)
			}
		} else if !allowTags {
			return nil, fmt.Errorf("image volume %q requires a resolved digest", v.Name)
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

// Resolve on every run without replacing the configured tags.
func (r *Reconciler) resolveImageVolumes(ctx context.Context) ([]ImageVolume, error) {
	volumes := slices.Clone(r.cfg.ImageVolumes)
	for i, ref := range r.volumeRefs {
		if _, pinned := ref.(name.Digest); pinned {
			continue
		}
		digest, err := r.lookupDigest(ctx, ref)
		if err != nil {
			return nil, fmt.Errorf("image volume %q: %w", volumes[i].Name, err)
		}
		volumes[i].Reference = ref.Context().Digest(digest).Name()
	}
	return volumes, nil
}

// TemplateFingerprint computes a deterministic 12-hex-char fingerprint covering the full
// ActorTemplate specification and immutable image digest.
func TemplateFingerprint(cfg Config, digest string) string {
	envKeys := make([]string, 0, len(cfg.ContainerEnv))
	for k := range cfg.ContainerEnv {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)
	envPairs := make([]string, 0, len(envKeys))
	for _, k := range envKeys {
		envPairs = append(envPairs, k+"="+cfg.ContainerEnv[k])
	}
	var durablePairs []string
	if len(cfg.DurableDirs) > 0 {
		dirKeys := make([]string, 0, len(cfg.DurableDirs))
		for k := range cfg.DurableDirs {
			dirKeys = append(dirKeys, k)
		}
		sort.Strings(dirKeys)
		durablePairs = make([]string, 0, len(dirKeys))
		for _, k := range dirKeys {
			durablePairs = append(durablePairs, k+"="+cfg.DurableDirs[k])
		}
	}
	var imagePairs []string
	for _, v := range cfg.ImageVolumes {
		imagePairs = append(imagePairs, v.Name+"="+v.MountPath+"="+v.Reference)
	}
	sort.Strings(imagePairs)
	canonical, _ := json.Marshal(struct {
		Image            string   `json:"image"`
		Workload         string   `json:"workload"`
		Container        string   `json:"container"`
		Command          []string `json:"command"`
		Env              []string `json:"env"`
		DurableDirs      []string `json:"durable_dirs,omitempty"`
		ImageVolumes     []string `json:"image_volumes,omitempty"`
		CPU              int64    `json:"cpu"`
		Memory           int64    `json:"memory"`
		WakeupSecond     int32    `json:"wakeup_s"`
		SnapshotFidelity string   `json:"snapshot_fidelity,omitempty"`
		GoldenMode       string   `json:"golden_mode,omitempty"`
	}{
		Image:            fmt.Sprintf("%s/%s@%s", cfg.RegistryHost, cfg.ImageRepo, digest),
		Workload:         cfg.WorkloadLabel,
		Container:        cfg.ContainerName,
		Command:          cfg.ContainerCommand,
		Env:              envPairs,
		DurableDirs:      durablePairs,
		ImageVolumes:     imagePairs,
		CPU:              cfg.CPUMillicores,
		Memory:           cfg.MemoryBytes,
		WakeupSecond:     cfg.WakeupProbeTimeoutS,
		SnapshotFidelity: nonDefaultFidelity(cfg.SnapshotFidelity),
		GoldenMode:       nonDefaultGoldenMode(cfg.GoldenSnapshotMode),
	})
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])[:12]
}

// BuildTemplate constructs the vanilla Agent Substrate v1.0.1 ActorTemplate proto message.
func BuildTemplate(cfg Config, digest string) (*ateapi.ActorTemplate, string, error) {
	if !digestRe.MatchString(digest) {
		return nil, "", fmt.Errorf("invalid digest %q", digest)
	}
	if _, err := validateVolumes(cfg, false); err != nil {
		return nil, "", err
	}
	name := cfg.GoldenTemplatePrefix + TemplateFingerprint(cfg, digest)
	image := fmt.Sprintf("%s/%s@%s", cfg.RegistryHost, cfg.ImageRepo, digest)

	envKeys := make([]string, 0, len(cfg.ContainerEnv))
	for k := range cfg.ContainerEnv {
		if k == "HOME" || k == "NODE_EXTRA_CA_CERTS" {
			continue
		}
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)

	envVars := []*ateapi.EnvVar{
		{Name: "HOME", Value: "/tmp"},
		{Name: "NODE_EXTRA_CA_CERTS", Value: "/etc/substrate/ca/egress-mitm.crt"},
	}
	for _, k := range envKeys {
		envVars = append(envVars, &ateapi.EnvVar{Name: k, Value: cfg.ContainerEnv[k]})
	}

	fidelity, err := parseSnapshotFidelity(cfg.SnapshotFidelity)
	if err != nil {
		return nil, "", err
	}
	goldenMode, err := parseGoldenSnapshotMode(cfg.GoldenSnapshotMode)
	if err != nil {
		return nil, "", err
	}

	volumeMounts := []*ateapi.VolumeMount{
		{
			Name:      "egress-mitm-ca",
			MountPath: "/etc/substrate/ca",
		},
	}
	volumes := []*ateapi.Volume{
		{
			Name: "egress-mitm-ca",
			SystemInfo: &ateapi.SystemInfoVolumeSource{
				DataSources: []*ateapi.SystemInfoDataSource{
					{
						TrustBundle: &ateapi.TrustBundleDataSource{
							Names: []string{"egress-mitm.ate.dev"},
							Path:  "egress-mitm.crt",
						},
					},
				},
			},
		},
	}
	if len(cfg.DurableDirs) > 0 {
		dirNames := make([]string, 0, len(cfg.DurableDirs))
		for k := range cfg.DurableDirs {
			dirNames = append(dirNames, k)
		}
		sort.Strings(dirNames)
		for _, volName := range dirNames {
			mountPath := strings.TrimSpace(cfg.DurableDirs[volName])
			volumeMounts = append(volumeMounts, &ateapi.VolumeMount{
				Name:      volName,
				MountPath: mountPath,
			})
			volumes = append(volumes, &ateapi.Volume{
				Name:       volName,
				DurableDir: &ateapi.DurableDirVolumeSource{},
			})
		}
	}

	images := slices.Clone(cfg.ImageVolumes)
	slices.SortFunc(images, func(a, b ImageVolume) int { return strings.Compare(a.Name, b.Name) })
	for _, v := range images {
		// Substrate enforces read-only mounts through ImageVolumeSource.
		volumes = append(volumes, &ateapi.Volume{Name: v.Name, Image: &ateapi.ImageVolumeSource{Reference: v.Reference}})
		volumeMounts = append(volumeMounts, &ateapi.VolumeMount{Name: v.Name, MountPath: v.MountPath})
	}

	tpl := &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: cfg.Atespace,
			Name:     name,
		},
		WorkerSelector: &ateapi.Selector{
			MatchLabels: map[string]string{
				"workload": cfg.WorkloadLabel,
			},
		},
		Containers: []*ateapi.Container{
			{
				Name:         cfg.ContainerName,
				Image:        image,
				Command:      append([]string(nil), cfg.ContainerCommand...),
				Env:          envVars,
				VolumeMounts: volumeMounts,
				WakeupProbe: &ateapi.WakeupProbe{
					HttpGet: &ateapi.HttpGetAction{
						Path: "/healthz",
						Port: 80,
					},
					TimeoutSeconds: cfg.WakeupProbeTimeoutS,
				},
			},
		},
		Volumes: volumes,
		Resources: &ateapi.ResourceRequirements{
			Limits: &ateapi.Resources{
				CpuMillicores: cfg.CPUMillicores,
				MemoryBytes:   cfg.MemoryBytes,
			},
		},
		SnapshotConfig: &ateapi.SnapshotConfig{
			PreferredFidelity: fidelity,
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
				Mode: goldenMode,
			},
		},
	}
	return tpl, name, nil
}

func nonDefaultFidelity(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" || v == "memory" {
		return ""
	}
	return v
}

func nonDefaultGoldenMode(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" || v == "enabled" {
		return ""
	}
	return v
}

func parseSnapshotFidelity(raw string) (ateapi.SnapshotFidelity, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "memory":
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, nil
	case "rootfs":
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, nil
	case "volumes":
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, nil
	default:
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, fmt.Errorf("invalid snapshot fidelity %q (want memory, rootfs, or volumes)", raw)
	}
}

func parseGoldenSnapshotMode(raw string) (ateapi.GoldenSnapshotMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "enabled":
		return ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED, nil
	case "disabled":
		return ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED, nil
	default:
		return ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_UNSPECIFIED, fmt.Errorf("invalid golden snapshot mode %q (want enabled or disabled)", raw)
	}
}

// GoldenStatus extracts (goldenTagName, errorMessage) from an ActorTemplate.
func GoldenStatus(tpl *ateapi.ActorTemplate) (string, string) {
	if tpl == nil {
		return "", ""
	}
	gs := tpl.GetStatus().GetGoldenSnapshotStatus()
	return gs.GetGoldenTag().GetName(), gs.GetErrorMessage()
}

// SelectStaleForRollover splits stale managed templates into (pruneNow, retireAfter),
// excluding deleting templates and keeping at most one newest ready golden-snapshot template
// alive during blue/green rollover.
func SelectStaleForRollover(byName map[string]*ateapi.ActorTemplate, stale []string) ([]string, []string) {
	if len(stale) == 0 {
		return nil, nil
	}
	type readyEntry struct {
		created time.Time
		name    string
	}
	var ready []readyEntry
	for _, name := range stale {
		tpl := byName[name]
		if tpl == nil || tpl.GetMetadata().GetDeleteTime() != nil {
			continue
		}
		tag, errMsg := GoldenStatus(tpl)
		if tag != "" && errMsg == "" {
			ready = append(ready, readyEntry{
				created: tpl.GetMetadata().GetCreateTime().AsTime(),
				name:    name,
			})
		}
	}
	var keep string
	if len(ready) > 0 {
		sort.Slice(ready, func(i, j int) bool {
			if !ready[i].created.Equal(ready[j].created) {
				return ready[i].created.Before(ready[j].created)
			}
			return ready[i].name < ready[j].name
		})
		keep = ready[len(ready)-1].name
	}
	var pruneNow, retireAfter []string
	for _, name := range stale {
		tpl := byName[name]
		if tpl != nil && tpl.GetMetadata().GetDeleteTime() != nil {
			continue
		}
		if name == keep {
			retireAfter = append(retireAfter, name)
		} else {
			pruneNow = append(pruneNow, name)
		}
	}
	return pruneNow, retireAfter
}

// Run executes one blue/green golden-snapshot reconciliation cycle via gRPC.
func (r *Reconciler) Run(ctx context.Context) error {
	start := time.Now()
	digest, err := r.resolveDigest(ctx)
	if err != nil {
		if errors.Is(err, ErrImageNotPublished) && !r.cfg.RequireImage {
			r.logger.Info("seed image not yet published; skipping", slog.String("detail", err.Error()))
			return nil
		}
		return err
	}

	cfg := r.cfg
	cfg.ImageVolumes, err = r.resolveImageVolumes(ctx)
	if err != nil {
		return err
	}
	desiredTpl, desiredName, err := BuildTemplate(cfg, digest)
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
	byName := make(map[string]*ateapi.ActorTemplate, len(templates))
	for _, t := range templates {
		if name := t.GetMetadata().GetName(); name != "" {
			byName[name] = t
		}
	}
	var stale []string
	for name := range byName {
		// Manage ONLY templates created under GoldenTemplatePrefix.
		if strings.HasPrefix(name, r.cfg.GoldenTemplatePrefix) && name != desiredName {
			stale = append(stale, name)
		}
	}
	sort.Strings(stale)

	goldenEnabled := strings.ToLower(strings.TrimSpace(r.cfg.GoldenSnapshotMode)) != "disabled"

	if existing, ok := byName[desiredName]; ok && existing.GetMetadata().GetDeleteTime() == nil {
		tag, errMsg := GoldenStatus(existing)
		ready := (!goldenEnabled && errMsg == "") || (tag != "" && errMsg == "")
		if ready && len(stale) == 0 {
			r.logger.Info("actor template up to date",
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

	if goldenEnabled {
		if err := r.waitFor(ctx, "active worker", r.cfg.WorkerWait, func() (bool, error) {
			return r.hasActiveWorker(ctx)
		}); err != nil {
			return err
		}
	}

	pruneNow, retireAfter := SelectStaleForRollover(byName, stale)

	// Guard retirement of templates that still serve active actors (e.g. an
	// in-flight tagRefresh or PR runner) or carry the only ready incremental
	// tag while the replacement template has not yet produced a ready tag.
	activeTpls, err := r.activeTemplateNames(ctx)
	if err != nil {
		return err
	}
	var taggedUIDs map[string]bool
	if strings.TrimSpace(r.cfg.TagPrefix) != "" {
		taggedUIDs, err = r.templatesWithCompletedTag(ctx)
		if err != nil {
			return err
		}
	}

	var prunedCount int
	for _, old := range pruneNow {
		if activeTpls[old] {
			r.logger.Info("deferring excess template prune while actors are active", slog.String("template", old))
			continue
		}
		if oldTpl := byName[old]; oldTpl != nil && taggedUIDs[oldTpl.GetMetadata().GetUid()] {
			// Keep tagged templates in retireAfter so we never drop the last warm tag early.
			retireAfter = append(retireAfter, old)
			continue
		}
		if err := r.deleteTemplate(ctx, old); err != nil {
			return err
		}
		prunedCount++
		r.logger.Info("pruned excess stale template", slog.String("template", old))
	}

	if existing, ok := byName[desiredName]; !ok || existing.GetMetadata().GetDeleteTime() != nil {
		if _, err := r.control.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{
			ActorTemplate: desiredTpl,
		}); err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("create actor template %s: %w", desiredName, err)
		}
		r.logger.Info("created actor template", slog.String("template", desiredName), slog.Bool("golden", goldenEnabled))
	}

	var desiredUID string
	if existing := byName[desiredName]; existing != nil {
		desiredUID = existing.GetMetadata().GetUid()
	}

	if goldenEnabled {
		if err := r.waitFor(ctx, "golden snapshot "+desiredName, r.cfg.SeedWait, func() (bool, error) {
			got, err := r.control.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{
				ActorTemplate: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: desiredName},
			})
			if err != nil {
				return false, err
			}
			if got.GetMetadata().GetDeleteTime() != nil {
				return false, fmt.Errorf("template %s is being deleted", desiredName)
			}
			tag, errMsg := GoldenStatus(got)
			if errMsg != "" {
				return false, fmt.Errorf("golden snapshot build failed for %s: %s", desiredName, errMsg)
			}
			return tag != "", nil
		}); err != nil {
			return err
		}

		// Recheck replacement readiness immediately before retiring previous template.
		got, err := r.control.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{
			ActorTemplate: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: desiredName},
		})
		if err != nil {
			return fmt.Errorf("recheck ready template %s: %w", desiredName, err)
		}
		if tag, errMsg := GoldenStatus(got); tag == "" || errMsg != "" || got.GetMetadata().GetDeleteTime() != nil {
			return fmt.Errorf("replacement template %s not ready before retirement", desiredName)
		}
		desiredUID = got.GetMetadata().GetUid()
	}

	if len(retireAfter) > 0 {
		// Re-check active actors and completed tags right before retirement.
		activeTpls, err = r.activeTemplateNames(ctx)
		if err != nil {
			return err
		}
		if strings.TrimSpace(r.cfg.TagPrefix) != "" {
			taggedUIDs, err = r.templatesWithCompletedTag(ctx)
			if err != nil {
				return err
			}
		}
	}

	desiredHasTag := desiredUID != "" && taggedUIDs[desiredUID]
	var retiredCount int
	for _, old := range retireAfter {
		if activeTpls[old] {
			r.logger.Info("deferring template retirement while actors are active", slog.String("template", old))
			continue
		}
		if strings.TrimSpace(r.cfg.TagPrefix) != "" {
			oldUID := ""
			if oldTpl := byName[old]; oldTpl != nil {
				oldUID = oldTpl.GetMetadata().GetUid()
			}
			if oldUID != "" && taggedUIDs[oldUID] && !desiredHasTag {
				r.logger.Info("deferring template retirement until replacement template has a ready tag",
					slog.String("old_template", old),
					slog.String("replacement_template", desiredName),
					slog.String("tag_prefix", r.cfg.TagPrefix),
				)
				continue
			}
		}
		if err := r.deleteTemplate(ctx, old); err != nil {
			return err
		}
		retiredCount++
		r.logger.Info("retired previous template", slog.String("template", old))
	}

	r.logger.Info("seed refresh complete",
		slog.String("template", desiredName),
		slog.Int("pruned", prunedCount),
		slog.Int("retired", retiredCount),
		slog.Duration("elapsed", time.Since(start)),
	)
	return nil
}

func (r *Reconciler) ensureAtespace(ctx context.Context) error {
	_, err := r.control.GetAtespace(ctx, &ateapi.GetAtespaceRequest{
		Atespace: &ateapi.ObjectRef{Name: r.cfg.Atespace},
	})
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("get atespace %s: %w", r.cfg.Atespace, err)
	}
	_, err = r.control.CreateAtespace(ctx, &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{
			Metadata: &ateapi.ResourceMetadata{Name: r.cfg.Atespace},
		},
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("create atespace %s: %w", r.cfg.Atespace, err)
	}
	return nil
}

func (r *Reconciler) ensureAccessPolicy(ctx context.Context, member string) error {
	atespaceRef := &ateapi.ObjectRef{Name: r.cfg.Atespace}
	current, err := r.control.GetAtespaceAccessPolicy(ctx, &ateapi.GetAtespaceAccessPolicyRequest{
		Atespace: atespaceRef,
		Name:     "default",
	})
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("get access policy: %w", err)
		}
		current = nil
	}
	updated, changed := policyWithEditor(current, member)
	if !changed {
		return nil
	}
	if current == nil {
		_, err = r.control.CreateAtespaceAccessPolicy(ctx, &ateapi.CreateAtespaceAccessPolicyRequest{
			Atespace:     atespaceRef,
			AccessPolicy: updated,
		})
	} else {
		_, err = r.control.UpdateAtespaceAccessPolicy(ctx, &ateapi.UpdateAtespaceAccessPolicyRequest{
			Atespace:     atespaceRef,
			AccessPolicy: updated,
		})
	}
	return err
}

func policyWithEditor(current *ateapi.AccessPolicy, member string) (*ateapi.AccessPolicy, bool) {
	var bindings []*ateapi.Binding
	foundEditor := false
	if current != nil {
		for _, b := range current.GetBindings() {
			members := append([]string(nil), b.GetMembers()...)
			if b.GetRole() == "editor" {
				foundEditor = true
				for _, m := range members {
					if m == member {
						return nil, false
					}
				}
				members = append(members, member)
			}
			bindings = append(bindings, &ateapi.Binding{Role: b.GetRole(), Members: members})
		}
	}
	if !foundEditor {
		bindings = append(bindings, &ateapi.Binding{Role: "editor", Members: []string{member}})
	}
	meta := &ateapi.ResourceMetadata{Name: "default"}
	if current != nil {
		meta.Uid = current.GetMetadata().GetUid()
		meta.Version = current.GetMetadata().GetVersion()
	}
	return &ateapi.AccessPolicy{Metadata: meta, Bindings: bindings}, true
}

func (r *Reconciler) listTemplates(ctx context.Context) ([]*ateapi.ActorTemplate, error) {
	var all []*ateapi.ActorTemplate
	var pageToken string
	for {
		resp, err := r.control.ListActorTemplates(ctx, &ateapi.ListActorTemplatesRequest{
			Atespace: r.cfg.Atespace,
			Options:  &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return nil, fmt.Errorf("list actor templates: %w", err)
		}
		all = append(all, resp.GetActorTemplates()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return all, nil
		}
	}
}

func (r *Reconciler) activeTemplateNames(ctx context.Context) (map[string]bool, error) {
	active := make(map[string]bool)
	var pageToken string
	for {
		resp, err := r.control.ListActors(ctx, &ateapi.ListActorsRequest{
			Atespace: r.cfg.Atespace,
			Options:  &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return nil, fmt.Errorf("list actors in %s: %w", r.cfg.Atespace, err)
		}
		for _, a := range resp.GetActors() {
			if a.GetMetadata().GetDeleteTime() != nil {
				continue
			}
			if tplName := a.GetActorTemplate().GetName(); tplName != "" {
				active[tplName] = true
			}
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return active, nil
		}
	}
}

func (r *Reconciler) templatesWithCompletedTag(ctx context.Context) (map[string]bool, error) {
	tagged := make(map[string]bool)
	prefix := strings.TrimSpace(r.cfg.TagPrefix)
	if prefix == "" {
		return tagged, nil
	}
	var pageToken string
	for {
		resp, err := r.control.ListTags(ctx, &ateapi.ListTagsRequest{
			Atespace: r.cfg.Atespace,
			Options:  &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return nil, fmt.Errorf("list tags in %s: %w", r.cfg.Atespace, err)
		}
		for _, tag := range resp.GetTags() {
			meta := tag.GetMetadata()
			if meta.GetDeleteTime() != nil || !strings.HasPrefix(meta.GetName(), prefix) {
				continue
			}
			st := tag.GetStatus()
			if st.GetSnapshot().GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
				continue
			}
			if uid := st.GetActorTemplateUid(); uid != "" {
				tagged[uid] = true
			}
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return tagged, nil
		}
	}
}

func (r *Reconciler) hasActiveWorker(ctx context.Context) (bool, error) {
	var pageToken string
	for {
		resp, err := r.control.ListWorkers(ctx, &ateapi.ListWorkersRequest{
			Options: &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return false, fmt.Errorf("list workers: %w", err)
		}
		for _, w := range resp.GetWorkers() {
			if !matchesWorkerPool(w, r.cfg) {
				continue
			}
			if w.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_ACTIVE {
				return true, nil
			}
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return false, nil
		}
	}
}

// matchesWorkerPool checks explicit pool namespace, pool name, and workload label.
func matchesWorkerPool(w *ateapi.Worker, cfg Config) bool {
	if cfg.PoolNamespace != "" && w.GetWorkerNamespace() != cfg.PoolNamespace {
		return false
	}
	if cfg.PoolName != "" && w.GetWorkerPool() != cfg.PoolName {
		return false
	}
	if cfg.WorkloadLabel != "" && w.GetLabels()["workload"] != cfg.WorkloadLabel {
		return false
	}
	return true
}

func (r *Reconciler) deleteTemplate(ctx context.Context, name string) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err := r.control.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{
			ActorTemplate: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
		})
		if err == nil || status.Code(err) == codes.NotFound {
			return nil
		}
		if status.Code(err) == codes.Aborted && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(r.cfg.PollInterval):
			}
			continue
		}
		return fmt.Errorf("delete actor-template %s: %w", name, err)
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

type explicitKeychain struct {
	auths map[string]authn.AuthConfig
}

func loadKeychain(dockerConfigPath string) (authn.Keychain, error) {
	if strings.TrimSpace(dockerConfigPath) == "" {
		return &explicitKeychain{}, nil
	}
	raw, err := os.ReadFile(dockerConfigPath)
	if err != nil {
		return nil, fmt.Errorf("read docker config %s: %w", dockerConfigPath, err)
	}
	var doc struct {
		Auths map[string]struct {
			Auth     string `json:"auth"`
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse docker config %s: %w", dockerConfigPath, err)
	}
	kc := &explicitKeychain{auths: make(map[string]authn.AuthConfig, len(doc.Auths))}
	for rawKey, entry := range doc.Auths {
		key := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(rawKey), "https://"), "http://")
		key = strings.TrimSuffix(key, "/v2/")
		key = strings.TrimSuffix(key, "/")
		cfg := authn.AuthConfig{Username: entry.Username, Password: entry.Password}
		if entry.Auth != "" && cfg.Username == "" {
			dec, err := base64.StdEncoding.DecodeString(entry.Auth)
			if err != nil {
				return nil, fmt.Errorf("decode auth for %s: %w", rawKey, err)
			}
			if u, p, ok := strings.Cut(string(dec), ":"); ok {
				cfg.Username, cfg.Password = u, p
			}
		}
		kc.auths[key] = cfg
	}
	return kc, nil
}

func (k *explicitKeychain) Resolve(res authn.Resource) (authn.Authenticator, error) {
	// Match most-specific repository path first, then registry host.
	full := res.String()
	for len(full) > 0 {
		if cfg, ok := k.auths[full]; ok {
			return authn.FromConfig(cfg), nil
		}
		idx := strings.LastIndex(full, "/")
		if idx < 0 {
			break
		}
		full = full[:idx]
	}
	if cfg, ok := k.auths[res.RegistryStr()]; ok {
		return authn.FromConfig(cfg), nil
	}
	return authn.Anonymous, nil
}
