// Package seedbuild implements a Docker-free, Kubernetes-native 3-layer OCI warm seed
// image builder using google/go-containerregistry.
//
// Security isolation (3-phase execution for Kubernetes CronJobs):
//   - Phase "checkout": runs with git-token Secret ONLY (no registry push Secret, no repo code).
//   - Phase "warm":     runs repository warmup hooks with ZERO secrets mounted.
//   - Phase "publish":  runs with registry-push Secret ONLY (no repo code execution) to append
//     Layer 2 & Layer 3 via google/go-containerregistry.
//   - Phase "all":      runs all 3 phases sequentially for local dev or trusted single-container runs.
package seedbuild

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

const (
	labelRevision    = "org.opencontainers.image.revision"
	labelCreated     = "org.opencontainers.image.created"
	labelSource      = "org.opencontainers.image.source"
	labelWarmTargets = "dev.ate-ci-runner.warm-targets"
	labelFingerprint = "dev.ate-ci-runner.build-fingerprint"
	labelBaseDigest  = "dev.ate-ci-runner.base-digest"
	labelCacheSchema = "dev.ate-ci-runner.cache-schema"
	stateFileName    = "seed-state.json"
)

// Phase selects which stage of the 3-phase seed build pipeline to run.
type Phase string

const (
	PhaseAll      Phase = "all"
	PhaseCheckout Phase = "checkout"
	PhaseWarm     Phase = "warm"
	PhasePublish  Phase = "publish"
)

// Config configures a 3-layer warm seed build.
type Config struct {
	Phase Phase

	// Git source
	GitURL       string
	GitRef       string // branch or ref, default "main"
	GitUsername  string // optional, default "x-access-token" when GitTokenFile or GitAppDir is set
	GitTokenFile string // optional mounted Secret file for private repo fetch (never written to .git/config)
	GitAppDir    string // optional mounted GitHub App secret dir (mints short-lived contents:read token)
	GitAppAPIURL string // optional GitHub API base URL (default "https://api.github.com")

	// OCI coordinates
	BaseImage        string // Layer 1 base image ref
	TargetRepo       string // Layer 3 target OCI repo
	TargetTag        string // Mutable tag to advance (default "main")
	CacheRepo        string // Layer 2 cache OCI repo (defaults to TargetRepo + "-cache")
	DockerConfigFile string // Optional Kubernetes .dockerconfigjson path (fails closed if invalid)
	InsecureRegistry bool   // Allow HTTP registries (for local/in-cluster registries)
	PlatformOS       string // default "linux"
	PlatformArch     string // default runtime.GOARCH

	// Shared scratch & build hooks
	WorkDir         string   // Shared directory across phases (required for split phases)
	WorkspaceMount  string   // In-image workspace path (default "/ws")
	CacheMount      string   // In-image toolchain cache path (default "/cache")
	LockFiles       []string // Relative paths inside workspace hashed for Layer 2 cache key; when none match, the key is the revision
	WarmTargets     string   // Recorded in metadata & labels; exposed as WARM_TARGETS env
	PrefetchTargets string   // Exposed as PREFETCH_TARGETS env
	PreLayer2Cmd    string   // Optional shell hook before WarmCmd (runs in uncredentialed warm phase)
	WarmCmd         string   // Shell command populating $SEED_CACHE_DIR (runs in uncredentialed warm phase)
	PreLayer3Cmd    string   // Optional shell hook before packing Layer 3 (runs in uncredentialed warm phase)
	PruneSubdir     string   // Subdirectory under cache dir to prune large files from (default "repo-cache")
	PruneMaxBytes   int64    // Delete files > this size in PruneSubdir (default 256 KiB; <=0 disables)
	Entrypoint      []string // Final image entrypoint (default ["/usr/local/bin/ate-ci-runner", "agent"])
	CacheSchema     string   // Cache bust token (default "v1")
	MaxLayerBytes   int64    // Uncompressed tar stream byte cap (default 950 MiB)
	MinAge          time.Duration
	ForceRebuild    bool
}

// DefaultConfig returns sensible defaults for Kubernetes-native 3-layer seed builds.
func DefaultConfig() Config {
	return Config{
		Phase:          PhaseAll,
		GitRef:         "main",
		GitUsername:    "x-access-token",
		TargetTag:      "main",
		PlatformOS:     "linux",
		PlatformArch:   runtime.GOARCH,
		WorkspaceMount: "/ws",
		CacheMount:     "/cache",
		PruneSubdir:    "repo-cache",
		PruneMaxBytes:  256 * 1024,
		Entrypoint:     []string{"/usr/local/bin/ate-ci-runner", "agent"},
		CacheSchema:    "v1",
		MaxLayerBytes:  950 * 1024 * 1024,
	}
}

// Validate checks required seed build fields and security invariants.
func (c Config) Validate() error {
	switch c.Phase {
	case "", PhaseAll, PhaseCheckout, PhaseWarm, PhasePublish:
	default:
		return fmt.Errorf("invalid phase %q (want all, checkout, warm, or publish)", c.Phase)
	}
	if c.Phase == "" || c.Phase == PhaseAll || c.Phase == PhaseCheckout {
		if strings.TrimSpace(c.GitURL) == "" {
			return errors.New("git URL is required")
		}
		if strings.TrimSpace(c.GitTokenFile) != "" && strings.TrimSpace(c.GitAppDir) != "" {
			return errors.New("set only one of --git-token-file or --git-github-app-dir")
		}
		hasAuth := strings.TrimSpace(c.GitTokenFile) != "" || strings.TrimSpace(c.GitAppDir) != ""
		if err := validateGitURL(c.GitURL, hasAuth); err != nil {
			return err
		}
	}
	if c.Phase == "" || c.Phase == PhaseAll || c.Phase == PhasePublish {
		if strings.TrimSpace(c.BaseImage) == "" {
			return errors.New("base image is required")
		}
		if strings.TrimSpace(c.TargetRepo) == "" {
			return errors.New("target repo is required")
		}
	}
	if (c.Phase == PhaseCheckout || c.Phase == PhaseWarm || c.Phase == PhasePublish) && strings.TrimSpace(c.WorkDir) == "" {
		return errors.New("--work-dir is required for split phase execution")
	}
	for _, lf := range c.LockFiles {
		clean := filepath.Clean(lf)
		if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("lock file %q must be a relative path inside the workspace", lf)
		}
	}
	return nil
}

func validateGitURL(raw string, hasToken bool) error {
	// Allow local filesystem paths for tests when no token is provided.
	if !strings.Contains(raw, "://") {
		if hasToken {
			return errors.New("git token requires an https:// git URL")
		}
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid git URL: %w", err)
	}
	if u.User != nil {
		return errors.New("git URL must not embed credentials; use --git-token-file instead")
	}
	if hasToken && u.Scheme != "https" {
		return fmt.Errorf("git token requires https:// URL, got scheme %q", u.Scheme)
	}
	return nil
}

// Result reports the outcome of a seed build run.
type Result struct {
	Skipped     bool
	SkipReason  string
	Revision    string
	Fingerprint string
	CacheHit    bool
	Digest      string
	TargetRef   string
}

type phaseState struct {
	Revision string `json:"revision"`
	LockHash string `json:"lock_hash"`
	GitURL   string `json:"git_url"`
	Warmed   bool   `json:"warmed"`
	HasCache bool   `json:"has_cache"`
}

// Builder executes Docker-free 3-layer OCI warm seed builds.
type Builder struct {
	cfg             Config
	logger          *slog.Logger
	gitFetchBackoff []time.Duration // waits between git fetch attempts
}

// New constructs a Builder.
func New(cfg Config, logger *slog.Logger) (*Builder, error) {
	if cfg.Phase == "" {
		cfg.Phase = PhaseAll
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.GitRef == "" {
		cfg.GitRef = "main"
	}
	if cfg.GitUsername == "" {
		cfg.GitUsername = "x-access-token"
	}
	if cfg.TargetTag == "" {
		cfg.TargetTag = "main"
	}
	if cfg.CacheRepo == "" && cfg.TargetRepo != "" {
		cfg.CacheRepo = cfg.TargetRepo + "-cache"
	}
	if cfg.PlatformOS == "" {
		cfg.PlatformOS = "linux"
	}
	if cfg.PlatformArch == "" {
		cfg.PlatformArch = runtime.GOARCH
	}
	if cfg.WorkspaceMount == "" {
		cfg.WorkspaceMount = "/ws"
	}
	if cfg.CacheMount == "" {
		cfg.CacheMount = "/cache"
	}
	if len(cfg.Entrypoint) == 0 {
		cfg.Entrypoint = []string{"/usr/local/bin/ate-ci-runner", "agent"}
	}
	if cfg.CacheSchema == "" {
		cfg.CacheSchema = "v1"
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Builder{
		cfg:             cfg,
		logger:          logger,
		gitFetchBackoff: []time.Duration{2 * time.Second, 4 * time.Second},
	}, nil
}

// Run executes the configured phase(s) of the 3-layer seed build pipeline.
func (b *Builder) Run(ctx context.Context) (Result, error) {
	switch b.cfg.Phase {
	case PhaseCheckout:
		return b.runCheckout(ctx, b.cfg.WorkDir)
	case PhaseWarm:
		return b.runWarm(ctx, b.cfg.WorkDir)
	case PhasePublish:
		return b.runPublish(ctx, b.cfg.WorkDir)
	default:
		scratch, err := os.MkdirTemp(b.cfg.WorkDir, "ate-seedbuild-*")
		if err != nil {
			return Result{}, fmt.Errorf("create temp dir: %w", err)
		}
		defer os.RemoveAll(scratch)
		return b.runAll(ctx, scratch)
	}
}

func (b *Builder) runAll(ctx context.Context, workDir string) (Result, error) {
	gitToken, err := b.readGitToken(ctx)
	if err != nil {
		return Result{}, err
	}
	headSHA, err := b.resolveRemoteHead(ctx, gitToken)
	if err != nil {
		return Result{}, err
	}

	remoteOpts, err := b.remoteOptions(ctx)
	if err != nil {
		return Result{}, err
	}
	nameOpts := b.nameOptions()

	baseRef, err := name.ParseReference(b.cfg.BaseImage, nameOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("parse base image %q: %w", b.cfg.BaseImage, err)
	}
	baseDesc, err := remote.Head(baseRef, remoteOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("resolve base image digest %s: %w", baseRef, err)
	}
	baseDigest := baseDesc.Digest.String()

	targetTagRef, err := name.ParseReference(b.cfg.TargetRepo+":"+b.cfg.TargetTag, nameOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("parse target ref: %w", err)
	}

	var pubLabels map[string]string
	var pubDigest string
	if img, err := remote.Image(targetTagRef, remoteOpts...); err == nil {
		if cfgFile, err := img.ConfigFile(); err == nil && cfgFile != nil {
			pubLabels = cfgFile.Config.Labels
		}
		if d, err := img.Digest(); err == nil {
			pubDigest = d.String()
		}
	}

	// Fast no-op check requires matching revision AND base digest AND warm targets AND cache schema.
	if !b.cfg.ForceRebuild && pubLabels != nil &&
		pubLabels[labelRevision] == headSHA &&
		pubLabels[labelBaseDigest] == baseDigest &&
		pubLabels[labelWarmTargets] == b.cfg.WarmTargets &&
		pubLabels[labelCacheSchema] == b.cfg.CacheSchema {
		b.logger.Info("seed image already up to date",
			slog.String("revision", headSHA),
			slog.String("base_digest", baseDigest),
			slog.String("digest", pubDigest),
		)
		return Result{
			Skipped:     true,
			SkipReason:  "revision unchanged",
			Revision:    headSHA,
			Fingerprint: pubLabels[labelFingerprint],
			Digest:      pubDigest,
			TargetRef:   targetTagRef.String(),
		}, nil
	}

	wsDir := filepath.Join(workDir, "ws")
	checkedOutSHA, err := b.shallowClone(ctx, wsDir, headSHA, gitToken)
	if err != nil {
		return Result{}, err
	}
	if err := rewriteCleanGitConfig(wsDir, b.cfg.GitURL); err != nil {
		return Result{}, err
	}
	if err := assertNoTokenInGitConfig(wsDir, gitToken); err != nil {
		return Result{}, err
	}

	lockHash, err := b.computeLockHash(wsDir, checkedOutSHA)
	if err != nil {
		return Result{}, err
	}
	fingerprint := b.computeBuildFingerprint(baseDigest, lockHash)

	// Churn throttle bypassed on ForceRebuild, base image change, or build fingerprint change.
	if !b.cfg.ForceRebuild && b.cfg.MinAge > 0 && pubLabels != nil &&
		pubLabels[labelFingerprint] == fingerprint &&
		pubLabels[labelBaseDigest] == baseDigest {
		if created, err := time.Parse(time.RFC3339, pubLabels[labelCreated]); err == nil {
			if age := time.Since(created); age < b.cfg.MinAge {
				b.logger.Info("skipping seed rebuild within min-age window",
					slog.Duration("age", age.Round(time.Second)),
					slog.Duration("min_age", b.cfg.MinAge),
				)
				return Result{
					Skipped:     true,
					SkipReason:  "within min-age window",
					Revision:    checkedOutSHA,
					Fingerprint: fingerprint,
					Digest:      pubDigest,
					TargetRef:   targetTagRef.String(),
				}, nil
			}
		}
	}

	cacheRef, err := name.ParseReference(fmt.Sprintf("%s:%s-%s", b.cfg.CacheRepo, b.cfg.CacheSchema, fingerprint), nameOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("parse cache ref: %w", err)
	}
	needsWarm := strings.TrimSpace(b.cfg.WarmCmd) != ""
	cacheHit := false
	if needsWarm && !b.cfg.ForceRebuild {
		if _, err := remote.Head(cacheRef, remoteOpts...); err == nil {
			cacheHit = true
		}
	}

	state := phaseState{
		Revision: checkedOutSHA,
		LockHash: lockHash,
		GitURL:   sanitizeSourceURL(b.cfg.GitURL),
	}
	if needsWarm && !cacheHit {
		if err := b.executeWarm(ctx, workDir, wsDir, checkedOutSHA); err != nil {
			return Result{}, err
		}
		state.HasCache = true
	}
	if err := runShell(ctx, wsDir, b.cfg.PreLayer3Cmd, b.hookEnv(wsDir, "", checkedOutSHA)); err != nil {
		return Result{}, fmt.Errorf("pre-layer3-cmd: %w", err)
	}
	state.Warmed = true
	if err := writeState(workDir, state); err != nil {
		return Result{}, err
	}
	return b.runPublish(ctx, workDir)
}

func (b *Builder) runCheckout(ctx context.Context, workDir string) (Result, error) {
	gitToken, err := b.readGitToken(ctx)
	if err != nil {
		return Result{}, err
	}
	headSHA, err := b.resolveRemoteHead(ctx, gitToken)
	if err != nil {
		return Result{}, err
	}
	wsDir := filepath.Join(workDir, "ws")
	_ = os.RemoveAll(wsDir)
	checkedOutSHA, err := b.shallowClone(ctx, wsDir, headSHA, gitToken)
	if err != nil {
		return Result{}, err
	}
	if err := rewriteCleanGitConfig(wsDir, b.cfg.GitURL); err != nil {
		return Result{}, err
	}
	if err := assertNoTokenInGitConfig(wsDir, gitToken); err != nil {
		return Result{}, err
	}
	lockHash, err := b.computeLockHash(wsDir, checkedOutSHA)
	if err != nil {
		return Result{}, err
	}
	if err := writeState(workDir, phaseState{
		Revision: checkedOutSHA,
		LockHash: lockHash,
		GitURL:   sanitizeSourceURL(b.cfg.GitURL),
	}); err != nil {
		return Result{}, err
	}
	b.logger.Info("checkout phase complete", slog.String("revision", checkedOutSHA), slog.String("lock_hash", lockHash))
	return Result{Revision: checkedOutSHA, Fingerprint: lockHash}, nil
}

func (b *Builder) runWarm(ctx context.Context, workDir string) (Result, error) {
	state, err := readState(workDir)
	if err != nil {
		return Result{}, err
	}
	wsDir := filepath.Join(workDir, "ws")
	if strings.TrimSpace(b.cfg.WarmCmd) != "" {
		if err := b.executeWarm(ctx, workDir, wsDir, state.Revision); err != nil {
			return Result{}, err
		}
		state.HasCache = true
	}
	if err := runShell(ctx, wsDir, b.cfg.PreLayer3Cmd, b.hookEnv(wsDir, "", state.Revision)); err != nil {
		return Result{}, fmt.Errorf("pre-layer3-cmd: %w", err)
	}
	state.Warmed = true
	if err := writeState(workDir, state); err != nil {
		return Result{}, err
	}
	b.logger.Info("warm phase complete", slog.String("revision", state.Revision), slog.Bool("has_cache", state.HasCache))
	return Result{Revision: state.Revision}, nil
}

func (b *Builder) executeWarm(ctx context.Context, workDir, wsDir, rev string) error {
	cacheDir := filepath.Join(workDir, "cache-out")
	_ = os.RemoveAll(cacheDir)
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return err
	}
	env := b.hookEnv(wsDir, cacheDir, rev)
	if err := runShell(ctx, wsDir, b.cfg.PreLayer2Cmd, env); err != nil {
		return fmt.Errorf("pre-layer2-cmd: %w", err)
	}
	if err := runShell(ctx, wsDir, b.cfg.WarmCmd, env); err != nil {
		return fmt.Errorf("warm-cmd: %w", err)
	}
	if b.cfg.PruneMaxBytes > 0 && b.cfg.PruneSubdir != "" {
		if err := pruneLargeFiles(filepath.Join(cacheDir, b.cfg.PruneSubdir), b.cfg.PruneMaxBytes); err != nil {
			return fmt.Errorf("prune cache: %w", err)
		}
	}
	return nil
}

func (b *Builder) runPublish(ctx context.Context, workDir string) (Result, error) {
	state, err := readState(workDir)
	if err != nil {
		return Result{}, err
	}
	wsDir := filepath.Join(workDir, "ws")

	// Always verify .git/config is readable and credential-free before packing Layer 3.
	if err := assertCleanGitConfig(wsDir); err != nil {
		return Result{}, err
	}

	remoteOpts, err := b.remoteOptions(ctx)
	if err != nil {
		return Result{}, err
	}
	nameOpts := b.nameOptions()

	baseRef, err := name.ParseReference(b.cfg.BaseImage, nameOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("parse base image %q: %w", b.cfg.BaseImage, err)
	}
	baseImg, err := remote.Image(baseRef, remoteOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("pull base image %s: %w", baseRef, err)
	}
	baseDigestObj, err := baseImg.Digest()
	if err != nil {
		return Result{}, fmt.Errorf("base image digest: %w", err)
	}
	baseDigest := baseDigestObj.String()

	fingerprint := b.computeBuildFingerprint(baseDigest, state.LockHash)
	targetTagRef, err := name.ParseReference(b.cfg.TargetRepo+":"+b.cfg.TargetTag, nameOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("parse target ref: %w", err)
	}

	// Check skip/min-age on publish phase too (for split 3-container K8s CronJobs).
	if !b.cfg.ForceRebuild {
		if pubImg, err := remote.Image(targetTagRef, remoteOpts...); err == nil {
			if cf, err := pubImg.ConfigFile(); err == nil && cf != nil {
				pubLabels := cf.Config.Labels
				pubDig, _ := pubImg.Digest()
				if pubLabels[labelRevision] == state.Revision &&
					pubLabels[labelBaseDigest] == baseDigest &&
					pubLabels[labelFingerprint] == fingerprint {
					return Result{
						Skipped:     true,
						SkipReason:  "revision unchanged",
						Revision:    state.Revision,
						Fingerprint: fingerprint,
						Digest:      pubDig.String(),
						TargetRef:   targetTagRef.String(),
					}, nil
				}
				if b.cfg.MinAge > 0 && pubLabels[labelFingerprint] == fingerprint && pubLabels[labelBaseDigest] == baseDigest {
					if created, err := time.Parse(time.RFC3339, pubLabels[labelCreated]); err == nil && time.Since(created) < b.cfg.MinAge {
						return Result{
							Skipped:     true,
							SkipReason:  "within min-age window",
							Revision:    state.Revision,
							Fingerprint: fingerprint,
							Digest:      pubDig.String(),
							TargetRef:   targetTagRef.String(),
						}, nil
					}
				}
			}
		}
	}

	// Layer 2 (cached or freshly packed from cache-out)
	var layer2Base v1.Image = baseImg
	cacheHit := false
	if strings.TrimSpace(b.cfg.WarmCmd) != "" || state.HasCache {
		cacheRef, err := name.ParseReference(fmt.Sprintf("%s:%s-%s", b.cfg.CacheRepo, b.cfg.CacheSchema, fingerprint), nameOpts...)
		if err != nil {
			return Result{}, fmt.Errorf("parse cache ref: %w", err)
		}
		if !b.cfg.ForceRebuild {
			if existing, err := remote.Image(cacheRef, remoteOpts...); err == nil {
				b.logger.Info("layer 2 cache hit", slog.String("ref", cacheRef.String()))
				layer2Base = existing
				cacheHit = true
			}
		}
		if !cacheHit {
			cacheDir := filepath.Join(workDir, "cache-out")
			layer2Tar := filepath.Join(workDir, "layer2.tar.gz")
			if err := writeTarGz(layer2Tar, b.cfg.MaxLayerBytes, []tarSource{
				{LocalDir: cacheDir, MountPath: b.cfg.CacheMount},
			}, nil); err != nil {
				return Result{}, fmt.Errorf("pack layer 2: %w", err)
			}
			layer2, err := tarball.LayerFromFile(layer2Tar)
			if err != nil {
				return Result{}, fmt.Errorf("open layer 2 tarball: %w", err)
			}
			cacheImg, err := mutate.AppendLayers(baseImg, layer2)
			if err != nil {
				return Result{}, fmt.Errorf("append layer 2: %w", err)
			}
			if err := remote.Write(cacheRef, cacheImg, remoteOpts...); err != nil {
				return Result{}, fmt.Errorf("push layer 2 %s: %w", cacheRef, err)
			}
			layer2Base = cacheImg
		}
	}

	// Layer 3: workspace + metadata
	metaDir := filepath.Join(workDir, "etc")
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return Result{}, err
	}
	now := time.Now().UTC()
	metaBytes, err := json.MarshalIndent(map[string]any{
		"revision":     state.Revision,
		"fingerprint":  fingerprint,
		"base_digest":  baseDigest,
		"warm_targets": strings.Fields(b.cfg.WarmTargets),
		"built_at":     now.Format(time.RFC3339),
	}, "", "  ")
	if err != nil {
		return Result{}, err
	}
	if err := os.WriteFile(filepath.Join(metaDir, "ate-ci-seed-meta.json"), append(metaBytes, '\n'), 0o644); err != nil {
		return Result{}, err
	}

	layer3Tar := filepath.Join(workDir, "layer3.tar.gz")
	if err := writeTarGz(layer3Tar, b.cfg.MaxLayerBytes, []tarSource{
		{LocalDir: wsDir, MountPath: b.cfg.WorkspaceMount},
		{LocalDir: metaDir, MountPath: "/etc"},
	}, func(rel string) bool {
		return rel == ".git/hooks" || strings.HasPrefix(rel, ".git/hooks/")
	}); err != nil {
		return Result{}, fmt.Errorf("pack layer 3: %w", err)
	}

	layer3, err := tarball.LayerFromFile(layer3Tar)
	if err != nil {
		return Result{}, fmt.Errorf("open layer 3 tarball: %w", err)
	}
	finalImg, err := mutate.AppendLayers(layer2Base, layer3)
	if err != nil {
		return Result{}, fmt.Errorf("append layer 3: %w", err)
	}

	cfgFile, err := finalImg.ConfigFile()
	if err != nil {
		return Result{}, fmt.Errorf("read final image config: %w", err)
	}
	cfgCopy := cfgFile.DeepCopy()
	cfgCopy.Config.Entrypoint = append([]string(nil), b.cfg.Entrypoint...)
	cfgCopy.Config.WorkingDir = b.cfg.WorkspaceMount
	if cfgCopy.Config.Labels == nil {
		cfgCopy.Config.Labels = make(map[string]string)
	}
	cfgCopy.Config.Labels[labelRevision] = state.Revision
	cfgCopy.Config.Labels[labelCreated] = now.Format(time.RFC3339)
	cfgCopy.Config.Labels[labelSource] = state.GitURL
	cfgCopy.Config.Labels[labelWarmTargets] = b.cfg.WarmTargets
	cfgCopy.Config.Labels[labelFingerprint] = fingerprint
	cfgCopy.Config.Labels[labelBaseDigest] = baseDigest
	cfgCopy.Config.Labels[labelCacheSchema] = b.cfg.CacheSchema

	finalImg, err = mutate.ConfigFile(finalImg, cfgCopy)
	if err != nil {
		return Result{}, fmt.Errorf("mutate image config: %w", err)
	}

	shortSHA := state.Revision
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	shaRef, err := name.ParseReference(fmt.Sprintf("%s:sha-%s", b.cfg.TargetRepo, shortSHA), nameOpts...)
	if err != nil {
		return Result{}, fmt.Errorf("parse sha ref: %w", err)
	}
	if err := remote.Write(shaRef, finalImg, remoteOpts...); err != nil {
		return Result{}, fmt.Errorf("push %s: %w", shaRef, err)
	}
	if err := remote.Write(targetTagRef, finalImg, remoteOpts...); err != nil {
		return Result{}, fmt.Errorf("push %s: %w", targetTagRef, err)
	}

	digest, err := finalImg.Digest()
	if err != nil {
		return Result{}, fmt.Errorf("compute final digest: %w", err)
	}
	b.logger.Info("published warm seed image",
		slog.String("ref", targetTagRef.String()),
		slog.String("digest", digest.String()),
		slog.String("revision", state.Revision),
		slog.String("base_digest", baseDigest),
		slog.Bool("layer2_cache_hit", cacheHit),
	)
	return Result{
		Revision:    state.Revision,
		Fingerprint: fingerprint,
		CacheHit:    cacheHit,
		Digest:      digest.String(),
		TargetRef:   targetTagRef.String(),
	}, nil
}

func writeState(workDir string, st phaseState) error {
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(workDir, stateFileName), append(raw, '\n'), 0o600)
}

func readState(workDir string) (phaseState, error) {
	raw, err := os.ReadFile(filepath.Join(workDir, stateFileName))
	if err != nil {
		return phaseState{}, fmt.Errorf("read seed state: %w", err)
	}
	var st phaseState
	if err := json.Unmarshal(raw, &st); err != nil {
		return phaseState{}, fmt.Errorf("parse seed state: %w", err)
	}
	return st, nil
}

func (b *Builder) computeBuildFingerprint(baseDigest, lockHash string) string {
	// Include ALL material inputs so base image / command / platform / mount changes invalidate Layer 2.
	canonical, _ := json.Marshal(struct {
		BaseDigest   string `json:"base_digest"`
		LockHash     string `json:"lock_hash"`
		Platform     string `json:"platform"`
		Source       string `json:"source"`
		PreLayer2Cmd string `json:"pre_layer2_cmd"`
		WarmCmd      string `json:"warm_cmd"`
		WarmTargets  string `json:"warm_targets"`
		Prefetch     string `json:"prefetch"`
		WsMount      string `json:"ws_mount"`
		CacheMount   string `json:"cache_mount"`
		PruneSubdir  string `json:"prune_subdir"`
		PruneMax     int64  `json:"prune_max"`
		Schema       string `json:"schema"`
	}{
		BaseDigest:   baseDigest,
		LockHash:     lockHash,
		Platform:     b.cfg.PlatformOS + "/" + b.cfg.PlatformArch,
		Source:       sanitizeSourceURL(b.cfg.GitURL),
		PreLayer2Cmd: b.cfg.PreLayer2Cmd,
		WarmCmd:      b.cfg.WarmCmd,
		WarmTargets:  b.cfg.WarmTargets,
		Prefetch:     b.cfg.PrefetchTargets,
		WsMount:      b.cfg.WorkspaceMount,
		CacheMount:   b.cfg.CacheMount,
		PruneSubdir:  b.cfg.PruneSubdir,
		PruneMax:     b.cfg.PruneMaxBytes,
		Schema:       b.cfg.CacheSchema,
	})
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])[:12]
}

func (b *Builder) nameOptions() []name.Option {
	if b.cfg.InsecureRegistry {
		return []name.Option{name.Insecure}
	}
	return nil
}

func (b *Builder) remoteOptions(ctx context.Context) ([]remote.Option, error) {
	opts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithPlatform(v1.Platform{OS: b.cfg.PlatformOS, Architecture: b.cfg.PlatformArch}),
	}
	if b.cfg.DockerConfigFile != "" {
		kc, err := newDockerConfigKeychain(b.cfg.DockerConfigFile)
		if err != nil {
			return nil, err
		}
		opts = append(opts, remote.WithAuthFromKeychain(kc))
	} else {
		opts = append(opts, remote.WithAuthFromKeychain(&dockerConfigKeychain{}))
	}
	return opts, nil
}

func (b *Builder) readGitToken(ctx context.Context) (string, error) {
	if strings.TrimSpace(b.cfg.GitAppDir) != "" {
		return mintGitHubAppToken(ctx, b.cfg.GitAppDir, b.cfg.GitAppAPIURL, b.cfg.GitURL, nil)
	}
	if strings.TrimSpace(b.cfg.GitTokenFile) == "" {
		return "", nil
	}
	raw, err := os.ReadFile(b.cfg.GitTokenFile)
	if err != nil {
		return "", fmt.Errorf("read git token file: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

// gitAuthEnv passes HTTP Basic auth via GIT_CONFIG_* environment variables rather than
// process argv, so credentials never appear in ps / /proc/<pid>/cmdline.
func (b *Builder) gitAuthEnv(token string) []string {
	env := append([]string(nil), os.Environ()...)
	env = append(env, "GIT_TERMINAL_PROMPT=0")
	if token != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(b.cfg.GitUsername + ":" + token))
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.extraheader",
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+cred,
		)
	}
	return env
}

func redactToken(s, token string) string {
	if token == "" {
		return s
	}
	return strings.ReplaceAll(s, token, "[REDACTED]")
}

func (b *Builder) resolveRemoteHead(ctx context.Context, token string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "ls-remote", b.cfg.GitURL, b.cfg.GitRef)
	cmd.Env = b.gitAuthEnv(token)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git ls-remote %s %s: %w: %s", sanitizeSourceURL(b.cfg.GitURL), b.cfg.GitRef, err, redactToken(strings.TrimSpace(stderr.String()), token))
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 1 && len(fields[0]) == 40 {
			return fields[0], nil
		}
	}
	return "", fmt.Errorf("git ref %q not found at %s", b.cfg.GitRef, sanitizeSourceURL(b.cfg.GitURL))
}

func (b *Builder) shallowClone(ctx context.Context, wsDir, sha, token string) (string, error) {
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		return "", err
	}
	authEnv := b.gitAuthEnv(token)
	plainEnv := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")

	runGit := func(env []string, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = wsDir
		cmd.Env = env
		var stdout, stderr strings.Builder
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("git %s: %w: %s", args[0], err, redactToken(strings.TrimSpace(stderr.String()), token))
		}
		return strings.TrimSpace(stdout.String()), nil
	}
	if _, err := runGit(plainEnv, "init", "-q"); err != nil {
		return "", err
	}
	if _, err := runGit(plainEnv, "remote", "add", "origin", b.cfg.GitURL); err != nil {
		return "", err
	}
	fetch := func(ref string) error {
		return b.retryGitFetch(ctx, func() error {
			_, err := runGit(authEnv, "fetch", "--depth=1", "origin", ref)
			return err
		})
	}
	if err := fetch(sha); err != nil {
		// Fallback for servers that disallow fetching raw SHA directly.
		if err2 := fetch(b.cfg.GitRef); err2 != nil {
			return "", err
		}
	}
	if _, err := runGit(plainEnv, "checkout", "-q", "-f", "FETCH_HEAD"); err != nil {
		return "", err
	}
	// Always record the exact checked-out HEAD SHA (Low finding fix).
	actualSHA, err := runGit(plainEnv, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return actualSHA, nil
}

// retryGitFetch runs fetch until it succeeds, waiting gitFetchBackoff between attempts, so
// a transient TLS or HTTP/2 error does not fail the seed build. It stops early when ctx
// ends or the server refuses the requested ref.
func (b *Builder) retryGitFetch(ctx context.Context, fetch func() error) error {
	for attempt := 0; ; attempt++ {
		err := fetch()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		if attempt >= len(b.gitFetchBackoff) || isGitRefRefusal(err) {
			return err
		}
		wait := b.gitFetchBackoff[attempt]
		b.logger.Warn("git fetch failed; retrying",
			slog.Int("attempt", attempt+1),
			slog.Int("max_attempts", len(b.gitFetchBackoff)+1),
			slog.Duration("backoff", wait),
			slog.String("error", err.Error()),
		)
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}

// isGitRefRefusal reports whether the server answered that it will not serve the ref,
// which a retry cannot change.
func isGitRefRefusal(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "unadvertised object") ||
		strings.Contains(msg, "not our ref") ||
		strings.Contains(msg, "couldn't find remote ref")
}

// rewriteCleanGitConfig replaces .git/config with a minimal credential-free config.
func rewriteCleanGitConfig(wsDir, gitURL string) error {
	cleanURL := sanitizeSourceURL(gitURL)
	content := fmt.Sprintf("[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n[remote \"origin\"]\n\turl = %s\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n", cleanURL)
	return os.WriteFile(filepath.Join(wsDir, ".git", "config"), []byte(content), 0o644)
}

func assertNoTokenInGitConfig(wsDir, token string) error {
	cfgBytes, err := os.ReadFile(filepath.Join(wsDir, ".git", "config"))
	if err != nil {
		return fmt.Errorf("read .git/config for credential verification: %w", err)
	}
	text := string(cfgBytes)
	if token != "" && strings.Contains(text, token) {
		return errors.New("refusing to pack Layer 3: git token found in .git/config")
	}
	return checkGitConfigURLs(text)
}

func assertCleanGitConfig(wsDir string) error {
	cfgBytes, err := os.ReadFile(filepath.Join(wsDir, ".git", "config"))
	if err != nil {
		return fmt.Errorf("read .git/config before packing Layer 3: %w", err)
	}
	return checkGitConfigURLs(string(cfgBytes))
}

func checkGitConfigURLs(text string) error {
	lower := strings.ToLower(text)
	if strings.Contains(lower, "extraheader") || strings.Contains(lower, "authorization:") {
		return errors.New("refusing to pack Layer 3: authorization header found in .git/config")
	}
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(strings.ToLower(trimmed), "url") {
			if _, val, ok := strings.Cut(trimmed, "="); ok {
				val = strings.TrimSpace(val)
				if strings.Contains(val, "://") {
					if u, err := url.Parse(val); err == nil && u.User != nil {
						return errors.New("refusing to pack Layer 3: credential-bearing URL found in .git/config")
					}
				}
			}
		}
	}
	return nil
}

// computeLockHash hashes the configured lockfiles that exist in wsDir. When there are none,
// nothing shows whether the dependencies changed, so it hashes headSHA instead and Layer 2 is
// rebuilt for each revision. It reads files using os.OpenRoot so symlinks cannot escape wsDir.
func (b *Builder) computeLockHash(wsDir, headSHA string) (string, error) {
	root, err := os.OpenRoot(wsDir)
	if err != nil {
		return "", fmt.Errorf("open workspace root: %w", err)
	}
	defer root.Close()

	h := sha256.New()
	files := append([]string(nil), b.cfg.LockFiles...)
	sort.Strings(files)
	hashed := 0
	for _, rel := range files {
		clean := filepath.Clean(rel)
		f, err := root.Open(clean)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return "", fmt.Errorf("read lock file %s: %w", clean, err)
		}
		data, readErr := io.ReadAll(f)
		_ = f.Close()
		if readErr != nil {
			return "", fmt.Errorf("read lock file %s: %w", clean, readErr)
		}
		_, _ = fmt.Fprintf(h, "FILE:%s\n", clean)
		_, _ = h.Write(data)
		_, _ = h.Write([]byte("\n"))
		hashed++
	}
	if hashed == 0 {
		_, _ = fmt.Fprintf(h, "REV:%s\n", headSHA)
	}
	return hex.EncodeToString(h.Sum(nil))[:12], nil
}

func (b *Builder) hookEnv(wsDir, cacheDir, rev string) []string {
	env := append([]string(nil), os.Environ()...)
	env = append(env,
		"SEED_WORKSPACE="+wsDir,
		"SEED_CACHE_DIR="+cacheDir,
		"SEED_REVISION="+rev,
		"WARM_TARGETS="+b.cfg.WarmTargets,
		"PREFETCH_TARGETS="+b.cfg.PrefetchTargets,
	)
	return env
}

func runShell(ctx context.Context, dir, script string, env []string) error {
	if strings.TrimSpace(script) == "" {
		return nil
	}
	cmd := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", script)
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func pruneLargeFiles(dir string, maxBytes int64) error {
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() && info.Size() > maxBytes {
			return os.Remove(p)
		}
		return nil
	})
}

type tarSource struct {
	LocalDir  string
	MountPath string
}

type countingWriter struct {
	w        io.Writer
	written  int64
	maxBytes int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	if c.maxBytes > 0 && c.written+int64(len(p)) > c.maxBytes {
		return 0, fmt.Errorf("uncompressed tar stream exceeds max layer size limit (%d MiB)", c.maxBytes/(1024*1024))
	}
	n, err := c.w.Write(p)
	c.written += int64(n)
	return n, err
}

func writeTarGz(outPath string, maxBytes int64, sources []tarSource, skip func(rel string) bool) error {
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer f.Close()

	gz := gzip.NewWriter(f)
	cw := &countingWriter{w: gz, maxBytes: maxBytes}
	tw := tar.NewWriter(cw)

	for _, src := range sources {
		prefix := strings.Trim(path.Clean("/"+src.MountPath), "/")
		err := filepath.WalkDir(src.LocalDir, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(src.LocalDir, p)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)
			if relSlash != "." && skip != nil && skip(relSlash) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			info, err := os.Lstat(p)
			if err != nil {
				return err
			}
			mode := info.Mode()
			if !mode.IsDir() && !mode.IsRegular() && mode&os.ModeSymlink == 0 {
				return fmt.Errorf("unsupported file type at %s", relSlash)
			}
			var linkTarget string
			if mode&os.ModeSymlink != 0 {
				linkTarget, err = os.Readlink(p)
				if err != nil {
					return err
				}
			}
			hdr, err := tar.FileInfoHeader(info, linkTarget)
			if err != nil {
				return err
			}
			if relSlash == "." {
				hdr.Name = prefix + "/"
			} else {
				hdr.Name = path.Join(prefix, relSlash)
				if info.IsDir() {
					hdr.Name += "/"
				}
			}
			hdr.Uid = 0
			hdr.Gid = 0
			hdr.Uname = "root"
			hdr.Gname = "root"

			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			if mode.IsRegular() {
				in, err := os.Open(p)
				if err != nil {
					return err
				}
				_, copyErr := io.Copy(tw, in)
				_ = in.Close()
				if copyErr != nil {
					return copyErr
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

func sanitizeSourceURL(raw string) string {
	if idx := strings.Index(raw, "://"); idx >= 0 {
		rest := raw[idx+3:]
		if at := strings.Index(rest, "@"); at >= 0 {
			if slash := strings.Index(rest, "/"); slash < 0 || at < slash {
				return raw[:idx+3] + rest[at+1:]
			}
		}
	}
	return raw
}

type dockerConfigKeychain struct {
	auths map[string]authn.AuthConfig
}

// newDockerConfigKeychain fails closed on missing/malformed explicit files and preserves
// repository-scoped auth entries.
func newDockerConfigKeychain(cfgPath string) (authn.Keychain, error) {
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, fmt.Errorf("read docker config %s: %w", cfgPath, err)
	}
	var doc struct {
		Auths map[string]struct {
			Auth     string `json:"auth"`
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse docker config %s: %w", cfgPath, err)
	}
	kc := &dockerConfigKeychain{auths: make(map[string]authn.AuthConfig, len(doc.Auths))}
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

func (k *dockerConfigKeychain) Resolve(res authn.Resource) (authn.Authenticator, error) {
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
