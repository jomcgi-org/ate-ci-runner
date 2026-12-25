package seedbuild

import (
	"context"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

func initTestGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-b", "main")
	run("config", "user.name", "Test")
	run("config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(dir, "deps.lock"), []byte("demo=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "deps.lock")
	run("commit", "-m", "init")
	return dir
}

func TestSeedCacheDefaults(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.CacheMount != "/cache" || cfg.LockFiles != nil {
		t.Fatalf("default cache mount = %q, lockfiles = %v", cfg.CacheMount, cfg.LockFiles)
	}
	b, err := New(Config{Phase: PhaseWarm, WorkDir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b.cfg.CacheMount != "/cache" || b.cfg.LockFiles != nil {
		t.Fatalf("fallback cache mount = %q, lockfiles = %v", b.cfg.CacheMount, b.cfg.LockFiles)
	}
}

func TestSeedBuildEndToEndAndBaseDigestInvalidation(t *testing.T) {
	regSrv := httptest.NewServer(registry.New())
	defer regSrv.Close()
	regURL, _ := url.Parse(regSrv.URL)
	regHost := regURL.Host

	baseRefStr := regHost + "/demo/base:v1"
	baseRef, err := name.ParseReference(baseRefStr, name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(baseRef, empty.Image); err != nil {
		t.Fatalf("write base image: %v", err)
	}

	gitRepo := initTestGitRepo(t)
	cfg := DefaultConfig()
	cfg.GitURL = gitRepo
	cfg.GitRef = "main"
	cfg.BaseImage = baseRefStr
	cfg.TargetRepo = regHost + "/demo/seed"
	cfg.TargetTag = "main"
	cfg.InsecureRegistry = true
	cfg.LockFiles = []string{"deps.lock"}
	cfg.WarmTargets = "all"
	cfg.WarmCmd = `mkdir -p "$SEED_CACHE_DIR/repo-cache" && echo small > "$SEED_CACHE_DIR/repo-cache/meta.txt" && dd if=/dev/zero of="$SEED_CACHE_DIR/repo-cache/big.bin" bs=1024 count=300 2>/dev/null`

	b, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 1. First build creates Layer 2 + Layer 3.
	res1, err := b.Run(context.Background())
	if err != nil {
		t.Fatalf("first Run: %v", err)
	}
	if res1.Skipped || res1.CacheHit || res1.Digest == "" {
		t.Fatalf("unexpected first run result: %+v", res1)
	}

	// 2. Same HEAD + same base digest -> fast no-op.
	res2, err := b.Run(context.Background())
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if !res2.Skipped || res2.SkipReason != "revision unchanged" {
		t.Fatalf("expected revision unchanged skip, got %+v", res2)
	}

	// 3. Updating Layer 1 base image digest MUST invalidate cache & rebuild even at same git HEAD.
	cf, _ := empty.Image.ConfigFile()
	cf2 := cf.DeepCopy()
	cf2.Config.Env = []string{"UPDATED_BASE=1"}
	updatedBase, _ := mutate.ConfigFile(empty.Image, cf2)
	if err := remote.Write(baseRef, updatedBase); err != nil {
		t.Fatal(err)
	}
	resBase, err := b.Run(context.Background())
	if err != nil {
		t.Fatalf("base-update Run: %v", err)
	}
	if resBase.Skipped || resBase.CacheHit || resBase.Digest == res1.Digest {
		t.Fatalf("expected full rebuild on base digest change, got %+v", resBase)
	}

	// 4. Split 3-phase execution (checkout -> warm -> publish) works cleanly.
	if err := os.WriteFile(filepath.Join(gitRepo, "README.md"), []byte("split-phase\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "docs"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = gitRepo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	sharedDir := t.TempDir()
	for _, ph := range []Phase{PhaseCheckout, PhaseWarm, PhasePublish} {
		pcfg := cfg
		pcfg.Phase = ph
		pcfg.WorkDir = sharedDir
		pb, err := New(pcfg, nil)
		if err != nil {
			t.Fatalf("New phase %s: %v", ph, err)
		}
		res, err := pb.Run(context.Background())
		if err != nil {
			t.Fatalf("Run phase %s: %v", ph, err)
		}
		if ph == PhasePublish && (res.Skipped || !res.CacheHit) {
			t.Fatalf("expected Layer 2 cache hit on source-only split publish, got %+v", res)
		}
	}

	// 5. Churn throttle (MinAge) skips source-only rebuild when base & lockfile match.
	if err := os.WriteFile(filepath.Join(gitRepo, "NOTE.md"), []byte("churn\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"add", "NOTE.md"}, {"commit", "-m", "note"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = gitRepo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	cfgThrottled := cfg
	cfgThrottled.MinAge = time.Hour
	bt, _ := New(cfgThrottled, nil)
	resThrottled, err := bt.Run(context.Background())
	if err != nil {
		t.Fatalf("throttled Run: %v", err)
	}
	if !resThrottled.Skipped || resThrottled.SkipReason != "within min-age window" {
		t.Fatalf("expected min-age skip, got %+v", resThrottled)
	}
}

func TestValidateGitURLAndCredentialGuard(t *testing.T) {
	if err := validateGitURL("https://user:secret@github.com/org/repo", false); err == nil {
		t.Fatal("expected error for credential-bearing URL")
	}
	if err := validateGitURL("http://github.com/org/repo", true); err == nil {
		t.Fatal("expected error for http URL with token")
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".git", "config"), []byte("[remote \"origin\"]\n\turl = https://secret123@github.com/org/repo\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := assertNoTokenInGitConfig(dir, "secret123"); err == nil {
		t.Fatal("expected error when token leaks into .git/config")
	}
	if got := sanitizeSourceURL("https://user:secret@github.com/org/repo"); strings.Contains(got, "secret") {
		t.Fatalf("sanitizeSourceURL leaked secret: %q", got)
	}
}

func TestLayer2CacheAcrossRevisions(t *testing.T) {
	regSrv := httptest.NewServer(registry.New())
	defer regSrv.Close()
	regHost := strings.TrimPrefix(regSrv.URL, "http://")
	baseRefStr := regHost + "/demo/base:v1"
	baseRef, err := name.ParseReference(baseRefStr, name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(baseRef, empty.Image); err != nil {
		t.Fatalf("write base image: %v", err)
	}

	for _, tc := range []struct {
		name      string
		lockFiles []string
		wantReuse bool
	}{
		{"no_lockfiles", nil, false},
		{"no_matching_lockfile", []string{"missing.lock"}, false},
		{"unchanged_lockfile", []string{"deps.lock", "missing.lock"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gitRepo := initTestGitRepo(t)
			cfg := DefaultConfig()
			cfg.GitURL = gitRepo
			cfg.BaseImage = baseRefStr
			cfg.TargetRepo = regHost + "/" + tc.name + "/seed"
			cfg.InsecureRegistry = true
			cfg.LockFiles = tc.lockFiles
			cfg.WarmCmd = `echo "$SEED_REVISION" > "$SEED_CACHE_DIR/rev.txt"`
			b, err := New(cfg, nil)
			if err != nil {
				t.Fatal(err)
			}

			run := func() (Result, string) {
				t.Helper()
				res, err := b.Run(context.Background())
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				hash, err := b.computeLockHash(gitRepo, res.Revision)
				if err != nil {
					t.Fatalf("computeLockHash: %v", err)
				}
				return res, hash
			}
			res1, hash1 := run()
			if res1.Skipped || res1.CacheHit {
				t.Fatalf("first build must create Layer 2, got %+v", res1)
			}

			cmd := exec.Command("git", "commit", "--allow-empty", "-m", "advance HEAD")
			cmd.Dir = gitRepo
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("git commit: %v\n%s", err, out)
			}
			res2, hash2 := run()
			if res2.Skipped || res2.Revision == res1.Revision {
				t.Fatalf("expected a build of the new revision, got %+v", res2)
			}
			if res2.CacheHit != tc.wantReuse {
				t.Errorf("Layer 2 reused: %t, want %t", res2.CacheHit, tc.wantReuse)
			}
			if (hash1 == hash2) != tc.wantReuse || (res1.Fingerprint == res2.Fingerprint) != tc.wantReuse {
				t.Errorf("lock hash %s -> %s, fingerprint %s -> %s; want unchanged %t",
					hash1, hash2, res1.Fingerprint, res2.Fingerprint, tc.wantReuse)
			}
		})
	}
}
