package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// worktree reads the state of the local git working tree. It never changes the repository.
type worktree struct {
	root string
	warn func(format string, args ...any)
}

// snapshot is the local state that the remote workspace must match.
type snapshot struct {
	base, head string
	deleted    []string
	bundlePath string // empty if head is base
	dirtyPath  string // empty if no file changed
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	// Without optional locks, git status does not disturb other git commands of the user.
	cmd := exec.CommandContext(ctx, "git", append([]string{"--no-optional-locks"}, args...)...)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return "", fmt.Errorf("git %s: %s", args[0], msg)
		}
		return "", fmt.Errorf("git %s: %w", args[0], err)
	}
	return stdout.String(), nil
}

func gitLine(ctx context.Context, dir string, args ...string) (string, error) {
	out, err := runGit(ctx, dir, args...)
	return strings.TrimRight(out, "\r\n"), err
}

// snapshot stores the bundle and the archive of changed files in tmpDir.
func (w worktree) snapshot(ctx context.Context, baseRef, tmpDir string) (snapshot, error) {
	var snap snapshot
	head, err := gitLine(ctx, w.root, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		if w.unborn(ctx) {
			return snap, errors.New("the repository has no commit yet, and the workspace sync needs one; commit something first, or use --no-sync to run without the local files")
		}
		return snap, err
	}
	// A shallow clone has no merge base and a wrong ref has no commit; both need the user.
	base, err := gitLine(ctx, w.root, "merge-base", "--", baseRef, head)
	if err != nil {
		return snap, fmt.Errorf("no common commit of HEAD and %q; fetch it, or set --base to a ref that the remote workspace can fetch: %w", baseRef, err)
	}
	snap.head, snap.base = head, base
	if head != base {
		snap.bundlePath = filepath.Join(tmpDir, "bundle")
		if _, err := runGit(ctx, w.root, "bundle", "create", "-q", snap.bundlePath, base+"..HEAD"); err != nil {
			return snap, err
		}
	}
	// Without --no-renames, -z output has a second path for each rename.
	status, err := runGit(ctx, w.root, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames")
	if err != nil {
		return snap, err
	}
	snap.dirtyPath = filepath.Join(tmpDir, "dirty.tar.gz")
	files, err := w.archive(ctx, status, &snap)
	if err != nil {
		return snap, fmt.Errorf("pack changed files: %w", err)
	}
	if files == 0 {
		snap.dirtyPath = ""
	}
	return snap, nil
}

// unborn reports whether HEAD names a branch that has no commit yet, as after git init.
func (w worktree) unborn(ctx context.Context) bool {
	branch, err := gitLine(ctx, w.root, "symbolic-ref", "--quiet", "HEAD")
	if err != nil {
		return false
	}
	_, err = runGit(ctx, w.root, "show-ref", "--verify", "--quiet", branch)
	return err != nil && ctx.Err() == nil
}

// ctxReader stops a copy when ctx ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// archive packs every path of a git status into snap.dirtyPath and lists the missing ones in
// snap.deleted. It returns the number of packed files.
func (w worktree) archive(ctx context.Context, status string, snap *snapshot) (int, error) {
	out, err := os.OpenFile(snap.dirtyPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	gz, err := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if err != nil {
		return 0, err
	}
	tw := tar.NewWriter(gz)
	files := 0
	seen := map[string]bool{}
	for entry := range strings.SplitSeq(status, "\x00") {
		if len(entry) < 4 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		xy, name := entry[:2], entry[3:]
		// A file that is deleted in the index and exists on disk has two entries.
		if seen[name] {
			continue
		}
		seen[name] = true
		if !utf8.ValidString(name) {
			w.warn("skipping %q: its name is not UTF-8", name)
			continue
		}
		added, err := w.addFile(ctx, tw, name)
		switch {
		case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR), errors.Is(err, errIsDir) && strings.Contains(xy, "D"):
			snap.deleted = append(snap.deleted, name)
		case errors.Is(err, errIsDir):
			w.warn("skipping %s: changes in submodules and nested repositories are not sent", name)
		case err != nil:
			return 0, err
		case added:
			files++
		}
	}
	return files, errors.Join(tw.Close(), gz.Close(), out.Close())
}

var errIsDir = errors.New("is a directory")

// addFile packs one file or symlink. It returns false if the path cannot be sent.
func (w worktree) addFile(ctx context.Context, tw *tar.Writer, name string) (bool, error) {
	path := filepath.Join(w.root, filepath.FromSlash(name))
	info, err := os.Lstat(path)
	if err != nil {
		return false, err
	}
	switch {
	case info.IsDir():
		return false, errIsDir
	case info.Mode()&fs.ModeSymlink != 0:
		target, err := os.Readlink(path)
		if err != nil {
			return false, err
		}
		if err := execapi.ValidateSymlink(name, target); err != nil {
			w.warn("skipping %s: %v", name, err)
			return false, nil
		}
		return true, tw.WriteHeader(&tar.Header{Typeflag: tar.TypeSymlink, Name: name, Linkname: target, Mode: 0o777})
	case !info.Mode().IsRegular():
		w.warn("skipping %s: not a regular file", name)
		return false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	if info, err = f.Stat(); err != nil {
		return false, err
	}
	// Owner and times stay out of the archive. The remote file gets the time of the extraction.
	hdr := &tar.Header{Typeflag: tar.TypeReg, Name: name, Size: info.Size(), Mode: int64(info.Mode().Perm())}
	if err := tw.WriteHeader(hdr); err != nil {
		return false, err
	}
	if _, err := io.CopyN(tw, ctxReader{ctx, f}, info.Size()); err != nil {
		if errors.Is(err, io.EOF) {
			err = errors.New("the file changed while it was read")
		}
		return false, fmt.Errorf("%s: %w", name, err)
	}
	return true, nil
}

var slugRe = regexp.MustCompile(`[^0-9A-Za-z]+`)

// sessionSlug is the same for each command from one worktree and branch. The hash keeps
// different machines, users, clones, and worktrees apart.
func sessionSlug(ctx context.Context, dir string, inRepo bool) string {
	host, _ := os.Hostname()
	parts := []string{host, fmt.Sprint(os.Getuid()), dir}
	label := filepath.Base(dir)
	if inRepo {
		remote, _ := gitLine(ctx, dir, "config", "--get", "remote.origin.url")
		branch, err := gitLine(ctx, dir, "symbolic-ref", "--quiet", "--short", "HEAD")
		if err != nil {
			branch = "detached"
		}
		parts = append(parts, remote, branch)
		label = branch
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	label = strings.ToLower(strings.Trim(slugRe.ReplaceAllString(label, "-"), "-"))
	label = strings.Trim(label[:min(len(label), 40)], "-")
	hash := hex.EncodeToString(sum[:])[:12]
	return strings.Join(slices.DeleteFunc([]string{label, hash}, func(s string) bool { return s == "" }), "-")
}
