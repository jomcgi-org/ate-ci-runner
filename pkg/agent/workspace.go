package agent

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

const (
	// maxDirtyBytes limits the unpacked size of a dirty archive, which can be much larger
	// than the compressed request.
	maxDirtyBytes   = 4 << 30
	maxGitErrBytes  = 8 << 10
	gitShallowDepth = "--depth=50"
)

// workspaceSync brings the workspace to the state that an exec request describes.
type workspaceSync struct {
	dir string
	env []string
	req execapi.Request
}

// needed reports whether the request changes the workspace at all.
func (w workspaceSync) needed() bool {
	m := w.req.Meta
	return w.resets() || w.req.DirtyPath != "" || len(m.DeletedFiles) > 0 ||
		(m.CleanUntracked != nil && *m.CleanUntracked)
}

// resets reports whether the request resets the workspace to a commit.
func (w workspaceSync) resets() bool {
	return w.req.Meta.BaseSHA != "" || w.req.BundlePath != ""
}

func (w workspaceSync) run(ctx context.Context) error {
	if !w.needed() {
		return nil
	}
	if w.resets() {
		if err := w.checkout(ctx); err != nil {
			return err
		}
	}
	clean := w.resets()
	if w.req.Meta.CleanUntracked != nil {
		clean = *w.req.Meta.CleanUntracked
	}
	if clean {
		// Without -x, ignored build outputs stay warm.
		if _, err := w.git(ctx, "clean", "-fd", "--quiet"); err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return fmt.Errorf("open workspace: %w", err)
	}
	defer root.Close()
	for _, name := range w.req.Meta.DeletedFiles {
		if err := removeFile(root, name); err != nil {
			return fmt.Errorf("delete %q: %w", name, err)
		}
	}
	if w.req.DirtyPath != "" {
		if err := extractDirty(ctx, root, w.req.DirtyPath, maxDirtyBytes); err != nil {
			return fmt.Errorf("extract dirty files: %w", err)
		}
	}
	return ctx.Err()
}

func (w workspaceSync) checkout(ctx context.Context) error {
	meta := w.req.Meta
	gitDir, err := w.git(ctx, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return fmt.Errorf("workspace is not a git repository: %w", err)
	}
	// A cancelled exec kills git, which then leaves its lock files. Only one exec runs at a
	// time, so no other git process owns them.
	for _, lock := range []string{"index.lock", "HEAD.lock", "shallow.lock"} {
		if err := os.Remove(filepath.Join(gitDir, lock)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove stale %s: %w", lock, err)
		}
	}

	var baseErr error
	if meta.BaseSHA != "" && !w.hasCommit(ctx, meta.BaseSHA) {
		baseErr = w.fetchBase(ctx, meta.BaseSHA)
	}
	target := meta.BaseSHA
	if w.req.BundlePath != "" {
		ref := meta.HeadSHA
		if ref == "" {
			ref = "HEAD"
		}
		if _, err := w.git(ctx, "fetch", "--no-tags", "--quiet", w.req.BundlePath, ref); err != nil {
			return errors.Join(fmt.Errorf("fetch bundle: %w", err), baseErr)
		}
		target = "FETCH_HEAD"
	} else if baseErr != nil {
		return baseErr
	}
	_, err = w.git(ctx, "checkout", "--detach", "--force", "--quiet", target)
	return err
}

func (w workspaceSync) hasCommit(ctx context.Context, rev string) bool {
	_, err := w.git(ctx, "cat-file", "-e", rev+"^{commit}")
	return err == nil
}

// fetchBase gets a commit that the snapshot does not have from the origin remote.
func (w workspaceSync) fetchBase(ctx context.Context, rev string) error {
	missing := fmt.Errorf("base commit %s is not in the sandbox workspace", rev)
	if _, err := w.git(ctx, "remote", "get-url", "origin"); err != nil {
		return fmt.Errorf("%w, and it has no origin remote", missing)
	}
	args := []string{"fetch", "--no-tags", "--quiet"}
	// --depth would cut the history of a complete clone, so use it only in a shallow one.
	if out, err := w.git(ctx, "rev-parse", "--is-shallow-repository"); err != nil || out != "false" {
		args = append(args, gitShallowDepth)
	}
	if _, err := w.git(ctx, append(args, "origin", rev)...); err != nil {
		return fmt.Errorf("%w: %w", missing, err)
	}
	if !w.hasCommit(ctx, rev) {
		return fmt.Errorf("%w after a fetch from origin", missing)
	}
	return nil
}

// git runs one git command in the workspace and returns its trimmed standard output.
func (w workspaceSync) git(ctx context.Context, args ...string) (string, error) {
	full := append([]string{
		// The snapshot can hold a workspace that belongs to another user.
		"-c", "safe.directory=*",
		"-c", "core.hooksPath=/dev/null",
		"-c", "gc.auto=0",
		"-c", "maintenance.auto=false",
		"-C", w.dir,
	}, args...)
	bin, err := lookPath("git", w.env, w.dir)
	if err != nil {
		return "", fmt.Errorf("git is required to sync the workspace: %w", err)
	}
	env := []string{"GIT_TERMINAL_PROMPT=0"}
	for _, kv := range w.env {
		switch key, _, _ := strings.Cut(kv, "="); key {
		// These redirect git away from the workspace.
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY":
		default:
			env = append(env, kv)
		}
	}
	var stdout bytes.Buffer
	stderr := &tailBuffer{max: maxGitErrBytes}
	cmd := groupCommand(ctx, bin, full...)
	cmd.Env = env
	cmd.Stdout = &stdout
	cmd.Stderr = stderr
	if err := runCommand(cmd); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("git %s: %w: %s", args[0], err, strings.TrimSpace(stderr.buf.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

// ensureParents creates the parent directories of name. It never passes through a symlink, so
// a write cannot reach git metadata or leave the workspace.
func ensureParents(root *os.Root, name string, create bool) error {
	parts := strings.Split(path.Dir(name), "/")
	for i := range parts {
		dir := path.Join(parts[:i+1]...)
		if dir == "." {
			continue
		}
		info, err := root.Lstat(dir)
		switch {
		case errors.Is(err, fs.ErrNotExist) && create:
			if err := root.Mkdir(dir, 0o755); err != nil {
				return err
			}
		case err != nil:
			return err
		case info.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("parent %q is a symlink", dir)
		case !info.IsDir():
			return fmt.Errorf("parent %q: %w", dir, syscall.ENOTDIR)
		}
	}
	return nil
}

// removeFile deletes a file and then the directories that it leaves empty, like git does.
func removeFile(root *os.Root, name string) error {
	if err := execapi.ValidateRelPath(name); err != nil {
		return err
	}
	name = path.Clean(name)
	missing := func(err error) bool {
		return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
	}
	if err := ensureParents(root, name, false); err != nil {
		if missing(err) {
			return nil
		}
		return err
	}
	info, err := root.Lstat(name)
	if err != nil {
		if missing(err) {
			return nil
		}
		return err
	}
	if info.IsDir() {
		return errors.New("is a directory")
	}
	if err := root.Remove(name); err != nil {
		return err
	}
	for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
		if root.Remove(dir) != nil {
			break
		}
	}
	return nil
}

// extractDirty unpacks a tar or tar.gz archive over the workspace. It accepts only regular
// files, directories, and symlinks that stay in the workspace.
func extractDirty(ctx context.Context, root *os.Root, archive string, maxBytes int64) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	buffered := bufio.NewReader(f)
	var src io.Reader = buffered
	if magic, _ := buffered.Peek(2); bytes.Equal(magic, []byte{0x1f, 0x8b}) {
		gz, err := gzip.NewReader(buffered)
		if err != nil {
			return err
		}
		defer gz.Close()
		src = gz
	}
	// Bounds the whole stream, headers and skipped data included.
	limited := &io.LimitedReader{R: src, N: maxBytes + 1}
	tr := tar.NewReader(limited)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) && limited.N > 0 {
			return nil
		}
		if err == nil {
			err = extractEntry(root, hdr, tr)
		}
		if limited.N <= 0 {
			return fmt.Errorf("archive is larger than %d bytes", maxBytes)
		}
		if err != nil {
			return err
		}
	}
}

func extractEntry(root *os.Root, hdr *tar.Header, content io.Reader) error {
	if hdr.Typeflag == tar.TypeXGlobalHeader {
		return nil
	}
	name := path.Clean(hdr.Name)
	if hdr.Typeflag == tar.TypeDir && name == "." {
		return nil
	}
	if err := execapi.ValidateRelPath(hdr.Name); err != nil {
		return err
	}
	switch hdr.Typeflag {
	case tar.TypeReg, tar.TypeDir:
	case tar.TypeSymlink:
		if err := execapi.ValidateSymlink(name, hdr.Linkname); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%q has the unsupported tar type %q", hdr.Name, hdr.Typeflag)
	}
	if err := ensureParents(root, name, true); err != nil {
		return fmt.Errorf("%q: %w", hdr.Name, err)
	}
	mode := fs.FileMode(hdr.Mode) & fs.ModePerm

	info, err := root.Lstat(name)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err == nil && !(hdr.Typeflag == tar.TypeDir && info.IsDir()) {
		// Replace the entry instead of writing through a symlink or hard link.
		if err := root.Remove(name); err != nil {
			return err
		}
	}
	switch hdr.Typeflag {
	case tar.TypeDir:
		if info == nil || !info.IsDir() {
			if err := root.Mkdir(name, 0o755); err != nil {
				return err
			}
		}
		return root.Chmod(name, mode|0o700)
	case tar.TypeSymlink:
		return root.Symlink(hdr.Linkname, name)
	}
	out, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, content); err != nil {
		_ = out.Close()
		return fmt.Errorf("write %q: %w", hdr.Name, err)
	}
	if err := out.Chmod(mode); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
