package agent

import (
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// maxSymlinks limits the symlinks of one path, like the kernel does.
const maxSymlinks = 40

var (
	errOutside       = &fileError{status: http.StatusForbidden, msg: "path resolves outside the workspace and the allowed file roots (see --allow-file-root)"}
	errGitMetadata   = &fileError{status: http.StatusForbidden, msg: "path resolves into git metadata"}
	errSymlinkLoop   = &fileError{status: http.StatusForbidden, msg: "path has too many symlinks"}
	errFileChanged   = &fileError{status: http.StatusConflict, msg: "the file changed while it was read"}
	errIsDirectory   = &fileError{status: http.StatusBadRequest, msg: "path is a directory", directory: true}
	errNotRegular    = &fileError{status: http.StatusForbidden, msg: "path is not a regular file"}
	errReplacedRoot  = &fileError{status: http.StatusForbidden, msg: "the workspace or an allowed file root was replaced by a symlink"}
	errUnservedRoots = &fileError{status: http.StatusForbidden, msg: `the workspace must not be "/" or git metadata`}
)

// rootPath is a directory whose files can be read.
type rootPath struct {
	name string // as configured, and absolute
	path string // canonical
}

// newRootPaths resolves the workspace, which is the first result, and the allowed roots. The agent does this
// once at its start, so that no later command can point a root to another directory with a symlink. A root
// can still be missing then.
func newRootPaths(cfg Config) []rootPath {
	if cfg.WorkspaceDir == "" {
		return nil
	}
	var roots []rootPath
	for _, dir := range append([]string{cfg.WorkspaceDir}, cfg.AllowedFileRoots...) {
		name, err := filepath.Abs(dir)
		if err != nil {
			name = filepath.Clean(dir) // never opens, because it is not canonical
		}
		roots = append(roots, rootPath{name: name, path: canonicalPath(name)})
	}
	return roots
}

// canonicalPath resolves the symlinks of the part of an absolute path that exists.
func canonicalPath(name string) string {
	rest := ""
	for dir := name; ; dir = filepath.Dir(dir) {
		if real, err := filepath.EvalSymlinks(dir); err == nil {
			return filepath.Join(real, rest)
		}
		if dir == filepath.Dir(dir) {
			return name
		}
		rest = filepath.Join(filepath.Base(dir), rest)
	}
}

// open pins the directory. It refuses one that became a symlink since the start of the agent.
func (r rootPath) open() (*os.Root, error) {
	if real, err := filepath.EvalSymlinks(r.path); err != nil {
		return nil, err
	} else if real != r.path {
		return nil, errReplacedRoot
	}
	dir, err := os.OpenRoot(r.path)
	if err != nil {
		return nil, err
	}
	want, err := os.Lstat(r.path)
	return sameDir(dir, want, err)
}

// sameDir returns dir if it is the directory that want describes, or closes it.
func sameDir(dir *os.Root, want fs.FileInfo, err error) (*os.Root, error) {
	var got fs.FileInfo
	if err == nil {
		got, err = dir.Stat(".")
	}
	if err == nil && !os.SameFile(want, got) {
		err = errFileChanged
	}
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

// fileRoot is a pinned root. Every access to a file goes through dir, so even a process that replaces parts
// of a path at the same time cannot lead a read out of the root.
type fileRoot struct {
	rootPath
	dir *os.Root
}

// fileRoots are the pinned roots of one request. The first one is the workspace.
type fileRoots []fileRoot

func (s *Server) openFileRoots() (fileRoots, error) {
	if len(s.fileRoots) == 0 {
		return nil, errNoFile
	}
	var roots fileRoots
	for i, r := range s.fileRoots {
		// The checks also cover a symlink to "/", which would allow everything.
		if r.path == "/" || isGitPath(r.path) {
			if i == 0 {
				return nil, errUnservedRoots
			}
			continue
		}
		dir, err := r.open()
		if err == nil {
			roots = append(roots, fileRoot{r, dir})
			continue
		}
		if i == 0 {
			return nil, err
		}
		// This image does not have the directory, or a command has not created it yet.
	}
	return roots, nil
}

func (r fileRoots) close() {
	for _, root := range r {
		_ = root.dir.Close()
	}
}

func isGitPath(name string) bool {
	return slices.ContainsFunc(strings.Split(name, "/"), isGitDir)
}

// isGitDir ignores the case, because case-insensitive file systems resolve ".GIT" to ".git".
func isGitDir(element string) bool { return strings.EqualFold(element, ".git") }

// target is a path without symlinks in a pinned root.
type target struct {
	root fileRoot
	name string // clean and relative to root; "." for the root itself
}

func (t target) abs() string { return filepath.Join(t.root.path, t.name) }

func (t target) lstat() (fs.FileInfo, error) { return t.root.dir.Lstat(t.name) }

// within reports whether the clean path file is dir or below it.
func within(dir, file string) bool { return file == dir || execapi.IsBelow(dir, file) }

// anchor finds the root of a clean absolute path. A symlink can also use the configured name of a root.
func (r fileRoots) anchor(file string) (target, bool) {
	for _, dirOf := range []func(fileRoot) string{
		func(root fileRoot) string { return root.path },
		func(root fileRoot) string { return root.name },
	} {
		for _, root := range r {
			if dir := dirOf(root); dir != "/" && within(dir, file) {
				return target{root, filepath.Join(".", strings.TrimPrefix(file, dir))}, true
			}
		}
	}
	return target{}, false
}

// resolve follows all symlinks of name, which is relative to the canonical directory dir, and refuses a
// result outside the roots. It reads only in the roots: a path can leave them, but it must come back without
// a symlink in between.
func (r fileRoots) resolve(dir, name string) (target, error) {
	at, rest := dir, strings.Split(name, "/")
	for links := 0; len(rest) > 0; {
		element := rest[0]
		rest = rest[1:]
		at = filepath.Join(at, element)
		t, ok := r.anchor(at)
		if !ok {
			continue
		}
		at = t.abs()
		if t.name == "." || element == "" || element == "." || element == ".." {
			continue
		}
		if isGitDir(element) {
			return target{}, errGitMetadata
		}
		info, err := t.lstat()
		if err != nil {
			return target{}, err
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			continue
		}
		if links++; links > maxSymlinks {
			return target{}, errSymlinkLoop
		}
		link, err := t.root.dir.Readlink(t.name)
		if err != nil {
			return target{}, err
		}
		if at = filepath.Dir(at); filepath.IsAbs(link) {
			at = "/"
		}
		rest = append(strings.Split(link, "/"), rest...)
	}
	if t, ok := r.anchor(at); ok {
		return t, nil
	}
	return target{}, errOutside
}

func (r fileRoots) resolveRel(name string) (target, error) { return r.resolve(r[0].path, name) }

// openSubdir opens a directory in dir. It does not follow a symlink that replaced it.
func openSubdir(dir *os.Root, name string) (*os.Root, error) {
	before, err := dir.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.IsDir() {
		return nil, errFileChanged
	}
	sub, err := dir.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	return sameDir(sub, before, nil)
}

// openDir opens a resolved directory element by element. A symlink that replaced one of them could lead to
// git metadata in the same root.
func (t target) openDir() (*os.Root, error) {
	dir, err := t.root.dir.OpenRoot(".")
	if err != nil || t.name == "." {
		return dir, err
	}
	for element := range strings.SplitSeq(t.name, "/") {
		sub, err := openSubdir(dir, element)
		_ = dir.Close()
		if err != nil {
			return nil, err
		}
		dir = sub
	}
	return dir, nil
}

func checkRegular(info fs.FileInfo) error {
	switch {
	case info.IsDir():
		return errIsDirectory
	case !info.Mode().IsRegular():
		return errNotRegular
	}
	return nil
}

// open opens a resolved regular file. The file must still be the one that was checked.
func (t target) open() (*os.File, fs.FileInfo, error) {
	if t.name == "." {
		return nil, nil, errIsDirectory
	}
	parent, err := target{t.root, filepath.Dir(t.name)}.openDir()
	if err != nil {
		return nil, nil, err
	}
	defer parent.Close()
	name := filepath.Base(t.name)
	// Check before the open, which can have side effects on a device.
	before, err := parent.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if err := checkRegular(before); err != nil {
		return nil, nil, err
	}
	// Without O_NONBLOCK, the open of a FIFO that replaced the file waits for a writer.
	f, err := parent.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err == nil && !os.SameFile(before, info) {
		err = errFileChanged
	}
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return f, info, nil
}
