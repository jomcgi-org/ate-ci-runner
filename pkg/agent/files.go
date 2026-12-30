package agent

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

const (
	// maxListedFiles limits one GET /files/list.
	maxListedFiles = 10_000
	// digestMinAge is how old the last change of a file must be before its digest is reused. A write
	// right after a digest can leave the modification time as it was.
	digestMinAge = time.Second
)

// fileError is a file request that the agent refuses.
type fileError struct {
	status    int
	msg       string
	directory bool // the path is a directory
}

func (e *fileError) Error() string { return e.msg }

var (
	errNoFile      = &fileError{status: http.StatusNotFound, msg: "no such file in the workspace"}
	errNoMatch     = &fileError{status: http.StatusNotFound, msg: "no file matches the pattern"}
	errIsDirectory = &fileError{status: http.StatusBadRequest, msg: "path is a directory", directory: true}
	errNotRegular  = &fileError{status: http.StatusForbidden, msg: "path is not a regular file"}
	errGitMetadata = &fileError{status: http.StatusForbidden, msg: "path resolves into git metadata"}
	errOutside     = &fileError{status: http.StatusForbidden, msg: "path resolves outside the workspace and the allowed file roots (see --allow-file-root)"}
	errFileChanged = &fileError{status: http.StatusConflict, msg: "the file changed while it was read"}
)

// asFileError gives errors of the file system the matching status.
func asFileError(err error) error {
	var refused *fileError
	switch {
	case errors.As(err, &refused):
		return refused
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return errNoFile
	case errors.Is(err, fs.ErrPermission):
		return &fileError{status: http.StatusForbidden, msg: "the agent has no permission to read the path"}
	}
	return err
}

func (s *Server) writeFileError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	err = asFileError(err)
	status := http.StatusInternalServerError
	var refused *fileError
	if errors.As(err, &refused) {
		status = refused.status
		if refused.directory {
			w.Header().Set(execapi.HeaderFileType, execapi.FileTypeDirectory)
		}
	} else {
		s.logger.Warn("read files failed", slog.String("error", err.Error()))
	}
	writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
}

// filePath returns the path parameter of a file request, or writes the refusal. A CI runner, a warm
// hook, or a running command can still write files, so nothing is served next to them.
func (s *Server) filePath(w http.ResponseWriter, r *http.Request, validate func(string) error) (string, bool) {
	s.mu.Lock()
	reason := s.busyReasonLocked()
	s.mu.Unlock()
	if reason != "" {
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": reason})
		return "", false
	}
	name := r.URL.Query().Get("path")
	if err := validate(name); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return "", false
	}
	return path.Clean(name), true
}

// fileRoots are canonical directories. Only files below one of them are served.
type fileRoots struct {
	workspace string
	all       []string
}

func (s *Server) fileRoots() (fileRoots, error) {
	var roots fileRoots
	if s.cfg.WorkspaceDir == "" {
		return roots, errNoFile
	}
	dir, err := filepath.Abs(s.cfg.WorkspaceDir)
	if err != nil {
		return roots, err
	}
	if roots.workspace, err = filepath.EvalSymlinks(dir); err != nil {
		return roots, err
	}
	for i, dir := range append([]string{roots.workspace}, s.cfg.AllowedFileRoots...) {
		if i > 0 {
			if dir, err = filepath.EvalSymlinks(dir); err != nil {
				continue // this image does not have the directory
			}
		}
		// A symlink to "/" would allow everything.
		if dir != "/" {
			roots.all = append(roots.all, dir)
		}
	}
	return roots, nil
}

// within reports whether the canonical path file is dir or below it.
func within(dir, file string) bool {
	return file == dir || strings.HasPrefix(file, strings.TrimSuffix(dir, "/")+"/")
}

// target is a canonical path below one of the file roots.
type target struct{ root, path string }

// resolve follows all symlinks of an absolute path and refuses a result outside the roots.
func (r fileRoots) resolve(name string) (target, error) {
	file, err := filepath.EvalSymlinks(name)
	if err != nil {
		return target{}, err
	}
	for part := range strings.SplitSeq(file, "/") {
		if strings.EqualFold(part, ".git") {
			return target{}, errGitMetadata
		}
	}
	for _, root := range r.all {
		if within(root, file) {
			return target{root: root, path: file}, nil
		}
	}
	return target{}, errOutside
}

func (r fileRoots) resolveRel(name string) (target, error) {
	return r.resolve(filepath.Join(r.workspace, filepath.FromSlash(name)))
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

// open opens a regular file. A process in the sandbox can replace any part of the path at any time,
// so the kernel resolves it again below the root, and the file must still be the one that was checked.
func (t target) open() (*os.File, fs.FileInfo, error) {
	root, err := os.OpenRoot(t.root)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	name, err := filepath.Rel(t.root, t.path)
	if err != nil {
		return nil, nil, err
	}
	// Check before the open, which can have side effects on a device.
	before, err := root.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if err := checkRegular(before); err != nil {
		return nil, nil, err
	}
	// Without O_NONBLOCK, the open of a FIFO that replaced the file waits for a writer.
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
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

// fileDigest is the digest of a file in the state that info describes.
type fileDigest struct {
	info fs.FileInfo
	sum  string
}

func (d fileDigest) matches(info fs.FileInfo) bool {
	return d.info != nil && os.SameFile(d.info, info) && d.info.Size() == info.Size() && d.info.ModTime().Equal(info.ModTime())
}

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

// sha256Of returns the digest of an open file. It keeps the last one, because a reader requests a
// large file in many chunks, and each response has the digest of the whole file.
func (s *Server) sha256Of(ctx context.Context, f *os.File, info fs.FileInfo) (string, error) {
	s.mu.Lock()
	last := s.digest
	s.mu.Unlock()
	if last.matches(info) {
		return last.sum, nil
	}
	settled := time.Since(info.ModTime()) > digestMinAge
	h := sha256.New()
	n, err := io.Copy(h, ctxReader{ctx, f})
	if err != nil {
		return "", err
	}
	after, err := f.Stat()
	if err != nil {
		return "", err
	}
	digest := fileDigest{info: info, sum: hex.EncodeToString(h.Sum(nil))}
	if n != info.Size() || !digest.matches(after) {
		return "", errFileChanged
	}
	if settled {
		s.mu.Lock()
		s.digest = digest
		s.mu.Unlock()
	}
	return digest.sum, nil
}

// handleFile serves one file, or the byte range of it that the Range header names. The range, the
// file headers, and the ETag refer to the uncompressed file, also with Content-Encoding: zstd.
func (s *Server) handleFile(w http.ResponseWriter, r *http.Request) {
	name, ok := s.filePath(w, r, execapi.ValidateRelPath)
	if !ok {
		return
	}
	f, info, err := s.openFile(name)
	if err != nil {
		s.writeFileError(w, r, err)
		return
	}
	defer f.Close()
	sum, err := s.sha256Of(r.Context(), f, info)
	if err != nil {
		s.writeFileError(w, r, err)
		return
	}

	meta := execapi.FileInfo{Size: info.Size(), SHA256: sum, Mode: info.Mode().Perm()}
	h := w.Header()
	meta.SetHeaders(h)
	h.Set("Accept-Ranges", "bytes")
	h.Set("Cache-Control", "no-store")
	if want := r.Header.Get("If-Match"); want != "" && !etagMatches(want, meta.ETag()) {
		writeJSON(w, http.StatusPreconditionFailed, map[string]any{"ok": false, "error": "the file changed since the ETag of If-Match"})
		return
	}
	start, length, status := int64(0), meta.Size, http.StatusOK
	// An empty file has no byte that a range could name.
	if raw := r.Header.Get("Range"); raw != "" && meta.Size > 0 {
		if start, length, ok = parseRange(raw, meta.Size); !ok {
			h.Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
			writeJSON(w, http.StatusRequestedRangeNotSatisfiable, map[string]any{"ok": false, "error": fmt.Sprintf("invalid range %q for a file of %d bytes", raw, meta.Size)})
			return
		}
		status = http.StatusPartialContent
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, meta.Size))
	}
	h.Set("Content-Type", "application/octet-stream")
	compress := length > 0 && execapi.AcceptsZstd(r.Header)
	if compress {
		h.Set("Content-Encoding", execapi.EncodingZstd)
	} else {
		h.Set("Content-Length", strconv.FormatInt(length, 10))
	}
	w.WriteHeader(status)
	if err := copyRange(w, io.NewSectionReader(f, start, length), length, compress); err != nil {
		// The status is sent, so only a broken connection tells the client that bytes are missing.
		panic(http.ErrAbortHandler)
	}
}

func copyRange(w io.Writer, src io.Reader, length int64, compress bool) error {
	if !compress {
		_, err := io.CopyN(w, src, length)
		return err
	}
	enc, err := execapi.NewZstdWriter(w)
	if err != nil {
		return err
	}
	if _, err := io.CopyN(enc, src, length); err != nil {
		return err
	}
	return enc.Close()
}

func (s *Server) openFile(name string) (*os.File, fs.FileInfo, error) {
	roots, err := s.fileRoots()
	if err != nil {
		return nil, nil, err
	}
	t, err := roots.resolveRel(name)
	if err != nil {
		return nil, nil, err
	}
	return t.open()
}

func etagMatches(header, etag string) bool {
	for item := range strings.SplitSeq(header, ",") {
		if item = strings.TrimSpace(item); item == "*" || item == etag {
			return true
		}
	}
	return false
}

// parseRange accepts one range with a start: "bytes=<start>-" or "bytes=<start>-<end>".
func parseRange(raw string, size int64) (start, length int64, ok bool) {
	spec, isBytes := strings.CutPrefix(raw, "bytes=")
	first, last, hasDash := strings.Cut(spec, "-")
	if !isBytes || !hasDash {
		return 0, 0, false
	}
	from, err := strconv.ParseUint(first, 10, 63)
	if err != nil || int64(from) >= size {
		return 0, 0, false
	}
	end := size - 1
	if last != "" {
		to, err := strconv.ParseUint(last, 10, 63)
		if err != nil || to < from {
			return 0, 0, false
		}
		end = min(end, int64(to))
	}
	return int64(from), end - int64(from) + 1, true
}

// handleFileList lists the regular files that a file path, a directory, or a glob names.
func (s *Server) handleFileList(w http.ResponseWriter, r *http.Request) {
	name, ok := s.filePath(w, r, execapi.ValidateGlobOrRelPath)
	if !ok {
		return
	}
	files, err := s.listFiles(r.Context(), name)
	if err != nil {
		s.writeFileError(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, execapi.FileListResponse{OK: true, Files: files})
}

func (s *Server) listFiles(ctx context.Context, name string) ([]execapi.FileEntry, error) {
	roots, err := s.fileRoots()
	if err != nil {
		return nil, err
	}
	walk := &fileWalk{ctx: ctx, roots: roots, segments: []string{"**", "*"}, limit: s.maxListedFiles, files: []execapi.FileEntry{}}
	base, isGlob := name, false
	t, err := roots.resolveRel(name)
	// A file can have pattern characters in its name, and that file wins.
	if err != nil && errors.Is(asFileError(err), errNoFile) && execapi.IsGlob(name) {
		isGlob = true
		base, walk.segments = execapi.SplitGlob(name)
		if walk.segments[len(walk.segments)-1] == "**" {
			walk.segments = append(walk.segments, "*") // at least one file below the directory
		}
		t, err = roots.resolveRel(base)
	}
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(t.path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		if isGlob {
			return nil, errNoMatch
		}
		if err := checkRegular(info); err != nil {
			return nil, err
		}
		err := walk.add(name, info)
		return walk.files, err
	}
	if err := walk.dir(t.path, base, walk.start(), []string{t.path}); err != nil {
		return nil, err
	}
	if isGlob && len(walk.files) == 0 {
		return nil, errNoMatch
	}
	slices.SortFunc(walk.files, func(a, b execapi.FileEntry) int { return cmp.Compare(a.Path, b.Path) })
	return walk.files, nil
}

// fileWalk collects the files whose path below the start directory matches segments. Each segment is a
// pattern of path.Match, or "**" for any number of directories.
//
// The set of segments that the next path element can match is a []bool with one more item, which is
// true if the whole path matches.
type fileWalk struct {
	ctx      context.Context
	roots    fileRoots
	segments []string
	limit    int
	files    []execapi.FileEntry
}

func (w *fileWalk) add(name string, info fs.FileInfo) error {
	if len(w.files) >= w.limit {
		return &fileError{status: http.StatusRequestEntityTooLarge, msg: fmt.Sprintf("more than %d files match; use a narrower path", w.limit)}
	}
	if !utf8.ValidString(name) {
		return &fileError{status: http.StatusBadRequest, msg: fmt.Sprintf("the file name %q is not UTF-8", name)}
	}
	w.files = append(w.files, execapi.FileEntry{Path: name, Size: info.Size(), Mode: execapi.FormatFileMode(info.Mode())})
	return nil
}

func (w *fileWalk) start() []bool {
	state := make([]bool, len(w.segments)+1)
	state[0] = true
	return w.skipDoubleStars(state)
}

// skipDoubleStars lets each reached "**" match no directory.
func (w *fileWalk) skipDoubleStars(state []bool) []bool {
	for i, segment := range w.segments {
		if state[i] && segment == "**" {
			state[i+1] = true
		}
	}
	return state
}

func (w *fileWalk) step(state []bool, element string) []bool {
	next := make([]bool, len(state))
	for i, segment := range w.segments {
		if !state[i] {
			continue
		}
		if segment == "**" {
			next[i] = true
		} else if ok, _ := path.Match(segment, element); ok {
			next[i+1] = true
		}
	}
	return w.skipDoubleStars(next)
}

// dir walks a canonical directory. name is its path below the workspace, which can pass through
// symlinks, and parents are the canonical directories of the walk down to dir.
func (w *fileWalk) dir(dir, name string, state []bool, parents []string) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil // removed since the listing of its parent
		}
		return err
	}
	matchesFile := len(w.segments)
	for _, entry := range entries {
		if strings.EqualFold(entry.Name(), ".git") {
			continue
		}
		next := w.step(state, entry.Name())
		if !slices.Contains(next, true) {
			continue
		}
		file := filepath.Join(dir, entry.Name())
		if entry.Type()&fs.ModeSymlink != 0 {
			t, err := w.roots.resolve(file)
			if err != nil {
				continue // broken, or not allowed
			}
			file = t.path
		}
		info, err := os.Lstat(file)
		if err != nil {
			continue
		}
		child := path.Join(name, entry.Name())
		switch {
		case info.IsDir():
			// A directory that contains one of the parents would repeat the walk without end.
			if !slices.Contains(next[:matchesFile], true) || slices.ContainsFunc(parents, func(p string) bool { return within(file, p) }) {
				continue
			}
			if err := w.dir(file, child, next, append(parents, file)); err != nil {
				return err
			}
		case info.Mode().IsRegular() && next[matchesFile]:
			if err := w.add(child, info); err != nil {
				return err
			}
		}
	}
	return nil
}
