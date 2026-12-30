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
	// digestMinAge is how old the last change of a file must be before its digest is reused. A write
	// right after a digest can leave the times of the file as they were.
	digestMinAge = time.Second
	// maxDigests limits Server.digests.
	maxDigests = 256
	// fileWriteTimeout ends a response that nobody reads, because it blocks the next command. The
	// Substrate router ends every request after 60 seconds.
	fileWriteTimeout = 2 * time.Minute
)

// fileError is a file request that the agent refuses.
type fileError struct {
	status    int
	msg       string
	directory bool // the path is a directory
}

func (e *fileError) Error() string { return e.msg }

var (
	errNoFile  = &fileError{status: http.StatusNotFound, msg: "no such file in the workspace"}
	errNoMatch = &fileError{status: http.StatusNotFound, msg: "no file matches the pattern"}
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

// readFiles wraps a file request. A CI runner, a warm hook, or a running command can write files, so none
// of them runs at the same time.
func (s *Server) readFiles(validate func(string) error, serve func(w http.ResponseWriter, r *http.Request, name string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		reason := s.busyReasonLocked()
		if reason == "" {
			s.filesReading++
		}
		s.mu.Unlock()
		if reason != "" {
			writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": reason})
			return
		}
		defer func() {
			s.mu.Lock()
			s.filesReading--
			s.mu.Unlock()
		}()
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Now().Add(fileWriteTimeout))
		defer func() { _ = rc.SetWriteDeadline(time.Time{}) }() // the connection can serve more requests

		name := r.URL.Query().Get("path")
		if err := validate(name); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		serve(w, r, path.Clean(name))
	}
}

// fileKey identifies the content of a file. A write changes at least one of the times.
type fileKey struct {
	dev, ino            uint64
	size                int64
	mtimeSec, mtimeNsec int64
	ctimeSec, ctimeNsec int64
}

// settled reports whether any later write must change the key.
func (k fileKey) settled() bool { return time.Since(time.Unix(k.ctimeSec, k.ctimeNsec)) > digestMinAge }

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

// sha256Of returns the digest of an open file. It keeps digests, because a reader requests a large file in
// many chunks, and each response has the digest of the whole file.
func (s *Server) sha256Of(ctx context.Context, f *os.File, info fs.FileInfo) (string, error) {
	key, hasKey := fileKeyOf(info)
	if hasKey {
		s.mu.Lock()
		sum, ok := s.digests[key]
		s.mu.Unlock()
		if ok {
			return sum, nil
		}
	}
	keep := hasKey && key.settled() // before the first read
	h := sha256.New()
	n, err := io.Copy(h, ctxReader{ctx, f})
	if err != nil {
		return "", err
	}
	after, err := f.Stat()
	if err != nil {
		return "", err
	}
	if afterKey, _ := fileKeyOf(after); n != info.Size() || after.Size() != info.Size() || !after.ModTime().Equal(info.ModTime()) || afterKey != key {
		return "", errFileChanged
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if keep {
		s.keepDigest(key, sum)
	}
	return sum, nil
}

func (s *Server) keepDigest(key fileKey, sum string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.digests) >= maxDigests {
		clear(s.digests)
	}
	s.digests[key] = sum
}

// handleFile serves one file, or the byte range of it that the Range header names. The range, the
// file headers, and the ETag refer to the uncompressed file, also with Content-Encoding: zstd.
func (s *Server) handleFile(w http.ResponseWriter, r *http.Request, name string) {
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
		var ok bool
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
	roots, err := s.openFileRoots()
	if err != nil {
		return nil, nil, err
	}
	defer roots.close()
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
func (s *Server) handleFileList(w http.ResponseWriter, r *http.Request, name string) {
	files, err := s.listFiles(r.Context(), name)
	if err != nil {
		s.writeFileError(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, execapi.FileListResponse{OK: true, Files: files})
}

func (s *Server) listFiles(ctx context.Context, name string) ([]execapi.FileEntry, error) {
	roots, err := s.openFileRoots()
	if err != nil {
		return nil, err
	}
	defer roots.close()
	walk := &fileWalk{ctx: ctx, roots: roots, glob: execapi.NewGlob("**"), limit: s.maxListedFiles, files: []execapi.FileEntry{}}
	base, isGlob := name, false
	t, err := roots.resolveRel(name)
	// A file can have pattern characters in its name, and that file wins.
	if err != nil && errors.Is(asFileError(err), errNoFile) && execapi.IsGlob(name) {
		isGlob = true
		var segments []string
		base, segments = execapi.SplitGlob(name)
		walk.glob = execapi.NewGlob(segments...)
		t, err = roots.resolveRel(base)
	}
	if err != nil {
		return nil, err
	}
	info, err := t.lstat()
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
	dir, err := t.openDir()
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	if err := walk.dir(dir, t.abs(), base, walk.glob.Start(), []string{t.abs()}); err != nil {
		return nil, err
	}
	if isGlob && len(walk.files) == 0 {
		return nil, errNoMatch
	}
	slices.SortFunc(walk.files, func(a, b execapi.FileEntry) int { return cmp.Compare(a.Path, b.Path) })
	return walk.files, nil
}

// fileWalk collects the files whose path below the start directory matches glob.
type fileWalk struct {
	ctx   context.Context
	roots fileRoots
	glob  execapi.Glob
	limit int
	files []execapi.FileEntry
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

// dir walks an open directory. abs is its canonical path. name is its path below the workspace, which can
// pass through symlinks, and parents are the canonical directories of the walk down to it.
func (w *fileWalk) dir(dir *os.Root, abs, name string, state []bool, parents []string) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if isGitDir(entry.Name()) {
			continue
		}
		next := w.glob.Step(state, entry.Name())
		if !w.glob.Matches(next) && !w.glob.Descends(next) {
			continue
		}
		child, file := path.Join(name, entry.Name()), filepath.Join(abs, entry.Name())
		lstat := func() (fs.FileInfo, error) { return dir.Lstat(entry.Name()) }
		open := func() (*os.Root, error) { return openSubdir(dir, entry.Name()) }
		if entry.Type()&fs.ModeSymlink != 0 {
			t, err := w.roots.resolve(abs, entry.Name())
			if err != nil {
				continue // broken, or not allowed
			}
			file, lstat, open = t.abs(), t.lstat, t.openDir
		}
		info, err := lstat()
		if err != nil {
			continue
		}
		switch {
		case info.IsDir():
			// A directory that contains one of the parents would repeat the walk without end.
			if !w.glob.Descends(next) || slices.ContainsFunc(parents, func(p string) bool { return within(file, p) }) {
				continue
			}
			sub, err := open()
			if errors.Is(err, fs.ErrNotExist) {
				continue // removed since the listing of its parent
			}
			if err != nil {
				return err
			}
			err = w.dir(sub, file, child, next, append(parents, file))
			_ = sub.Close()
			if err != nil {
				return err
			}
		case info.Mode().IsRegular() && w.glob.Matches(next):
			if err := w.add(child, info); err != nil {
				return err
			}
		}
	}
	return nil
}
