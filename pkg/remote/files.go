package remote

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path"
	"strconv"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

const (
	// fileWriteTimeout limits one write to the client. It is shorter than writeTimeout, because a
	// download that stands still blocks the session and its worker.
	fileWriteTimeout = 5 * time.Minute
	// fileFlushPeriod is how long an archive can hold back output, so that the client does not take a
	// slow download of many small files for a dead connection.
	fileFlushPeriod = 5 * time.Second
)

// fileResponse streams a download. After start, only a broken connection can report an error.
type fileResponse struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	started bool
	flushed time.Time
	files   int
	bytes   int64
}

func (f *fileResponse) start() {
	f.w.Header().Set("Cache-Control", "no-store")
	f.w.Header().Set("X-Accel-Buffering", "no")
	f.w.WriteHeader(http.StatusOK)
	f.started, f.flushed = true, time.Now()
}

func (f *fileResponse) Write(p []byte) (int, error) {
	_ = f.rc.SetWriteDeadline(time.Now().Add(fileWriteTimeout))
	return f.w.Write(p)
}

func (f *fileResponse) flush() error {
	_ = f.rc.SetWriteDeadline(time.Now().Add(fileWriteTimeout))
	f.flushed = time.Now()
	return f.rc.Flush()
}

// handleFiles sends one file, or with format=tar.zst an archive of a file, a directory, or a glob.
func (c *Controller) handleFiles(w http.ResponseWriter, r *http.Request, caller principal, _ string) {
	validate, read := execapi.ValidateRelPath, c.sendFile
	switch formats := r.URL.Query()["format"]; {
	case len(formats) == 0:
	case len(formats) == 1 && formats[0] == execapi.FormatTarZst:
		validate, read = execapi.ValidateGlobOrRelPath, c.sendArchive
	default:
		writeError(w, http.StatusBadRequest, "invalid format (want "+execapi.FormatTarZst+", or none for one file)")
		return
	}
	c.readFiles(w, r, caller, validate, read)
}

func (c *Controller) handleFileList(w http.ResponseWriter, r *http.Request, caller principal, _ string) {
	c.readFiles(w, r, caller, execapi.ValidateGlobOrRelPath, func(r *http.Request, out *fileResponse, actor, name string) error {
		list, err := c.listFiles(r.Context(), actor, name)
		if err != nil {
			return err
		}
		out.files = len(list.Files)
		out.w.Header().Set("Content-Type", "application/json")
		out.start()
		body, err := json.Marshal(list)
		if err != nil {
			return err
		}
		_, err = out.Write(append(body, '\n'))
		return err
	})
}

// readFiles claims the session of a request, runs read with its actor, and releases the session.
func (c *Controller) readFiles(w http.ResponseWriter, r *http.Request, caller principal, validate func(string) error,
	read func(r *http.Request, out *fileResponse, actor, name string) error) {
	query := r.URL.Query()
	names, execs := query["path"], query[execapi.QueryIfExec]
	if len(names) != 1 {
		writeError(w, http.StatusBadRequest, "want one path parameter")
		return
	}
	// An empty exec ID must not turn the check off.
	if len(execs) > 1 || (len(execs) == 1 && execs[0] == "") {
		writeError(w, http.StatusBadRequest, "invalid "+execapi.QueryIfExec+" parameter")
		return
	}
	if err := validate(names[0]); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	key := targetKey(r, caller, "")
	s, err := c.claimForRead(r.Context(), key, query.Get(execapi.QueryIfExec))
	if err != nil {
		c.writeReadClaimError(w, err)
		return
	}
	start := time.Now()
	out := &fileResponse{w: w, rc: http.NewResponseController(w)}
	func() {
		// A failed read says nothing about the state of the workspace, so the session stays.
		defer c.release(r.Context(), s, true)
		err = read(r, out, s.actor, names[0])
	}()
	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}
	c.logger.Info("remote file read finished",
		slog.String("session", key.id),
		ownerAttr(key.owner),
		slog.Int("files", out.files),
		slog.Int64("bytes", out.bytes),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		slog.String("error", errMsg),
	)
	switch {
	case err != nil && out.started:
		// The client must not take what it has for the complete response.
		panic(http.ErrAbortHandler)
	case err != nil:
		writeReadError(w, err)
	default:
		_ = out.rc.SetWriteDeadline(time.Time{}) // the connection can serve more requests
	}
}

func (c *Controller) writeReadClaimError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, errStaleExec):
		w.Header().Set(execapi.HeaderStaleExec, "true")
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, errSessionBusy):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, errAtCapacity), errors.Is(err, errUserAtCapacity):
		if errors.Is(err, errAtCapacity) {
			c.metrics.ObserveCapacityExhausted(false)
		}
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusTooManyRequests, err.Error())
	default:
		writeError(w, http.StatusServiceUnavailable, err.Error())
	}
}

// writeReadError passes on what the agent refuses. Everything else is a problem behind this API.
func writeReadError(w http.ResponseWriter, err error) {
	var refused *substrate.HTTPStatusError
	if !errors.As(err, &refused) || !isRefusal(refused.StatusCode) {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if !refused.FromAgent {
		msg := err.Error()
		if refused.StatusCode == http.StatusNotFound {
			msg += " (the agent in the seed image may be too old to read files)"
		}
		writeError(w, http.StatusBadGateway, msg)
		return
	}
	if refused.IsDirectory {
		w.Header().Set(execapi.HeaderFileType, execapi.FileTypeDirectory)
	}
	writeError(w, refused.StatusCode, refused.Message)
}

// retryRead repeats a read of the agent, which changes nothing, until it succeeds, the agent refuses it,
// or pollFailureTimeout ends.
func (c *Controller) retryRead(ctx context.Context, read func(ctx context.Context) error) error {
	final := func(err error) bool { return err == nil || ctx.Err() != nil || isRefusal(substrate.HTTPStatus(err)) }
	err := read(ctx)
	if final(err) {
		return err
	}
	recoverCtx, cancel := context.WithTimeout(ctx, c.cfg.pollFailureTimeout)
	defer cancel()
	for wait := minPollRetryWait; ; wait = min(2*wait, maxPollRetryWait) {
		select {
		case <-recoverCtx.Done():
			return fmt.Errorf("no answer for %s: %w", c.cfg.pollFailureTimeout, err)
		case <-time.After(wait):
		}
		next := read(recoverCtx)
		if final(next) {
			return next
		}
		if recoverCtx.Err() == nil {
			err = next // says more than the end of the deadline
		}
	}
}

// listFiles does not trust the list, because commands of the user can replace the agent.
func (c *Controller) listFiles(ctx context.Context, actor, name string) (list execapi.FileListResponse, err error) {
	err = c.retryRead(ctx, func(ctx context.Context) (err error) {
		list, err = c.rt.ListFiles(ctx, actor, name)
		return err
	})
	if err != nil {
		return list, err
	}
	if len(list.Files) > execapi.MaxListFiles {
		return list, fmt.Errorf("the agent listed %d files, more than the limit of %d", len(list.Files), execapi.MaxListFiles)
	}
	for _, f := range list.Files {
		if err := execapi.ValidateRelPath(f.Path); err != nil {
			return list, fmt.Errorf("the agent listed an invalid file: %w", err)
		}
		if !requested(name, f.Path) {
			return list, fmt.Errorf("the agent listed %q, which is outside the requested path %q", f.Path, name)
		}
	}
	return list, nil
}

// requested reports whether a request for name, which is a file, a directory, or a glob, covers file.
func requested(name, file string) bool {
	name, file = path.Clean(name), path.Clean(file)
	return file == name || execapi.IsBelow(name, file) || (execapi.IsGlob(name) && execapi.MatchGlob(name, file))
}

func (c *Controller) fetchChunk(ctx context.Context, actor, name string, start, end int64, ifMatch string) (chunk substrate.FileChunkResponse, err error) {
	err = c.retryRead(ctx, func(ctx context.Context) (err error) {
		chunk, err = c.rt.FetchFileChunk(ctx, actor, name, start, end, ifMatch, true)
		return err
	})
	return chunk, err
}

// copyFile reads a file in chunks, because the router ends every request after 60 seconds. It calls
// begin before the first byte, and wrote after each chunk. It writes the last chunk only if the digest
// of all chunks is right, so a client never gets a complete file with wrong content.
func (c *Controller) copyFile(ctx context.Context, actor, name string, begin func(execapi.FileInfo) (io.Writer, error), wrote func() error) error {
	chunkBytes := c.cfg.fileChunkBytes
	chunk, err := c.fetchChunk(ctx, actor, name, 0, chunkBytes-1, "")
	if err != nil {
		return err
	}
	info := chunk.FileInfo
	dst, err := begin(info)
	if err != nil {
		return err
	}
	digest := sha256.New()
	for offset := int64(0); ; {
		digest.Write(chunk.Data)
		offset += int64(len(chunk.Data))
		if offset >= info.Size && (offset > info.Size || hex.EncodeToString(digest.Sum(nil)) != info.SHA256) {
			return errors.New("the content does not match the digest of the file")
		}
		if _, err := dst.Write(chunk.Data); err != nil {
			return fmt.Errorf("write to the client: %w", err)
		}
		if err := wrote(); err != nil {
			return fmt.Errorf("write to the client: %w", err)
		}
		if offset == info.Size {
			return nil
		}
		chunk.Data = nil // do not hold two chunks
		if chunk, err = c.fetchChunk(ctx, actor, name, offset, min(offset+chunkBytes, info.Size)-1, info.ETag()); err != nil {
			return err
		}
		if chunk.FileInfo != info || len(chunk.Data) == 0 {
			return errors.New("the file changed during the download")
		}
	}
}

func (c *Controller) sendFile(r *http.Request, out *fileResponse, actor, name string) error {
	dst, finish, flush := io.Writer(out), func() error { return nil }, func() error { return nil }
	err := c.copyFile(r.Context(), actor, name, func(info execapi.FileInfo) (io.Writer, error) {
		out.files, out.bytes = 1, info.Size
		h := out.w.Header()
		h.Set("Content-Type", "application/octet-stream")
		info.SetHeaders(h)
		if info.Size > 0 && execapi.AcceptsZstd(r.Header) {
			enc, err := execapi.NewZstdWriter(out)
			if err != nil {
				return nil, err
			}
			dst, finish, flush = enc, enc.Close, enc.Flush
			h.Set("Content-Encoding", execapi.EncodingZstd)
		} else {
			h.Set("Content-Length", strconv.FormatInt(info.Size, 10))
		}
		out.start()
		return dst, nil
	}, func() error {
		return errors.Join(flush(), out.flush())
	})
	if err != nil {
		return err
	}
	return finish()
}

// sendArchive streams a tar.zst archive. The names in it are relative to the workspace.
func (c *Controller) sendArchive(r *http.Request, out *fileResponse, actor, name string) error {
	list, err := c.listFiles(r.Context(), actor, name)
	if err != nil {
		return err
	}
	enc, err := execapi.NewZstdWriter(out)
	if err != nil {
		return err
	}
	h := out.w.Header()
	h.Set("Content-Type", "application/zstd")
	h.Set(execapi.HeaderFileCount, strconv.Itoa(len(list.Files)))
	out.start()
	// The first output of the compressor can take a while.
	if err := out.flush(); err != nil {
		return err
	}
	tw := tar.NewWriter(enc)
	for _, f := range list.Files {
		err := c.copyFile(r.Context(), actor, f.Path, func(info execapi.FileInfo) (io.Writer, error) {
			out.files++
			out.bytes += info.Size
			return tw, tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: f.Path, Size: info.Size, Mode: int64(info.Mode)})
		}, func() error {
			if time.Since(out.flushed) < fileFlushPeriod {
				return nil
			}
			return errors.Join(enc.Flush(), out.flush())
		})
		if err != nil {
			return fmt.Errorf("%s: %w", f.Path, err)
		}
	}
	// Without the end of both formats, the client sees that the archive is not complete.
	return errors.Join(tw.Close(), enc.Close())
}
