package main

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// maxArchiveExtractBytes limits the uncompressed size of an archive, because a small one could fill the local
// disk. Tests change it.
var maxArchiveExtractBytes int64 = 4 << 30

// output is a file, a directory, or a glob in the remote workspace, and where it goes on this machine.
type output struct {
	remote string // clean and relative to the workspace
	local  string // empty for the same path in the local repository
}

func newOutput(remote, local string) (output, error) {
	if err := execapi.ValidateGlobOrRelPath(remote); err != nil {
		return output{}, err
	}
	return output{remote: path.Clean(remote), local: local}, nil
}

// parseOutputs reads the REMOTE[:LOCAL] values of --output.
func parseOutputs(values []string) ([]output, error) {
	var outputs []output
	for _, value := range values {
		remote, local, explicit := strings.Cut(value, ":")
		if explicit && local == "" {
			return nil, fmt.Errorf("invalid --output %q (want REMOTE or REMOTE:LOCAL)", value)
		}
		out, err := newOutput(remote, local)
		if err != nil {
			return nil, fmt.Errorf("invalid --output %q: %w", value, err)
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

func parsePullOptions(args []string, stderr io.Writer) (remoteOptions, output, error) {
	var opts remoteOptions
	fs := flag.NewFlagSet("pull", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, "Usage: ate-ci-runner pull [flags] <remote-path> [local-path]\n\n"+
			"Copies a file, a directory, or a glob (*, ?, [...], **) from the workspace of a remote session to this machine.\n"+
			"Quote a glob, so that the shell does not expand it. The default local path is the same path in the local repository.\n"+
			"The exit code is 0, 125 after an error, or 124 after --timeout.\n\n")
		fs.PrintDefaults()
	}
	opts.addFlags(fs, "Time limit for the whole pull, including the wait for a free runner", "Print only errors")
	if err := fs.Parse(args); err != nil {
		return opts, output{}, err
	}
	if fs.NArg() < 1 || fs.NArg() > 2 {
		return opts, output{}, errors.New("want <remote-path> [local-path] after the flags")
	}
	if fs.NArg() == 2 && fs.Arg(1) == "" {
		return opts, output{}, errors.New("the local path is empty")
	}
	out, err := newOutput(fs.Arg(0), fs.Arg(1))
	if err != nil {
		return opts, output{}, err
	}
	return opts, out, opts.finish()
}

// runPull returns the exit code for the process.
func runPull(args []string, stderr io.Writer) int {
	opts, out, err := parsePullOptions(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	c := newRemoteClient(opts, stderr)
	if err != nil {
		c.printf("%v", err)
		return exitUsage
	}
	return c.runWithSignals(func(ctx context.Context) (int, error) {
		local, err := c.locate(ctx)
		if err != nil {
			return 0, err
		}
		c.status("session %s", local.session)
		return 0, c.pull(ctx, local, out)
	})
}

// pull copies one output. Only the server knows whether the path is a file, so it asks for a file first.
func (c *remoteClient) pull(ctx context.Context, local checkout, out output) error {
	err := c.pullFile(ctx, local, out)
	var refused *serverError
	if !errors.As(err, &refused) {
		return err
	}
	switch {
	case refused.directory:
		return c.pullArchive(ctx, local, out, out.remote, func(name string) bool { return execapi.IsBelow(out.remote, name) })
	case refused.status == http.StatusNotFound && execapi.IsGlob(out.remote):
		base, _ := execapi.SplitGlob(out.remote)
		return c.pullArchive(ctx, local, out, base, func(name string) bool { return execapi.MatchGlob(out.remote, name) })
	default:
		return err
	}
}

func (c *remoteClient) getFiles(ctx context.Context, local checkout, query url.Values) (*http.Response, error) {
	if local.execID != "" {
		query.Set(execapi.QueryIfExec, local.execID)
	}
	return c.send(ctx, local.session, "/files?"+query.Encode(), "(wait for the other command)", func(url string) (*http.Request, error) {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		// An explicit value also stops the transport from asking for gzip.
		req.Header.Set("Accept-Encoding", execapi.EncodingZstd)
		return req, nil
	})
}

func (c *remoteClient) pullFile(ctx context.Context, local checkout, out output) error {
	resp, err := c.getFiles(ctx, local, url.Values{"path": {out.remote}})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	info, err := execapi.ParseFileInfo(resp.Header)
	if err != nil {
		return err
	}
	body := newIdleReader(ctx, resp.Body)
	defer body.stop()
	var content io.Reader = body
	switch encoding := resp.Header.Get("Content-Encoding"); encoding {
	case "", "identity":
	case execapi.EncodingZstd:
		dec, err := execapi.NewZstdReader(body)
		if err != nil {
			return err
		}
		defer dec.Close()
		content = dec
	default:
		return fmt.Errorf("the server sent the unknown content encoding %q", encoding)
	}

	root, name, shown, err := openFileTarget(local.dir, out)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := writeFile(root, name, info.Mode, content, info.Size, info.SHA256); err != nil {
		return err
	}
	c.status("pulled %s to %s (%d bytes)", out.remote, shown, info.Size)
	return nil
}

// openFileTarget opens the directory for one file. A path that the user gave can pass through symlinks.
func openFileTarget(dir string, out output) (root *os.Root, name, shown string, err error) {
	if out.local == "" {
		root, err = os.OpenRoot(dir)
		return root, out.remote, out.remote, err
	}
	target := out.local
	if info, err := os.Stat(target); os.IsPathSeparator(target[len(target)-1]) || (err == nil && info.IsDir()) {
		target = filepath.Join(target, path.Base(out.remote))
	}
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, "", "", err
	}
	root, err = os.OpenRoot(parent)
	return root, filepath.Base(target), target, err
}

// pullArchive copies all files of a directory or a glob. base is the directory that an explicit local path
// stands for, and requested reports whether the archive may have a file.
func (c *remoteClient) pullArchive(ctx context.Context, local checkout, out output, base string, requested func(name string) bool) error {
	resp, err := c.getFiles(ctx, local, url.Values{"path": {out.remote}, "format": {execapi.FormatTarZst}})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	want, err := strconv.Atoi(resp.Header.Get(execapi.HeaderFileCount))
	if err != nil || want < 0 {
		return fmt.Errorf("the response has no valid %s header", execapi.HeaderFileCount)
	}
	if want > execapi.MaxListFiles {
		return fmt.Errorf("the server announced %d files, more than the limit of %d", want, execapi.MaxListFiles)
	}
	body := newIdleReader(ctx, resp.Body)
	defer body.stop()

	dir, prefix, shown := local.dir, "", out.remote
	if out.local != "" {
		dir, prefix, shown = out.local, base, out.local
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	size, err := extractArchive(root, body, prefix, want, requested)
	if err != nil {
		return err
	}
	c.status("pulled %s to %s (%d files, %d bytes)", out.remote, shown, want, size)
	return nil
}

// extractArchive writes the want files of a tar.zst archive below root, without the prefix of their names, and
// returns their size. The commands of a session control the archive, so it checks each entry before it writes
// the file.
func extractArchive(root *os.Root, r io.Reader, prefix string, want int, requested func(name string) bool) (size int64, err error) {
	dec, err := execapi.NewZstdReader(r)
	if err != nil {
		return 0, err
	}
	defer dec.Close()
	tooLarge := fmt.Errorf("the archive is larger than %d bytes; use a narrower path", maxArchiveExtractBytes)
	// The limit covers the whole stream, also what the tar reader skips. One more byte shows that it was reached.
	stream := &io.LimitedReader{R: dec, N: maxArchiveExtractBytes + 1}
	readError := func(err error) error {
		if stream.N <= 0 {
			return tooLarge
		}
		return fmt.Errorf("read archive: %w", err)
	}
	tr := tar.NewReader(stream)
	files := 0
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return size, readError(err)
		}
		if files == want {
			return size, fmt.Errorf("the archive has more files than the %d that the server announced", want)
		}
		if hdr.Typeflag != tar.TypeReg {
			return size, fmt.Errorf("the archive entry %q is not a regular file", hdr.Name)
		}
		if err := execapi.ValidateRelPath(hdr.Name); err != nil {
			return size, fmt.Errorf("invalid archive entry: %w", err)
		}
		name := path.Clean(hdr.Name)
		if !requested(name) {
			return size, fmt.Errorf("the archive entry %q is outside the requested path", hdr.Name)
		}
		if prefix != "" && prefix != "." {
			var ok bool
			if name, ok = strings.CutPrefix(name, prefix+"/"); !ok {
				return size, fmt.Errorf("the archive entry %q is not below %q", hdr.Name, prefix)
			}
		}
		// The size of a sparse file can be much larger than its part of the stream.
		if hdr.Size > maxArchiveExtractBytes-size {
			return size, tooLarge
		}
		if err := writeFile(root, name, fs.FileMode(hdr.Mode).Perm(), tr, hdr.Size, ""); err != nil {
			if stream.N <= 0 {
				err = tooLarge
			}
			return size, err
		}
		files++
		size += hdr.Size
	}
	// The tar reader stops before the end of the compressed stream, whose checksum covers all files.
	if _, err := io.Copy(io.Discard, stream); err != nil || stream.N <= 0 {
		return size, readError(err)
	}
	if files != want {
		return size, fmt.Errorf("the archive has %d files, but the server announced %d", files, want)
	}
	return size, nil
}

// writeFile replaces name below root with size bytes of content. A failure leaves an old file as it is, and
// no partial file. digest is empty if something else protects the content.
func writeFile(root *os.Root, name string, mode fs.FileMode, content io.Reader, size int64, digest string) (err error) {
	// The checks of the remote path do not cover a prefix that was removed or a local name.
	if err := execapi.ValidateRelPath(name); err != nil {
		return err
	}
	if err := execapi.EnsureParents(root, name, true); err != nil {
		return fmt.Errorf("create the directory of %s: %w (an explicit local path avoids it)", name, err)
	}
	if info, err := root.Lstat(name); err == nil && info.IsDir() {
		return fmt.Errorf("%s is a local directory", name)
	}
	tmp, tmpName, err := createTemp(root, path.Dir(name))
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = root.Remove(tmpName)
		}
	}()
	sum := sha256.New()
	// One more byte shows that the content is too long.
	n, err := io.Copy(io.MultiWriter(tmp, sum), io.LimitReader(content, size+1))
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if n != size {
		return fmt.Errorf("%s: the content does not have the %d bytes that the server announced", name, size)
	}
	if digest != "" && hex.EncodeToString(sum.Sum(nil)) != digest {
		return fmt.Errorf("%s: the content does not match the SHA-256 digest that the server announced", name)
	}
	if err := tmp.Chmod(mode); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return root.Rename(tmpName, name)
}

// createTemp creates a file in the destination directory, because a rename is atomic only in one
// filesystem.
func createTemp(root *os.Root, dir string) (*os.File, string, error) {
	for try := 0; ; try++ {
		name := path.Join(dir, fmt.Sprintf(".ate-pull-%d-%d.tmp", os.Getpid(), time.Now().UnixNano()))
		f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil || !errors.Is(err, fs.ErrExist) || try == 10 {
			return f, name, err
		}
	}
}

// idleReader closes a response body that sends nothing for streamIdleTimeout. Only the time in Read
// counts, because a slow local disk must not look like a dead server.
type idleReader struct {
	ctx      context.Context
	body     io.ReadCloser
	idle     atomic.Bool
	watchdog *time.Timer
}

func newIdleReader(ctx context.Context, body io.ReadCloser) *idleReader {
	r := &idleReader{ctx: ctx, body: body}
	r.watchdog = time.AfterFunc(streamIdleTimeout, func() {
		r.idle.Store(true)
		_ = body.Close()
	})
	r.watchdog.Stop()
	return r
}

func (r *idleReader) stop() { r.watchdog.Stop() }

func (r *idleReader) Read(p []byte) (int, error) {
	r.watchdog.Reset(streamIdleTimeout)
	n, err := r.body.Read(p)
	r.watchdog.Stop()
	if err == nil || err == io.EOF {
		return n, err
	}
	switch {
	case r.ctx.Err() != nil:
		err = r.ctx.Err()
	case r.idle.Load():
		err = errStreamIdle
	default:
		err = fmt.Errorf("the connection ended before the file did: %w", err)
	}
	return n, err
}
