// Package execapi holds the wire types of remote command execution, shared by the
// `ate-ci-runner exec` client, the remote session controller, and the in-sandbox agent.
//
// The client sends one multipart request (meta, bundle, dirty) to the controller and reads one
// long NDJSON stream of Frames. The controller forwards the same multipart request to the agent
// with POST /exec, and then reads LogsResponses with short long-polls, because the Substrate
// router ends every request after 60 seconds.
package execapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Multipart part names of an exec request.
const (
	PartMeta   = "meta"
	PartBundle = "bundle"
	PartDirty  = "dirty"
)

const (
	// MaxMetaBytes limits the JSON meta part, which can list many deleted files.
	MaxMetaBytes = 4 << 20
	// DefaultMaxBodyBytes limits a whole exec request.
	DefaultMaxBodyBytes = 128 << 20

	// DefaultLogWait and MaxLogWait bound one long-poll for output. They must stay well below
	// the 60 second request timeout of the Substrate router.
	DefaultLogWait = 15 * time.Second
	MaxLogWait     = 20 * time.Second

	// ExitInfra is the exit code when the command could not run, for example because the
	// workspace sync failed or the sandbox was lost.
	ExitInfra = 125
	// ExitNotFound is the exit code when the executable does not exist.
	ExitNotFound = 127
)

// Output streams of a Chunk.
const (
	StreamOut = "out"
	StreamErr = "err"
)

// Frame types of the NDJSON stream from the controller to the client.
const (
	FrameStatus = "status"
	FrameOut    = StreamOut
	FrameErr    = StreamErr
	FramePing   = "ping"
	FrameExit   = "exit"
)

var (
	sessionIDRe = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._-]{0,63}$`)
	safeRevRe   = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._/-]{0,127}$`)
)

// ValidSessionID reports whether id is safe to use as a session identifier.
func ValidSessionID(id string) bool { return sessionIDRe.MatchString(id) }

// Meta is the JSON "meta" part of an exec request.
type Meta struct {
	// Command is the executable and its arguments.
	Command []string `json:"command"`
	// Env holds extra environment variables for the command.
	Env map[string]string `json:"env,omitempty"`
	// WorkDir becomes RUNNER_WORKDIR and must stay under /tmp/.
	WorkDir string `json:"work_dir,omitempty"`
	// ExecDir is the working directory of the command, relative to the workspace.
	ExecDir string `json:"exec_dir,omitempty"`
	// BaseSHA is the commit that the workspace is reset to, or that the bundle builds on.
	BaseSHA string `json:"base_sha,omitempty"`
	// HeadSHA is the commit in the bundle to check out.
	HeadSHA string `json:"head_sha,omitempty"`
	// DeletedFiles are workspace-relative paths that are removed after the checkout.
	DeletedFiles []string `json:"deleted_files,omitempty"`
	// CleanUntracked removes untracked files that git does not ignore. Unset means true if the
	// request resets the workspace to a commit.
	CleanUntracked *bool `json:"clean_untracked,omitempty"`
	// ForceFresh asks the controller for a new sandbox. The agent ignores it.
	ForceFresh bool `json:"force_fresh,omitempty"`
}

// Validate checks everything that needs no access to the sandbox.
func (m Meta) Validate() error {
	if len(m.Command) == 0 || m.Command[0] == "" {
		return errors.New("command is required")
	}
	for _, arg := range m.Command {
		if strings.ContainsRune(arg, 0) {
			return errors.New("command arguments must not contain NUL bytes")
		}
	}
	for name, rev := range map[string]string{"base_sha": m.BaseSHA, "head_sha": m.HeadSHA} {
		if rev != "" && (!safeRevRe.MatchString(rev) || strings.Contains(rev, "..")) {
			return fmt.Errorf("invalid %s %q", name, rev)
		}
	}
	if m.ExecDir != "" && path.Clean(m.ExecDir) != "." {
		if err := ValidateRelPath(m.ExecDir); err != nil {
			return fmt.Errorf("invalid exec_dir: %w", err)
		}
	}
	for _, name := range m.DeletedFiles {
		if err := ValidateRelPath(name); err != nil {
			return fmt.Errorf("invalid deleted_files entry: %w", err)
		}
	}
	return nil
}

// ValidateRelPath accepts only a slash-separated path below the workspace that does not touch
// git metadata. It does not resolve symlinks.
func ValidateRelPath(name string) error {
	switch {
	case name == "":
		return errors.New("path is empty")
	case strings.ContainsRune(name, 0):
		return errors.New("path contains a NUL byte")
	case strings.HasPrefix(name, "/"):
		return fmt.Errorf("path %q is absolute", name)
	case path.Clean(name) == ".":
		return fmt.Errorf("path %q is the workspace itself", name)
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." {
			return fmt.Errorf("path %q contains \"..\"", name)
		}
		// Case-insensitive file systems resolve ".GIT" to ".git".
		if strings.EqualFold(part, ".git") {
			return fmt.Errorf("path %q is inside git metadata", name)
		}
	}
	return nil
}

// ValidateSymlink accepts only a relative symlink whose target stays in the workspace.
func ValidateSymlink(name, target string) error {
	if target == "" || strings.ContainsRune(target, 0) || strings.HasPrefix(target, "/") {
		return fmt.Errorf("symlink %q must have a relative target, not %q", name, target)
	}
	resolved := path.Join(path.Dir(name), target)
	if resolved == "." {
		return nil
	}
	if err := ValidateRelPath(resolved); err != nil {
		return fmt.Errorf("symlink %q leaves the workspace: %w", name, err)
	}
	return nil
}

// Chunk is a piece of command output. Data is base64 in JSON.
type Chunk struct {
	Stream string `json:"stream"`
	Data   []byte `json:"b64"`
}

// StartResponse is the 202 response of the agent to POST /exec.
type StartResponse struct {
	OK     bool   `json:"ok"`
	ExecID string `json:"exec_id"`
}

// LogsResponse is the agent response to GET /exec/{id}/logs. Done is set only when Chunks
// reaches the end of the output, so a reader that stops at Done has everything.
type LogsResponse struct {
	OK         bool    `json:"ok"`
	Chunks     []Chunk `json:"chunks"`
	NextOffset int     `json:"next_offset"`
	Done       bool    `json:"done"`
	ExitCode   int     `json:"exit_code"`
	DurationMS int64   `json:"duration_ms"`
	Error      string  `json:"error,omitempty"`
}

// Frame is one line of the NDJSON stream from the controller to the client.
type Frame struct {
	Type       string `json:"type"`
	Data       []byte `json:"b64,omitempty"`
	Message    string `json:"message,omitempty"`
	Code       *int   `json:"code,omitempty"`
	DurationMS int64  `json:"duration_ms,omitempty"`
	Error      string `json:"error,omitempty"`
	// ExecID is set on the exit frame of a command that the agent accepted. See QueryIfExec.
	ExecID string `json:"exec_id,omitempty"`
}

// Body is a streaming multipart exec request of known size.
type Body struct {
	io.Reader
	ContentType string
	size        int64
	files       []*os.File
	closeOnce   sync.Once
}

// NewBody builds a request from meta and the optional bundle and dirty files.
func NewBody(meta Meta, bundlePath, dirtyPath string) (_ *Body, err error) {
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if len(metaJSON) > MaxMetaBytes {
		return nil, fmt.Errorf("exec meta is %d bytes, more than the limit of %d", len(metaJSON), MaxMetaBytes)
	}
	b := &Body{}
	defer func() {
		if err != nil {
			_ = b.Close()
		}
	}()

	var buf bytes.Buffer
	var readers []io.Reader
	flush := func() {
		readers = append(readers, bytes.NewReader(bytes.Clone(buf.Bytes())))
		b.size += int64(buf.Len())
		buf.Reset()
	}
	w := multipart.NewWriter(&buf)
	b.ContentType = w.FormDataContentType()
	if err := w.WriteField(PartMeta, string(metaJSON)); err != nil {
		return nil, err
	}
	for _, part := range []struct{ name, path string }{{PartBundle, bundlePath}, {PartDirty, dirtyPath}} {
		if part.path == "" {
			continue
		}
		if _, err := w.CreateFormFile(part.name, part.name); err != nil {
			return nil, err
		}
		flush()
		f, err := os.Open(part.path)
		if err != nil {
			return nil, err
		}
		b.files = append(b.files, f)
		info, err := f.Stat()
		if err != nil {
			return nil, err
		}
		readers = append(readers, io.LimitReader(f, info.Size()))
		b.size += info.Size()
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	flush()
	b.Reader = io.MultiReader(readers...)
	return b, nil
}

// Size is the exact number of bytes in the request body.
func (b *Body) Size() int64 { return b.size }

// Close releases the underlying files. It is safe to call more than once and from several
// goroutines, because both the HTTP transport and the creator of the body close it.
func (b *Body) Close() error {
	b.closeOnce.Do(func() {
		for _, f := range b.files {
			_ = f.Close()
		}
	})
	return nil
}

// Request is a received exec request with its binary parts stored on disk.
type Request struct {
	Meta       Meta
	BundlePath string // empty if the request has no bundle
	DirtyPath  string // empty if the request has no dirty archive
}

// ReadRequest reads all parts and stores the binary ones in dir. An error that wraps
// *http.MaxBytesError comes from the body limit of the caller; the other errors mean that the
// request is not valid or that dir is not writable.
func ReadRequest(mr *multipart.Reader, dir string) (Request, error) {
	var req Request
	seen := map[string]bool{}
	for {
		part, err := mr.NextRawPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return req, fmt.Errorf("read multipart body: %w", err)
		}
		name := part.FormName()
		if seen[name] {
			return req, fmt.Errorf("duplicate part %q", name)
		}
		seen[name] = true
		switch name {
		case PartMeta:
			raw, err := io.ReadAll(io.LimitReader(part, MaxMetaBytes+1))
			if err != nil {
				return req, fmt.Errorf("read meta: %w", err)
			}
			if len(raw) > MaxMetaBytes {
				return req, fmt.Errorf("meta is larger than %d bytes", MaxMetaBytes)
			}
			if err := json.Unmarshal(raw, &req.Meta); err != nil {
				return req, fmt.Errorf("invalid meta JSON: %w", err)
			}
		case PartBundle:
			req.BundlePath = filepath.Join(dir, PartBundle)
			if err := savePart(part, req.BundlePath); err != nil {
				return req, err
			}
		case PartDirty:
			req.DirtyPath = filepath.Join(dir, PartDirty)
			if err := savePart(part, req.DirtyPath); err != nil {
				return req, err
			}
		default:
			return req, fmt.Errorf("unknown part %q", name)
		}
	}
	if !seen[PartMeta] {
		return req, errors.New("meta part is required")
	}
	if req.Meta.HeadSHA != "" && req.BundlePath == "" {
		return req, errors.New("head_sha requires a bundle part")
	}
	return req, req.Meta.Validate()
}

func savePart(part io.Reader, path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, part); err != nil {
		_ = f.Close()
		return fmt.Errorf("store %s: %w", filepath.Base(path), err)
	}
	return f.Close()
}
