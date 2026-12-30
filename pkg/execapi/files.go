package execapi

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"syscall"

	"github.com/klauspost/compress/zstd"
)

// Headers of a file response. They always describe the complete, uncompressed file, also if the body
// is only a part of it or is compressed.
const (
	HeaderFileSize   = "X-File-Size"
	HeaderFileSHA256 = "X-File-Sha256"
	HeaderFileMode   = "X-File-Mode"
	// HeaderFileType is FileTypeDirectory on the 400 response for a directory.
	HeaderFileType = "X-File-Type"
	// HeaderFileCount is the number of files in an archive.
	HeaderFileCount = "X-File-Count"

	FileTypeDirectory = "directory"

	// HeaderStaleExec is "true" on the 409 response after a mismatch of QueryIfExec. A retry cannot help.
	HeaderStaleExec = "X-Stale-Exec"

	// FileReadBusyMessage is the agent 409 error when an active file read blocks another operation.
	FileReadBusyMessage = "a file is being read in this actor"
)

// QueryIfExec is the query parameter of a file request that names an exec ID. The request then fails with
// status 409 if that exec is not the last one of the session.
const QueryIfExec = "if_exec"

const (
	// DefaultFileChunkBytes is the part of a file that one request to the agent reads. A slow
	// connection must transfer it well within the 60 second request timeout of the Substrate router.
	DefaultFileChunkBytes = 8 << 20
	// MaxListFiles limits the files of one directory or glob.
	MaxListFiles = 10_000
	// FormatTarZst is the format of a download of more than one file.
	FormatTarZst = "tar.zst"
	// EncodingZstd is the only content encoding of file bodies.
	EncodingZstd = "zstd"

	httpSpace = " \t" // the optional whitespace of RFC 9110

	zstdEncoderWindow = 1 << 20
	zstdMaxWindow     = 8 << 20 // the limit that RFC 9659 sets for the content encoding
)

// FileEntry is one regular file in a FileListResponse.
type FileEntry struct {
	// Path is relative to the workspace. It can pass through a symlink.
	Path string `json:"path"`
	Size int64  `json:"size"`
	Mode string `json:"mode"` // octal permission bits, such as "0755"
}

// FileListResponse is the response to GET /files/list, sorted by path.
type FileListResponse struct {
	OK    bool        `json:"ok"`
	Files []FileEntry `json:"files"`
}

// FileInfo is the content of the file headers.
type FileInfo struct {
	Size   int64
	SHA256 string // lowercase hex
	Mode   fs.FileMode
}

// ETag is the entity tag of the file for If-Match.
func (i FileInfo) ETag() string { return `"` + i.SHA256 + `"` }

// SetHeaders writes the file headers.
func (i FileInfo) SetHeaders(h http.Header) {
	h.Set(HeaderFileSize, strconv.FormatInt(i.Size, 10))
	h.Set(HeaderFileSHA256, i.SHA256)
	h.Set(HeaderFileMode, FormatFileMode(i.Mode))
	h.Set("ETag", i.ETag())
}

// ParseFileInfo reads the file headers. It fails if one is missing or malformed.
func ParseFileInfo(h http.Header) (FileInfo, error) {
	var info FileInfo
	var err error
	if info.Size, err = strconv.ParseInt(h.Get(HeaderFileSize), 10, 64); err != nil || info.Size < 0 {
		return info, fmt.Errorf("the response has no valid %s header", HeaderFileSize)
	}
	info.SHA256 = h.Get(HeaderFileSHA256)
	if len(info.SHA256) != 64 || strings.Trim(info.SHA256, "0123456789abcdef") != "" {
		return info, fmt.Errorf("the response has no valid %s header", HeaderFileSHA256)
	}
	if info.Mode, err = ParseFileMode(h.Get(HeaderFileMode)); err != nil {
		return info, fmt.Errorf("the response has no valid %s header", HeaderFileMode)
	}
	return info, nil
}

// FormatFileMode returns the permission bits in octal.
func FormatFileMode(mode fs.FileMode) string { return fmt.Sprintf("%04o", mode.Perm()) }

// ParseFileMode is the reverse of FormatFileMode. It accepts only permission bits.
func ParseFileMode(s string) (fs.FileMode, error) {
	n, err := strconv.ParseUint(s, 8, 32)
	if err != nil || fs.FileMode(n)&^fs.ModePerm != 0 {
		return 0, fmt.Errorf("invalid file mode %q", s)
	}
	return fs.FileMode(n), nil
}

// AcceptsZstd reports whether the Accept-Encoding header of a request allows zstd by name.
func AcceptsZstd(h http.Header) bool {
	for item := range strings.SplitSeq(strings.Join(h.Values("Accept-Encoding"), ","), ",") {
		name, params, _ := strings.Cut(item, ";")
		if !strings.EqualFold(strings.Trim(name, httpSpace), EncodingZstd) {
			continue
		}
		for param := range strings.SplitSeq(params, ";") {
			key, value, _ := strings.Cut(param, "=")
			if strings.EqualFold(strings.Trim(key, httpSpace), "q") {
				weight, err := strconv.ParseFloat(strings.Trim(value, httpSpace), 64)
				return err == nil && weight > 0
			}
		}
		return true
	}
	return false
}

// NewZstdWriter returns a fast compressor with a small and constant use of memory.
func NewZstdWriter(w io.Writer) (*zstd.Encoder, error) {
	return zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(zstdEncoderWindow), zstd.WithLowerEncoderMem(true))
}

// NewZstdReader returns a decompressor whose use of memory the sender cannot raise above 8 MiB and
// some buffers.
func NewZstdReader(r io.Reader) (*zstd.Decoder, error) {
	return zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(zstdMaxWindow))
}

// IsGlob reports whether name has pattern characters. A file can also have such a name.
func IsGlob(name string) bool { return strings.ContainsAny(name, "*?[") }

// ValidateGlobOrRelPath accepts what ValidateRelPath accepts, if each segment of a glob is also a
// valid pattern of path.Match. The segment "**" matches any number of directories.
func ValidateGlobOrRelPath(name string) error {
	if err := ValidateRelPath(name); err != nil {
		return err
	}
	if !IsGlob(name) {
		return nil
	}
	for part := range strings.SplitSeq(name, "/") {
		if _, err := path.Match(part, ""); err != nil {
			return fmt.Errorf("invalid pattern %q: %w", name, err)
		}
	}
	return nil
}

// SplitGlob splits a glob into the directory before its first segment with a pattern character, or
// "." without one, and the other segments.
func SplitGlob(name string) (base string, segments []string) {
	parts := strings.Split(path.Clean(name), "/")
	n := 0
	for n < len(parts)-1 && !IsGlob(parts[n]) {
		n++
	}
	return path.Join(".", path.Join(parts[:n]...)), parts[n:]
}

// EnsureParents checks, or with create also creates, the parent directories of name. It never passes
// through a symlink, so a write cannot reach git metadata or leave the root.
func EnsureParents(root *os.Root, name string, create bool) error {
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
