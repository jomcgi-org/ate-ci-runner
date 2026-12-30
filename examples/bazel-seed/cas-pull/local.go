package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sync"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// localTree writes files below --out-dir, never through a symlink.
type localTree struct {
	root       *os.Root
	executable bool // make every file executable

	mu sync.Mutex // EnsureParents fails if another download creates the same directory
}

func openTree(dir string, executable bool) (*localTree, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &localTree{root: root, executable: executable}, nil
}

func (t *localTree) close() { _ = t.root.Close() }

// ensureParents checks the parent directories of name and creates the missing ones.
func (t *localTree) ensureParents(name string, create bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := execapi.EnsureParents(t.root, name, create); err != nil {
		return fmt.Errorf("the directory of %s: %w (use another --out-dir if Bazel also runs here)", name, err)
	}
	return nil
}

// exists reports whether name is a regular file. It fails for anything else that a write would replace or
// pass through.
func (t *localTree) exists(name string) (bool, error) {
	if err := t.ensureParents(name, false); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	switch info, err := t.root.Lstat(name); {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return false, err
	case !info.Mode().IsRegular():
		return false, fmt.Errorf("%s exists and is not a regular file", name)
	}
	return true, nil
}

// matches reports whether an existing file already has the content.
func (t *localTree) matches(name string, want digest) bool {
	f, err := t.root.Open(name)
	if err != nil {
		return false // a file that cannot be read is replaced
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() || info.Size() != want.size {
		return false
	}
	sum := sha256.New()
	n, err := io.Copy(sum, f)
	return err == nil && n == want.size && hex.EncodeToString(sum.Sum(nil)) == want.sha256
}

// ensureExecutable adds the executable bits that write would set. It never removes any.
func (t *localTree) ensureExecutable(name string) error {
	f, err := t.root.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if mode, err := t.mode(f); err != nil || mode&^info.Mode().Perm()&0o111 == 0 {
		return err
	}
	return f.Chmod(info.Mode().Perm() | 0o111)
}

// write replaces name with the content if it has the digest. A failure leaves an old file as it is, and no
// partial file.
func (t *localTree) write(name string, content io.Reader, want digest) (err error) {
	if err := t.ensureParents(name, true); err != nil {
		return err
	}
	tmp, tmpName, err := t.createTemp(path.Dir(name))
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = t.root.Remove(tmpName)
		}
	}()
	sum := sha256.New()
	// One more byte shows that the content is too long. The second limit avoids an overflow.
	n, err := io.Copy(io.MultiWriter(tmp, sum), io.MultiReader(io.LimitReader(content, want.size), io.LimitReader(content, 1)))
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if n > want.size {
		return fmt.Errorf("%s: the content is longer than the %d bytes in the BEP file", name, want.size)
	}
	if n < want.size {
		return fmt.Errorf("%s: the content has %d bytes, not the %d bytes in the BEP file", name, n, want.size)
	}
	if hex.EncodeToString(sum.Sum(nil)) != want.sha256 {
		return fmt.Errorf("%s: the content does not match the SHA-256 digest in the BEP file", name)
	}
	mode, err := t.mode(tmp)
	if err != nil {
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return t.root.Rename(tmpName, name)
}

// createTemp creates a file in the destination directory, because a rename is atomic only in one filesystem.
func (t *localTree) createTemp(dir string) (*os.File, string, error) {
	for try := 0; ; try++ {
		name := path.Join(dir, fmt.Sprintf(".cas-pull-%d-%d.tmp", os.Getpid(), time.Now().UnixNano()))
		f, err := t.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil || !errors.Is(err, fs.ErrExist) || try == 10 {
			return f, name, err
		}
	}
}

// createStageDir creates a private directory next to the destination for staging a fallback pull
// before digest verification and atomic rename.
func (t *localTree) createStageDir(dir string) (string, error) {
	for try := 0; ; try++ {
		name := path.Join(dir, fmt.Sprintf(".cas-pull-stage-%d-%d", os.Getpid(), time.Now().UnixNano()))
		err := t.root.Mkdir(name, 0o700)
		if err == nil || !errors.Is(err, fs.ErrExist) || try == 10 {
			return name, err
		}
	}
}

// mode returns the permissions for a file. Neither the BEP nor a CAS has them, so the content decides.
func (t *localTree) mode(f io.ReaderAt) (fs.FileMode, error) {
	head := make([]byte, 8)
	n, err := f.ReadAt(head, 0)
	if err != nil && err != io.EOF {
		return 0, err
	}
	if t.executable || isExecutable(head[:n]) {
		return 0o755, nil
	}
	return 0o644, nil
}

// isExecutable recognizes ELF, Mach-O and scripts by their first 8 bytes.
func isExecutable(head []byte) bool {
	if bytes.HasPrefix(head, []byte("#!")) || bytes.HasPrefix(head, []byte("\x7fELF")) {
		return true
	}
	if len(head) < 4 {
		return false
	}
	switch binary.BigEndian.Uint32(head) {
	case 0xfeedface, 0xfeedfacf, 0xcefaedfe, 0xcffaedfe:
		return true
	case 0xcafebabe:
		// A Java class has the same magic. Its next 4 bytes are the version, at least 45. In a universal
		// binary, they are the number of architectures.
		return len(head) < 8 || binary.BigEndian.Uint32(head[4:]) < 45
	}
	return false
}
