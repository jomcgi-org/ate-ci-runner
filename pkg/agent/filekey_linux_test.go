package agent

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

func TestFileDigestIsReused(t *testing.T) {
	ws := t.TempDir()
	srv := execServer(t, ws)
	file := filepath.Join(ws, "f")
	key := func() fileKey {
		t.Helper()
		info, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		k, ok := fileKeyOf(info)
		if !ok {
			t.Fatal("no key")
		}
		return k
	}
	settle := func() {
		for !key().settled() {
			time.Sleep(20 * time.Millisecond)
		}
	}
	mtime := time.Now().Add(-time.Hour)
	write(t, ws, "f", "0123456789")
	if err := os.Chtimes(file, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	// The digest of a new file is not kept, whatever its modification time says.
	getFiles(srv, "/files", "f")
	if key := key(); !key.settled() && len(srv.digests) != 0 {
		t.Error("the digest of a new file was kept")
	}
	settle()

	etag := getFiles(srv, "/files", "f", "Range", "bytes=0-3").Header().Get("ETag")
	if len(srv.digests) != 1 || srv.digests[key()] != hexSum([]byte("0123456789")) {
		t.Fatalf("digests = %v", srv.digests)
	}
	// Only a response that does not hash the file again can have this digest.
	marker := strings.Repeat("0", 64)
	srv.digests[key()] = marker
	for start := 4; start < 10; start += 3 {
		rec := getFiles(srv, "/files", "f", "Range", fmt.Sprintf("bytes=%d-%d", start, start+2), "If-Match", `"`+marker+`"`)
		if rec.Code != http.StatusPartialContent || rec.Header().Get(execapi.HeaderFileSHA256) != marker || rec.Body.String() != "0123456789"[start:start+3] {
			t.Errorf("chunk at %d = %d %v %q", start, rec.Code, rec.Header(), rec.Body)
		}
	}

	// The same size and the same modification time do not hide a change.
	rewrite := func() { write(t, ws, "f", "abcdefghij") }
	replace := func() {
		write(t, ws, "new", "ABCDEFGHIJ")
		if err := os.Rename(filepath.Join(ws, "new"), file); err != nil {
			t.Fatal(err)
		}
	}
	for name, change := range map[string]func(){"rewrite": rewrite, "replace": replace} {
		settle()
		etag = getFiles(srv, "/files", "f").Header().Get("ETag")
		change()
		if err := os.Chtimes(file, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		if rec := getFiles(srv, "/files", "f", "Range", "bytes=4-6", "If-Match", etag); rec.Code != http.StatusPreconditionFailed {
			t.Errorf("after %s = %d %v", name, rec.Code, rec.Header())
		}
	}

	settle()
	getFiles(srv, "/files", "f")
	run(t, srv, execapi.Meta{Command: sh("true")}, "", "")
	if len(srv.digests) != 0 {
		t.Error("the digests outlived a command")
	}
	for i := range 3 * maxDigests {
		srv.keepDigest(fileKey{ino: uint64(i)}, marker)
	}
	if len(srv.digests) == 0 || len(srv.digests) > maxDigests {
		t.Errorf("%d digests, want at most %d", len(srv.digests), maxDigests)
	}
}
