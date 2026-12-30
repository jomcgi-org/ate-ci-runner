package main

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// localFiles lists the files and symlinks below dir, except for git metadata.
func localFiles(t *testing.T, dir string) []string {
	t.Helper()
	files := []string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		switch rel, _ := filepath.Rel(dir, path); {
		case err != nil:
			return err
		case d.IsDir() && d.Name() == ".git":
			return filepath.SkipDir
		case !d.IsDir():
			files = append(files, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func wantFile(t *testing.T, name, content string, mode fs.FileMode) {
	t.Helper()
	got, err := os.ReadFile(name)
	if err != nil || string(got) != content {
		t.Errorf("%s has %d bytes, want %d (%v)", name, len(got), len(content), err)
		return
	}
	if info, err := os.Stat(name); err != nil || info.Mode() != mode {
		t.Errorf("%s has the mode %v, want %v (%v)", name, info.Mode(), mode, err)
	}
}

func setRemote(t *testing.T, server string) {
	t.Helper()
	for _, name := range []string{"ATE_REMOTE_TOKEN_FILE", "ATE_REMOTE_TOKEN_CMD", "ATE_REMOTE_AUTH_HEADER"} {
		t.Setenv(name, "")
	}
	t.Setenv("ATE_REMOTE_SERVER", server)
	t.Setenv("ATE_REMOTE_TOKEN", "tok")
}

func pull(args ...string) (int, string) {
	var stderr bytes.Buffer
	code := runPull(args, &stderr)
	return code, stderr.String()
}

func mustPull(t *testing.T, args ...string) string {
	t.Helper()
	code, stderr := pull(args...)
	if code != 0 {
		t.Errorf("pull %q = %d: %s", args, code, stderr)
	}
	return stderr
}

func TestPullEndToEnd(t *testing.T) {
	local, workspace := localRepos(t)
	out := t.TempDir()
	_, server := startRemote(t, workspace, out)
	setRemote(t, server)
	t.Chdir(filepath.Join(local, "dir"))

	if code, stderr := pull("keep.txt"); code != execapi.ExitInfra || !strings.Contains(stderr, "404: no such session") {
		t.Fatalf("without a session: code=%d stderr=%s", code, stderr)
	}
	var output bytes.Buffer
	if code := runExec([]string{"true"}, &output, &output); code != 0 {
		t.Fatalf("exec = %d: %s", code, output.String())
	}
	app := strings.Repeat("a large binary\x00\xff", 1<<20) // more than one chunk
	write(t, out, "bin/app", app)
	if err := os.Chmod(filepath.Join(out, "bin/app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(out, "bin"), filepath.Join(workspace, "bazel-bin")); err != nil {
		t.Fatal(err)
	}
	write(t, workspace, "reports/a.xml", "<a/>")
	write(t, workspace, "reports/deep/b.xml", "<b/>")
	write(t, workspace, "reports/deep/c.txt", "c")
	write(t, workspace, "empty.log", "")
	// git created this file with the umask of the test.
	if err := os.Chmod(filepath.Join(workspace, "keep.txt"), 0o640); err != nil {
		t.Fatal(err)
	}

	// The default is the same path in the repository, not below the current directory.
	stderr := mustPull(t, "bazel-bin/app")
	wantFile(t, filepath.Join(local, "bazel-bin/app"), app, 0o755)
	if !strings.Contains(stderr, "pulled bazel-bin/app to bazel-bin/app ("+strconv.Itoa(len(app))+" bytes)") {
		t.Errorf("stderr = %s", stderr)
	}
	if stderr := mustPull(t, "--quiet", "empty.log"); stderr != "" {
		t.Errorf("--quiet printed %s", stderr)
	}
	wantFile(t, filepath.Join(local, "empty.log"), "", 0o644)

	dst := t.TempDir()
	t.Chdir(local)
	mustPull(t, "bazel-bin/app", filepath.Join(dst, "new/dir/tool"))
	wantFile(t, filepath.Join(dst, "new/dir/tool"), app, 0o755)
	mustPull(t, "keep.txt", dst)
	if code, _ := pull("--session=other", "keep.txt"); code != execapi.ExitInfra {
		t.Errorf("another session = %d", code)
	}
	mustPull(t, "keep.txt", filepath.Join(dst, "slash")+"/")
	wantFile(t, filepath.Join(dst, "keep.txt"), "keep", 0o640)
	wantFile(t, filepath.Join(dst, "slash/keep.txt"), "keep", 0o640)
	if stderr := mustPull(t, "reports/**/*.xml", filepath.Join(dst, "glob")); !strings.Contains(stderr, "(2 files, 8 bytes)") {
		t.Errorf("stderr = %s", stderr)
	}
	mustPull(t, "reports/", filepath.Join(dst, "tree"))
	mustPull(t, "**/c.txt", filepath.Join(dst, "all"))
	want := []string{"all/reports/deep/c.txt", "glob/a.xml", "glob/deep/b.xml", "keep.txt", "new/dir/tool", "slash/keep.txt", "tree/a.xml", "tree/deep/b.xml", "tree/deep/c.txt"}
	if got := localFiles(t, dst); !slices.Equal(got, want) {
		t.Errorf("files = %q, want %q", got, want)
	}

	mustPull(t, "reports/*.xml")
	wantFile(t, filepath.Join(local, "reports/a.xml"), "<a/>", 0o644)
	if _, err := os.Stat(filepath.Join(local, "reports/deep")); err == nil {
		t.Error("the glob matched too much")
	}

	for name, want := range map[string]string{
		"missing":   "no such file",
		"*.missing": "no file matches",
		"dir/a.txt": "", // replaces a local file
	} {
		code, stderr := pull(name)
		if (want == "" && code != 0) || (want != "" && (code != execapi.ExitInfra || !strings.Contains(stderr, want))) {
			t.Errorf("pull %s = %d: %s", name, code, stderr)
		}
	}

	// A local symlink could lead anywhere.
	if err := os.RemoveAll(filepath.Join(local, "bazel-bin")); err != nil {
		t.Fatal(err)
	}
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, filepath.Join(local, "bazel-bin")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"bazel-bin/app", "bazel-bin"} {
		if code, stderr := pull(name); code != execapi.ExitInfra || !strings.Contains(stderr, "symlink") || !strings.Contains(stderr, "explicit local path") {
			t.Errorf("%s through a local symlink: code=%d stderr=%s", name, code, stderr)
		}
	}
	if got := localFiles(t, elsewhere); len(got) != 0 {
		t.Errorf("files behind the symlink: %q", got)
	}
}

// fileServer sends one response to each request for a file.
func fileServer(t *testing.T, respond http.HandlerFunc) {
	t.Helper()
	srv := httptest.NewServer(respond)
	t.Cleanup(srv.Close)
	setRemote(t, srv.URL)
	t.Chdir(t.TempDir())
}

func fileInfo(content string, mode fs.FileMode) execapi.FileInfo {
	sum := sha256.Sum256([]byte(content))
	return execapi.FileInfo{Size: int64(len(content)), SHA256: hex.EncodeToString(sum[:]), Mode: mode}
}

func TestPullLeavesNoPartialFile(t *testing.T) {
	good := fileInfo("content", 0o644)
	for name, tc := range map[string]struct {
		info     execapi.FileInfo
		body     string
		encoding string
		want     string
	}{
		"wrong digest":     {execapi.FileInfo{Size: 7, SHA256: strings.Repeat("0", 64)}, "content", "", "SHA-256"},
		"short":            {good, "cont", "", "7 bytes"},
		"long":             {good, "content!", "", "7 bytes"},
		"no headers":       {execapi.FileInfo{}, "content", "", execapi.HeaderFileSHA256},
		"broken zstd":      {good, "content", "zstd", "f: "},
		"unknown encoding": {good, "content", "br", "encoding"},
	} {
		t.Run(name, func(t *testing.T) {
			fileServer(t, func(w http.ResponseWriter, _ *http.Request) {
				tc.info.SetHeaders(w.Header())
				if tc.encoding != "" {
					w.Header().Set("Content-Encoding", tc.encoding)
				}
				_, _ = w.Write([]byte(tc.body))
			})
			write(t, ".", "f", "old")
			code, stderr := pull("f")
			if code != execapi.ExitInfra || !strings.Contains(stderr, tc.want) {
				t.Errorf("code=%d stderr=%s", code, stderr)
			}
			wantFile(t, "f", "old", 0o644)
			if got := localFiles(t, "."); !slices.Equal(got, []string{"f"}) {
				t.Errorf("files = %q", got)
			}
		})
	}
	t.Run("aborted connection", func(t *testing.T) {
		fileServer(t, func(w http.ResponseWriter, _ *http.Request) {
			good.SetHeaders(w.Header())
			_, _ = w.Write([]byte("cont"))
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		})
		if code, stderr := pull("f"); code != execapi.ExitInfra || !strings.Contains(stderr, "connection ended") {
			t.Errorf("code=%d stderr=%s", code, stderr)
		}
		if got := localFiles(t, "."); len(got) != 0 {
			t.Errorf("files = %q", got)
		}
	})
}

func archive(t *testing.T, entries ...tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := execapi.NewZstdWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(enc)
	for _, hdr := range entries {
		if hdr.Typeflag == tar.TypeReg {
			hdr.Size = 1
		}
		if err := tw.WriteHeader(&hdr); err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag == tar.TypeReg {
			_, _ = tw.Write([]byte("x"))
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestPullRejectsUnsafeArchives(t *testing.T) {
	reg := func(name string) tar.Header { return tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o4755} }
	valid := archive(t, reg("d/ok"))
	for name, tc := range map[string]struct {
		body  []byte
		count string
		want  string // "" if the archive is good
	}{
		"good":           {valid, "1", ""},
		"traversal":      {archive(t, reg("d/../../evil")), "1", `".."`},
		"absolute":       {archive(t, reg("/tmp/evil")), "1", "absolute"},
		"git metadata":   {archive(t, reg("d/.git/hooks/post-checkout")), "1", "git metadata"},
		"other place":    {archive(t, reg("evil")), "1", "outside the requested path"},
		"symlink":        {archive(t, tar.Header{Typeflag: tar.TypeSymlink, Name: "d/l", Linkname: "/etc"}), "1", "not a regular file"},
		"hard link":      {archive(t, tar.Header{Typeflag: tar.TypeLink, Name: "d/l", Linkname: "/etc/passwd"}), "1", "not a regular file"},
		"device":         {archive(t, tar.Header{Typeflag: tar.TypeChar, Name: "d/n"}), "1", "not a regular file"},
		"missing file":   {valid, "2", "announced 2"},
		"no count":       {valid, "", execapi.HeaderFileCount},
		"truncated":      {valid[:len(valid)-6], "1", "read archive"},
		"not an archive": {[]byte("hello"), "1", "read archive"},
	} {
		t.Run(name, func(t *testing.T) {
			fileServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("format") == "" {
					w.Header().Set(execapi.HeaderFileType, execapi.FileTypeDirectory)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set(execapi.HeaderFileCount, tc.count)
				_, _ = w.Write(tc.body)
			})
			dir, _ := os.Getwd()
			code, stderr := pull("d", "out/here")
			if tc.want == "" {
				if code != 0 {
					t.Errorf("code=%d stderr=%s", code, stderr)
				}
				wantFile(t, "out/here/ok", "x", 0o755) // without the setuid bit
				return
			}
			if code != execapi.ExitInfra || !strings.Contains(stderr, tc.want) {
				t.Errorf("code=%d stderr=%s", code, stderr)
			}
			for _, file := range localFiles(t, dir) {
				if file != "out/here/ok" { // complete before the archive ended
					t.Errorf("the archive wrote %s", file)
				}
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "evil")); err == nil {
				t.Error("the archive wrote outside the directory")
			}
		})
	}
}

// archiveServer sends body as the archive of a glob, or of the directory dir.
func archiveServer(t *testing.T, dir string, count int, body []byte) {
	t.Helper()
	fileServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("format") == "" {
			status := http.StatusNotFound
			if r.URL.Query().Get("path") == dir {
				w.Header().Set(execapi.HeaderFileType, execapi.FileTypeDirectory)
				status = http.StatusBadRequest
			}
			w.WriteHeader(status)
			return
		}
		w.Header().Set(execapi.HeaderFileCount, strconv.Itoa(count))
		_, _ = w.Write(body)
	})
}

func regular(name string) tar.Header {
	return tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o644}
}

func TestPullRefusesFilesOutsideTheRequest(t *testing.T) {
	for _, tc := range []struct{ remote, good, bad string }{
		{"bazel-testlogs/**", "bazel-testlogs/a/test.log", "Makefile"},
		{"bazel-testlogs/**", "bazel-testlogs/a/test.log", "bazel-testlogs-2/x"},
		{"bazel-testlogs", "bazel-testlogs/a/test.log", "Makefile"},
		{"bazel-testlogs", "bazel-testlogs/a/test.log", "bazel-testlogs"},
		{"reports/*.xml", "reports/a.xml", "reports/run.sh"},
		{"reports/*.xml", "reports/a.xml", "reports/deep/b.xml"},
		{"**/*.xml", "a/b.xml", ".envrc"},
		{"*/*.xml", "a/b.xml", "a/../Makefile.xml"},
	} {
		for _, args := range [][]string{{tc.remote}, {tc.remote, "out"}} {
			archiveServer(t, "bazel-testlogs", 2, archive(t, regular(tc.good), regular(tc.bad)))
			write(t, ".", "Makefile", "old")
			code, stderr := pull(args...)
			if code != execapi.ExitInfra || !strings.Contains(stderr, "archive entry") {
				t.Errorf("%q with %s: code=%d stderr=%s", args, tc.bad, code, stderr)
			}
			wantFile(t, "Makefile", "old", 0o644)
			if got := localFiles(t, "."); len(got) != 2 {
				t.Errorf("%q with %s: files = %q, want only the good one and Makefile", args, tc.bad, got)
			}
		}
	}
}

// sparseArchive has one file of size zero bytes, of which the archive stores only one.
func sparseArchive(t *testing.T, name string, size int64) []byte {
	t.Helper()
	records := ""
	for _, kv := range []string{"GNU.sparse.major=1", "GNU.sparse.minor=0", "GNU.sparse.name=" + name, "GNU.sparse.realsize=" + strconv.FormatInt(size, 10)} {
		records += fmt.Sprintf("%d %s\n", len(kv)+4, kv) // two digits, a space, and the newline
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	sparseMap := fmt.Sprintf("1\n%d\n1\n", size-1)
	for _, content := range []string{records, sparseMap + strings.Repeat("\x00", 512-len(sparseMap)) + "x"} {
		if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o644, Size: int64(len(content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(tw, content); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	// The writer refuses these records, so turn the first file into their header.
	raw := buf.Bytes()
	raw[156] = tar.TypeXHeader
	copy(raw[148:156], "        ")
	sum := 0
	for _, b := range raw[:512] {
		sum += int(b)
	}
	copy(raw[148:156], fmt.Sprintf("%06o\x00 ", sum))
	var out bytes.Buffer
	enc, err := execapi.NewZstdWriter(&out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestPullLimitsArchives(t *testing.T) {
	limit := maxArchiveExtractBytes
	t.Cleanup(func() { maxArchiveExtractBytes = limit })
	three := archive(t, regular("d/1"), regular("d/2"), regular("d/3")) // 4 KiB with the headers and the end
	large := func() []byte {
		var buf bytes.Buffer
		enc, err := execapi.NewZstdWriter(&buf)
		if err != nil {
			t.Fatal(err)
		}
		tw := tar.NewWriter(enc)
		for _, size := range []int64{1, 1 << 20} {
			if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: "d/" + strconv.FormatInt(size, 10), Mode: 0o644, Size: size}); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write(make([]byte, size)); err != nil {
				t.Fatal(err)
			}
		}
		if err := errors.Join(tw.Close(), enc.Close()); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}()
	// Data after the end of the archive is part of the stream.
	trailing := func() []byte {
		var buf bytes.Buffer
		enc, err := execapi.NewZstdWriter(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := enc.Write(make([]byte, 1<<20)); err != nil {
			t.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		return append(slices.Clone(three), buf.Bytes()...)
	}()
	for name, tc := range map[string]struct {
		body  []byte
		count int
		limit int64
		want  string // "" if the archive is good
		files []string
	}{
		"at the limit":           {three, 3, 4096, "", []string{"d/1", "d/2", "d/3"}},
		"too many announced":     {three, execapi.MaxListFiles + 1, limit, "more than the limit", []string{}},
		"more than announced":    {three, 2, limit, "more files than the 2", []string{"d/1", "d/2"}},
		"none announced":         {three, 0, limit, "more files than the 0", []string{}},
		"file above the limit":   {large, 2, 1 << 20, "larger than 1048576 bytes", []string{"d/1"}},
		"sparse file":            {sparseArchive(t, "d/s", 1<<20), 1, 1 << 20, "", []string{"d/s"}},
		"large sparse file":      {sparseArchive(t, "d/s", 1<<20+1), 1, 1 << 20, "larger than 1048576 bytes", []string{}},
		"stream above the limit": {three, 3, 2500, "larger than 2500 bytes", []string{"d/1", "d/2"}},
		"data after the archive": {trailing, 3, 1 << 19, "larger than 524288 bytes", []string{"d/1", "d/2", "d/3"}},
	} {
		t.Run(name, func(t *testing.T) {
			maxArchiveExtractBytes = tc.limit
			archiveServer(t, "d", tc.count, tc.body)
			code, stderr := pull("d")
			if (code == 0) != (tc.want == "") || !strings.Contains(stderr, tc.want) {
				t.Errorf("code=%d stderr=%s", code, stderr)
			}
			if got := localFiles(t, "."); !slices.Equal(got, tc.files) {
				t.Errorf("files = %q, want %q", got, tc.files)
			}
		})
	}
}

func TestOutputBelongsToTheExec(t *testing.T) {
	var queries []string
	stale := false
	fileServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_, _ = io.Copy(io.Discard, r.Body)
			_, _ = io.WriteString(w, `{"type":"exit","code":0,"exec_id":"e1"}`+"\n")
			return
		}
		queries = append(queries, r.URL.RawQuery)
		if stale {
			w.Header().Set(execapi.HeaderStaleExec, "true")
			http.Error(w, `{"error":"another command ran in this session since the exec finished"}`, http.StatusConflict)
			return
		}
		fileInfo("content", 0o600).SetHeaders(w.Header())
		_, _ = w.Write([]byte("content"))
	})
	run := func() (int, string) {
		var out bytes.Buffer
		code := runExec([]string{"--no-sync", "--output=f", "--", "true"}, &out, &out)
		return code, out.String()
	}
	if code, out := run(); code != 0 {
		t.Errorf("code=%d output=%s", code, out)
	}
	mustPull(t, "f")
	if want := []string{"if_exec=e1&path=f", "path=f"}; !slices.Equal(queries, want) {
		t.Errorf("queries = %q, want %q", queries, want)
	}
	if err := os.Remove("f"); err != nil {
		t.Fatal(err)
	}
	stale, queries = true, nil
	if code, out := run(); code != execapi.ExitInfra || !strings.Contains(out, "another command ran") || len(queries) != 1 {
		t.Errorf("after another command: code=%d output=%s queries=%q", code, out, queries)
	}
	if got := localFiles(t, "."); len(got) != 0 {
		t.Errorf("files = %q", got)
	}
}

func TestPullUsesRotatedTokenAfterWait(t *testing.T) {
	var got []string
	secrets := t.TempDir()
	fileServer(t, func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("X-Auth"))
		switch len(got) {
		case 1:
			write(t, secrets, "token", "second")
			w.Header().Set("Retry-After", "1")
			http.Error(w, `{"error":"all session slots are busy"}`, http.StatusTooManyRequests)
		case 2:
			write(t, secrets, "token", "third")
			http.Error(w, `{"error":"expired"}`, http.StatusUnauthorized)
		default:
			fileInfo("content", 0o600).SetHeaders(w.Header())
			_, _ = w.Write([]byte("content"))
		}
	})
	t.Setenv("ATE_REMOTE_TOKEN", "")
	write(t, secrets, "token", "first")
	stderr := mustPull(t, "--token-file="+filepath.Join(secrets, "token"), "--auth-header=X-Auth", "f")
	if want := []string{"Bearer first", "Bearer second", "Bearer third"}; !slices.Equal(got, want) {
		t.Errorf("tokens = %q, want %q", got, want)
	}
	if !strings.Contains(stderr, "waiting for a free runner") {
		t.Errorf("stderr = %s", stderr)
	}
	wantFile(t, "f", "content", 0o600)
}

func TestPullErrorsAndUsage(t *testing.T) {
	fileServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("path") == "slow" {
			<-r.Context().Done()
			return
		}
		http.Error(w, `{"error":"no access with secret-token"}`, http.StatusForbidden)
	})
	t.Setenv("ATE_REMOTE_TOKEN", "secret-token")
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"f"}, execapi.ExitInfra, "access denied: server returned 403: no access with [redacted]"},
		{[]string{"--timeout=100ms", "slow"}, exitTimeout, "timed out"},
		{nil, exitUsage, "<remote-path>"},
		{[]string{"a", "b", "c"}, exitUsage, "<remote-path>"},
		{[]string{"a", ""}, exitUsage, "local path is empty"},
		{[]string{"/etc/passwd"}, exitUsage, "is absolute"},
		{[]string{"../x"}, exitUsage, `".."`},
		{[]string{".git/config"}, exitUsage, "git metadata"},
		{[]string{"--session=a/b", "f"}, exitUsage, "--session"},
		{[]string{"--server=ftp://x", "f"}, exitUsage, "http or https"},
		{[]string{"--help"}, 0, "Usage: ate-ci-runner pull"},
	} {
		if code, stderr := pull(tc.args...); code != tc.code || !strings.Contains(stderr, tc.want) || strings.Contains(stderr, "secret-token") {
			t.Errorf("%q: code=%d stderr=%s", tc.args, code, stderr)
		}
	}
	if got := localFiles(t, "."); len(got) != 0 {
		t.Errorf("files = %q", got)
	}
}

func TestExecOutput(t *testing.T) {
	local, workspace := localRepos(t)
	_, server := startRemote(t, workspace)
	setRemote(t, server)
	t.Chdir(local)
	dst := t.TempDir()
	run := func(args ...string) (int, string) {
		var stdout, stderr bytes.Buffer
		code := runExec(args, &stdout, &stderr)
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q", stdout.String())
		}
		return code, stderr.String()
	}

	code, stderr := run("--output=bin/app:"+filepath.Join(dst, "app"), "--output=logs/*.txt:"+filepath.Join(dst, "logs"), "--output=bin/app", "--",
		"sh", "-c", "mkdir bin logs; printf app > bin/app; chmod 755 bin/app; printf 1 > logs/1.txt; printf 2 > logs/2.txt")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	wantFile(t, filepath.Join(dst, "app"), "app", 0o755)
	wantFile(t, filepath.Join(local, "bin/app"), "app", 0o755)
	if got := localFiles(t, dst); !slices.Equal(got, []string{"app", "logs/1.txt", "logs/2.txt"}) {
		t.Errorf("files = %q", got)
	}

	// The report of a failed test is the most useful one, and one missing file does not stop the others.
	code, stderr = run("--no-sync", "--output=missing:"+filepath.Join(dst, "missing"), "--output=report:"+filepath.Join(dst, "report"), "--",
		"sh", "-c", "printf failed > report; chmod 644 report; exit 3")
	if code != 3 || !strings.Contains(stderr, "--output missing: ") {
		t.Errorf("failed command: code=%d stderr=%s", code, stderr)
	}
	wantFile(t, filepath.Join(dst, "report"), "failed", 0o644)

	code, stderr = run("--no-sync", "--output=missing", "--output=report:"+filepath.Join(dst, "second"), "--", "true")
	if code != execapi.ExitInfra || !strings.Contains(stderr, "--output missing: ") {
		t.Errorf("missing output: code=%d stderr=%s", code, stderr)
	}
	wantFile(t, filepath.Join(dst, "second"), "failed", 0o644)

	// Old files must not look like the output of a command that did not run.
	code, stderr = run("--no-sync", "--output=report:"+filepath.Join(dst, "none"), "--", "no-such-command")
	if code != execapi.ExitNotFound || strings.Contains(stderr, "pulled") {
		t.Errorf("command that did not run: code=%d stderr=%s", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(dst, "none")); err == nil {
		t.Error("an old file was copied")
	}
}
