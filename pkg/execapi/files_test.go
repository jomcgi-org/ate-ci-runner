package execapi

import (
	"bytes"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestValidateGlobOrRelPath(t *testing.T) {
	for _, name := range []string{"a", "a/b.txt", "**", "a/**/*.xml", "a?/[a-c]*", "a/./b"} {
		if err := ValidateGlobOrRelPath(name); err != nil {
			t.Errorf("%q: %v", name, err)
		}
	}
	for _, name := range []string{"", ".", "/a", "../a", "a/../*", ".git/*", "a/.GIT", "a\x00", "[a", "a/[z-a", `a*\`} {
		if err := ValidateGlobOrRelPath(name); err == nil {
			t.Errorf("%q was accepted", name)
		}
	}
	if err := ValidateRelPath("[a"); err != nil {
		t.Errorf("a file name is not a pattern: %v", err)
	}
}

func TestSplitGlob(t *testing.T) {
	for name, want := range map[string][]string{
		"*":            {".", "*"},
		"a/b/*.xml":    {"a/b", "*.xml"},
		"a//./b*/c":    {"a", "b*", "c"},
		"**/x":         {".", "**", "x"},
		"a/b":          {"a", "b"},
		"reports/**/x": {"reports", "**", "x"},
	} {
		base, segments := SplitGlob(name)
		if got := append([]string{base}, segments...); !slices.Equal(got, want) {
			t.Errorf("%q: got %q, want %q", name, got, want)
		}
	}
}

func TestFileHeaders(t *testing.T) {
	info := FileInfo{Size: 3, SHA256: strings.Repeat("0a", 32), Mode: 0o755}
	h := http.Header{}
	info.SetHeaders(h)
	if h.Get("X-File-Size") != "3" || h.Get("X-File-Mode") != "0755" || h.Get("ETag") != `"`+info.SHA256+`"` {
		t.Errorf("headers = %v", h)
	}
	if got, err := ParseFileInfo(h); err != nil || got != info {
		t.Errorf("got %+v, %v", got, err)
	}
	for _, tc := range [][2]string{
		{HeaderFileSize, "-1"}, {HeaderFileSize, ""}, {HeaderFileSHA256, "abc"}, {HeaderFileSHA256, strings.Repeat("G", 64)},
		{HeaderFileMode, "4755"}, {HeaderFileMode, "x"},
	} {
		bad := h.Clone()
		bad.Set(tc[0], tc[1])
		if _, err := ParseFileInfo(bad); err == nil {
			t.Errorf("%s: %q was accepted", tc[0], tc[1])
		}
	}
}

func TestZstdEncoding(t *testing.T) {
	for value, want := range map[string]bool{
		"": false, "gzip": false, "zstd": true, "gzip, ZSTD;q=0.5": true, "zstd;q=0": false, "zstd; q=0.0, gzip": false, "*": false,
		"zstd;Q=0": false, "\tzstd\t; Q=0.8": true, "gzip,\tzstd\t;\tQ\t=\t0.0\t": false, "zstd;x=1;q=0": false, "zstd;q=x": false, "zstdx": false,
	} {
		if got := AcceptsZstd(http.Header{"Accept-Encoding": {value}}); got != want {
			t.Errorf("%q: got %v", value, got)
		}
	}
	data := bytes.Repeat([]byte("some text "), 300_000)
	var buf bytes.Buffer
	w, err := NewZstdWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewZstdReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, data) {
		t.Errorf("got %d bytes, %v", len(got), err)
	}
}

func TestEnsureParents(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := EnsureParents(root, "a/b/c", false); err == nil {
		t.Error("a missing parent was accepted")
	}
	if err := EnsureParents(root, "a/b/c", true); err != nil {
		t.Error(err)
	}
	if info, err := os.Stat(filepath.Join(dir, "a/b")); err != nil || info.Mode()&fs.ModeDir == 0 {
		t.Errorf("a/b: %v", err)
	}
	for _, name := range []string{"link/x", "file/x"} {
		if err := EnsureParents(root, name, true); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}
