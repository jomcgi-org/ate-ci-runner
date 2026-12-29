package execapi

import (
	"bytes"
	"io"
	"mime"
	"mime/multipart"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func readBody(t *testing.T, contentType string, body io.Reader) (Request, error) {
	t.Helper()
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		t.Fatal(err)
	}
	return ReadRequest(multipart.NewReader(body, params["boundary"]), t.TempDir())
}

// TestBodyConcurrentClose is for the race detector.
func TestBodyConcurrentClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "b")
	if err := os.WriteFile(path, []byte("bundle"), 0o600); err != nil {
		t.Fatal(err)
	}
	body, err := NewBody(Meta{Command: []string{"x"}}, path, path)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := body.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, err := io.ReadAll(body); err == nil {
		t.Error("the files are still open")
	}
}

func TestBodyRoundTrip(t *testing.T) {
	dir := t.TempDir()
	bundle, dirty := filepath.Join(dir, "b"), filepath.Join(dir, "d")
	for path, content := range map[string]string{bundle: "bundle\r\n--x", dirty: strings.Repeat("d", 100_000)} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	meta := Meta{Command: []string{"make", ""}, BaseSHA: "abc", HeadSHA: "def", DeletedFiles: []string{"a b"}}
	for _, files := range [][2]string{{bundle, dirty}, {bundle, ""}} {
		body, err := NewBody(meta, files[0], files[1])
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(body)
		if err != nil || int64(len(raw)) != body.Size() {
			t.Fatalf("read %d bytes, Size() = %d, err = %v", len(raw), body.Size(), err)
		}
		if err := body.Close(); err != nil {
			t.Fatal(err)
		}
		req, err := readBody(t, body.ContentType, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(req.Meta, meta) || (req.DirtyPath == "") != (files[1] == "") {
			t.Errorf("got %+v", req)
		}
		got, _ := os.ReadFile(req.BundlePath)
		if string(got) != "bundle\r\n--x" {
			t.Errorf("bundle = %q", got)
		}
	}
	if _, err := NewBody(meta, filepath.Join(dir, "missing"), ""); err == nil {
		t.Error("a missing file was accepted")
	}
}

func TestReadRequestRejections(t *testing.T) {
	const okMeta = `{"command":["true"]}`
	for name, parts := range map[string][][2]string{
		"no meta":             {{PartBundle, "x"}},
		"duplicate part":      {{PartMeta, okMeta}, {PartMeta, okMeta}},
		"unknown part":        {{PartMeta, okMeta}, {"other", "x"}},
		"bad JSON":            {{PartMeta, "{"}},
		"head without bundle": {{PartMeta, `{"command":["true"],"head_sha":"abc"}`}},
		"option as revision":  {{PartMeta, `{"command":["true"],"base_sha":"--upload-pack=x"}`}},
	} {
		var buf bytes.Buffer
		w := multipart.NewWriter(&buf)
		for _, p := range parts {
			if err := w.WriteField(p[0], p[1]); err != nil {
				t.Fatal(err)
			}
		}
		_ = w.Close()
		if _, err := readBody(t, w.FormDataContentType(), &buf); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestPathRules(t *testing.T) {
	for path, ok := range map[string]bool{
		"a": true, "a/b c": true, "..a": true, ".github/x": true,
		"": false, ".": false, "/a": false, "../a": false, "a/../b": false, ".git/config": false, "sub/.GIT/hooks/x": false, "a\x00": false,
	} {
		if err := ValidateRelPath(path); (err == nil) != ok {
			t.Errorf("ValidateRelPath(%q) = %v", path, err)
		}
	}
	for _, tc := range []struct {
		name, target string
		ok           bool
	}{
		{"a/link", "../b", true}, {"a/link", "..", true},
		{"link", "../b", false}, {"link", "/etc/passwd", false}, {"link", ".git/config", false}, {"link", "", false},
	} {
		if err := ValidateSymlink(tc.name, tc.target); (err == nil) != tc.ok {
			t.Errorf("ValidateSymlink(%q, %q) = %v", tc.name, tc.target, err)
		}
	}
}
