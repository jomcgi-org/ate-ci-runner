package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// stubRunner returns an --ate-bin that logs its arguments and writes content to the local path, and a
// function that returns the logged calls.
func stubRunner(t *testing.T, content string) (string, func() []string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "content"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" +
		"dir='" + dir + "'\n" +
		`echo "$ATE_REMOTE_TOKEN|$*" >>"$dir/calls"` + "\n" +
		`for local; do :; done` + "\n" + // the last argument
		`cp "$dir/content" "$local" && chmod 755 "$local"` + "\n"
	bin := filepath.Join(dir, "ate-ci-runner")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin, func() []string {
		calls, err := os.ReadFile(filepath.Join(dir, "calls"))
		_ = os.Remove(filepath.Join(dir, "calls"))
		if err != nil {
			return nil
		}
		return strings.Split(strings.TrimSpace(string(calls)), "\n")
	}
}

func TestFallbackForFileURIs(t *testing.T) {
	t.Setenv("ATE_REMOTE_TOKEN", "from-env")
	cas := startCAS(t)
	bin, calls := stubRunner(t, "local")
	execroot := "file:///bazel-out/0123/execroot/_main/bazel-out/k8-fastbuild/"
	known := fmt.Sprintf(`{"name":"app/known","uri":%q,"pathPrefix":["bazel-out","k8-fastbuild","bin"],"digest":%q,"length":"5"}`,
		execroot+"bin/app/known", hashOf("local"))
	bep := writeBEP(t,
		completed("//app", strings.Join([]string{
			binFile("app/app", execroot+"bin/app/app"),
			known,
			binFile("app/remote", cas.put("remote")),
			`{"name":"-token-cmd=evil","uri":"file:///ws/-token-cmd=evil"}`,
		}, ",")),
		tested("//app:test", 1, 1, 1, testFile("test.log", execroot+"testlogs/app/test/test.log")),
	)
	out := t.TempDir()
	args := []string{"--bep", bep, "--out-dir", out, "--cas", "grpc://" + cas.addr, "--ate-bin", bin}
	mustPull(t, args...)
	checkCalls := func(got []string, wantFlags string, remotes ...string) {
		t.Helper()
		if len(got) != len(remotes) {
			t.Fatalf("calls (%d):\n%s\nwant %d", len(got), strings.Join(got, "\n"), len(remotes))
		}
		for i, remote := range remotes {
			prefix := "from-env|pull " + wantFlags + "-- " + remote + " " + filepath.Join(filepath.Dir(filepath.Join(out, remote)), ".cas-pull-stage-")
			if !strings.HasPrefix(got[i], prefix) || !strings.HasSuffix(got[i], "/file") {
				t.Errorf("call[%d] = %q, want prefix %q and suffix \"/file\"", i, got[i], prefix)
			}
		}
	}
	checkCalls(calls(), "", "bazel-bin/app/app", "bazel-bin/app/known", "-token-cmd=evil", "bazel-testlogs/app/test/test.log")
	wantFile(t, filepath.Join(out, "bazel-bin/app/app"), "local", 0o755)
	wantFile(t, filepath.Join(out, "bazel-testlogs/app/test/test.log"), "local", 0o755)
	wantFile(t, filepath.Join(out, "bazel-bin/app/remote"), "remote", 0o644)

	// The flags are passed on. A file with a digest in the BEP is not pulled again.
	mustPull(t, append(args, "--session=s1", "--server=http://ate", "--token-file=/token", "--quiet", "--no-tests")...)
	checkCalls(calls(), "--session=s1 --server=http://ate --token-file=/token --quiet ", "bazel-bin/app/app")

	cas.traffic()
	out = t.TempDir()
	wantFailure(t, exitFailure, "--no-fallback", append(args, "--out-dir", out, "--no-fallback")...)
	if reads, _ := cas.traffic(); len(calls()) != 0 || len(reads) != 0 || len(localFiles(t, out)) != 0 {
		t.Error("--no-fallback pulled files")
	}
}

// Bazel can write a bytestream URI for the output of a local action that it did not upload.
func TestFallbackForMissingBlobs(t *testing.T) {
	cas := startCAS(t)
	bin, calls := stubRunner(t, "local")
	uri := func(content string) string {
		return fmt.Sprintf("bytestream://%s/blobs/%s/%d", cas.addr, hashOf(content), len(content))
	}
	for _, zstdFlag := range []string{"--zstd=false", "--zstd"} {
		bep := writeBEP(t, completed("//a", binFile("a", uri("local"))))
		args := []string{"--bep", bep, "--cas", "grpc://" + cas.addr, "--ate-bin", bin, zstdFlag}
		out := t.TempDir()
		mustPull(t, append(args, "--out-dir", out)...)
		wantFile(t, filepath.Join(out, "bazel-bin/a"), "local", 0o755)
		if got := calls(); len(got) != 1 {
			t.Errorf("calls %q", got)
		}
		wantFailure(t, exitFailure, "NotFound", append(args, "--out-dir", t.TempDir(), "--no-fallback")...)
		if got := calls(); len(got) != 0 {
			t.Errorf("calls with --no-fallback: %q", got)
		}
	}

	// The sandbox has another version of the file.
	out := t.TempDir()
	wantFailure(t, exitFailure, "does not match the digest",
		"--bep", writeBEP(t, completed("//a", binFile("a", uri("other")))), "--cas", "grpc://"+cas.addr, "--ate-bin", bin, "--out-dir", out)
	if files := localFiles(t, out); len(files) != 0 {
		t.Errorf("left %q", files)
	}
}

func TestFallbackFailure(t *testing.T) {
	bep := writeBEP(t, completed("//a", binFile("a", "file:///ws/bazel-bin/a")))
	wantFailure(t, exitFailure, "pull bazel-bin/a: exit status 1", "--bep", bep, "--out-dir", t.TempDir(), "--ate-bin", "false")
	wantFailure(t, exitFailure, "did not write bazel-bin/a", "--bep", bep, "--out-dir", t.TempDir(), "--ate-bin", "true")
	wantFailure(t, exitFailure, "no such file", "--bep", bep, "--out-dir", t.TempDir(), "--ate-bin", "/does/not/exist")
}

func TestLocalTargetsAreProtected(t *testing.T) {
	cas := startCAS(t)
	bin, calls := stubRunner(t, "evil")
	elsewhere := t.TempDir()
	victim := filepath.Join(elsewhere, "a")
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, uri := range map[string]string{"blob": cas.put("evil"), "file": "file:///ws/bazel-bin/dir/a"} {
		args := []string{"--bep", writeBEP(t, completed("//a", binFile("dir/a", uri))), "--cas", "grpc://" + cas.addr, "--ate-bin", bin, "--out-dir"}
		for link, target := range map[string]string{
			"bazel-bin":       elsewhere,
			"bazel-bin/dir":   elsewhere,
			"bazel-bin/dir/a": victim,
		} {
			out := t.TempDir()
			link = filepath.Join(out, link)
			if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, link); err != nil {
				t.Fatal(err)
			}
			code, stderr := casPull(t, append(args, out)...)
			if code != exitFailure || (!strings.Contains(stderr, "is a symlink") && !strings.Contains(stderr, "not a regular file")) {
				t.Errorf("%s through %s: exit code %d: %s", name, link, code, stderr)
			}
		}
		out := t.TempDir()
		if err := os.MkdirAll(filepath.Join(out, "bazel-bin/dir/a"), 0o755); err != nil {
			t.Fatal(err)
		}
		wantFailure(t, exitFailure, "not a regular file", append(args, out)...)
	}
	wantFile(t, victim, "keep", 0o600)
	if files := localFiles(t, elsewhere); len(files) != 1 {
		t.Errorf("wrote %q", files)
	}
	if reads, _ := cas.traffic(); len(reads) != 0 || len(calls()) != 0 {
		t.Error("files were pulled")
	}

	// One bad entry stops the run before the first write.
	out := t.TempDir()
	for _, name := range []string{"../../../../x", ".git/hooks/pre-commit", "/x"} {
		bep := writeBEP(t, completed("//a", binFile("ok", cas.put("ok"))+","+binFile(name, cas.put("evil"))))
		wantFailure(t, exitFailure, "invalid output", "--bep", bep, "--cas", "grpc://"+cas.addr, "--out-dir", out)
	}
	if files := localFiles(t, out); len(files) != 0 {
		t.Errorf("wrote %q", files)
	}
}

// Source files can be outputs too, and the user can have edited them since the build.
func TestSourceFilesAreKept(t *testing.T) {
	cas := startCAS(t)
	bep := writeBEP(t, completed("//a", fmt.Sprintf(`{"name":"docs/a.md","uri":%q}`, cas.put("built"))))
	out := t.TempDir()
	args := []string{"--bep", bep, "--out-dir", out, "--cas", "grpc://" + cas.addr}
	mustPull(t, args...)
	file := filepath.Join(out, "docs/a.md")
	wantFile(t, file, "built", 0o644)
	if err := os.WriteFile(file, []byte("edited"), 0o644); err != nil {
		t.Fatal(err)
	}
	if stderr := mustPull(t, args...); !strings.Contains(stderr, "kept the local source file docs/a.md") {
		t.Errorf("output: %s", stderr)
	}
	wantFile(t, file, "edited", 0o644)
}

func TestFallbackStagingPreservesExistingFileAndFiltersOutput(t *testing.T) {
	out := t.TempDir()
	dest := filepath.Join(out, "bazel-bin/app")
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, []byte("previous-good"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Stub pull writes mismatched content and emits a secret + control char to stderr.
	stub := filepath.Join(t.TempDir(), "fake-ate")
	script := "#!/bin/sh\nprintf 'child saw secret-hdr-val\\033[31m\\n' >&2\nfor last; do :; done\nprintf 'wrong-bytes' > \"$last\"\n"
	if err := os.WriteFile(stub, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	bep := writeBEP(t, completed("//a", fmt.Sprintf(
		`{"name":"app","uri":"file:///ws/bazel-bin/app","digest":%q,"length":"4","pathPrefix":["bazel-out","k8-fastbuild","bin"]}`,
		hashA,
	)))
	code, stderr := casPull(t, "--bep", bep, "--out-dir", out, "--cas", "grpc://127.0.0.1:1", "--header", "authorization=Bearer secret-hdr-val", "--ate-bin", stub)
	if code != exitFailure || !strings.Contains(stderr, "does not match the digest") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if strings.Contains(stderr, "secret-hdr-val") || strings.Contains(stderr, "\x1b") {
		t.Errorf("child output leaked secret or control char: %q", stderr)
	}
	// Pre-existing good output stays intact and no staging dir remains.
	wantFile(t, dest, "previous-good", 0o755)
	if entries, err := os.ReadDir(filepath.Dir(dest)); err != nil || len(entries) != 1 {
		t.Errorf("leftover entries in destination dir: %v (%v)", entries, err)
	}

	// Stub pull writing a directory instead of a single file is rejected without touching dest.
	dirStub := filepath.Join(t.TempDir(), "fake-ate-dir")
	dirScript := "#!/bin/sh\nfor last; do :; done\nmkdir -p \"$last\"\nprintf 'x' > \"$last/extra\"\n"
	if err := os.WriteFile(dirStub, []byte(dirScript), 0o755); err != nil {
		t.Fatal(err)
	}
	bepNoDigest := writeBEP(t, completed("//a", `{"name":"app","uri":"file:///ws/bazel-bin/app","pathPrefix":["bazel-out","k8-fastbuild","bin"]}`))
	wantFailure(t, exitFailure, "non-regular file", "--bep", bepNoDigest, "--out-dir", out, "--ate-bin", dirStub)
	wantFile(t, dest, "previous-good", 0o755)
}
