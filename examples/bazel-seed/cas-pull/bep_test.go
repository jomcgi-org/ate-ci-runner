package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

const hashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func casURI(n int) string { return fmt.Sprintf("bytestream://cas:50051/main/blobs/%s/%d", hashA, n) }

// binFile returns a File message below bazel-out/k8-fastbuild/bin.
func binFile(name, uri string) string {
	return fmt.Sprintf(`{"name":%q,"uri":%q,"pathPrefix":["bazel-out","k8-fastbuild","bin"]}`, name, uri)
}

func namedSet(id string, files []string, sets ...string) string {
	return fmt.Sprintf(`{"id":{"namedSet":{"id":%q}},"namedSetOfFiles":{"files":[%s],"fileSets":%s}}`, id, strings.Join(files, ","), setIDs(sets))
}

func setIDs(sets []string) string {
	ids := []string{}
	for _, set := range sets {
		ids = append(ids, fmt.Sprintf(`{"id":%q}`, set))
	}
	return "[" + strings.Join(ids, ",") + "]"
}

func completed(label, important string, groups ...string) string {
	return fmt.Sprintf(`{"id":{"targetCompleted":{"label":%q,"configuration":{"id":"c1"}}},"completed":{"success":true,"importantOutput":[%s],"outputGroup":[%s]}}`,
		label, important, strings.Join(groups, ","))
}

func group(name string, sets ...string) string {
	return fmt.Sprintf(`{"name":%q,"fileSets":%s}`, name, setIDs(sets))
}

func tested(label string, run, shard, attempt int, files ...string) string {
	return fmt.Sprintf(`{"id":{"testResult":{"label":%q,"run":%d,"shard":%d,"attempt":%d,"configuration":{"id":"c1"}}},"testResult":{"status":"PASSED","testActionOutput":[%s]}}`,
		label, run, shard, attempt, strings.Join(files, ","))
}

func testFile(name, uri string) string { return fmt.Sprintf(`{"name":%q,"uri":%q}`, name, uri) }

const lastEvent = `{"id":{"buildFinished":{}},"finished":{"overallSuccess":true},"lastMessage":true}`

// resolve returns "name" or "name <- remote" for each artifact.
func resolve(t *testing.T, sel selection, lines ...string) ([]string, []string, error) {
	t.Helper()
	b, err := parseBEP(strings.NewReader(strings.Join(lines, "\n")))
	if err != nil {
		t.Fatal(err)
	}
	if sel.remoteWorkspace == "" {
		sel.remoteWorkspace = "/ws"
	}
	artifacts, warnings, err := b.artifacts(sel)
	names := []string{}
	for _, a := range artifacts {
		name := a.name
		if a.blob == nil {
			name += " <- " + a.remote
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names, warnings, err
}

func TestSelectOutputs(t *testing.T) {
	bep := []string{
		`{"id":{"started":{}},"started":{"uuid":"x"}}`,
		namedSet("0", []string{binFile("app/lib.a", casURI(1))}, "1"),
		namedSet("1", []string{binFile("app/deep.txt", casURI(2))}, "2", "0"), // a cycle
		namedSet("2", []string{binFile("app/deepest.txt", casURI(3))}, "2"),
		namedSet("3", []string{binFile("app/debug.sym", casURI(4))}),
		completed("//app:app", binFile("app/app", casURI(5)), group("default", "0"), group("debug", "3")),
		completed("//web", binFile("web/web.js", casURI(6))),
		tested("//app:test", 1, 1, 1, testFile("test.log", casURI(7))),
		lastEvent,
	}
	app := []string{"bazel-bin/app/app", "bazel-bin/app/deep.txt", "bazel-bin/app/deepest.txt", "bazel-bin/app/lib.a"}
	for name, tc := range map[string]struct {
		sel  selection
		want []string
	}{
		"all":           {selection{}, append(slices.Clone(app), "bazel-bin/web/web.js", "bazel-testlogs/app/test/test.log")},
		"no tests":      {selection{noTests: true}, append(slices.Clone(app), "bazel-bin/web/web.js")},
		"target":        {selection{targets: []string{"//app"}}, app},
		"short label":   {selection{targets: []string{"@//web:web"}}, []string{"bazel-bin/web/web.js"}},
		"test target":   {selection{targets: []string{"//app:test"}}, []string{"bazel-testlogs/app/test/test.log"}},
		"output group":  {selection{targets: []string{"//app"}, groups: []string{"debug"}}, []string{app[0], "bazel-bin/app/debug.sym", app[1], app[2], app[3]}},
		"skipped tests": {selection{targets: []string{"//app:test"}, noTests: true}, []string{}},
	} {
		got, warnings, err := resolve(t, tc.sel, bep...)
		if err != nil || len(warnings) > 0 || !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %q (%v, %q), want %q", name, got, err, warnings, tc.want)
		}
	}
	if _, _, err := resolve(t, selection{targets: []string{"//app:typo"}}, bep...); err == nil || !strings.Contains(err.Error(), "//app:typo") {
		t.Errorf("unknown target: %v", err)
	}
}

func TestTestOutputPaths(t *testing.T) {
	summary := func(label string, runs, shards int) string {
		return fmt.Sprintf(`{"id":{"testSummary":{"label":%q,"configuration":{"id":"c1"}}},"testSummary":{"runCount":%d,"shardCount":%d}}`, label, runs, shards)
	}
	local := "file:///bazel-out/0123/execroot/_main/bazel-out/k8-fastbuild/testlogs/c/t/shard_1_of_9/test.xml"
	got, _, err := resolve(t, selection{},
		tested("//a:sub/t", 1, 2, 1, testFile("test.log", casURI(1))),
		tested("//a:sub/t", 1, 2, 2, testFile("test.log", casURI(2)), testFile("test.outputs__outputs.zip", casURI(3))), // retry
		tested("//b:t", 2, 1, 1, testFile("test.log", casURI(4))),
		tested("@@dep+//:t", 1, 1, 1, testFile("test.lcov", casURI(5))),
		tested("//c:t", 1, 1, 1, testFile("test.xml", local)),
		tested("//d:t", 2, 3, 1, testFile("test.log", casURI(6))), // no summary
		summary("//a:sub/t", 1, 3), summary("//b:t", 2, 0), summary("@@dep+//:t", 1, 1), summary("//c:t", 1, 9),
	)
	want := []string{
		"bazel-testlogs/a/sub/t/shard_2_of_3/test.log",
		"bazel-testlogs/a/sub/t/shard_2_of_3/test.outputs/outputs.zip",
		"bazel-testlogs/b/t/run_2_of_2/test.log",
		"bazel-testlogs/c/t/shard_1_of_9/test.xml <- bazel-testlogs/c/t/shard_1_of_9/test.xml",
		"bazel-testlogs/d/t/shard_3_of_3_run_2_of_2/test.log",
		"bazel-testlogs/external/dep+/t/coverage.dat",
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("got %q (%v), want %q", got, err, want)
	}
}

func TestOutputPaths(t *testing.T) {
	file := func(prefix, name, uri string) string {
		return fmt.Sprintf(`{"name":%q,"uri":%q,"pathPrefix":%s}`, name, uri, prefix)
	}
	for _, tc := range []struct{ name, file, want, err string }{
		{"bin", binFile("a/b", casURI(1)), "bazel-bin/a/b", ""},
		{"testlogs", file(`["bazel-out","k8-opt","testlogs"]`, "a/test.log", casURI(1)), "bazel-testlogs/a/test.log", ""},
		{"other tree", file(`["bazel-out","_coverage"]`, "report.dat", casURI(1)), "bazel-out/_coverage/report.dat", ""},
		{"source", file(`[]`, "docs/a.md", casURI(1)), "docs/a.md", ""},
		{"local source", file(`[]`, "docs/a.md", "file:///ws/docs/a%20b.md"), "docs/a.md <- docs/a b.md", ""},
		{"local output", binFile("a/b", "file:///bazel-out/01/execroot/_main/bazel-out/k8-fastbuild/bin/a/b"), "bazel-bin/a/b <- bazel-bin/a/b", ""},
		{"outside", file(`[]`, "x", "file:///etc/passwd"), "", "--remote-workspace"},
		{"local git", file(`[]`, "x", "file:///ws/.git/config"), "", "git metadata"},
		{"local parent", file(`[]`, "x", "file:///ws/%2e%2e/etc/passwd"), "", `".."`},
		{"remote host", file(`[]`, "x", "file://host/ws/x"), "", "not a local path"},
		{"empty", binFile("", casURI(1)), "", "invalid output name"},
		{"absolute", binFile("/etc/passwd", casURI(1)), "", "invalid output name"},
		{"absolute prefix", file(`["/etc"]`, "passwd", casURI(1)), "", "is absolute"},
		{"parent", binFile("../../../x", casURI(1)), "", `".."`},
		{"parent prefix", file(`[".."]`, "x", casURI(1)), "", `".."`},
		{"git", file(`[]`, ".git/hooks/pre-commit", casURI(1)), "", "git metadata"},
		{"git case", binFile("a/.GIT/config", casURI(1)), "", "git metadata"},
		{"NUL", `{"name":"a\u0000b","uri":"` + casURI(1) + `"}`, "", "NUL"},
		{"scheme", binFile("a", "https://example.com/a"), "", "unsupported URI"},
		{"short hash", binFile("a", "bytestream://h/blobs/abc/1"), "", "SHA-256"},
	} {
		got, _, err := resolve(t, selection{}, completed("//a", tc.file))
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: got %q and the error %v, want %q", tc.name, got, err, tc.err)
			}
		} else if err != nil || !slices.Equal(got, []string{tc.want}) {
			t.Errorf("%s: got %q (%v), want %q", tc.name, got, err, tc.want)
		}
	}

	// A test output in the BEP file can also lie about its label.
	if got, _, err := resolve(t, selection{}, tested("//../..:x", 1, 1, 1, testFile("test.log", casURI(1)))); err == nil {
		t.Errorf("a label with \"..\" gives %q", got)
	}
}

func TestDuplicateAndUnusableOutputs(t *testing.T) {
	local := binFile("a", "file:///ws/bazel-bin/a")
	got, _, err := resolve(t, selection{}, completed("//a", local+","+binFile("a", casURI(1))+","+binFile("a", casURI(1))))
	if err != nil || !slices.Equal(got, []string{"bazel-bin/a"}) {
		t.Errorf("got %q (%v), want one blob", got, err)
	}

	exec := `{"name":"a","uri":"` + casURI(2) + `","pathPrefix":["bazel-out","k8-opt","bin"]}`
	if _, _, err := resolve(t, selection{}, completed("//a", binFile("a", casURI(1))+","+exec)); err == nil || !strings.Contains(err.Error(), "two outputs") {
		t.Errorf("two configurations: %v", err)
	}
	// Two configurations without digests also conflict.
	execLocal := `{"name":"a","uri":"file:///ws/bazel-out/k8-opt/bin/a","pathPrefix":["bazel-out","k8-opt","bin"]}`
	if _, _, err := resolve(t, selection{}, completed("//a", local+","+execLocal)); err == nil || !strings.Contains(err.Error(), "two outputs") {
		t.Errorf("two local configurations: %v", err)
	}

	// OutputGroup.inlineFiles is included.
	inlineCompleted := `{"id":{"targetCompleted":{"label":"//inline:t"}},"completed":{"outputGroup":[{"name":"default","inlineFiles":[` + binFile("inlined", casURI(1)) + `]}]}}`
	if got, _, err := resolve(t, selection{}, inlineCompleted); err != nil || !slices.Equal(got, []string{"bazel-bin/inlined"}) {
		t.Errorf("inlineFiles: got %q (%v)", got, err)
	}

	// Empty file:// output with ProtoJSON-omitted zero length preserves the empty SHA-256 digest.
	emptyFile := `{"name":"empty","uri":"file:///ws/bazel-bin/empty","digest":"` + emptySHA256 + `","pathPrefix":["bazel-out","k8-fastbuild","bin"]}`
	b, err := parseBEP(strings.NewReader(completed("//empty:t", emptyFile) + "\n" + lastEvent))
	if err != nil {
		t.Fatal(err)
	}
	arts, _, err := b.artifacts(selection{remoteWorkspace: "/ws"})
	if err != nil || len(arts) != 1 || arts[0].digest == nil || arts[0].digest.size != 0 || arts[0].digest.sha256 != emptySHA256 {
		t.Errorf("empty file:// digest: got %+v (%v)", arts, err)
	}
	// Malformed digest or length on file:// is rejected instead of silently dropped.
	badDigest := `{"name":"bad","uri":"file:///ws/bazel-bin/bad","digest":"not-a-hash","pathPrefix":["bazel-out","k8-fastbuild","bin"]}`
	if _, _, err := resolve(t, selection{}, completed("//bad:t", badDigest)); err == nil {
		t.Errorf("malformed digest succeeded")
	}
	badLength := `{"name":"bad","uri":"file:///ws/bazel-bin/bad","digest":"` + hashA + `","length":"-5","pathPrefix":["bazel-out","k8-fastbuild","bin"]}`
	if _, _, err := resolve(t, selection{}, completed("//bad:t", badLength)); err == nil {
		t.Errorf("malformed length succeeded")
	}

	got, warnings, err := resolve(t, selection{}, completed("//a", `{"name":"link","symlinkTargetPath":"/etc"}`))
	if err != nil || len(got) > 0 || len(warnings) != 1 {
		t.Errorf("symlink: got %q, %q (%v)", got, warnings, err)
	}

	if _, _, err := resolve(t, selection{}, completed("//a", "", group("default", "7"))); err == nil || !strings.Contains(err.Error(), `file set "7"`) {
		t.Errorf("missing set: %v", err)
	}

	defer func(n int) { maxFiles = n }(maxFiles)
	maxFiles = 2
	files := []string{binFile("a", casURI(1)), binFile("b", casURI(1)), binFile("c", casURI(1))}
	if _, _, err := resolve(t, selection{}, completed("//a", strings.Join(files[:2], ","))); err != nil {
		t.Errorf("at the limit: %v", err)
	}
	if _, _, err := resolve(t, selection{}, completed("//a", strings.Join(files, ","))); err == nil || !strings.Contains(err.Error(), "more than 2 files") {
		t.Errorf("above the limit: %v", err)
	}
}

func TestParseBEPLines(t *testing.T) {
	long := `{"id":{"progress":{}},"progress":{"stderr":"` + strings.Repeat("x", 1<<20) + `"}}`
	b, err := parseBEP(strings.NewReader(long + "\r\n\n" + lastEvent)) // no newline at the end
	if err != nil || !b.finished {
		t.Errorf("got %+v (%v)", b, err)
	}
	if _, err := parseBEP(strings.NewReader(lastEvent + "\n" + `{"id":{`)); err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("truncated file: %v", err)
	}
}

func TestParseBytestream(t *testing.T) {
	d := digest{hashA, 12}
	for uri, want := range map[string]blob{
		"bytestream://h:1/blobs/" + hashA + "/12":                    {digest: d, host: "h:1"},
		"bytestream://h/a/b/blobs/" + hashA + "/12":                  {digest: d, host: "h", instance: "a/b"},
		"bytestream://h/blobs/" + strings.ToUpper(hashA) + "/12":     {digest: d, host: "h"},
		"bytestream://h/compressed-blobs/zstd/" + hashA + "/12":      {digest: d, host: "h", zstd: true},
		"bytestream://h/main/compressed-blobs/zstd/" + hashA + "/12": {digest: d, host: "h", instance: "main", zstd: true},
		"bytestream://h/" + hashA + "/12":                            {},
		"bytestream:///blobs/" + hashA + "/12":                       {},
		"bytestream://h/blobs/" + hashA:                              {},
		"bytestream://h/blobs/" + hashA + "/-1":                      {},
		"bytestream://h/blobs/" + hashA + "/+1":                      {},
		"bytestream://h/blobs/" + hashA + "/":                        {},
		"bytestream://h/blobs/" + hashA + "/99999999999999999999":    {},
		"bytestream://h/blobs/" + hashA[1:] + "/12":                  {},
		"bytestream://h/blobs/" + "g" + hashA[1:] + "/12":            {},
		"bytestream://h/blobs/blake3/" + hashA + "/12":               {},
		"bytestream://h/compressed-blobs/deflate/" + hashA + "/12":   {},
	} {
		got, err := parseBytestream(uri)
		if got != want || (err == nil) != (want != blob{}) {
			t.Errorf("%s: got %+v (%v), want %+v", uri, got, err, want)
		}
	}
}
