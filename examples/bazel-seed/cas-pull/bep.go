package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// maxFiles limits the outputs of one run, because the commands of a session control the BEP file. Tests
// change it.
var maxFiles = 100_000

const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// digest identifies the content of a file.
type digest struct {
	sha256 string // lowercase hex
	size   int64
}

func parseDigest(hash, size string) (digest, error) {
	hash = strings.ToLower(hash)
	if len(hash) != 64 || strings.Trim(hash, "0123456789abcdef") != "" {
		return digest{}, fmt.Errorf("%q is not a SHA-256 digest", hash)
	}
	// ParseInt accepts a sign, but a resource name has only digits.
	n, err := strconv.ParseInt(size, 10, 64)
	if err != nil || strings.Trim(size, "0123456789") != "" {
		return digest{}, fmt.Errorf("invalid size %q", size)
	}
	return digest{hash, n}, nil
}

// blob is a file in a content-addressable storage (CAS).
type blob struct {
	digest
	host     string // host[:port] of the CAS
	instance string // REAPI instance name, often empty
	zstd     bool   // read compressed-blobs/zstd
}

// parseBytestream reads bytestream://host[:port]/[instance/]blobs/<sha256>/<size>, or the same with
// compressed-blobs/zstd.
func parseBytestream(uri string) (blob, error) {
	rest, ok := strings.CutPrefix(uri, "bytestream://")
	if !ok {
		return blob{}, fmt.Errorf("%q is not a bytestream URI", uri)
	}
	host, resource, _ := strings.Cut(rest, "/")
	if host == "" {
		return blob{}, fmt.Errorf("%q has no host", uri)
	}
	b := blob{host: host}
	parts := strings.Split(resource, "/")
	n := len(parts)
	switch {
	case n >= 4 && parts[n-4] == "compressed-blobs" && parts[n-3] == "zstd":
		b.zstd, b.instance = true, strings.Join(parts[:n-4], "/")
	case n >= 3 && parts[n-3] == "blobs":
		b.instance = strings.Join(parts[:n-3], "/")
	default:
		return blob{}, fmt.Errorf("%q does not end in blobs/<sha256>/<size> or compressed-blobs/zstd/<sha256>/<size>", uri)
	}
	var err error
	if b.digest, err = parseDigest(parts[n-2], parts[n-1]); err != nil {
		return blob{}, fmt.Errorf("%q: %w", uri, err)
	}
	return b, nil
}

// artifact is one output of the build and where it goes on this machine.
type artifact struct {
	name     string  // clean and relative to --out-dir
	remote   string  // the path of the same file in the remote workspace
	execPath string  // clean execroot path before mapping bazel-out/<cfg>/bin -> bazel-bin
	uri      string  // original BEP URI for conflict detection when a digest is absent
	blob     *blob   // nil for a file that exists only in the sandbox
	digest   *digest // nil if the BEP does not have it
}

// The JSON form of build_event_stream.proto, with only the fields that matter here.
type (
	bepFile struct {
		Name          string      `json:"name"`
		PathPrefix    []string    `json:"pathPrefix"`
		URI           string      `json:"uri"`
		Digest        string      `json:"digest"`
		Length        json.Number `json:"length"` // int64 is a string in the JSON form of a proto
		SymlinkTarget string      `json:"symlinkTargetPath"`
	}
	bepSetID struct {
		ID string `json:"id"`
	}
	bepSet struct {
		Files    []bepFile  `json:"files"`
		FileSets []bepSetID `json:"fileSets"`
	}
	bepCompleted struct {
		OutputGroup []struct {
			Name        string     `json:"name"`
			FileSets    []bepSetID `json:"fileSets"`
			InlineFiles []bepFile  `json:"inlineFiles"`
		} `json:"outputGroup"`
		ImportantOutput []bepFile `json:"importantOutput"`
	}
	bepTestTarget struct {
		Label         string   `json:"label"`
		Configuration bepSetID `json:"configuration"`
	}
	bepTestID struct {
		bepTestTarget
		Run     int `json:"run"` // run, shard and attempt start at 1
		Shard   int `json:"shard"`
		Attempt int `json:"attempt"`
	}
	bepTestSummary struct {
		RunCount   int `json:"runCount"`
		ShardCount int `json:"shardCount"`
	}
	bepEvent struct {
		ID struct {
			NamedSet        *bepSetID      `json:"namedSet"`
			TargetCompleted *bepTestTarget `json:"targetCompleted"`
			TestResult      *bepTestID     `json:"testResult"`
			TestSummary     *bepTestTarget `json:"testSummary"`
		} `json:"id"`
		NamedSetOfFiles *bepSet       `json:"namedSetOfFiles"`
		Completed       *bepCompleted `json:"completed"`
		TestResult      *struct {
			TestActionOutput []bepFile `json:"testActionOutput"`
		} `json:"testResult"`
		TestSummary *bepTestSummary `json:"testSummary"`
		LastMessage bool            `json:"lastMessage"`
	}
)

type completedTarget struct {
	label string
	bepCompleted
}

type testResult struct {
	id    bepTestID
	files []bepFile
}

// bep is the part of a build event stream that describes outputs.
type bep struct {
	sets      map[string]bepSet
	completed []completedTarget
	tests     []testResult
	summaries map[bepTestTarget]bepTestSummary
	finished  bool // Bazel wrote the last event
}

// parseBEP reads the newline-delimited JSON of --build_event_json_file. A line has no size limit, because
// one event can list thousands of files.
func parseBEP(r io.Reader) (*bep, error) {
	b := &bep{sets: map[string]bepSet{}, summaries: map[bepTestTarget]bepTestSummary{}}
	br := bufio.NewReaderSize(r, 1<<16)
	for n := 1; ; n++ {
		line, readErr := br.ReadBytes('\n')
		if readErr != nil && readErr != io.EOF {
			return nil, readErr
		}
		if len(strings.TrimSpace(string(line))) > 0 {
			var event bepEvent
			if err := json.Unmarshal(line, &event); err != nil {
				return nil, fmt.Errorf("line %d is not a build event: %w", n, err)
			}
			b.add(event)
		}
		if readErr == io.EOF {
			return b, nil
		}
	}
}

func (b *bep) add(e bepEvent) {
	if e.ID.NamedSet != nil && e.NamedSetOfFiles != nil {
		b.sets[e.ID.NamedSet.ID] = *e.NamedSetOfFiles
	}
	if e.ID.TargetCompleted != nil && e.Completed != nil {
		b.completed = append(b.completed, completedTarget{e.ID.TargetCompleted.Label, *e.Completed})
	}
	if e.ID.TestResult != nil && e.TestResult != nil {
		b.tests = append(b.tests, testResult{*e.ID.TestResult, e.TestResult.TestActionOutput})
	}
	if e.ID.TestSummary != nil && e.TestSummary != nil {
		b.summaries[*e.ID.TestSummary] = *e.TestSummary
	}
	b.finished = b.finished || e.LastMessage
}

// selection holds the flags that choose outputs.
type selection struct {
	targets         []string // empty for all
	groups          []string // in addition to the default group
	noTests         bool
	remoteWorkspace string
}

// label is a parsed Bazel label.
type label struct{ repo, pkg, name string }

// parseLabel accepts //pkg, //pkg:name and @repo//pkg:name. "@//" and "@@//" are the main repository.
func parseLabel(s string) (label, error) {
	repo, rest, ok := strings.Cut(s, "//")
	if !ok || (repo != "" && !strings.HasPrefix(repo, "@")) {
		return label{}, fmt.Errorf("invalid label %q (want //package:target)", s)
	}
	pkg, name, ok := strings.Cut(rest, ":")
	if !ok {
		name = path.Base(pkg)
	}
	if name == "" || (!ok && pkg == "") {
		return label{}, fmt.Errorf("invalid label %q (want //package:target)", s)
	}
	return label{strings.TrimLeft(repo, "@"), pkg, name}, nil
}

// collector gathers the selected files. Every file set is expanded once, so a cycle ends.
type collector struct {
	bep       *bep
	workspace string
	seen      map[string]bool
	byName    map[string]int
	artifacts []artifact
	warnings  []string
}

// artifacts returns the selected outputs without duplicates, and warnings about outputs that cannot be pulled.
func (b *bep) artifacts(sel selection) ([]artifact, []string, error) {
	wanted := map[label]bool{} // the value tells whether the BEP has the target
	for _, target := range sel.targets {
		l, err := parseLabel(target)
		if err != nil {
			return nil, nil, err
		}
		wanted[l] = false
	}
	selected := func(target string) bool {
		if len(wanted) == 0 {
			return true
		}
		l, err := parseLabel(target)
		if err != nil {
			return false
		}
		if _, ok := wanted[l]; !ok {
			return false
		}
		wanted[l] = true
		return true
	}
	c := collector{bep: b, workspace: sel.remoteWorkspace, seen: map[string]bool{}, byName: map[string]int{}}

	for _, target := range b.completed {
		if !selected(target.label) {
			continue
		}
		if err := c.addAll(target.ImportantOutput); err != nil {
			return nil, nil, err
		}
		for _, group := range target.OutputGroup {
			if group.Name != "default" && !slices.Contains(sel.groups, group.Name) {
				continue
			}
			if err := c.addAll(group.InlineFiles); err != nil {
				return nil, nil, fmt.Errorf("%s: %w", target.label, err)
			}
			if err := c.addSets(group.FileSets); err != nil {
				return nil, nil, fmt.Errorf("%s: %w", target.label, err)
			}
		}
	}
	if err := c.addTests(selected, sel.noTests); err != nil {
		return nil, nil, err
	}
	for _, target := range sel.targets {
		if l, _ := parseLabel(target); !wanted[l] {
			return nil, nil, fmt.Errorf("the BEP file has no completed target or test result for --target %q", target)
		}
	}
	return c.artifacts, c.warnings, nil
}

// addSets adds the files of some sets and of all sets that they refer to.
func (c *collector) addSets(refs []bepSetID) error {
	stack := slices.Clone(refs)
	for len(stack) > 0 {
		id := stack[len(stack)-1].ID
		stack = stack[:len(stack)-1]
		if c.seen[id] {
			continue
		}
		c.seen[id] = true
		set, ok := c.bep.sets[id]
		if !ok {
			return fmt.Errorf("the BEP file has no file set %q", id)
		}
		if err := c.addAll(set.Files); err != nil {
			return err
		}
		stack = append(stack, set.FileSets...)
	}
	return nil
}

func (c *collector) addAll(files []bepFile) error {
	for _, f := range files {
		// Check the parts first: a clean path would hide what is wrong with them.
		if f.Name == "" || strings.HasPrefix(f.Name, "/") {
			return fmt.Errorf("invalid output name %q", f.Name)
		}
		if err := c.add(f, strings.Join(append(slices.Clone(f.PathPrefix), f.Name), "/")); err != nil {
			return err
		}
	}
	return nil
}

// addTests adds the outputs of the last attempt of each test action.
func (c *collector) addTests(selected func(string) bool, skip bool) error {
	type action struct {
		bepTestTarget
		run, shard int
	}
	last := map[action]int{}
	counts := map[bepTestTarget]bepTestSummary{}
	for _, t := range c.bep.tests {
		key := action{t.id.bepTestTarget, t.id.Run, t.id.Shard}
		last[key] = max(last[key], t.id.Attempt)
		// The summary is missing if the build was interrupted.
		n, ok := c.bep.summaries[t.id.bepTestTarget]
		if !ok {
			n = counts[t.id.bepTestTarget]
			n = bepTestSummary{RunCount: max(n.RunCount, t.id.Run), ShardCount: max(n.ShardCount, t.id.Shard)}
		}
		counts[t.id.bepTestTarget] = n
	}
	for _, t := range c.bep.tests {
		// The target counts as found also with --no-tests.
		if !selected(t.id.Label) || skip || t.id.Attempt != last[action{t.id.bepTestTarget, t.id.Run, t.id.Shard}] {
			continue
		}
		dir, err := testDir(t.id, counts[t.id.bepTestTarget])
		if err != nil {
			return err
		}
		for _, f := range t.files {
			if len(f.PathPrefix) > 0 {
				if err := c.addAll([]bepFile{f}); err != nil {
					return err
				}
				continue
			}
			if f.Name == "" || strings.HasPrefix(f.Name, "/") {
				return fmt.Errorf("invalid test output name %q", f.Name)
			}
			name := dir + "/" + testFileName(f.Name)
			if local, err := parseFileURI(f.URI); err == nil {
				if p, ok := conveniencePath(local); ok {
					name = p
				}
			}
			if err := c.add(f, name); err != nil {
				return err
			}
		}
	}
	return nil
}

// testDir returns the directory of a test action, as Bazel's TestActionBuilder names it. A test output in the
// BEP has only a name, such as "test.log".
func testDir(id bepTestID, n bepTestSummary) (string, error) {
	l, err := parseLabel(id.Label)
	if err != nil {
		return "", err
	}
	dir := "bazel-testlogs/"
	if l.repo != "" {
		dir += "external/" + l.repo + "/"
	}
	if l.pkg != "" {
		dir += l.pkg + "/"
	}
	dir += l.name
	var parts []string
	if n.ShardCount > 1 {
		parts = append(parts, fmt.Sprintf("shard_%d_of_%d", id.Shard, n.ShardCount))
	}
	if n.RunCount > 1 {
		parts = append(parts, fmt.Sprintf("run_%d_of_%d", id.Run, n.RunCount))
	}
	if len(parts) > 0 {
		dir += "/" + strings.Join(parts, "_")
	}
	return dir, nil
}

// testFileName maps the name of a test output in the BEP to its path in the directory of the test. See
// Bazel's TestFileNameConstants.
func testFileName(name string) string {
	if name == "test.lcov" {
		return "coverage.dat"
	}
	for _, dir := range []string{"test.outputs", "test.outputs_manifest"} {
		if rest, ok := strings.CutPrefix(name, dir+"__"); ok {
			return dir + "/" + rest
		}
	}
	return name
}

// conveniencePath finds bazel-out/<config>/bin/<rel> or bazel-out/<config>/testlogs/<rel> in a path, and
// returns the path through the symlink bazel-bin or bazel-testlogs.
func conveniencePath(name string) (string, bool) {
	parts := strings.Split(name, "/")
	for i := 0; i+3 < len(parts); i++ {
		if parts[i] != "bazel-out" {
			continue
		}
		switch rel := strings.Join(parts[i+3:], "/"); parts[i+2] {
		case "bin":
			return "bazel-bin/" + rel, true
		case "testlogs":
			return "bazel-testlogs/" + rel, true
		}
	}
	return "", false
}

// isGenerated reports whether a path belongs to Bazel. Any other output is a source file.
func isGenerated(name string) bool {
	top, _, _ := strings.Cut(name, "/")
	return top == "bazel-bin" || top == "bazel-testlogs" || top == "bazel-out"
}

// parseFileURI returns the path of a file URI.
func parseFileURI(uri string) (string, error) {
	name, ok := strings.CutPrefix(uri, "file://")
	if !ok {
		return "", fmt.Errorf("%q is not a file URI", uri)
	}
	name = strings.TrimPrefix(name, "localhost")
	if !strings.HasPrefix(name, "/") {
		return "", fmt.Errorf("%q is not a local path", uri)
	}
	// Bazel's remote module writes the path as it is, without percent-encoding.
	if decoded, err := url.PathUnescape(name); err == nil {
		name = decoded
	}
	return name, nil
}

// add checks one output. name is its path relative to the execroot, or already below bazel-testlogs.
func (c *collector) add(f bepFile, name string) error {
	if err := execapi.ValidateRelPath(name); err != nil {
		return fmt.Errorf("invalid output: %w", err)
	}
	name = path.Clean(name)
	execPath := name
	if strings.HasPrefix(name, "bazel-out/") {
		if p, ok := conveniencePath(name); ok {
			name = p
		}
	}
	a := artifact{name: name, remote: name, execPath: execPath, uri: f.URI}
	switch {
	case strings.HasPrefix(f.URI, "bytestream://"):
		b, err := parseBytestream(f.URI)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		a.blob, a.digest = &b, &b.digest
	case strings.HasPrefix(f.URI, "file://"):
		var err error
		if a.remote, err = c.remotePath(f.URI, name); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if d, err := parseBEPDigest(f.Digest, f.Length.String()); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		} else if d != nil {
			a.digest = d
		}
	case f.URI == "":
		what := "no URI"
		if f.SymlinkTarget != "" {
			what = "only a symlink target"
		}
		c.warnings = append(c.warnings, fmt.Sprintf("skipped %s: the BEP file has %s for it", name, what))
		return nil
	default:
		return fmt.Errorf("%s: unsupported URI %q", name, f.URI)
	}

	if i, ok := c.byName[name]; ok {
		old := &c.artifacts[i]
		conflict := false
		switch {
		case old.digest != nil && a.digest != nil:
			conflict = *old.digest != *a.digest
		case old.execPath != a.execPath:
			conflict = true
		case old.blob == nil && a.blob == nil && old.uri != a.uri:
			conflict = true
		}
		if conflict {
			return fmt.Errorf("two outputs with different content map to %s, for example from two configurations (choose one with --target)", name)
		}
		if old.blob == nil && a.blob != nil {
			*old = a
		}
		return nil
	}
	if len(c.artifacts) >= maxFiles {
		return fmt.Errorf("the BEP file selects more than %d files (narrow it with --target)", maxFiles)
	}
	c.byName[name] = len(c.artifacts)
	c.artifacts = append(c.artifacts, a)
	return nil
}

// parseBEPDigest validates optional digest and length metadata on a file:// BEP entry. ProtoJSON
// omits zero-valued int64 fields, so an empty file carries the empty SHA-256 digest with no length.
func parseBEPDigest(hash, size string) (*digest, error) {
	if hash == "" && size == "" {
		return nil, nil
	}
	if hash == "" {
		if _, err := strconv.ParseInt(size, 10, 64); err != nil || strings.Trim(size, "0123456789") != "" {
			return nil, fmt.Errorf("invalid size %q", size)
		}
		return nil, nil
	}
	if size == "" {
		if strings.EqualFold(hash, emptySHA256) {
			d := digest{sha256: emptySHA256, size: 0}
			return &d, nil
		}
		// Reject malformed hashes; valid non-empty hashes without length cannot be size-checked.
		if _, err := parseDigest(hash, "0"); err != nil {
			return nil, err
		}
		return nil, nil
	}
	d, err := parseDigest(hash, size)
	if err != nil {
		return nil, err
	}
	return &d, nil
}

// remotePath returns the path that `ate-ci-runner pull` can read for a file URI. The file itself is in the
// output base, so the path leads through the convenience symlinks in the workspace.
func (c *collector) remotePath(uri, name string) (string, error) {
	local, err := parseFileURI(uri)
	if err != nil {
		return "", err
	}
	remote := name
	if !isGenerated(name) {
		var ok bool
		if remote, ok = strings.CutPrefix(local, strings.TrimSuffix(c.workspace, "/")+"/"); !ok {
			return "", errors.New("the file is not below --remote-workspace")
		}
	}
	if err := execapi.ValidateRelPath(remote); err != nil {
		return "", err
	}
	return path.Clean(remote), nil
}
