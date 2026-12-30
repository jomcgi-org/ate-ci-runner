package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// The messages of google/bytestream/bytestream.proto. The fake CAS uses the normal codec of gRPC with them,
// so the tests also check the hand-written codec of the client.
var readRequestType, readResponseType = func() (protoreflect.MessageDescriptor, protoreflect.MessageDescriptor) {
	field := func(name string, number int32, typ descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{
			Name: proto.String(name), Number: proto.Int32(number), Type: typ.Enum(),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("bytestream.proto"), Package: proto.String("google.bytestream"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("ReadRequest"), Field: []*descriptorpb.FieldDescriptorProto{
				field("resource_name", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING),
				field("read_offset", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64),
				field("read_limit", 3, descriptorpb.FieldDescriptorProto_TYPE_INT64),
			}},
			{Name: proto.String("ReadResponse"), Field: []*descriptorpb.FieldDescriptorProto{
				field("data", 10, descriptorpb.FieldDescriptorProto_TYPE_BYTES),
			}},
		},
	}, nil)
	if err != nil {
		panic(err)
	}
	return file.Messages().Get(0), file.Messages().Get(1)
}()

// fakeCAS is an in-process ByteStream server.
type fakeCAS struct {
	t    *testing.T
	addr string

	mu      sync.Mutex
	blobs   map[string][]byte // by "<sha256>/<size>"
	reads   []string          // the resource names of all requests
	sent    int
	headers metadata.MD // of the last request
	active  int
	peak    int
	fail    func(resource string, md metadata.MD) error
}

var resourceRe = regexp.MustCompile(`^(?:(.+)/)?(blobs|compressed-blobs/zstd)/([0-9a-f]{64}/[0-9]+)$`)

func startCAS(t *testing.T, opts ...grpc.ServerOption) *fakeCAS {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &fakeCAS{t: t, addr: listener.Addr().String(), blobs: map[string][]byte{}}
	server := grpc.NewServer(opts...)
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "google.bytestream.ByteStream",
		HandlerType: (*any)(nil),
		Streams:     []grpc.StreamDesc{{StreamName: "Read", ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error { return c.read(s) }}},
	}, c)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return c
}

func (c *fakeCAS) read(stream grpc.ServerStream) error {
	req := dynamicpb.NewMessage(readRequestType)
	if err := stream.RecvMsg(req); err != nil {
		return err
	}
	name := req.Get(readRequestType.Fields().ByName("resource_name")).String()
	md, _ := metadata.FromIncomingContext(stream.Context())
	c.mu.Lock()
	c.reads = append(c.reads, name)
	c.headers = md
	c.active++
	c.peak = max(c.peak, c.active)
	fail := c.fail
	match := resourceRe.FindStringSubmatch(name)
	var data []byte
	ok := match != nil
	if ok {
		data, ok = c.blobs[match[3]]
	}
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.active--; c.mu.Unlock() }()
	if fail != nil {
		if err := fail(name, md); err != nil {
			return err
		}
	}
	if !ok {
		return status.Errorf(codes.NotFound, "no blob %s", name)
	}
	if match[2] != "blobs" {
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			return err
		}
		data = enc.EncodeAll(data, nil)
	}
	send := func(chunk []byte) error {
		resp := dynamicpb.NewMessage(readResponseType)
		resp.Set(readResponseType.Fields().ByName("data"), protoreflect.ValueOfBytes(chunk))
		return stream.SendMsg(resp)
	}
	// An empty message only shows that the request is alive.
	if err := send(nil); err != nil {
		return err
	}
	for chunk := range slices.Chunk(data, 1000) {
		c.mu.Lock()
		c.sent += len(chunk)
		c.mu.Unlock()
		if err := send(chunk); err != nil {
			return err
		}
	}
	return nil
}

func hashOf(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// put stores a blob and returns its URI.
func (c *fakeCAS) put(content string) string {
	key := fmt.Sprintf("%s/%d", hashOf(content), len(content))
	c.putAs(key, content)
	return "bytestream://" + c.addr + "/main/blobs/" + key
}

func (c *fakeCAS) putAs(key, content string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blobs[key] = []byte(content)
}

// traffic returns the reads and the sent bytes since the last call.
func (c *fakeCAS) traffic() ([]string, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	reads, sent := c.reads, c.sent
	c.reads, c.sent = nil, 0
	return reads, sent
}

func writeBEP(t *testing.T, lines ...string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "bep.json")
	if err := os.WriteFile(name, []byte(strings.Join(append(lines, lastEvent), "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

// casPull runs the command and returns its exit code and output.
func casPull(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var stderr bytes.Buffer
	code := run(t.Context(), args, &stderr)
	return code, stderr.String()
}

func mustPull(t *testing.T, args ...string) string {
	t.Helper()
	code, stderr := casPull(t, args...)
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	return stderr
}

func wantFailure(t *testing.T, code int, text string, args ...string) string {
	t.Helper()
	got, stderr := casPull(t, args...)
	if got != code || !strings.Contains(stderr, text) {
		t.Errorf("%q: exit code %d and %q, want %d and %q", args, got, stderr, code, text)
	}
	return stderr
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

// localFiles lists everything below dir except directories.
func localFiles(t *testing.T, dir string) []string {
	t.Helper()
	files := []string{}
	err := filepath.WalkDir(dir, func(name string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(dir, name)
			files = append(files, rel)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestPullFromCAS(t *testing.T) {
	cas := startCAS(t)
	elf := "\x7fELF" + strings.Repeat("binary\x00", 5000)
	xml := `<testsuites tests="1"/>`
	empty := "bytestream://" + cas.addr + "/main/blobs/" + hashOf("") + "/0" // not in the CAS
	bep := writeBEP(t,
		namedSet("0", []string{binFile("app/lib/data.txt", cas.put("data"))}, "1"),
		namedSet("1", []string{binFile("app/run.sh", cas.put("#!/bin/sh\n")), binFile("app/empty", empty)}, "0"),
		completed("//app:app", binFile("app/app_/app", cas.put(elf)), group("default", "0")),
		tested("//app:test", 1, 1, 1, testFile("test.xml", cas.put(xml))),
	)
	out := filepath.Join(t.TempDir(), "new/out")
	args := []string{"--bep", bep, "--out-dir", out, "--cas", "grpc://" + cas.addr}
	stderr := mustPull(t, args...)
	check := func() {
		t.Helper()
		wantFile(t, filepath.Join(out, "bazel-bin/app/app_/app"), elf, 0o755)
		wantFile(t, filepath.Join(out, "bazel-bin/app/run.sh"), "#!/bin/sh\n", 0o755)
		wantFile(t, filepath.Join(out, "bazel-bin/app/lib/data.txt"), "data", 0o644)
		wantFile(t, filepath.Join(out, "bazel-bin/app/empty"), "", 0o644)
		wantFile(t, filepath.Join(out, "bazel-testlogs/app/test/test.xml"), xml, 0o644)
		if files := localFiles(t, out); len(files) != 5 {
			t.Errorf("local files: %q", files)
		}
	}
	check()
	if !strings.Contains(stderr, "pulled bazel-bin/app/app_/app (") || !strings.Contains(stderr, "5 files pulled, 0 unchanged") {
		t.Errorf("output: %s", stderr)
	}
	reads, sent := cas.traffic()
	if want := len(elf) + len(xml) + len("data#!/bin/sh\n"); len(reads) != 4 || sent != want {
		t.Errorf("%d reads and %d bytes, want 4 and %d", len(reads), sent, want)
	}
	if want := "main/blobs/" + hashOf("data") + "/4"; !slices.Contains(reads, want) {
		t.Errorf("reads %q, want %q", reads, want)
	}

	// The second run transfers nothing, and restores a lost executable bit.
	if err := os.Chmod(filepath.Join(out, "bazel-bin/app/app_/app"), 0o644); err != nil {
		t.Fatal(err)
	}
	stderr = mustPull(t, args...)
	check()
	if reads, sent := cas.traffic(); len(reads) != 0 || sent != 0 || !strings.Contains(stderr, "0 files pulled, 5 unchanged, 0 bytes") {
		t.Errorf("second run: %d reads, %d bytes: %s", len(reads), sent, stderr)
	}

	// Only the changed file is replaced, also if it has the same size.
	if err := os.WriteFile(filepath.Join(out, "bazel-bin/app/lib/data.txt"), []byte("DATA"), 0o600); err != nil {
		t.Fatal(err)
	}
	if stderr := mustPull(t, append(args, "--quiet")...); stderr != "" {
		t.Errorf("--quiet prints %q", stderr)
	}
	check()
	if reads, _ := cas.traffic(); len(reads) != 1 {
		t.Errorf("after a change: %q", reads)
	}
}

func TestExecutableFlagAndMagic(t *testing.T) {
	cas := startCAS(t)
	bep := writeBEP(t, completed("//a", binFile("a", cas.put("text"))))
	out := t.TempDir()
	args := []string{"--bep", bep, "--out-dir", out, "--cas", "grpc://" + cas.addr}
	mustPull(t, args...)
	wantFile(t, filepath.Join(out, "bazel-bin/a"), "text", 0o644)
	mustPull(t, append(args, "--executable")...)
	wantFile(t, filepath.Join(out, "bazel-bin/a"), "text", 0o755)

	for head, want := range map[string]bool{
		"\x7fELF":                          true,
		"#!":                               true,
		"\xfe\xed\xfa\xce....":             true,
		"\xfe\xed\xfa\xcf....":             true,
		"\xce\xfa\xed\xfe....":             true,
		"\xcf\xfa\xed\xfe....":             true,
		"\xca\xfe\xba\xbe\x00\x00\x00\x02": true,
		"\xca\xfe\xba\xbe\x00\x00\x00\x41": false, // Java 21 class
		"\x7fEL":                           false,
		"":                                 false,
	} {
		if got := isExecutable([]byte(head)); got != want {
			t.Errorf("isExecutable(%q) = %v", head, got)
		}
	}
}

func TestCorruptBlob(t *testing.T) {
	good := strings.Repeat("good", 1000)
	for name, bad := range map[string]string{
		"digest": strings.Repeat("evil", 1000),
		"short":  good[1:],
		"long":   good + "x",
	} {
		for _, zstdFlag := range []string{"--zstd=false", "--zstd"} {
			cas := startCAS(t)
			uri := cas.put(good)
			cas.putAs(fmt.Sprintf("%s/%d", hashOf(good), len(good)), bad)
			bep := writeBEP(t, completed("//a", binFile("a/a", uri)))
			out := t.TempDir()
			args := []string{"--bep", bep, "--out-dir", out, "--cas", "grpc://" + cas.addr, zstdFlag}
			wantFailure(t, exitFailure, "in the BEP file", args...)
			if files := localFiles(t, out); len(files) != 0 {
				t.Errorf("%s: left %q", name, files)
			}

			// An old file stays as it is.
			old := filepath.Join(out, "bazel-bin/a/a")
			if err := os.WriteFile(old, []byte("old"), 0o644); err != nil {
				t.Fatal(err)
			}
			wantFailure(t, exitFailure, "in the BEP file", args...)
			wantFile(t, old, "old", 0o644)
			if files := localFiles(t, out); len(files) != 1 {
				t.Errorf("%s: left %q", name, files)
			}
		}
	}
}

func TestZstd(t *testing.T) {
	cas := startCAS(t)
	content := strings.Repeat("compress me ", 10_000)
	uri := cas.put(content)
	compressed := strings.Replace(uri, "/blobs/", "/compressed-blobs/zstd/", 1)
	for name, args := range map[string][]string{
		"flag": {"--bep", writeBEP(t, completed("//a", binFile("a", uri))), "--zstd"},
		"URI":  {"--bep", writeBEP(t, completed("//a", binFile("a", compressed)))},
	} {
		out := t.TempDir()
		mustPull(t, append(args, "--out-dir", out, "--cas", "grpc://"+cas.addr)...)
		wantFile(t, filepath.Join(out, "bazel-bin/a"), content, 0o644)
		reads, sent := cas.traffic()
		if want := fmt.Sprintf("main/compressed-blobs/zstd/%s/%d", hashOf(content), len(content)); !slices.Equal(reads, []string{want}) {
			t.Errorf("%s: reads %q, want %q", name, reads, want)
		}
		if sent == 0 || sent > len(content)/10 {
			t.Errorf("%s: sent %d bytes", name, sent)
		}
	}

	// A small response must not fill the disk.
	small := cas.put("small")
	cas.putAs(hashOf("small")+"/5", "small"+strings.Repeat("\x00", 64<<20))
	out := t.TempDir()
	wantFailure(t, exitFailure, "longer than the 5 bytes",
		"--bep", writeBEP(t, completed("//a", binFile("a", small))), "--zstd", "--out-dir", out, "--cas", "grpc://"+cas.addr)
	if files := localFiles(t, out); len(files) != 0 {
		t.Errorf("left %q", files)
	}
}

func TestParallelDownloads(t *testing.T) {
	cas := startCAS(t)
	var files []string
	for i := range 30 {
		files = append(files, binFile(fmt.Sprintf("dir%d/f%d", i%3, i), cas.put(strconv.Itoa(i))))
	}
	cas.fail = func(string, metadata.MD) error { time.Sleep(5 * time.Millisecond); return nil }
	out := t.TempDir()
	mustPull(t, "--bep", writeBEP(t, completed("//a", strings.Join(files, ","))), "--out-dir", out, "--cas", "grpc://"+cas.addr, "--concurrency=3")
	if got := localFiles(t, out); len(got) != 30 {
		t.Errorf("%d files: %q", len(got), got)
	}
	if cas.peak > 3 {
		t.Errorf("%d downloads at the same time", cas.peak)
	}
}

func TestInstanceHeadersAndRedaction(t *testing.T) {
	cas := startCAS(t)
	bep := writeBEP(t, completed("//a", binFile("a", cas.put("a"))))
	args := []string{"--bep", bep, "--cas", "grpc://" + cas.addr, "--header", "Authorization=Bearer s3cret=="}
	mustPull(t, append(args, "--out-dir", t.TempDir(), "--instance=other/name")...)
	if reads, _ := cas.traffic(); len(reads) != 1 || !strings.HasPrefix(reads[0], "other/name/blobs/") {
		t.Errorf("reads %q", reads)
	}
	if got := cas.headers.Get("authorization"); !slices.Equal(got, []string{"Bearer s3cret=="}) {
		t.Errorf("authorization is %q", got)
	}
	mustPull(t, append(args, "--out-dir", t.TempDir(), "--instance=")...)
	if reads, _ := cas.traffic(); len(reads) != 1 || !strings.HasPrefix(reads[0], "blobs/") {
		t.Errorf("reads %q", reads)
	}

	cas.fail = func(_ string, md metadata.MD) error {
		auth := md.Get("authorization")[0]
		return status.Errorf(codes.PermissionDenied, "refused %s and %s\x1b[2J", auth, strings.TrimPrefix(auth, "Bearer "))
	}
	stderr := wantFailure(t, exitFailure, "refused [redacted] and [redacted]", append(args, "--out-dir", t.TempDir())...)
	if strings.Contains(stderr, "s3cret") || strings.Contains(stderr, "\x1b") {
		t.Errorf("output: %q", stderr)
	}
}

func TestTimeout(t *testing.T) {
	cas := startCAS(t)
	bep := writeBEP(t, completed("//a", binFile("a", cas.put("a"))))
	done := make(chan struct{})
	defer close(done)
	cas.fail = func(string, metadata.MD) error { <-done; return nil }
	wantFailure(t, exitTimeout, "timed out after 100ms", "--bep", bep, "--out-dir", t.TempDir(), "--cas", "grpc://"+cas.addr, "--timeout=100ms")
}

// newCertificate returns a server certificate for 127.0.0.1 and the file of its CA.
func newCertificate(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(name, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, name
}

func TestTLS(t *testing.T) {
	cert, ca := newCertificate(t)
	cas := startCAS(t, grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	bep := writeBEP(t, completed("//a", binFile("a", cas.put("a"))))
	for name, args := range map[string][]string{
		"grpcs":     {"--cas=grpcs://" + cas.addr},
		"no scheme": {"--cas=" + cas.addr},
		"URI host":  nil,
	} {
		out := t.TempDir()
		code, stderr := casPull(t, append(args, "--bep", bep, "--out-dir", out, "--ca-cert", ca)...)
		if code != 0 {
			t.Errorf("%s: %s", name, stderr)
			continue
		}
		wantFile(t, filepath.Join(out, "bazel-bin/a"), "a", 0o644)
	}
	wantFailure(t, exitFailure, "certificate", "--bep", bep, "--out-dir", t.TempDir(), "--cas=grpcs://"+cas.addr)

	plain := startCAS(t)
	bep = writeBEP(t, completed("//a", binFile("a", plain.put("a"))))
	wantFailure(t, exitFailure, "--cas=grpc://"+plain.addr, "--bep", bep, "--out-dir", t.TempDir())
}

func TestParseEndpoint(t *testing.T) {
	for s, want := range map[string]endpoint{
		"grpc://h:1":     {"h:1", false, true},
		"grpc://h":       {"h:80", false, true},
		"grpcs://h/":     {"h:443", true, true},
		"h:1":            {"h:1", true, false},
		"grpc://[::1]:1": {"[::1]:1", false, true},
		"::1":            {"[::1]:443", true, false},
		"http://h":       {},
		"unix:/x":        {},
		"grpc://":        {},
		"grpc://h/x":     {},
		"grpc://u:p@h:1": {},
		"h:x":            {},
		"h:1:2":          {},
		"grpc://h:1?a=b": {},
		"grpc:///h":      {},
		"grpc://h:99999": {},
	} {
		got, err := parseEndpoint(s)
		if want == (endpoint{}) {
			if err == nil {
				t.Errorf("%s: got %+v, want an error", s, got)
			}
		} else if err != nil || got != want {
			t.Errorf("%s: got %+v (%v), want %+v", s, got, err, want)
		}
	}
}

func TestUsageErrors(t *testing.T) {
	t.Setenv("BAZEL_CAS_ENDPOINT", "")
	for _, tc := range []struct {
		args []string
		text string
	}{
		{nil, "--bep is required"},
		{[]string{"--bep=x", "s3cret"}, "unexpected arguments"},
		{[]string{"--bep=x", "--concurrency=0"}, "--concurrency"},
		{[]string{"--bep=x", "--timeout=0s"}, "--timeout"},
		{[]string{"--bep=x", "--target=app"}, "--target"},
		{[]string{"--bep=x", "--remote-workspace=ws"}, "--remote-workspace"},
		{[]string{"--bep=x", "--session=a/b"}, "--session"},
		{[]string{"--bep=x", "--cas=http://x"}, "invalid CAS endpoint"},
		{[]string{"--bep=x", "--header=a=s3cret"}, "--header needs --cas"},
		{[]string{"--bep=x", "--cas=h:1", "--header=s3cret"}, "want KEY=VALUE"},
		{[]string{"--bep=x", "--cas=h:1", "--header=a=s3cret\n"}, "not printable"},
		{[]string{"--bep=x", "--cas=grpc://h:1", "--ca-cert=x"}, "--ca-cert needs"},
		{[]string{"--bep=x", "--ca-cert=/does/not/exist"}, "--ca-cert"},
	} {
		if stderr := wantFailure(t, exitUsage, tc.text, tc.args...); strings.Contains(stderr, "s3cret") {
			t.Errorf("%q shows a secret: %s", tc.args, stderr)
		}
	}
	if code := run(context.Background(), []string{"--help"}, &bytes.Buffer{}); code != 0 {
		t.Errorf("--help exits with %d", code)
	}
	wantFailure(t, exitFailure, "no such file", "--bep=/does/not/exist")
}
