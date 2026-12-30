package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	readMethod = "/google.bytestream.ByteStream/Read"

	// Servers choose the size of a message. The default limit of gRPC is 4 MiB, which some reach with 4 MiB of data.
	maxMessageBytes = 16 << 20
	// The window of the highest level of common Go encoders. It limits the memory for one download.
	maxZstdWindow = 32 << 20
)

var (
	headerNameRe = regexp.MustCompile(`^[0-9a-z_.-]+$`)
	hostRe       = regexp.MustCompile(`^[0-9A-Za-z_.:-]+$`)
)

// readRequest is google.bytestream.ReadRequest without read_offset and read_limit, because 0 means the whole
// resource.
type readRequest struct{ resourceName string }

// readResponse is google.bytestream.ReadResponse.
type readResponse struct{ data []byte }

const (
	fieldResourceName protowire.Number = 1
	fieldData         protowire.Number = 10
)

// codec encodes the two messages, so that no generated code is necessary.
type codec struct{}

func (codec) Name() string { return "proto" }

func (codec) Marshal(v any) ([]byte, error) {
	req, ok := v.(*readRequest)
	if !ok {
		return nil, fmt.Errorf("cannot encode %T", v)
	}
	b := protowire.AppendTag(nil, fieldResourceName, protowire.BytesType)
	return protowire.AppendString(b, req.resourceName), nil
}

func (codec) Unmarshal(b []byte, v any) error {
	resp, ok := v.(*readResponse)
	if !ok {
		return fmt.Errorf("cannot decode %T", v)
	}
	resp.data = nil
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		if num == fieldData && typ == protowire.BytesType {
			resp.data, n = protowire.ConsumeBytes(b)
		} else {
			n = protowire.ConsumeFieldValue(num, typ, b)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
	}
	return nil
}

// endpoint is the address of a CAS.
type endpoint struct {
	address string // host:port
	tls     bool
	scheme  bool // the user gave a scheme
}

// parseEndpoint reads grpc://host[:port], grpcs://host[:port] or host[:port]. Like Bazel, it uses TLS without
// a scheme.
func parseEndpoint(s string) (endpoint, error) {
	e := endpoint{tls: true}
	host := s
	if scheme, rest, ok := strings.Cut(s, "://"); ok {
		switch scheme {
		case "grpc":
			e.tls = false
		case "grpcs":
		default:
			return e, fmt.Errorf("invalid CAS endpoint %q (want grpc://host:port or grpcs://host:port)", s)
		}
		e.scheme, host = true, strings.TrimSuffix(rest, "/")
	}
	name, port, err := net.SplitHostPort(host)
	if err != nil { // no port
		name = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
		if port = "80"; e.tls {
			port = "443"
		}
		if strings.Contains(name, ":") && net.ParseIP(name) == nil {
			name = ""
		}
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil || !hostRe.MatchString(name) {
		return e, fmt.Errorf("invalid CAS endpoint %q (want grpc://host:port or grpcs://host:port)", s)
	}
	e.address = net.JoinHostPort(name, port)
	return e, nil
}

// parseHeaders reads the KEY=VALUE pairs of --header. Its errors do not show values, which can be secret.
func parseHeaders(pairs []string) (metadata.MD, error) {
	md := metadata.MD{}
	for _, pair := range pairs {
		name, value, ok := strings.Cut(pair, "=")
		name = strings.ToLower(name)
		if !ok || !headerNameRe.MatchString(name) || strings.HasPrefix(name, "grpc-") {
			return nil, errors.New("invalid --header (want KEY=VALUE)")
		}
		if value == "" || strings.ContainsFunc(value, func(r rune) bool { return r < ' ' || r > '~' }) {
			return nil, fmt.Errorf("the value of --header %s is empty or not printable ASCII", name)
		}
		md.Append(name, value)
	}
	return md, nil
}

// newTLSConfig trusts only the CA bundle in caFile, or the system roots without one.
func newTLSConfig(caFile string) (*tls.Config, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile == "" {
		return config, nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("--ca-cert: %w", err)
	}
	config.RootCAs = x509.NewCertPool()
	if !config.RootCAs.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("--ca-cert: %s has no PEM certificate", caFile)
	}
	return config, nil
}

// casClient reads blobs with the ByteStream service of the Remote Execution API v2.
type casClient struct {
	endpoint *endpoint // nil for the host of each URI
	instance *string   // nil for the instance of each URI
	zstd     bool      // compress every download
	headers  metadata.MD
	tls      *tls.Config

	received atomic.Int64 // bytes of blob data on the wire

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func (c *casClient) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = nil
}

// dial returns the shared connection to one CAS.
func (c *casClient) dial(e endpoint) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn := c.conns[e.address]; conn != nil {
		return conn, nil
	}
	creds := insecure.NewCredentials()
	if e.tls {
		creds = credentials.NewTLS(c.tls)
	}
	conn, err := grpc.NewClient("dns:///"+e.address,
		grpc.WithTransportCredentials(creds),
		grpc.WithUserAgent("cas-pull"),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(codec{}), grpc.MaxCallRecvMsgSize(maxMessageBytes)))
	if err != nil {
		return nil, err
	}
	if c.conns == nil {
		c.conns = map[string]*grpc.ClientConn{}
	}
	c.conns[e.address] = conn
	return conn, nil
}

// resourceName returns the name of the blob for ByteStream.Read, and whether its data is compressed.
func (c *casClient) resourceName(b blob) (string, bool) {
	instance := strings.Trim(b.instance, "/")
	if c.instance != nil {
		instance = strings.Trim(*c.instance, "/")
	}
	compressed := c.zstd || b.zstd
	kind := "blobs"
	if compressed {
		kind = "compressed-blobs/zstd"
	}
	name := fmt.Sprintf("%s/%s/%d", kind, b.sha256, b.size)
	if instance != "" {
		name = instance + "/" + name
	}
	return name, compressed
}

// read calls use with the uncompressed content of the blob. The reader can return more bytes than the
// digest has, so use must limit and verify them.
func (c *casClient) read(ctx context.Context, b blob, use func(io.Reader) error) error {
	if b.size == 0 {
		return use(strings.NewReader("")) // a CAS does not have to store the empty blob
	}
	var e endpoint
	if c.endpoint != nil {
		e = *c.endpoint
	} else {
		var err error
		if e, err = parseEndpoint(b.host); err != nil {
			return err
		}
	}
	conn, err := c.dial(e)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(metadata.NewOutgoingContext(ctx, c.headers))
	defer cancel() // ends the stream if use stops early

	name, compressed := c.resourceName(b)
	describe := func(err error) error {
		if status.Code(err) == codes.Unavailable && !e.scheme {
			return fmt.Errorf("read %s from %s: %w (the connection uses TLS; for plaintext, set --cas=grpc://%s)", name, e.address, err, e.address)
		}
		return fmt.Errorf("read %s from %s: %w", name, e.address, err)
	}
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, readMethod)
	if err != nil {
		return describe(err)
	}
	// After a failed send, RecvMsg returns the status of the server.
	if err := stream.SendMsg(&readRequest{name}); err != nil && err != io.EOF {
		return describe(err)
	}
	if err := stream.CloseSend(); err != nil {
		return describe(err)
	}
	var content io.Reader = &streamReader{stream: stream, received: &c.received, describe: describe}
	if compressed {
		dec, err := zstd.NewReader(content, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(maxZstdWindow))
		if err != nil {
			return err
		}
		defer dec.Close()
		content = dec
	}
	return use(content)
}

// streamReader joins the data of the response messages.
type streamReader struct {
	stream   grpc.ClientStream
	received *atomic.Int64
	describe func(error) error
	data     []byte
	err      error
}

func (r *streamReader) Read(p []byte) (int, error) {
	for len(r.data) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		var resp readResponse
		if err := r.stream.RecvMsg(&resp); err == io.EOF {
			r.err = io.EOF
		} else if err != nil {
			r.err = r.describe(err)
		}
		r.data = resp.data
		r.received.Add(int64(len(resp.data)))
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// isNotFound reports whether the CAS does not have the blob.
func isNotFound(err error) bool { return status.Code(err) == codes.NotFound }
