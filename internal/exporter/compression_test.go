// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

func TestParseCompression(t *testing.T) {
	tests := []struct {
		raw     string
		want    Compression
		wantErr bool
	}{
		{raw: "", want: CompressionGzip}, // default
		{raw: "gzip", want: CompressionGzip},
		{raw: " GZIP ", want: CompressionGzip},
		{raw: "none", want: CompressionNone},
		{raw: "None", want: CompressionNone},
		{raw: "zstd", wantErr: true},
		{raw: "true", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			got, err := ParseCompression(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("got %q, want an error", got)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("got %q %v, want %q", got, err, tt.want)
			}
		})
	}
}

// TestHTTPExporterCompression checks the request body and Content-Encoding
// header for each setting, and that the server can decode the request.
func TestHTTPExporterCompression(t *testing.T) {
	tests := []struct {
		name         string
		opts         []Option
		wantEncoding string
	}{
		{name: "gzip", opts: []Option{WithCompression(CompressionGzip)}, wantEncoding: "gzip"},
		{name: "none", opts: []Option{WithCompression(CompressionNone)}},
		{name: "default without option is gzip", opts: nil, wantEncoding: "gzip"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var encoding string
			var records int
			var decodeErr error
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				encoding = r.Header.Get("Content-Encoding")
				var body io.Reader = r.Body
				if encoding == "gzip" {
					zr, err := gzip.NewReader(r.Body)
					if err != nil {
						decodeErr = err
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					body = zr
				}
				data, err := io.ReadAll(body)
				if err != nil {
					decodeErr = err
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				req := plogotlp.NewExportRequest()
				if err := req.UnmarshalProto(data); err != nil {
					decodeErr = err
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				records = req.Logs().LogRecordCount()
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler), tt.opts...)
			defer func() { _ = exp.Shutdown(context.Background()) }()
			if err := exp.Export(context.Background(), oneLogPayload()); err != nil {
				t.Fatalf("Export: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			if decodeErr != nil {
				t.Fatalf("server could not decode the request: %v", decodeErr)
			}
			if encoding != tt.wantEncoding {
				t.Fatalf("Content-Encoding = %q, want %q", encoding, tt.wantEncoding)
			}
			if records != 1 {
				t.Fatalf("server got %d log records, want 1", records)
			}
		})
	}
}

// compressionRecorder is a gRPC server stats handler that records the
// compression of incoming requests.
type compressionRecorder struct {
	mu   sync.Mutex
	seen []string
}

func (c *compressionRecorder) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (c *compressionRecorder) HandleRPC(_ context.Context, s stats.RPCStats) {
	if h, ok := s.(*stats.InHeader); ok {
		c.mu.Lock()
		c.seen = append(c.seen, h.Compression)
		c.mu.Unlock()
	}
}

func (c *compressionRecorder) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (c *compressionRecorder) HandleConn(context.Context, stats.ConnStats) {}

func TestGRPCExporterCompression(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
		want string
	}{
		{name: "gzip", opts: []Option{WithCompression(CompressionGzip)}, want: "gzip"},
		{name: "none", opts: []Option{WithCompression(CompressionNone)}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &compressionRecorder{}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			s := grpc.NewServer(grpc.StatsHandler(rec))
			plogotlp.RegisterGRPCServer(s, &fakeOTLPServer{})
			go func() { _ = s.Serve(lis) }()
			t.Cleanup(s.Stop)

			exp, err := NewGRPC(lis.Addr().String(), 5*time.Second, nil, noop.NewMeterProvider(), slog.New(slog.DiscardHandler), tt.opts...)
			if err != nil {
				t.Fatalf("NewGRPC: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
			if err := exp.Export(context.Background(), oneLogPayload()); err != nil {
				t.Fatalf("Export: %v", err)
			}

			rec.mu.Lock()
			defer rec.mu.Unlock()
			if len(rec.seen) != 1 || rec.seen[0] != tt.want {
				t.Fatalf("server saw compression %q, want [%q]", rec.seen, tt.want)
			}
		})
	}
}

// encodingRecorder is an OTLP/HTTP test server that records each request's
// Content-Encoding and answers 415 to gzip when rejectGzip is set.
func encodingRecorder(t *testing.T, rejectGzip bool) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		enc := r.Header.Get("Content-Encoding")
		mu.Lock()
		seen = append(seen, enc)
		mu.Unlock()
		if rejectGzip && enc == "gzip" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

// TestHTTPExporterFallsBackWhenGzipUnsupported checks that a 415 to a gzip
// request switches the exporter to uncompressed for good: the batch is sent
// again at once without compression, and later batches are not compressed.
func TestHTTPExporterFallsBackWhenGzipUnsupported(t *testing.T) {
	srv, seen := encodingRecorder(t, true)
	var logBuf syncBuffer
	exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil,
		slog.New(slog.NewTextHandler(&logBuf, nil)), WithCompression(CompressionGzip))
	defer func() { _ = exp.Shutdown(context.Background()) }()

	for i := range 2 {
		if err := exp.Export(context.Background(), oneLogPayload()); err != nil {
			t.Fatalf("Export %d: %v", i, err)
		}
	}
	if got, want := seen(), []string{"gzip", "", ""}; !slices.Equal(got, want) {
		t.Fatalf("Content-Encoding per request = %q, want %q", got, want)
	}
	if n := strings.Count(logBuf.String(), "level=WARN"); n != 1 {
		t.Fatalf("got %d WARN lines, want 1:\n%s", n, logBuf.String())
	}
}

// TestHTTPExporterHeadersCannotOverrideEncoding checks that otlp_http_headers
// cannot mislabel the body: Content-Type and Content-Encoding always match
// what is sent.
func TestHTTPExporterHeadersCannotOverrideEncoding(t *testing.T) {
	tests := []struct {
		name        string
		compression Compression
		userValue   string
		want        string
	}{
		{name: "gzip body, user says identity", compression: CompressionGzip, userValue: "identity", want: "gzip"},
		{name: "plain body, user says gzip", compression: CompressionNone, userValue: "gzip", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, seen := encodingRecorder(t, false)
			headers := http.Header{"Content-Encoding": {tt.userValue}, "X-Tenant": {"acme"}}
			exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), headers,
				slog.New(slog.DiscardHandler), WithCompression(tt.compression))
			defer func() { _ = exp.Shutdown(context.Background()) }()
			if err := exp.Export(context.Background(), oneLogPayload()); err != nil {
				t.Fatalf("Export: %v", err)
			}
			if got := seen(); len(got) != 1 || got[0] != tt.want {
				t.Fatalf("Content-Encoding = %q, want %q", got, tt.want)
			}
		})
	}
}

// scriptedOTLPServer returns errs[i] from call i, then success.
type scriptedOTLPServer struct {
	plogotlp.UnimplementedGRPCServer
	mu    sync.Mutex
	errs  []error
	calls int
}

func (s *scriptedOTLPServer) Export(context.Context, plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.calls
	s.calls++
	if n < len(s.errs) {
		return plogotlp.NewExportResponse(), s.errs[n]
	}
	return plogotlp.NewExportResponse(), nil
}

// TestGRPCExporterFallsBackWhenGzipUnsupported checks the gRPC counterpart of
// the 415 fallback: grpc-go answers Unimplemented "Decompressor is not
// installed" when the server has no gzip codec. The exporter then switches to
// uncompressed for good and resends at once.
func TestGRPCExporterFallsBackWhenGzipUnsupported(t *testing.T) {
	rec := &compressionRecorder{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := grpc.NewServer(grpc.StatsHandler(rec))
	plogotlp.RegisterGRPCServer(s, &scriptedOTLPServer{errs: []error{
		status.Error(codes.Unimplemented, `grpc: Decompressor is not installed for grpc-encoding "gzip"`),
	}})
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	var logBuf syncBuffer
	exp, err := NewGRPC(lis.Addr().String(), 5*time.Second, nil, noop.NewMeterProvider(),
		slog.New(slog.NewTextHandler(&logBuf, nil)), WithCompression(CompressionGzip))
	if err != nil {
		t.Fatalf("NewGRPC: %v", err)
	}
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	for i := range 2 {
		if err := exp.Export(context.Background(), oneLogPayload()); err != nil {
			t.Fatalf("Export %d: %v", i, err)
		}
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if want := []string{"gzip", "", ""}; !slices.Equal(rec.seen, want) {
		t.Fatalf("server saw compression %q, want %q", rec.seen, want)
	}
	if n := strings.Count(logBuf.String(), "level=WARN"); n != 1 {
		t.Fatalf("got %d WARN lines, want 1:\n%s", n, logBuf.String())
	}
}

// TestGRPCExporterKeepsGzipOnOtherUnimplemented checks that only the
// decompressor error triggers the fallback.
func TestGRPCExporterKeepsGzipOnOtherUnimplemented(t *testing.T) {
	addr := startFakeGRPC(t, status.Error(codes.Unimplemented, "unknown service"))
	exp, err := NewGRPC(addr, 5*time.Second, nil, noop.NewMeterProvider(), slog.New(slog.DiscardHandler), WithCompression(CompressionGzip))
	if err != nil {
		t.Fatalf("NewGRPC: %v", err)
	}
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
	if err := exp.Export(context.Background(), oneLogPayload()); err == nil {
		t.Fatal("want the Unimplemented error")
	}
	if !exp.(*grpcExporter).gzipOn() {
		t.Fatal("gzip was turned off by an unrelated Unimplemented error")
	}
}

// syncBuffer is a bytes.Buffer that is safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// recordingOTLPServer records the log record count of each request and can
// answer with a partial success.
type recordingOTLPServer struct {
	plogotlp.UnimplementedGRPCServer
	mu       sync.Mutex
	records  []int
	rejected int64
}

func (s *recordingOTLPServer) Export(_ context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, req.Logs().LogRecordCount())
	resp := plogotlp.NewExportResponse()
	if s.rejected > 0 {
		resp.PartialSuccess().SetRejectedLogRecords(s.rejected)
		resp.PartialSuccess().SetErrorMessage("some records rejected")
	}
	return resp, nil
}

func startGRPCServer(t *testing.T, srv plogotlp.GRPCServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := grpc.NewServer()
	plogotlp.RegisterGRPCServer(s, srv)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return lis.Addr().String()
}

// TestGRPCExporterSendsStoredBytes checks that the raw codec delivers the
// stored payload to a standard OTLP server (which decodes it with its normal
// protobuf codec), with and without gzip, and that the response is still
// decoded for partial success.
func TestGRPCExporterSendsStoredBytes(t *testing.T) {
	for _, c := range []Compression{CompressionGzip, CompressionNone} {
		t.Run(string(c), func(t *testing.T) {
			srv := &recordingOTLPServer{rejected: 2}
			addr := startGRPCServer(t, srv)
			var logBuf syncBuffer
			exp, err := NewGRPC(addr, 5*time.Second, nil, noop.NewMeterProvider(),
				slog.New(slog.NewTextHandler(&logBuf, nil)), WithCompression(c))
			if err != nil {
				t.Fatalf("NewGRPC: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

			logs := oneLog()
			logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().AppendEmpty().Body().SetStr("y")
			if err := exp.Export(context.Background(), payloadOf(logs)); err != nil {
				t.Fatalf("Export: %v", err)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if len(srv.records) != 1 || srv.records[0] != 2 {
				t.Fatalf("server got record counts %v, want [2]", srv.records)
			}
			if !strings.Contains(logBuf.String(), "partial success") || !strings.Contains(logBuf.String(), "rejected_log_records=2") {
				t.Fatalf("partial success not reported: %s", logBuf.String())
			}
		})
	}
}

// TestGRPCExporterCorruptPayloadIsPermanent sends bytes that are not a
// protobuf message to a real grpc-go server. The server's codec rejects them
// with Internal "error unmarshalling request", which must be permanent: the
// consumer no longer decodes entries, so this is how a corrupt queue entry
// is detected. Retrying it would block the queue forever.
func TestGRPCExporterCorruptPayloadIsPermanent(t *testing.T) {
	addr := startGRPCServer(t, &recordingOTLPServer{})
	exp, err := NewGRPC(addr, 5*time.Second, nil, noop.NewMeterProvider(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewGRPC: %v", err)
	}
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	err = exp.Export(context.Background(), []byte{0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f}) // field 1 with an impossible length
	if err == nil {
		t.Fatal("want an error for a corrupt payload")
	}
	if !IsPermanent(err) {
		t.Fatalf("corrupt payload error is not permanent: %v", err)
	}
}

func TestStdoutExporterCorruptPayloadIsPermanent(t *testing.T) {
	if err := NewStdout().Export(context.Background(), []byte("not a protobuf")); !IsPermanent(err) {
		t.Fatalf("got %v, want a permanent error", err)
	}
}
