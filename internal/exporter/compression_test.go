// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"compress/gzip"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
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
		{name: "default without option", opts: nil},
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
			if err := exp.Export(context.Background(), oneLog()); err != nil {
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
			if err := exp.Export(context.Background(), oneLog()); err != nil {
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
