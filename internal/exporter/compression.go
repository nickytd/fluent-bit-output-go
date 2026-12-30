// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	// Register the gzip compressor with grpc-go for grpc.UseCompressor.
	grpcgzip "google.golang.org/grpc/encoding/gzip"
)

// Compression selects how export requests are compressed.
type Compression string

const (
	// CompressionNone sends requests uncompressed.
	CompressionNone Compression = "none"
	// CompressionGzip gzips requests. The OTLP spec requires every server to
	// accept gzip on both transports.
	CompressionGzip Compression = "gzip"

	// DefaultCompression is used when the config key is empty and when no
	// WithCompression option is given.
	DefaultCompression = CompressionGzip
)

// ParseCompression parses the "compression" config value. An empty value
// selects DefaultCompression. The value is case-insensitive.
func ParseCompression(raw string) (Compression, error) {
	switch c := Compression(strings.ToLower(strings.TrimSpace(raw))); c {
	case "":
		return DefaultCompression, nil
	case CompressionNone, CompressionGzip:
		return c, nil
	default:
		return "", fmt.Errorf("invalid compression %q: want %q or %q", raw, CompressionGzip, CompressionNone)
	}
}

// Option configures an exporter.
type Option func(*options)

type options struct {
	compression Compression
}

// WithCompression sets how requests are compressed. Without it,
// DefaultCompression is used.
func WithCompression(c Compression) Option {
	return func(o *options) { o.compression = c }
}

func applyOptions(opts []Option) options {
	o := options{compression: DefaultCompression}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// gzipWriters reuses gzip writers: each one holds about 800 KB of buffers.
var gzipWriters = sync.Pool{New: func() any { return gzip.NewWriter(nil) }}

// gzipBytes returns data gzipped.
func gzipBytes(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	buf.Grow(len(data) / 4) // log payloads typically compress better than 4x
	zw := gzipWriters.Get().(*gzip.Writer)
	defer func() {
		zw.Reset(io.Discard) // do not keep buf alive in the pool
		gzipWriters.Put(zw)
	}()
	zw.Reset(&buf)
	if _, err := zw.Write(data); err != nil {
		return nil, fmt.Errorf("gzip: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("gzip: %w", err)
	}
	return buf.Bytes(), nil
}

// grpcCompressorName is the grpc-go name of the gzip compressor.
const grpcCompressorName = grpcgzip.Name

// gzipSwitch tracks whether an exporter still compresses. It starts on when
// gzip is configured and turns off for good, with one warning, when the
// backend shows that it cannot decode gzip. The OTLP spec requires gzip
// support, but some backends and gateways lack it, and without the fallback
// a gzip default would stop delivery to them after an upgrade.
type gzipSwitch struct {
	on        atomic.Bool
	logger    *slog.Logger
	transport string
}

func newGzipSwitch(c Compression, logger *slog.Logger, transport string) *gzipSwitch {
	g := &gzipSwitch{logger: logger, transport: transport}
	g.on.Store(c == CompressionGzip)
	return g
}

func (g *gzipSwitch) enabled() bool { return g.on.Load() }

// disable turns gzip off. It logs only the first time.
func (g *gzipSwitch) disable(reason string) {
	if g.on.CompareAndSwap(true, false) && g.logger != nil {
		g.logger.Warn("otlp "+g.transport+": backend does not accept gzip; sending uncompressed from now on (set compression: none to silence this)",
			"reason", reason)
	}
}
