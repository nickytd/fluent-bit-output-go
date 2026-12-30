// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"strings"
	"sync"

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
)

// ParseCompression parses the "compression" config value. An empty value
// selects gzip, the default. The value is case-insensitive.
func ParseCompression(raw string) (Compression, error) {
	switch c := Compression(strings.ToLower(strings.TrimSpace(raw))); c {
	case "":
		return CompressionGzip, nil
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

// WithCompression sets how requests are compressed. Without it, requests are
// sent uncompressed.
func WithCompression(c Compression) Option {
	return func(o *options) { o.compression = c }
}

func applyOptions(opts []Option) options {
	o := options{compression: CompressionNone}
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
	zw, ok := gzipWriters.Get().(*gzip.Writer)
	if !ok {
		zw = gzip.NewWriter(nil)
	}
	defer gzipWriters.Put(zw)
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
