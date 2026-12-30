// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"context"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// metricsRoundTripper wraps an http.RoundTripper and records per-request
// counters and a latency histogram via the OTel metric API.
type metricsRoundTripper struct {
	inner    http.RoundTripper
	requests metric.Int64Counter
	bytes    metric.Int64Counter
	duration metric.Float64Histogram
}

func newMetricsRoundTripper(inner http.RoundTripper, mp metric.MeterProvider) http.RoundTripper {
	meter := mp.Meter("flbgoout/http")

	requests, _ := meter.Int64Counter(
		"flbgoout.http.requests",
		metric.WithDescription("Total OTLP/HTTP export requests by status."),
		metric.WithUnit("{request}"),
	)
	bytes, _ := meter.Int64Counter(
		"flbgoout.http.bytes_sent",
		metric.WithDescription("Total bytes sent in OTLP/HTTP request bodies."),
		metric.WithUnit("By"),
	)
	duration, _ := meter.Float64Histogram(
		"flbgoout.http.duration",
		metric.WithDescription("OTLP/HTTP export request duration."),
		metric.WithUnit("s"),
	)
	return &metricsRoundTripper{
		inner:    inner,
		requests: requests,
		bytes:    bytes,
		duration: duration,
	}
}

// newRejectedCounter creates the counter for OTLP records the backend rejected
// via a partial success response. It is shared by the HTTP and gRPC exporters,
// which distinguish their contributions via a "transport" attribute.
func newRejectedCounter(mp metric.MeterProvider) metric.Int64Counter {
	c, _ := mp.Meter("flbgoout/exporter").Int64Counter(
		"flbgoout.export.rejected_log_records",
		metric.WithDescription("Total log records rejected by the backend via OTLP partial success."),
		metric.WithUnit("{record}"),
	)
	return c
}

// CloseIdleConnections forwards to the wrapped transport. Without it,
// http.Client.CloseIdleConnections (called from Shutdown) would not reach
// the transport, and an old exporter's keep-alive connections would stay
// open after a hot reload.
func (rt *metricsRoundTripper) CloseIdleConnections() {
	if c, ok := rt.inner.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func (rt *metricsRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()

	if req.ContentLength > 0 {
		rt.bytes.Add(req.Context(), req.ContentLength)
	}

	resp, err := rt.inner.RoundTrip(req)

	// Use context.Background() for all post-RoundTrip recording: req.Context()
	// may be cancelled by the time RoundTrip returns (e.g. on timeout), which
	// would cause the OTel SDK to silently drop the observation.
	ctx := context.Background()
	elapsed := time.Since(start).Seconds()
	rt.duration.Record(ctx, elapsed)

	status := "success"
	if err != nil || (resp != nil && resp.StatusCode != http.StatusOK) {
		status = "failure"
	}
	rt.requests.Add(ctx, 1, metric.WithAttributes(
		attribute.String("status", status),
	))
	return resp, err
}
