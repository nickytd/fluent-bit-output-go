// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package decode

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics counts the records and chunks that Chunk could not decode. Create
// it once against the process-wide MeterProvider. A nil *Metrics is valid
// and records nothing.
type Metrics struct {
	skipped metric.Int64Counter
	corrupt metric.Int64Counter
}

// NewMetrics creates the decode counters. Instruments that cannot be created
// are left out; Record skips them.
func NewMetrics(mp metric.MeterProvider) *Metrics {
	meter := mp.Meter("flbgoout/plugin")
	skipped, err := meter.Int64Counter(
		"flbgoout.plugin.skipped_records",
		metric.WithDescription("Total malformed log records that could not be decoded and were dropped, by reason."),
		metric.WithUnit("{record}"),
	)
	if err != nil {
		skipped = nil
	}
	corrupt, err := meter.Int64Counter(
		"flbgoout.plugin.corrupt_chunks",
		metric.WithDescription("Total chunks with corrupt or truncated bytes. The rest of such a chunk is dropped."),
		metric.WithUnit("{chunk}"),
	)
	if err != nil {
		corrupt = nil
	}
	return &Metrics{skipped: skipped, corrupt: corrupt}
}

// Record adds the drops in res for one plugin instance.
func (m *Metrics) Record(ctx context.Context, instance string, res Result) {
	if m == nil {
		return
	}
	inst := attribute.String("instance", instance)
	if m.skipped != nil {
		for reason, n := range res.Skipped {
			m.skipped.Add(ctx, int64(n), metric.WithAttributes(inst, attribute.String("reason", reason)))
		}
	}
	if m.corrupt != nil && res.UndecodedBytes > 0 {
		m.corrupt.Add(ctx, 1, metric.WithAttributes(inst))
	}
}
