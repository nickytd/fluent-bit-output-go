// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package decode

import (
	"context"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fluent/fluent-bit-go/output"
	"github.com/ugorji/go/codec"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/nickytd/fluent-bit-output-go/internal/convert"
)

// enc msgpack-encodes v.
func enc(t *testing.T, v any) []byte {
	t.Helper()
	var b []byte
	if err := codec.NewEncoderBytes(&b, new(codec.MsgpackHandle)).Encode(v); err != nil {
		t.Fatalf("encode: %v", err)
	}
	return b
}

// eventTime encodes a Fluent Bit EventTime: msgpack fixext8, type 0,
// big-endian uint32 seconds and uint32 nanoseconds.
func eventTime(sec, nsec uint32) []byte {
	b := []byte{0xd7, 0x00, 0, 0, 0, 0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[2:], sec)
	binary.BigEndian.PutUint32(b[6:], nsec)
	return b
}

// v2Record encodes a Fluent Bit v2 record: [[ts, metadata], body]. ts and
// body are already encoded.
func v2Record(t *testing.T, ts, body []byte) []byte {
	t.Helper()
	b := []byte{0x92, 0x92}
	b = append(b, ts...)
	b = append(b, enc(t, map[string]any{})...)
	return append(b, body...)
}

// legacyRecord encodes a v1 record: [ts, body].
func legacyRecord(ts, body []byte) []byte {
	b := []byte{0x92}
	b = append(b, ts...)
	return append(b, body...)
}

func logBody(t *testing.T, s string) []byte {
	t.Helper()
	return enc(t, map[string]any{"log": s})
}

func good(t *testing.T, s string) []byte {
	t.Helper()
	return v2Record(t, eventTime(1700000000, 0), logBody(t, s))
}

func groupStartRec(t *testing.T, service string) []byte {
	t.Helper()
	body := enc(t, map[string]any{
		"resource": map[string]any{"attributes": map[string]any{"service.name": service}},
	})
	return v2Record(t, eventTime(groupStartSec, 0), body)
}

func groupEndRec(t *testing.T) []byte {
	t.Helper()
	return v2Record(t, eventTime(groupEndSec, 0), enc(t, map[string]any{}))
}

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// bodies returns the "log" field of each decoded record, skipping markers.
func bodies(res Result) []string {
	var out []string
	for _, r := range res.Records {
		if v, ok := r.Record["log"].(string); ok {
			out = append(out, v)
		}
	}
	return out
}

func TestChunkDecodesTimestampFormats(t *testing.T) {
	tests := []struct {
		name    string
		rec     func(t *testing.T) []byte
		wantSec int64
	}{
		{name: "v2 EventTime", rec: func(t *testing.T) []byte { return good(t, "x") }, wantSec: 1700000000},
		{name: "legacy EventTime", rec: func(t *testing.T) []byte { return legacyRecord(eventTime(1700000001, 5), logBody(t, "x")) }, wantSec: 1700000001},
		{name: "legacy uint32", rec: func(t *testing.T) []byte { return legacyRecord([]byte{0xce, 0x65, 0x53, 0xf1, 0x02}, logBody(t, "x")) }, wantSec: 0x6553f102},
		{name: "legacy int64", rec: func(t *testing.T) []byte { return legacyRecord(enc(t, int64(1700000003)), logBody(t, "x")) }, wantSec: 1700000003},
		{name: "legacy positive fixint", rec: func(t *testing.T) []byte { return legacyRecord([]byte{0x07}, logBody(t, "x")) }, wantSec: 7},
		{name: "legacy float", rec: func(t *testing.T) []byte { return legacyRecord(enc(t, 1700000004.5), logBody(t, "x")) }, wantSec: 1700000004},
		{name: "v2 header without metadata", rec: func(t *testing.T) []byte {
			return concat([]byte{0x92, 0x91}, eventTime(1700000005, 0), logBody(t, "x"))
		}, wantSec: 1700000005},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := Chunk(tt.rec(t))
			if res.SkippedTotal() != 0 || res.UndecodedBytes != 0 {
				t.Fatalf("unexpected skips %v / undecoded %d", res.Skipped, res.UndecodedBytes)
			}
			if len(res.Records) != 1 {
				t.Fatalf("got %d records, want 1", len(res.Records))
			}
			var gotSec int64
			switch ts := res.Records[0].Timestamp.(type) {
			case output.FLBTime:
				gotSec = ts.Unix()
			case uint64:
				gotSec = int64(ts) //nolint:gosec // test values fit in int64
			default:
				t.Fatalf("timestamp has type %T, want output.FLBTime or uint64 (the types convert understands)", ts)
			}
			if gotSec != tt.wantSec {
				t.Fatalf("got %d s, want %d s", gotSec, tt.wantSec)
			}
		})
	}
}

func TestChunkFloatTimestampKeepsFraction(t *testing.T) {
	res := Chunk(legacyRecord(enc(t, 1700000004.25), logBody(t, "x")))
	ts, ok := res.Records[0].Timestamp.(output.FLBTime)
	if !ok {
		t.Fatalf("float timestamp has type %T, want output.FLBTime", res.Records[0].Timestamp)
	}
	if want := time.Unix(1700000004, 250_000_000); !ts.Equal(want) {
		t.Fatalf("got %v, want %v", ts.Time, want)
	}
}

func TestChunkSkipsMalformedRecords(t *testing.T) {
	tests := []struct {
		name   string
		bad    func(t *testing.T) []byte
		reason string
	}{
		{name: "array of wrong length", bad: func(t *testing.T) []byte { return enc(t, []any{1, 2, 3}) }, reason: ReasonInvalidRecord},
		{name: "two-key map", bad: func(t *testing.T) []byte { return enc(t, map[string]any{"a": 1, "b": 2}) }, reason: ReasonInvalidRecord},
		{name: "top-level int", bad: func(t *testing.T) []byte { return enc(t, 42) }, reason: ReasonInvalidRecord},
		{name: "top-level nil", bad: func(t *testing.T) []byte { return []byte{0xc0} }, reason: ReasonInvalidRecord},
		{name: "empty v2 header", bad: func(t *testing.T) []byte { return concat([]byte{0x92, 0x90}, logBody(t, "bad")) }, reason: ReasonInvalidTimestamp},
		{name: "string timestamp", bad: func(t *testing.T) []byte { return legacyRecord(enc(t, "ts"), logBody(t, "bad")) }, reason: ReasonInvalidTimestamp},
		{name: "negative timestamp", bad: func(t *testing.T) []byte { return legacyRecord(enc(t, int64(-5)), logBody(t, "bad")) }, reason: ReasonInvalidTimestamp},
		{name: "body not a map", bad: func(t *testing.T) []byte { return v2Record(t, eventTime(1, 0), enc(t, "body")) }, reason: ReasonBodyNotMap},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := Chunk(concat(good(t, "a"), tt.bad(t), good(t, "b")))

			if got := bodies(res); !slices.Equal(got, []string{"a", "b"}) {
				t.Fatalf("got bodies %v, want [a b] (records after the bad one must survive)", got)
			}
			if res.Skipped[tt.reason] != 1 || res.SkippedTotal() != 1 {
				t.Fatalf("got skips %v, want exactly 1 %q", res.Skipped, tt.reason)
			}
			if res.UndecodedBytes != 0 {
				t.Fatalf("got %d undecoded bytes, want 0", res.UndecodedBytes)
			}
		})
	}
}

func TestChunkReportsCorruptAndTruncatedStreams(t *testing.T) {
	tail := concat(good(t, "b"), good(t, "c"))
	tests := []struct {
		name          string
		chunk         []byte
		wantUndecoded int
	}{
		// 0xc1 is the one byte msgpack never uses.
		{name: "corrupt byte", chunk: concat(good(t, "a"), []byte{0xc1}, tail), wantUndecoded: 1 + len(tail)},
		{name: "truncated element", chunk: concat(good(t, "a"), tail[:5]), wantUndecoded: 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := Chunk(tt.chunk)
			if got := bodies(res); !slices.Equal(got, []string{"a"}) {
				t.Fatalf("got bodies %v, want [a]", got)
			}
			if res.UndecodedBytes != tt.wantUndecoded {
				t.Fatalf("got %d undecoded bytes, want %d", res.UndecodedBytes, tt.wantUndecoded)
			}
			if res.Err == nil {
				t.Fatal("want the decode error in Result.Err")
			}
			if res.SkippedTotal() != 0 {
				t.Fatalf("corrupt bytes are not skipped records, got %v", res.Skipped)
			}
		})
	}
}

func TestChunkEmptyAndAllGood(t *testing.T) {
	if res := Chunk(nil); len(res.Records) != 0 || res.UndecodedBytes != 0 || res.Err != nil {
		t.Fatalf("empty chunk: got %+v", res)
	}
	res := Chunk(concat(good(t, "a"), good(t, "b"), good(t, "c")))
	if got := bodies(res); !slices.Equal(got, []string{"a", "b", "c"}) || res.SkippedTotal() != 0 {
		t.Fatalf("got bodies %v, skips %v", got, res.Skipped)
	}
}

// serviceOf returns the service.name resource attribute of each log record
// that convert produces, in order, so tests can check group attribution.
func serviceOf(t *testing.T, res Result) []string {
	t.Helper()
	logs := convert.ProcessRecords(res.Records, nil)
	var out []string
	for i := range logs.ResourceLogs().Len() {
		rl := logs.ResourceLogs().At(i)
		svc := ""
		if v, ok := rl.Resource().Attributes().Get("service.name"); ok {
			svc = v.Str()
		}
		for j := range rl.ScopeLogs().Len() {
			for range rl.ScopeLogs().At(j).LogRecords().Len() {
				out = append(out, svc)
			}
		}
	}
	return out
}

func TestChunkGroupMarkers(t *testing.T) {
	badBody := func(t *testing.T, sec uint32) []byte {
		t.Helper()
		return v2Record(t, eventTime(sec, 0), enc(t, "not a map"))
	}
	tests := []struct {
		name        string
		chunk       func(t *testing.T) []byte
		wantBodies  []string
		wantService []string
		wantSkipped map[string]int
	}{
		{
			name: "well-formed group then flat record",
			chunk: func(t *testing.T) []byte {
				return concat(groupStartRec(t, "A"), good(t, "a1"), groupEndRec(t), good(t, "flat"))
			},
			wantBodies:  []string{"a1", "flat"},
			wantService: []string{"A", ""},
		},
		{
			// A group-end only matters for its timestamp, so a malformed one is
			// repaired: the flat record after it must not inherit group A.
			name: "malformed group end is repaired",
			chunk: func(t *testing.T) []byte {
				return concat(groupStartRec(t, "A"), good(t, "a1"), badBody(t, groupEndSec), good(t, "flat"))
			},
			wantBodies:  []string{"a1", "flat"},
			wantService: []string{"A", ""},
		},
		{
			// The resource of the group is unknown, so its records are dropped
			// rather than exported with an empty resource. The next group is
			// unaffected.
			name: "malformed group start drops its records",
			chunk: func(t *testing.T) []byte {
				return concat(badBody(t, groupStartSec), good(t, "lost1"), good(t, "lost2"), groupEndRec(t),
					groupStartRec(t, "B"), good(t, "b1"), groupEndRec(t))
			},
			wantBodies:  []string{"b1"},
			wantService: []string{"B"},
			wantSkipped: map[string]int{ReasonInvalidGroupStart: 2},
		},
		{
			name: "malformed group start ends at the next group start",
			chunk: func(t *testing.T) []byte {
				return concat(badBody(t, groupStartSec), good(t, "lost"), groupStartRec(t, "B"), good(t, "b1"), groupEndRec(t))
			},
			wantBodies:  []string{"b1"},
			wantService: []string{"B"},
			wantSkipped: map[string]int{ReasonInvalidGroupStart: 1},
		},
		{
			// An element that cannot be identified is most likely a group
			// member, so the records after it stay in the group.
			name: "unidentifiable element inside a group keeps the members",
			chunk: func(t *testing.T) []byte {
				return concat(groupStartRec(t, "A"), good(t, "a1"), enc(t, 42), good(t, "a2"), groupEndRec(t))
			},
			wantBodies:  []string{"a1", "a2"},
			wantService: []string{"A", "A"},
			wantSkipped: map[string]int{ReasonInvalidRecord: 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := Chunk(tt.chunk(t))
			if got := bodies(res); !slices.Equal(got, tt.wantBodies) {
				t.Fatalf("got bodies %v, want %v", got, tt.wantBodies)
			}
			if got := serviceOf(t, res); !slices.Equal(got, tt.wantService) {
				t.Fatalf("got services %v, want %v", got, tt.wantService)
			}
			if len(res.Skipped) != len(tt.wantSkipped) {
				t.Fatalf("got skips %v, want %v", res.Skipped, tt.wantSkipped)
			}
			for reason, n := range tt.wantSkipped {
				if res.Skipped[reason] != n {
					t.Fatalf("got skips %v, want %v", res.Skipped, tt.wantSkipped)
				}
			}
		})
	}
}

func TestMetricsRecord(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	m := NewMetrics(mp)
	m.Record(context.Background(), "out-1", Result{
		Skipped:        map[string]int{ReasonBodyNotMap: 2, ReasonInvalidRecord: 1},
		UndecodedBytes: 10,
	})
	m.Record(context.Background(), "out-1", Result{}) // clean chunk: no change

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	skipped := map[string]int64{}
	var corrupt int64
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			sum, ok := md.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				if inst, _ := dp.Attributes.Value("instance"); inst.AsString() != "out-1" {
					t.Fatalf("%s: missing instance label: %v", md.Name, dp.Attributes)
				}
				switch md.Name {
				case "flbgoout.plugin.skipped_records":
					reason, _ := dp.Attributes.Value("reason")
					skipped[reason.AsString()] += dp.Value
				case "flbgoout.plugin.corrupt_chunks":
					corrupt += dp.Value
				}
			}
		}
	}
	if skipped[ReasonBodyNotMap] != 2 || skipped[ReasonInvalidRecord] != 1 || len(skipped) != 2 {
		t.Fatalf("skipped_records: got %v", skipped)
	}
	if corrupt != 1 {
		t.Fatalf("corrupt_chunks: got %d, want 1", corrupt)
	}
}

func TestMetricsNilSafe(t *testing.T) {
	var m *Metrics
	m.Record(context.Background(), "x", Result{Skipped: map[string]int{ReasonBodyNotMap: 1}}) // must not panic
}

func TestLogAttrs(t *testing.T) {
	res := Result{Skipped: map[string]int{ReasonInvalidRecord: 1, ReasonBodyNotMap: 2}}
	attrs := res.LogAttrs()
	want := []string{"dropped=3", "dropped.body_not_map=2", "dropped.invalid_record=1"}
	if len(attrs) != len(want) {
		t.Fatalf("got %v, want %v", attrs, want)
	}
	for i, a := range attrs {
		if got := a.String(); got != want[i] {
			t.Fatalf("attr %d: got %q, want %q", i, got, want[i])
		}
	}
}

// TestChunkStringsSurviveConvert verifies that msgpack strings reach convert
// as Go strings: convert reads scope name/version, severity_text, trace_id
// and span_id only from string values, so as []byte they were dropped.
func TestChunkStringsSurviveConvert(t *testing.T) {
	start := v2Record(t, eventTime(groupStartSec, 0), enc(t, map[string]any{
		"scope": map[string]any{"name": "lib-x", "version": "1.2.3"},
	}))
	rec := v2Record(t, eventTime(1700000000, 0), enc(t, map[string]any{
		"log":           "hello",
		"severity_text": "WARN",
		"trace_id":      "5b8efff798038103d269b633813fc60c",
		"span_id":       "eee19b7ec3c1b174",
	}))
	res := Chunk(concat(start, rec, groupEndRec(t)))
	logs := convert.ProcessRecords(res.Records, nil)

	sl := logs.ResourceLogs().At(0).ScopeLogs().At(0)
	if got := sl.Scope().Name() + " " + sl.Scope().Version(); got != "lib-x 1.2.3" {
		t.Errorf("scope = %q, want %q", got, "lib-x 1.2.3")
	}
	lr := sl.LogRecords().At(0)
	if got := lr.SeverityText(); got != "WARN" {
		t.Errorf("severity_text = %q, want WARN", got)
	}
	if got := lr.TraceID().String(); got != "5b8efff798038103d269b633813fc60c" {
		t.Errorf("trace_id = %q", got)
	}
	if got := lr.SpanID().String(); got != "eee19b7ec3c1b174" {
		t.Errorf("span_id = %q", got)
	}
	if got := lr.Body().Str(); got != "hello" {
		t.Errorf("body = %q, want hello", got)
	}
}

// TestChunkStrAndBin verifies the msgpack formats Fluent Bit writes (str8/16
// and bin): str decodes as string, bin stays []byte.
func TestChunkStrAndBin(t *testing.T) {
	long := strings.Repeat("s", 40) // str8
	var body []byte
	h := &codec.MsgpackHandle{WriteExt: true}
	if err := codec.NewEncoderBytes(&body, h).Encode(map[string]any{"str": long, "bin": []byte{0xde, 0xad}}); err != nil {
		t.Fatalf("encode: %v", err)
	}
	res := Chunk(v2Record(t, eventTime(1700000000, 0), body))
	if len(res.Records) != 1 {
		t.Fatalf("got %d records", len(res.Records))
	}
	r := res.Records[0].Record
	if v, ok := r["str"].(string); !ok || v != long {
		t.Errorf("str = %#v, want string", r["str"])
	}
	if v, ok := r["bin"].([]byte); !ok || len(v) != 2 {
		t.Errorf("bin = %#v, want []byte", r["bin"])
	}
}

// TestChunkKeepsV2Metadata verifies that the v2 metadata (header[1]) is
// passed on as DecodedRecord.Metadata, that a v1 record or a header without
// metadata gives nil, and that a metadata value that is not a map is ignored
// rather than dropping the record.
func TestChunkKeepsV2Metadata(t *testing.T) {
	withMeta := func(meta any) []byte {
		b := []byte{0x92, 0x92}
		b = append(b, eventTime(1700000000, 0)...)
		b = append(b, enc(t, meta)...)
		return append(b, logBody(t, "x")...)
	}
	noMeta := append(append([]byte{0x92, 0x91}, eventTime(1700000000, 0)...), logBody(t, "x")...)

	res := Chunk(concat(
		withMeta(map[string]any{"otlp": map[string]any{"severity_text": "ERROR"}}),
		legacyRecord(eventTime(1700000000, 0), logBody(t, "x")),
		noMeta,
		withMeta("not a map"),
	))
	if len(res.Records) != 4 || res.SkippedTotal() != 0 {
		t.Fatalf("got %d records, %d skipped, want 4 and 0", len(res.Records), res.SkippedTotal())
	}
	otlp, ok := res.Records[0].Metadata["otlp"].(map[any]any)
	if !ok || otlp["severity_text"] != "ERROR" {
		t.Errorf("metadata = %#v", res.Records[0].Metadata)
	}
	for i, r := range res.Records[1:] {
		if r.Metadata != nil {
			t.Errorf("record %d: metadata = %#v, want nil", i+1, r.Metadata)
		}
	}
}
