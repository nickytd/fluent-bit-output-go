// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package convert

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/fluent/fluent-bit-go/output"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

func rawHex(t *testing.T, s string) string {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex: %v", err)
	}
	return string(b)
}

// otlpRecord is a record as Fluent Bit's opentelemetry input stores it: the
// OTLP fields in the v2 metadata under "otlp", the body in the record map.
func otlpRecord(body map[any]any, otlp map[any]any) DecodedRecord {
	return DecodedRecord{
		Timestamp: output.FLBTime{Time: time.Unix(1767225600, 123456789)},
		Metadata:  map[any]any{"otlp": otlp},
		Record:    body,
	}
}

// TestProcessRecords_OTLPMetadata verifies that the per-record OTLP fields
// that Fluent Bit keeps in the v2 metadata reach the log record. The layout
// was captured from Fluent Bit v5.2.2's opentelemetry input.
func TestProcessRecords_OTLPMetadata(t *testing.T) {
	rec := otlpRecord(map[any]any{"log": "hello otlp"}, map[any]any{
		"observed_timestamp": uint64(1767225601000000000),
		"severity_number":    uint64(17),
		"severity_text":      "ERROR",
		"attributes":         map[any]any{"http.method": "GET", "count": uint64(7)},
		"trace_id":           rawHex(t, "5b8efff798038103d269b633813fc60c"),
		"span_id":            rawHex(t, "eee19b7ec3c1b174"),
		"trace_flags":        uint64(1),
		"event_name":         "my.event",
	})
	lr := ProcessRecords([]DecodedRecord{rec}, nil).ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)

	if got, want := lr.Timestamp(), pcommon.NewTimestampFromTime(time.Unix(1767225600, 123456789)); got != want {
		t.Errorf("timestamp = %v, want %v", got, want)
	}
	if got := lr.ObservedTimestamp(); got != pcommon.Timestamp(1767225601000000000) {
		t.Errorf("observed timestamp = %d", got)
	}
	if lr.SeverityNumber() != plog.SeverityNumberError || lr.SeverityText() != "ERROR" {
		t.Errorf("severity = %d %q", lr.SeverityNumber(), lr.SeverityText())
	}
	if got := lr.Body().Str(); got != "hello otlp" {
		t.Errorf("body = %q", got)
	}
	if got := lr.Attributes().AsRaw(); len(got) != 2 || got["http.method"] != "GET" || got["count"] != int64(7) {
		t.Errorf("attributes = %v", got)
	}
	if got := lr.TraceID().String(); got != "5b8efff798038103d269b633813fc60c" {
		t.Errorf("trace_id = %q", got)
	}
	if got := lr.SpanID().String(); got != "eee19b7ec3c1b174" {
		t.Errorf("span_id = %q", got)
	}
	if got := lr.Flags(); got != plog.LogRecordFlags(1) {
		t.Errorf("flags = %d", got)
	}
	if got := lr.EventName(); got != "my.event" {
		t.Errorf("event_name = %q", got)
	}
}

// TestProcessRecords_OTLPBody verifies the body rules for OTLP records, which
// match Fluent Bit's own opentelemetry output: a single "log" key holds a
// scalar body with its type; any other map is the body itself, and its keys
// are not read as special fields.
func TestProcessRecords_OTLPBody(t *testing.T) {
	tests := []struct {
		name string
		body map[any]any
		want any
	}{
		{"string", map[any]any{"log": "s"}, "s"},
		{"int keeps its type", map[any]any{"log": int64(42)}, int64(42)},
		{"bool", map[any]any{"log": true}, true},
		{"map body", map[any]any{"msg": "m", "severity_text": "not a field"}, map[string]any{"msg": "m", "severity_text": "not a field"}},
		{"empty body", map[any]any{}, map[string]any{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lr := ProcessRecords([]DecodedRecord{otlpRecord(tt.body, map[any]any{})}, nil).
				ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
			got := lr.Body().AsRaw()
			switch want := tt.want.(type) {
			case map[string]any:
				m, ok := got.(map[string]any)
				if !ok || len(m) != len(want) {
					t.Fatalf("body = %#v, want %#v", got, want)
				}
				for k, v := range want {
					if m[k] != v {
						t.Fatalf("body = %#v, want %#v", got, want)
					}
				}
			default:
				if got != want {
					t.Fatalf("body = %#v, want %#v", got, want)
				}
			}
			if lr.SeverityText() != "" || lr.Attributes().Len() != 0 {
				t.Errorf("body keys leaked into fields: severity %q, attributes %v", lr.SeverityText(), lr.Attributes().AsRaw())
			}
		})
	}
}

// TestProcessRecords_OTLPResourceAttributes verifies that resource_attributes
// promotes OTLP record attributes (the fields that would otherwise become log
// attributes) to the resource.
func TestProcessRecords_OTLPResourceAttributes(t *testing.T) {
	rec := otlpRecord(map[any]any{"log": "x"}, map[any]any{
		"attributes": map[any]any{"k8s.pod.name": "p1", "http.method": "GET"},
	})
	rl := ProcessRecords([]DecodedRecord{rec}, map[string]struct{}{"k8s.pod.name": {}}).ResourceLogs().At(0)
	if v, ok := rl.Resource().Attributes().Get("k8s.pod.name"); !ok || v.Str() != "p1" {
		t.Errorf("resource k8s.pod.name = %v, %v", v, ok)
	}
	attrs := rl.ScopeLogs().At(0).LogRecords().At(0).Attributes()
	if _, ok := attrs.Get("k8s.pod.name"); ok || attrs.Len() != 1 {
		t.Errorf("log attributes = %v, want only http.method", attrs.AsRaw())
	}
}

// TestProcessRecords_MetadataWithoutOTLP verifies that records whose metadata
// has no "otlp" map (tail, forward, ...) keep the flat-record mapping.
func TestProcessRecords_MetadataWithoutOTLP(t *testing.T) {
	rec := DecodedRecord{
		Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
		Metadata:  map[any]any{"other": "x"},
		Record:    map[any]any{"message": "hi", "level": "warn", "k": "v"},
	}
	lr := ProcessRecords([]DecodedRecord{rec}, nil).ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	if lr.Body().Str() != "hi" || lr.SeverityText() != "warn" || lr.Attributes().Len() != 1 {
		t.Errorf("body %q severity %q attributes %v", lr.Body().Str(), lr.SeverityText(), lr.Attributes().AsRaw())
	}
}
