// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package convert

import (
	"testing"
	"time"

	"github.com/fluent/fluent-bit-go/output"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

func TestProcessRecords_StandardFlatRecord(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record: map[any]any{
				"message": "hello world",
				"level":   "info",
			},
		},
	}

	logs := ProcessRecords(records, nil)

	if logs.ResourceLogs().Len() != 1 {
		t.Fatalf("expected 1 ResourceLogs, got %d", logs.ResourceLogs().Len())
	}

	rl := logs.ResourceLogs().At(0)
	if rl.Resource().Attributes().Len() != 0 {
		t.Errorf("expected empty resource attributes, got %d", rl.Resource().Attributes().Len())
	}

	sl := rl.ScopeLogs().At(0)
	if sl.LogRecords().Len() != 1 {
		t.Fatalf("expected 1 LogRecord, got %d", sl.LogRecords().Len())
	}

	lr := sl.LogRecords().At(0)
	if lr.Timestamp() != pcommon.NewTimestampFromTime(time.Unix(1700000000, 0)) {
		t.Errorf("unexpected timestamp: %v", lr.Timestamp())
	}

	if lr.Body().Str() != "hello world" {
		t.Errorf("expected body=hello world, got %s", lr.Body().Str())
	}

	if lr.SeverityText() != "info" {
		t.Errorf("expected severity_text=info, got %s", lr.SeverityText())
	}

	if lr.SeverityNumber() != plog.SeverityNumberInfo {
		t.Errorf("expected severity_number=INFO, got %d", lr.SeverityNumber())
	}
}

func TestProcessRecords_OTelFields(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record: map[any]any{
				"body":            "request completed",
				"severity_number": int64(9),
				"severity_text":   "INFO",
				"trace_id":        "0af7651916cd43dd8448eb211c80319c",
				"span_id":         "b7ad6b7169203331",
			},
		},
	}

	logs := ProcessRecords(records, nil)
	lr := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)

	if lr.Body().Str() != "request completed" {
		t.Errorf("expected body=request completed, got %s", lr.Body().Str())
	}

	if lr.SeverityNumber() != plog.SeverityNumberInfo {
		t.Errorf("expected severity 9, got %d", lr.SeverityNumber())
	}

	if lr.SeverityText() != "INFO" {
		t.Errorf("expected severity_text=INFO, got %s", lr.SeverityText())
	}

	if got := lr.TraceID().String(); got != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("trace_id mismatch: got %v", got)
	}

	if got := lr.SpanID().String(); got != "b7ad6b7169203331" {
		t.Errorf("span_id mismatch: got %v", got)
	}
}

func TestProcessRecords_OTelEnvelopeGroup(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(groupStartTS, 0)},
			Record: map[any]any{
				"resource": map[any]any{
					"attributes": map[any]any{
						"service.name": "my-service",
						"host.name":    "node-1",
					},
				},
				"scope": map[any]any{
					"name":    "my-library",
					"version": "1.2.3",
				},
			},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record: map[any]any{
				"body":            "log entry 1",
				"severity_number": int64(9),
			},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000001, 0)},
			Record: map[any]any{
				"body":            "log entry 2",
				"severity_number": int64(13),
			},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(groupEndTS, 0)},
			Record:    map[any]any{},
		},
	}

	logs := ProcessRecords(records, nil)

	if logs.ResourceLogs().Len() != 1 {
		t.Fatalf("expected 1 ResourceLogs, got %d", logs.ResourceLogs().Len())
	}

	rl := logs.ResourceLogs().At(0)

	svcName, ok := rl.Resource().Attributes().Get("service.name")
	if !ok || svcName.Str() != "my-service" {
		t.Errorf("expected service.name=my-service, got %v", svcName)
	}

	hostName, ok := rl.Resource().Attributes().Get("host.name")
	if !ok || hostName.Str() != "node-1" {
		t.Errorf("expected host.name=node-1, got %v", hostName)
	}

	sl := rl.ScopeLogs().At(0)
	if sl.Scope().Name() != "my-library" {
		t.Errorf("expected scope name=my-library, got %s", sl.Scope().Name())
	}

	if sl.Scope().Version() != "1.2.3" {
		t.Errorf("expected scope version=1.2.3, got %s", sl.Scope().Version())
	}

	if sl.LogRecords().Len() != 2 {
		t.Fatalf("expected 2 LogRecords, got %d", sl.LogRecords().Len())
	}

	lr0 := sl.LogRecords().At(0)
	if lr0.Body().Str() != "log entry 1" {
		t.Errorf("expected body=log entry 1, got %s", lr0.Body().Str())
	}

	if lr0.SeverityNumber() != plog.SeverityNumberInfo {
		t.Errorf("expected severity 9, got %d", lr0.SeverityNumber())
	}

	lr1 := sl.LogRecords().At(1)
	if lr1.Body().Str() != "log entry 2" {
		t.Errorf("expected body=log entry 2, got %s", lr1.Body().Str())
	}

	if lr1.SeverityNumber() != plog.SeverityNumberWarn {
		t.Errorf("expected severity 13, got %d", lr1.SeverityNumber())
	}
}

func TestProcessRecords_MixedBatch(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record:    map[any]any{"message": "flat record"},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(groupStartTS, 0)},
			Record: map[any]any{
				"resource": map[any]any{
					"attributes": map[any]any{"service.name": "svc"},
				},
				"scope": map[any]any{"name": "lib"},
			},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000001, 0)},
			Record:    map[any]any{"body": "grouped record"},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(groupEndTS, 0)},
			Record:    map[any]any{},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000002, 0)},
			Record:    map[any]any{"message": "another flat"},
		},
	}

	logs := ProcessRecords(records, nil)

	if logs.ResourceLogs().Len() != 3 {
		t.Fatalf("expected 3 ResourceLogs (flat + grouped + flat), got %d", logs.ResourceLogs().Len())
	}

	// First flat record
	lr0 := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)

	if lr0.Body().Str() != "flat record" {
		t.Errorf("expected first flat record body, got %s", lr0.Body().Str())
	}

	// Grouped record
	rl1 := logs.ResourceLogs().At(1)

	svc, _ := rl1.Resource().Attributes().Get("service.name")
	if svc.Str() != "svc" {
		t.Errorf("expected service.name=svc, got %s", svc.Str())
	}

	lr1 := rl1.ScopeLogs().At(0).LogRecords().At(0)
	if lr1.Body().Str() != "grouped record" {
		t.Errorf("expected grouped record body, got %s", lr1.Body().Str())
	}

	// Second flat record
	lr2 := logs.ResourceLogs().At(2).ScopeLogs().At(0).LogRecords().At(0)

	if lr2.Body().Str() != "another flat" {
		t.Errorf("expected second flat record body, got %s", lr2.Body().Str())
	}
}

func TestProcessRecords_EmptyBatch(t *testing.T) {
	logs := ProcessRecords(nil, nil)
	if logs.ResourceLogs().Len() != 0 {
		t.Errorf("expected 0 ResourceLogs for nil input, got %d", logs.ResourceLogs().Len())
	}
}

func TestHexID(t *testing.T) {
	tests := []struct {
		input string
		size  int
		want  bool
	}{
		{"0af7651916cd43dd8448eb211c80319c", 16, true},
		{"0AF7651916CD43DD8448EB211C80319C", 16, true},
		{"b7ad6b7169203331", 8, true},
		{"zzzzzzzzzzzzzzzzzzzz5b8efff79803", 16, false},
		{"req-1234-abcd-xy", 8, false},
		{"5b8efff7-9803-8103-d269-b633813fc60c", 16, false},
		{"short", 16, false},
		{"", 8, false},
	}
	for _, tt := range tests {
		dst := make([]byte, tt.size)
		if got := hexID(tt.input, dst); got != tt.want {
			t.Errorf("hexID(%q, %d) = %v, want %v", tt.input, tt.size, got, tt.want)
		}
	}
}

// TestProcessRecords_InvalidTraceContextKept verifies that a trace_id or
// span_id that is not valid hex of the right length sets no ID and is kept
// as an attribute, instead of becoming a made-up ID or being lost.
func TestProcessRecords_InvalidTraceContextKept(t *testing.T) {
	const uuid = "5b8efff7-9803-8103-d269-b633813fc60c"
	rec := DecodedRecord{
		Timestamp: uint64(1700000000),
		Record:    map[any]any{"log": "x", "trace_id": uuid, "span_id": "req-1234-abcd-xy"},
	}
	lr := ProcessRecords([]DecodedRecord{rec}, nil).ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	if !lr.TraceID().IsEmpty() || !lr.SpanID().IsEmpty() {
		t.Errorf("trace_id %v span_id %v, want both empty", lr.TraceID(), lr.SpanID())
	}
	if v, ok := lr.Attributes().Get("trace_id"); !ok || v.Str() != uuid {
		t.Errorf("trace_id attribute = %v, %v", v, ok)
	}
	if v, ok := lr.Attributes().Get("span_id"); !ok || v.Str() != "req-1234-abcd-xy" {
		t.Errorf("span_id attribute = %v, %v", v, ok)
	}
}

// TestProcessRecords_SeverityTextBeatsLevel verifies that an explicit
// severity_text or severity_number wins over the one derived from level,
// whatever the map iteration order.
func TestProcessRecords_SeverityTextBeatsLevel(t *testing.T) {
	for range 50 {
		rec := DecodedRecord{
			Timestamp: uint64(1700000000),
			Record:    map[any]any{"log": "x", "severity_text": "WARN", "level": "error"},
		}
		lr := ProcessRecords([]DecodedRecord{rec}, nil).ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
		if lr.SeverityText() != "WARN" || lr.SeverityNumber() != plog.SeverityNumberError {
			t.Fatalf("severity = %q %d, want WARN and ERROR (number from level)", lr.SeverityText(), lr.SeverityNumber())
		}

		rec.Record = map[any]any{"log": "x", "severity_number": int64(13), "level": "error"}
		lr = ProcessRecords([]DecodedRecord{rec}, nil).ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
		if lr.SeverityText() != "error" || lr.SeverityNumber() != plog.SeverityNumberWarn {
			t.Fatalf("severity = %q %d, want error and WARN (text from level)", lr.SeverityText(), lr.SeverityNumber())
		}
	}
}

func TestSetAttributeValue(t *testing.T) {
	m := pcommon.NewMap()

	setAttributeValue(m, "str", "hello")
	setAttributeValue(m, "int64", int64(42))
	setAttributeValue(m, "float64", 3.14)
	setAttributeValue(m, "bool", true)
	setAttributeValue(m, "uint64", uint64(99))

	v, ok := m.Get("str")
	if !ok || v.Str() != "hello" {
		t.Errorf("str: got %v", v)
	}

	v, ok = m.Get("int64")
	if !ok || v.Int() != 42 {
		t.Errorf("int64: got %v", v)
	}

	v, ok = m.Get("float64")
	if !ok || v.Double() != 3.14 {
		t.Errorf("float64: got %v", v)
	}

	v, ok = m.Get("bool")
	if !ok || v.Bool() != true {
		t.Errorf("bool: got %v", v)
	}

	v, ok = m.Get("uint64")
	if !ok || v.Int() != 99 {
		t.Errorf("uint64: got %v", v)
	}
}

func TestToInt(t *testing.T) {
	tests := []struct {
		input any
		want  int32
		ok    bool
	}{
		{int64(9), 9, true},
		{int(13), 13, true},
		{uint64(5), 5, true},
		{"nope", 0, false},
		{nil, 0, false},
	}
	for _, tt := range tests {
		got, ok := toInt(tt.input)
		if got != tt.want || ok != tt.ok {
			t.Errorf("toInt(%v): got (%d, %v), want (%d, %v)", tt.input, got, ok, tt.want, tt.ok)
		}
	}
}

func TestProcessRecords_ResourceAttributesFlat(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record: map[any]any{
				"message":            "hello",
				"host.name":          "node-1",
				"k8s.namespace.name": "monitoring",
				"k8s.pod.name":       "grafana-abc",
				"k8s.container.name": "grafana",
				"extra":              "stays-in-record",
			},
		},
	}

	resAttrs := map[string]struct{}{
		"host.name":          {},
		"k8s.namespace.name": {},
		"k8s.pod.name":       {},
		"k8s.container.name": {},
	}

	logs := ProcessRecords(records, resAttrs)

	if logs.ResourceLogs().Len() != 1 {
		t.Fatalf("expected 1 ResourceLogs, got %d", logs.ResourceLogs().Len())
	}

	rl := logs.ResourceLogs().At(0)
	lr := rl.ScopeLogs().At(0).LogRecords().At(0)

	// promoted fields must be in resource attributes
	for _, key := range []string{"host.name", "k8s.namespace.name", "k8s.pod.name", "k8s.container.name"} {
		v, ok := rl.Resource().Attributes().Get(key)
		if !ok {
			t.Errorf("resource attribute %q missing", key)
			continue
		}
		if v.Str() == "" {
			t.Errorf("resource attribute %q is empty", key)
		}
		// must NOT also appear in log record attributes
		if _, found := lr.Attributes().Get(key); found {
			t.Errorf("promoted field %q should not appear in log record attributes", key)
		}
	}

	// non-promoted field stays in log record attributes
	extra, ok := lr.Attributes().Get("extra")
	if !ok || extra.Str() != "stays-in-record" {
		t.Errorf("expected extra=stays-in-record in log record attrs, got %v", extra)
	}

	// body correctly set
	if lr.Body().Str() != "hello" {
		t.Errorf("expected body=hello, got %s", lr.Body().Str())
	}
}

func TestProcessRecords_ResourceAttributesInGroup(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(groupStartTS, 0)},
			Record: map[any]any{
				"resource": map[any]any{
					"attributes": map[any]any{
						"service.name": "my-service",
					},
				},
				"scope": map[any]any{"name": "lib"},
			},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record: map[any]any{
				"body":      "grouped log",
				"host.name": "node-2",
				"extra":     "record-only",
			},
		},
		{
			Timestamp: output.FLBTime{Time: time.Unix(groupEndTS, 0)},
			Record:    map[any]any{},
		},
	}

	resAttrs := map[string]struct{}{"host.name": {}}

	logs := ProcessRecords(records, resAttrs)

	if logs.ResourceLogs().Len() != 1 {
		t.Fatalf("expected 1 ResourceLogs, got %d", logs.ResourceLogs().Len())
	}

	rl := logs.ResourceLogs().At(0)
	lr := rl.ScopeLogs().At(0).LogRecords().At(0)

	// envelope-set resource attr preserved
	svc, ok := rl.Resource().Attributes().Get("service.name")
	if !ok || svc.Str() != "my-service" {
		t.Errorf("expected service.name=my-service, got %v", svc)
	}

	// promoted field added to (or overwrites) resource attrs
	hn, ok := rl.Resource().Attributes().Get("host.name")
	if !ok || hn.Str() != "node-2" {
		t.Errorf("expected host.name=node-2 in resource attrs, got %v", hn)
	}

	// non-promoted field in log record attrs
	extra, ok := lr.Attributes().Get("extra")
	if !ok || extra.Str() != "record-only" {
		t.Errorf("expected extra=record-only in log record attrs, got %v", extra)
	}
}

func TestProcessRecords_ResourceAttributesNilSet(t *testing.T) {
	records := []DecodedRecord{
		{
			Timestamp: output.FLBTime{Time: time.Unix(1700000000, 0)},
			Record: map[any]any{
				"message":   "hi",
				"host.name": "node-3",
			},
		},
	}

	// nil resourceAttrs — all fields go to log record attributes as before
	logs := ProcessRecords(records, nil)

	rl := logs.ResourceLogs().At(0)
	lr := rl.ScopeLogs().At(0).LogRecords().At(0)

	if rl.Resource().Attributes().Len() != 0 {
		t.Errorf("expected empty resource attributes with nil set, got %d", rl.Resource().Attributes().Len())
	}

	hn, ok := lr.Attributes().Get("host.name")
	if !ok || hn.Str() != "node-3" {
		t.Errorf("expected host.name in log record attrs with nil set, got %v", hn)
	}
}
