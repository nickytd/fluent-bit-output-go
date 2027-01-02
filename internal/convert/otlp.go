// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package convert

import (
	"fmt"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// otlpMetadata returns the "otlp" map that Fluent Bit's opentelemetry input
// stores in a record's v2 metadata, if there is one.
func otlpMetadata(metadata map[any]any) (map[any]any, bool) {
	m, ok := metadata["otlp"].(map[any]any)
	return m, ok
}

// populateOTLPRecord fills lr from a record that came in over OTLP. Fluent Bit
// keeps every field but the body in otlp:
//
//	observed_timestamp (ns), severity_number, severity_text, attributes,
//	trace_id (16 raw bytes), span_id (8 raw bytes), trace_flags, event_name
//
// The body follows Fluent Bit's own opentelemetry output: a record with only
// a "log" key holds a scalar body, with its type; any other map is the body
// itself, so its keys are not read as special fields. resourceAttrs moves
// matching record attributes to the resource, as for flat records.
func populateOTLPRecord(lr plog.LogRecord, ts any, body, otlp map[any]any, resource pcommon.Resource, resourceAttrs map[string]struct{}) {
	setTimestamp(lr, ts)

	if v, ok := body["log"]; ok && len(body) == 1 {
		setValue(lr.Body(), v)
	} else {
		mapToAttributes(body, lr.Body().SetEmptyMap())
	}

	for k, v := range otlp {
		key, ok := k.(string)
		if !ok {
			continue
		}
		switch key {
		case "observed_timestamp":
			if n, ok := toUint64(v); ok {
				lr.SetObservedTimestamp(pcommon.Timestamp(n))
			}
		case "severity_number":
			if n, ok := toInt(v); ok {
				lr.SetSeverityNumber(plog.SeverityNumber(n))
			}
		case "severity_text":
			if s, ok := v.(string); ok {
				lr.SetSeverityText(s)
			}
		case "attributes":
			attrs, ok := v.(map[any]any)
			if !ok {
				continue
			}
			for ak, av := range attrs {
				name := fmt.Sprintf("%v", ak)
				if _, ok := resourceAttrs[name]; ok {
					setAttributeValue(resource.Attributes(), name, av)
				} else {
					setAttributeValue(lr.Attributes(), name, av)
				}
			}
		case "trace_id":
			var id pcommon.TraceID
			if rawID(v, id[:]) {
				lr.SetTraceID(id)
			}
		case "span_id":
			var id pcommon.SpanID
			if rawID(v, id[:]) {
				lr.SetSpanID(id)
			}
		case "trace_flags":
			if n, ok := toUint64(v); ok && n <= 0xFFFFFFFF {
				lr.SetFlags(plog.LogRecordFlags(n))
			}
		case "event_name":
			if s, ok := v.(string); ok {
				lr.SetEventName(s)
			}
		}
	}
}

// rawID copies v into dst if v holds exactly len(dst) raw bytes.
func rawID(v any, dst []byte) bool {
	var b []byte
	switch t := v.(type) {
	case string:
		b = []byte(t)
	case []byte:
		b = t
	default:
		return false
	}
	if len(b) != len(dst) {
		return false
	}
	copy(dst, b)
	return true
}

// setValue sets dest to v and keeps its type: string, int, double, bool or
// map. Other values become strings.
func setValue(dest pcommon.Value, v any) {
	switch val := v.(type) {
	case string:
		dest.SetStr(val)
	case []byte:
		dest.SetStr(string(val))
	case int64:
		dest.SetInt(val)
	case int:
		dest.SetInt(int64(val))
	case uint64:
		dest.SetInt(int64(val)) // #nosec G115 -- msgpack uint64 value; OTel ints are int64, as in setAttributeValue
	case float64:
		dest.SetDouble(val)
	case bool:
		dest.SetBool(val)
	case map[any]any:
		mapToAttributes(val, dest.SetEmptyMap())
	default:
		dest.SetStr(fmt.Sprintf("%v", val))
	}
}

func toUint64(v any) (uint64, bool) {
	switch n := v.(type) {
	case uint64:
		return n, true
	case int64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	default:
		return 0, false
	}
}
