// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

// Package convert turns decoded Fluent Bit records (one FlushCtx worth) into
// a single plog.Logs. It handles both flat records and the OTel envelope
// grouping mechanism that fluent-bit's opentelemetry_envelope processor
// injects around records that carry resource + instrumentation-scope
// metadata.
package convert

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/fluent/fluent-bit-go/output"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

const (
	// groupStartTS and groupEndTS are sentinel *canonicalised* timestamps
	// used internally by extractUnixSec. Fluent Bit's opentelemetry_envelope
	// processor emits real timestamps 0xFFFFFFFF (group start) and
	// 0xFFFFFFFE (group end); extractUnixSec maps those to these sentinels.
	groupStartTS int64 = -1
	groupEndTS   int64 = -2
)

// DecodedRecord is one msgpack record already pulled off Fluent Bit's decoder,
// paired with its timestamp. Callers build a slice of these from a single
// FlushCtx invocation and hand it to ProcessRecords.
type DecodedRecord struct {
	Timestamp any
	// Metadata is the v2 record metadata (header[1]), or nil. Records from
	// Fluent Bit's opentelemetry input keep their OTLP fields in it, under
	// "otlp".
	Metadata map[any]any
	Record   map[any]any
}

// ProcessRecords collapses one FlushCtx worth of records into a single
// plog.Logs. Envelope-group records inherit their resource and scope from
// the group-start marker; flat records get their own ResourceLogs.
//
// resourceAttrs is an optional set of record field names that should be
// written to the OTLP resource attributes instead of the log record
// attributes. Pass nil to preserve the original behaviour (all non-special
// fields go to log record attributes). For envelope-grouped records the
// promoted fields overwrite any same-named attributes already set by the
// group-start envelope.
func ProcessRecords(records []DecodedRecord, resourceAttrs map[string]struct{}) plog.Logs {
	logs := plog.NewLogs()

	var currentRL plog.ResourceLogs

	var currentSL plog.ScopeLogs

	inGroup := false

	for _, rec := range records {
		tsUnix := extractUnixSec(rec.Timestamp)

		switch tsUnix {
		case groupStartTS:
			inGroup = true
			currentRL = logs.ResourceLogs().AppendEmpty()
			currentSL = currentRL.ScopeLogs().AppendEmpty()

			// fill in resource/scope logs from the record
			applyGroupBody(rec.Record, currentRL.Resource(), currentSL.Scope())

		case groupEndTS:
			inGroup = false

		default:
			if !inGroup {
				// Flat records get their own ResourceLogs with empty resource/scope.
				currentRL = logs.ResourceLogs().AppendEmpty()
				currentSL = currentRL.ScopeLogs().AppendEmpty()
			}

			lr := currentSL.LogRecords().AppendEmpty()

			if otlp, ok := otlpMetadata(rec.Metadata); ok {
				populateOTLPRecord(lr, rec.Timestamp, rec.Record, otlp, currentRL.Resource(), resourceAttrs)
			} else {
				populateLogRecord(lr, rec.Timestamp, rec.Record, currentRL.Resource(), resourceAttrs)
			}
		}
	}

	return logs
}

func extractUnixSec(ts any) int64 {
	var sec uint64

	switch t := ts.(type) {
	case output.FLBTime:
		sec = uint64(t.Unix()) // #nosec G115 -- Unix() returns non-negative seconds since epoch, safe to widen to uint64
	case uint64:
		sec = t
	default:
		return 0
	}

	switch sec {
	case 0xFFFFFFFF:
		return groupStartTS
	case 0xFFFFFFFE:
		return groupEndTS
	default:
		return int64(sec) // #nosec G115 -- sec is a regular Unix timestamp, well within int64 range
	}
}

func setTimestamp(lr plog.LogRecord, ts any) {
	switch t := ts.(type) {
	case output.FLBTime:
		lr.SetTimestamp(pcommon.NewTimestampFromTime(t.Time))
	case uint64:
		lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(int64(t), 0))) // #nosec G115 -- t is a Fluent Bit uint64 timestamp (Unix seconds), safe within int64 range
	}
}

func populateLogRecord(lr plog.LogRecord, ts any, record map[any]any, resource pcommon.Resource, resourceAttrs map[string]struct{}) {
	setTimestamp(lr, ts)

	// level fills in the severity text and number that the record does not
	// set itself, so the result does not depend on map iteration order.
	var level string
	hasText, hasNumber := false, false

	for k, v := range record {
		key, ok := k.(string)
		if !ok {
			continue
		}

		switch key {
		case "body", "log", "message":
			setBodyValue(lr.Body(), v)
		case "severity_number":
			if n, ok := toInt(v); ok {
				lr.SetSeverityNumber(plog.SeverityNumber(n))
				hasNumber = true
			}
		case "severity_text":
			if s, ok := v.(string); ok {
				lr.SetSeverityText(s)
				hasText = true
			}
		case "level":
			if s, ok := v.(string); ok {
				level = s
			}
		case "trace_id":
			var id pcommon.TraceID
			if s, ok := v.(string); ok && hexID(s, id[:]) {
				lr.SetTraceID(id)
			} else {
				setAttributeValue(lr.Attributes(), key, v)
			}
		case "span_id":
			var id pcommon.SpanID
			if s, ok := v.(string); ok && hexID(s, id[:]) {
				lr.SetSpanID(id)
			} else {
				setAttributeValue(lr.Attributes(), key, v)
			}
		default:
			if _, ok := resourceAttrs[key]; ok {
				setAttributeValue(resource.Attributes(), key, v)
			} else {
				setAttributeValue(lr.Attributes(), key, v)
			}
		}
	}

	if level != "" {
		if !hasText {
			lr.SetSeverityText(level)
		}
		if !hasNumber {
			lr.SetSeverityNumber(levelToSeverityNumber(level))
		}
	}
}

func applyGroupBody(body map[any]any, resource pcommon.Resource, scope pcommon.InstrumentationScope) {
	if r, ok := body["resource"]; ok {
		if rm, ok := r.(map[any]any); ok {
			if attrs, ok := rm["attributes"]; ok {
				if am, ok := attrs.(map[any]any); ok {
					mapToAttributes(am, resource.Attributes())
				}
			}

			if schemaURL, ok := rm["schema_url"]; ok {
				_ = schemaURL // ResourceLogs.SetSchemaUrl not accessible from Resource
			}
		}
	}

	if s, ok := body["scope"]; ok {
		if sm, ok := s.(map[any]any); ok {
			if name, ok := sm["name"]; ok {
				if n, ok := name.(string); ok {
					scope.SetName(n)
				}
			}

			if version, ok := sm["version"]; ok {
				if v, ok := version.(string); ok {
					scope.SetVersion(v)
				}
			}

			if attrs, ok := sm["attributes"]; ok {
				if am, ok := attrs.(map[any]any); ok {
					mapToAttributes(am, scope.Attributes())
				}
			}
		}
	}
}

func mapToAttributes(m map[any]any, dest pcommon.Map) {
	for k, v := range m {
		key, ok := k.(string)
		if !ok {
			key = fmt.Sprintf("%v", k)
		}

		setAttributeValue(dest, key, v)
	}
}

func setAttributeValue(m pcommon.Map, key string, v any) {
	switch val := v.(type) {
	case string:
		m.PutStr(key, val)
	case []byte:
		m.PutStr(key, string(val))
	case int64:
		m.PutInt(key, val)
	case int:
		m.PutInt(key, int64(val))
	case uint64:
		m.PutInt(key, int64(val)) // #nosec G115 -- msgpack uint64 attribute value; OTel int attributes are int64, truncation is acceptable
	case float64:
		m.PutDouble(key, val)
	case bool:
		m.PutBool(key, val)
	default:
		m.PutStr(key, fmt.Sprintf("%v", val))
	}
}

func setBodyValue(dest pcommon.Value, v any) {
	switch val := v.(type) {
	case string:
		dest.SetStr(val)
	case []byte:
		dest.SetStr(string(val))
	case map[any]any:
		m := dest.SetEmptyMap()
		mapToAttributes(val, m)
	default:
		dest.SetStr(fmt.Sprintf("%v", val))
	}
}

func toInt(v any) (int32, bool) {
	switch n := v.(type) {
	case int64:
		return int32(n), true // #nosec G115 -- severity numbers are small OTel enum values, truncation is safe
	case int:
		return int32(n), true // #nosec G115 -- severity numbers are small OTel enum values, truncation is safe
	case uint64:
		return int32(n), true // #nosec G115 -- severity numbers are small OTel enum values, truncation is safe
	default:
		return 0, false
	}
}

// hexID decodes s into dst if s is exactly 2*len(dst) hex digits.
func hexID(s string, dst []byte) bool {
	if len(s) != 2*len(dst) {
		return false
	}
	_, err := hex.Decode(dst, []byte(s))
	return err == nil
}

func levelToSeverityNumber(level string) plog.SeverityNumber {
	switch strings.ToLower(level) {
	case "trace":
		return plog.SeverityNumberTrace
	case "debug":
		return plog.SeverityNumberDebug
	case "info":
		return plog.SeverityNumberInfo
	case "warn", "warning":
		return plog.SeverityNumberWarn
	case "error", "err":
		return plog.SeverityNumberError
	case "fatal", "critical", "emerg", "emergency":
		return plog.SeverityNumberFatal
	default:
		return plog.SeverityNumberUnspecified
	}
}
