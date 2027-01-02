// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

// Package decode turns one Fluent Bit chunk (concatenated msgpack log
// records) into convert.DecodedRecord values. It replaces fluent-bit-go's
// output.GetRecord, which cannot tell the end of a chunk from a corrupt one,
// discards the decode error, and panics on some malformed elements.
//
// A record is either the v1 form [ts, body] or the v2 form
// [[ts, metadata], body]. A malformed record is skipped and counted, and
// decoding continues with the next one. msgpack has no framing, so after a
// corrupt or truncated byte the rest of the chunk cannot be decoded; Chunk
// reports how many bytes it could not decode.
package decode

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"reflect"
	"slices"
	"time"

	"github.com/fluent/fluent-bit-go/output"
	"github.com/ugorji/go/codec"

	"github.com/nickytd/fluent-bit-output-go/internal/convert"
)

// Reasons why Chunk dropped a log record. They are the values of the
// "reason" metric label and appear in log lines.
const (
	// ReasonInvalidRecord: the element is not a 2-element [header, body] array.
	ReasonInvalidRecord = "invalid_record"
	// ReasonInvalidTimestamp: the timestamp is missing, negative, or has an
	// unsupported type.
	ReasonInvalidTimestamp = "invalid_timestamp"
	// ReasonBodyNotMap: the record body is not a map.
	ReasonBodyNotMap = "body_not_map"
	// ReasonInvalidGroupStart: the record belongs to an OTel envelope group
	// whose group-start marker was malformed. The group's resource and scope
	// are unknown, so its records are dropped rather than exported with the
	// wrong (empty) resource.
	ReasonInvalidGroupStart = "invalid_group_start"
)

// Timestamps (in seconds) that Fluent Bit's opentelemetry_envelope processor
// uses for group markers. convert.ProcessRecords interprets them.
const (
	groupStartSec = 0xFFFFFFFF
	groupEndSec   = 0xFFFFFFFE
)

// handle is shared by all decoders. A configured handle is safe for
// concurrent use. Fluent Bit's EventTime is msgpack ext type 0, decoded
// into output.FLBTime as output.NewDecoder does. WriteExt selects the current
// msgpack spec, which tells str from bin: str decodes as string (convert
// reads scope name, severity_text, trace_id, ... only from strings) and bin
// stays []byte. The default decodes both as []byte.
var handle = func() *codec.MsgpackHandle {
	h := new(codec.MsgpackHandle)
	h.WriteExt = true
	if err := h.SetBytesExt(reflect.TypeFor[output.FLBTime](), 0, &output.FLBTime{}); err != nil {
		panic(fmt.Sprintf("decode: register EventTime ext: %v", err))
	}
	return h
}()

// Result is the outcome of decoding one chunk.
type Result struct {
	// Records are the decoded records, in chunk order, including group
	// markers. Timestamps are output.FLBTime or uint64.
	Records []convert.DecodedRecord
	// Skipped counts dropped log records by reason. Malformed group markers
	// are not log records and are not counted here.
	Skipped map[string]int
	// UndecodedBytes is the number of bytes at the end of the chunk that
	// could not be decoded because the stream is corrupt or truncated.
	UndecodedBytes int
	// Err is the decode error when UndecodedBytes > 0.
	Err error
}

// SkippedTotal returns the number of dropped log records.
func (r Result) SkippedTotal() int {
	n := 0
	for _, v := range r.Skipped {
		n += v
	}
	return n
}

// LogAttrs returns slog attributes that describe the dropped records: the
// total, then one attribute per reason in sorted order. Each value is a
// single token, so key=value log formats stay parseable.
func (r Result) LogAttrs() []slog.Attr {
	attrs := []slog.Attr{slog.Int("dropped", r.SkippedTotal())}
	for _, reason := range slices.Sorted(maps.Keys(r.Skipped)) {
		attrs = append(attrs, slog.Int("dropped."+reason, r.Skipped[reason]))
	}
	return attrs
}

// markerKind classifies a record by its timestamp.
type markerKind int

const (
	notMarker markerKind = iota
	groupStart
	groupEnd
)

// Chunk decodes every record in b.
//
// Envelope group markers get special handling, because skipping one would
// attach the following records to the wrong resource:
//   - A malformed group-end is replaced by a clean one. Only its timestamp
//     matters, so nothing is lost.
//   - After a malformed group-start, the records up to the next marker are
//     dropped (ReasonInvalidGroupStart), because their resource is unknown.
//   - An element whose timestamp cannot be read cannot be identified. It is
//     counted as a dropped record, and the records after it keep their
//     current group, because they are most likely members of it.
func Chunk(b []byte) Result {
	res := Result{Skipped: map[string]int{}}
	dec := codec.NewDecoderBytes(b, handle)
	droppingGroup := false

	for {
		start := dec.NumBytesRead()
		if start >= len(b) {
			return res
		}
		var v any
		if err := dec.Decode(&v); err != nil {
			res.UndecodedBytes = len(b) - start
			res.Err = fmt.Errorf("decode record at byte %d: %w", start, err)
			return res
		}
		if dec.NumBytesRead() <= start {
			// Defensive: never loop without progress.
			res.UndecodedBytes = len(b) - start
			res.Err = errors.New("decoder made no progress")
			return res
		}

		ts, meta, body, reason := parseRecord(v)
		kind := classify(ts)

		switch {
		case kind == groupEnd:
			// Repair a malformed group-end: convert only reads its timestamp.
			if reason != "" {
				body = map[any]any{}
			}
			droppingGroup = false
			res.Records = append(res.Records, convert.DecodedRecord{Timestamp: ts, Record: body})
		case kind == groupStart && reason != "":
			droppingGroup = true
		case kind == groupStart:
			droppingGroup = false
			res.Records = append(res.Records, convert.DecodedRecord{Timestamp: ts, Metadata: meta, Record: body})
		case reason != "":
			res.Skipped[reason]++
		case droppingGroup:
			res.Skipped[ReasonInvalidGroupStart]++
		default:
			res.Records = append(res.Records, convert.DecodedRecord{Timestamp: ts, Metadata: meta, Record: body})
		}
	}
}

// parseRecord validates one decoded element. It returns the normalized
// timestamp whenever it can read one, even if the record is otherwise
// malformed, so the caller can still recognise group markers. meta is the
// v2 metadata map, or nil. reason is empty for a valid record.
func parseRecord(v any) (ts any, meta, body map[any]any, reason string) {
	arr, ok := v.([]any)
	if !ok || len(arr) != 2 {
		return nil, nil, nil, ReasonInvalidRecord
	}

	rawTS := arr[0]
	if header, ok := arr[0].([]any); ok {
		// v2 header [ts, metadata]. The metadata is optional: a header
		// without it, or with a metadata value that is not a map, is
		// accepted with meta nil.
		if len(header) == 0 {
			return nil, nil, nil, ReasonInvalidTimestamp
		}
		rawTS = header[0]
		if len(header) > 1 {
			meta, _ = header[1].(map[any]any)
		}
	}
	ts, ok = normalizeTimestamp(rawTS)
	if !ok {
		return nil, nil, nil, ReasonInvalidTimestamp
	}

	body, ok = arr[1].(map[any]any)
	if !ok {
		return ts, nil, nil, ReasonBodyNotMap
	}
	return ts, meta, body, ""
}

// normalizeTimestamp converts the timestamp forms that Fluent Bit and the
// forward protocol use into the types that convert understands:
// output.FLBTime (EventTime, and float seconds) or uint64 (integer seconds).
func normalizeTimestamp(v any) (any, bool) {
	switch t := v.(type) {
	case output.FLBTime:
		return t, true
	case uint64:
		return t, true
	case int64:
		if t < 0 {
			return nil, false
		}
		return uint64(t), true
	case float64:
		if t < 0 || t > math.MaxInt64 || math.IsNaN(t) {
			return nil, false
		}
		sec, frac := math.Modf(t)
		return output.FLBTime{Time: time.Unix(int64(sec), int64(frac*1e9))}, true
	default:
		return nil, false
	}
}

func classify(ts any) markerKind {
	var sec uint64
	switch t := ts.(type) {
	case output.FLBTime:
		sec = uint64(max(t.Unix(), 0))
	case uint64:
		sec = t
	default:
		return notMarker
	}
	switch sec {
	case groupStartSec:
		return groupStart
	case groupEndSec:
		return groupEnd
	default:
		return notMarker
	}
}
