// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"fmt"

	"google.golang.org/grpc/mem"
)

// logsExportMethod is the OTLP logs Export RPC.
const logsExportMethod = "/opentelemetry.proto.collector.logs.v1.LogsService/Export"

// rawMessage is an already-encoded protobuf message.
type rawMessage []byte

// rawCodec passes encoded protobuf bytes through unchanged, so the exporter
// can send the stored ExportLogsServiceRequest bytes without decoding and
// re-encoding them. Its name is "proto", so the request still carries the
// standard application/grpc+proto content type and the server decodes it
// with its normal protobuf codec.
type rawCodec struct{}

func (rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	m, ok := v.(rawMessage)
	if !ok {
		return nil, fmt.Errorf("raw codec: cannot marshal %T", v)
	}
	return mem.BufferSlice{mem.SliceBuffer(m)}, nil
}

func (rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	m, ok := v.(*rawMessage)
	if !ok {
		return fmt.Errorf("raw codec: cannot unmarshal into %T", v)
	}
	*m = data.Materialize()
	return nil
}

func (rawCodec) Name() string { return "proto" }
