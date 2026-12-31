// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	grpcotel "google.golang.org/grpc/stats/opentelemetry"
	"google.golang.org/grpc/status"
)

type grpcExporter struct {
	gzip     *gzipSwitch
	conn     *grpc.ClientConn
	timeout  time.Duration
	logger   *slog.Logger
	rejected metric.Int64Counter
}

// NewGRPC returns an Exporter that calls the OTLP logs Export RPC with the
// stored request bytes (see rawCodec).
// timeout is applied per Export call via context.WithTimeout; zero means no timeout.
// tlsCfg (may be nil) selects transport credentials: nil → insecure, non-nil → TLS.
// mp is used to register gRPC client metrics via stats/opentelemetry; pass a noop provider to disable.
// logger records a warning when the backend reports an OTLP partial success.
// opts can set the request compression (WithCompression).
func NewGRPC(endpoint string, timeout time.Duration, tlsCfg *tls.Config, mp metric.MeterProvider, logger *slog.Logger, opts ...Option) (Exporter, error) {
	creds := insecure.NewCredentials()
	if tlsCfg != nil {
		creds = credentials.NewTLS(tlsCfg)
	}
	otelOpt := grpcotel.DialOption(grpcotel.Options{
		MetricsOptions: grpcotel.MetricsOptions{
			MeterProvider: mp,
		},
	})
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(creds), otelOpt)
	if err != nil {
		return nil, fmt.Errorf("grpc dial: %w", err)
	}
	return &grpcExporter{
		gzip:     newGzipSwitch(applyOptions(opts).compression, logger, "grpc"),
		conn:     conn,
		timeout:  timeout,
		logger:   logger,
		rejected: newRejectedCounter(mp),
	}, nil
}

// Export sends payload, the protobuf ExportLogsServiceRequest, as it is.
func (e *grpcExporter) Export(ctx context.Context, payload []byte) error {
	if e.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.timeout)
		defer cancel()
	}
	respBytes, err := e.export(ctx, rawMessage(payload))
	if err != nil {
		return grpcStatusError(err)
	}
	// The backend has accepted the records, so the response is only read to
	// report a partial success; a bad response must not fail the export.
	resp := plogotlp.NewExportResponse()
	if err := resp.UnmarshalProto(respBytes); err != nil {
		e.logger.Warn("otlp grpc: decoding response", "err", err)
		return nil
	}
	ps := resp.PartialSuccess()
	if ps.RejectedLogRecords() != 0 || ps.ErrorMessage() != "" {
		e.rejected.Add(ctx, ps.RejectedLogRecords(), metric.WithAttributes(
			attribute.String("transport", "grpc"),
		))
		e.logger.Warn("otlp grpc partial success",
			"rejected_log_records", ps.RejectedLogRecords(),
			"message", ps.ErrorMessage(),
		)
	}
	return nil
}

// export calls the Export RPC with req, gzipped while gzip is on. If the
// server has no gzip decompressor, export turns gzip off for good and sends
// req again uncompressed.
func (e *grpcExporter) export(ctx context.Context, req rawMessage) (rawMessage, error) {
	if !e.gzip.enabled() {
		return e.invoke(ctx, req)
	}
	resp, err := e.invoke(ctx, req, grpc.UseCompressor(grpcCompressorName))
	if err != nil && isDecompressorMissing(err) {
		e.gzip.disable(err.Error())
		return e.invoke(ctx, req)
	}
	return resp, err
}

func (e *grpcExporter) invoke(ctx context.Context, req rawMessage, opts ...grpc.CallOption) (rawMessage, error) {
	var resp rawMessage
	opts = append(opts, grpc.ForceCodecV2(rawCodec{}))
	err := e.conn.Invoke(ctx, logsExportMethod, req, &resp, opts...)
	return resp, err
}

// gzipOn reports whether requests are still gzipped.
func (e *grpcExporter) gzipOn() bool { return e.gzip.enabled() }

// isDecompressorMissing reports whether err is grpc-go's answer from a
// server without the request's compressor: Unimplemented "grpc:
// Decompressor is not installed for grpc-encoding ...". grpc-go has no
// dedicated detail for it, so the message is matched.
func isDecompressorMissing(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Unimplemented && strings.Contains(st.Message(), "Decompressor is not installed")
}

// grpcStatusError classifies an Export error.
//   - InvalidArgument rejects this batch: retrying cannot help, so the error
//     is permanent.
//   - Internal "grpc: failed to unmarshal the received message" (older
//     grpc-go: "grpc: error unmarshalling request") is how a grpc-go server
//     rejects a payload it cannot decode (a corrupt queue entry). It is
//     permanent too; other Internal errors are retried.
//   - ResourceExhausted for a message over the size limit is the gRPC
//     counterpart of HTTP 413, so it is permanent too. Other
//     ResourceExhausted errors mean the server is overloaded and are retried.
//   - Every other code is retryable. The OTLP spec calls several other codes
//     non-retryable (Unauthenticated, PermissionDenied, Unimplemented,
//     Internal, ...), but they affect every batch, so dropping on them would
//     drop all data during a misconfiguration or an outage.
//   - A RetryInfo detail sets the retry delay.
func grpcStatusError(err error) error {
	wrapped := fmt.Errorf("grpc export: %w", err)
	st, ok := status.FromError(err)
	if !ok {
		return wrapped
	}
	if st.Code() == codes.InvalidArgument || isMessageTooLarge(st) || isUndecodableRequest(st) {
		return &PermanentError{Err: wrapped}
	}
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok && ri.GetRetryDelay() != nil {
			return &RetryAfterError{Err: wrapped, Delay: max(ri.GetRetryDelay().AsDuration(), 0)}
		}
	}
	return wrapped
}

// isMessageTooLarge reports whether st is grpc-go's size-limit rejection
// ("grpc: received message larger than max", or "trying to send message
// larger than max" on the client side). grpc-go has no dedicated code or
// detail for it, so the message is matched.
func isMessageTooLarge(st *status.Status) bool {
	return st.Code() == codes.ResourceExhausted && strings.Contains(st.Message(), "message larger than max")
}

// isUndecodableRequest reports whether st is a grpc-go server's rejection of
// a request that its codec cannot decode. grpc-go has no dedicated code or
// detail for it, so the message is matched (current and older wording). The
// client can produce the same wording for a response it cannot decode, but
// rawCodec never fails to decode, so here it always means the request.
func isUndecodableRequest(st *status.Status) bool {
	if st.Code() != codes.Internal {
		return false
	}
	msg := st.Message()
	return strings.Contains(msg, "failed to unmarshal the received message") ||
		strings.Contains(msg, "error unmarshalling request")
}

func (e *grpcExporter) Shutdown(_ context.Context) error {
	return e.conn.Close()
}
