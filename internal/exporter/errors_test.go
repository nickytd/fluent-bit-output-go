// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func oneLog() plog.Logs {
	logs := plog.NewLogs()
	logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
	return logs
}

func TestIsPermanentAndRetryDelay(t *testing.T) {
	base := errors.New("boom")
	if IsPermanent(base) {
		t.Fatal("plain error must not be permanent")
	}
	if !IsPermanent(fmt.Errorf("wrapped: %w", &PermanentError{Err: base})) {
		t.Fatal("wrapped PermanentError must be permanent")
	}
	if _, ok := RetryDelay(base); ok {
		t.Fatal("plain error must not carry a retry delay")
	}
	d, ok := RetryDelay(fmt.Errorf("wrapped: %w", &RetryAfterError{Err: base, Delay: 3 * time.Second}))
	if !ok || d != 3*time.Second {
		t.Fatalf("got %v %v, want 3s true", d, ok)
	}
}

func TestHTTPExporterClassifiesStatus(t *testing.T) {
	tests := []struct {
		status        int
		header        string
		wantPermanent bool
		wantDelay     time.Duration
	}{
		{status: http.StatusBadRequest, wantPermanent: true},
		{status: http.StatusRequestEntityTooLarge, wantPermanent: true},
		// Auth and server/config errors affect every batch, so they are
		// retried, never dropped.
		{status: http.StatusUnauthorized},
		{status: http.StatusForbidden},
		{status: http.StatusNotFound},
		{status: http.StatusInternalServerError},
		{status: http.StatusServiceUnavailable},
		{status: http.StatusTooManyRequests, header: "7", wantDelay: 7 * time.Second},
		{status: http.StatusServiceUnavailable, header: "2", wantDelay: 2 * time.Second},
		{status: http.StatusTooManyRequests, header: "not-a-delay"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d %s", tt.status, tt.header), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.header != "" {
					w.Header().Set("Retry-After", tt.header)
				}
				w.WriteHeader(tt.status)
			}))
			defer srv.Close()

			exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
			err := exp.Export(context.Background(), oneLog())
			if err == nil {
				t.Fatal("want an error")
			}
			if got := IsPermanent(err); got != tt.wantPermanent {
				t.Fatalf("IsPermanent = %v, want %v (err: %v)", got, tt.wantPermanent, err)
			}
			d, ok := RetryDelay(err)
			if tt.wantDelay == 0 && ok {
				t.Fatalf("unexpected retry delay %v", d)
			}
			if tt.wantDelay != 0 && (!ok || d != tt.wantDelay) {
				t.Fatalf("RetryDelay = %v %v, want %v", d, ok, tt.wantDelay)
			}
		})
	}
}

func TestHTTPExporterRetryAfterDate(t *testing.T) {
	when := time.Now().Add(90 * time.Second).UTC()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", when.Format(http.TimeFormat))
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
	d, ok := RetryDelay(exp.Export(context.Background(), oneLog()))
	// http.TimeFormat has 1 s resolution.
	if !ok || d < 85*time.Second || d > 91*time.Second {
		t.Fatalf("RetryDelay = %v %v, want about 90s", d, ok)
	}
}

// TestHTTPExporterPermanentErrorMessage checks that the message from the
// google.rpc.Status response body ends up in the error, because the batch is
// dropped and the reason is all that is left.
func TestHTTPExporterPermanentErrorMessage(t *testing.T) {
	body, err := proto.Marshal(&spb.Status{Code: int32(codes.InvalidArgument), Message: "log record too large"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
	err = exp.Export(context.Background(), oneLog())
	if !IsPermanent(err) || !strings.Contains(err.Error(), "log record too large") {
		t.Fatalf("got %v, want a permanent error with the server message", err)
	}
}

// fakeOTLPServer returns err from every Export call.
type fakeOTLPServer struct {
	plogotlp.UnimplementedGRPCServer
	err error
}

func (s *fakeOTLPServer) Export(context.Context, plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	return plogotlp.NewExportResponse(), s.err
}

func startFakeGRPC(t *testing.T, err error) string {
	t.Helper()
	lis, lerr := net.Listen("tcp", "127.0.0.1:0")
	if lerr != nil {
		t.Fatalf("listen: %v", lerr)
	}
	s := grpc.NewServer()
	plogotlp.RegisterGRPCServer(s, &fakeOTLPServer{err: err})
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return lis.Addr().String()
}

func withRetryInfo(t *testing.T, c codes.Code, delay time.Duration) error {
	t.Helper()
	st, err := status.New(c, "slow down").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(delay)})
	if err != nil {
		t.Fatalf("with details: %v", err)
	}
	return st.Err()
}

func TestGRPCExporterClassifiesStatus(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantPermanent bool
		wantDelay     time.Duration
	}{
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "bad batch"), wantPermanent: true},
		{name: "unauthenticated", err: status.Error(codes.Unauthenticated, "no token")},
		{name: "permission denied", err: status.Error(codes.PermissionDenied, "nope")},
		{name: "unimplemented", err: status.Error(codes.Unimplemented, "wrong service")},
		{name: "internal", err: status.Error(codes.Internal, "bug")},
		{name: "unavailable", err: status.Error(codes.Unavailable, "down")},
		{name: "resource exhausted without retry info", err: status.Error(codes.ResourceExhausted, "full")},
		{name: "unavailable with retry info", err: withRetryInfo(t, codes.Unavailable, 4*time.Second), wantDelay: 4 * time.Second},
		{name: "resource exhausted with retry info", err: withRetryInfo(t, codes.ResourceExhausted, time.Second), wantDelay: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr := startFakeGRPC(t, tt.err)
			exp, err := NewGRPC(addr, 5*time.Second, nil, noop.NewMeterProvider(), slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatalf("NewGRPC: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

			err = exp.Export(context.Background(), oneLog())
			if err == nil {
				t.Fatal("want an error")
			}
			if got := IsPermanent(err); got != tt.wantPermanent {
				t.Fatalf("IsPermanent = %v, want %v (err: %v)", got, tt.wantPermanent, err)
			}
			d, ok := RetryDelay(err)
			if tt.wantDelay == 0 && ok {
				t.Fatalf("unexpected retry delay %v", d)
			}
			if tt.wantDelay != 0 && (!ok || d != tt.wantDelay) {
				t.Fatalf("RetryDelay = %v %v, want %v", d, ok, tt.wantDelay)
			}
		})
	}
}
