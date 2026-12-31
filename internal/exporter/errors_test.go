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
	"sync"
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

// payloadOf encodes logs the way the queue stores them.
func payloadOf(logs plog.Logs) []byte {
	b, err := (&plog.ProtoMarshaler{}).MarshalLogs(logs)
	if err != nil {
		panic(err)
	}
	return b
}

func oneLogPayload() []byte { return payloadOf(oneLog()) }

func emptyPayload() []byte { return payloadOf(plog.NewLogs()) }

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

// otlpStatusBody is a google.rpc.Status body, as the OTLP collector sends it.
func otlpStatusBody(t *testing.T, msg string) []byte {
	t.Helper()
	body, err := proto.Marshal(&spb.Status{Code: int32(codes.InvalidArgument), Message: msg})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return body
}

func TestHTTPExporterClassifiesStatus(t *testing.T) {
	const protoCT = "application/x-protobuf"
	tests := []struct {
		name          string
		status        int
		contentType   string
		body          []byte
		retryAfter    string
		wantPermanent bool
		wantDelay     time.Duration
		wantInErr     string
	}{
		// A 400 is a payload rejection only when it carries an OTLP
		// google.rpc.Status body. Any other 400 (an nginx HTML page for plain
		// HTTP on an HTTPS port, a WAF, a gateway) hits every batch, so it is
		// retried.
		{name: "400 with OTLP status", status: 400, contentType: protoCT, body: otlpStatusBody(t, "bad timestamp"), wantPermanent: true, wantInErr: "bad timestamp"},
		{name: "400 html from proxy", status: 400, contentType: "text/html", body: []byte("<html>The plain HTTP request was sent to HTTPS port</html>"), wantInErr: "plain HTTP request"},
		{name: "400 without body", status: 400},
		{name: "400 garbage with protobuf type", status: 400, contentType: protoCT, body: []byte{0xff, 0xff, 0xff}},
		// 413 depends on the size of this batch, whoever sends it.
		{name: "413 from collector", status: 413, contentType: protoCT, body: otlpStatusBody(t, "too large"), wantPermanent: true, wantInErr: "too large"},
		{name: "413 html from proxy", status: 413, contentType: "text/html", body: []byte("<html>413 Request Entity Too Large</html>"), wantPermanent: true, wantInErr: "Request Entity Too Large"},
		// Auth and server/config errors affect every batch, so they are
		// retried, never dropped.
		{name: "401", status: 401},
		{name: "403", status: 403},
		{name: "404", status: 404},
		{name: "500", status: 500, contentType: "application/json", body: []byte(`{"message":"boom"}`), wantInErr: "boom"},
		{name: "503", status: 503},
		{name: "429 retry-after seconds", status: 429, retryAfter: "7", wantDelay: 7 * time.Second},
		{name: "503 retry-after seconds", status: 503, retryAfter: "2", wantDelay: 2 * time.Second},
		{name: "429 retry-after garbage", status: 429, retryAfter: "not-a-delay"},
		{name: "429 retry-after huge is capped", status: 429, retryAfter: "99999999999", wantDelay: maxRetryAfter},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				if tt.contentType != "" {
					w.Header().Set("Content-Type", tt.contentType)
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write(tt.body)
			}))
			defer srv.Close()

			exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
			err := exp.Export(context.Background(), oneLogPayload())
			if err == nil {
				t.Fatal("want an error")
			}
			if got := IsPermanent(err); got != tt.wantPermanent {
				t.Fatalf("IsPermanent = %v, want %v (err: %v)", got, tt.wantPermanent, err)
			}
			if tt.wantInErr != "" && !strings.Contains(err.Error(), tt.wantInErr) {
				t.Fatalf("error %q does not contain %q", err, tt.wantInErr)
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

// TestHTTPExporterReusesConnectionAfterError checks that error bodies are
// drained, so a retry reuses the keep-alive connection instead of paying a
// new TCP/TLS handshake against a struggling backend.
func TestHTTPExporterReusesConnectionAfterError(t *testing.T) {
	var mu sync.Mutex
	newConns := 0
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(strings.Repeat("overloaded ", 1000)))
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			mu.Lock()
			newConns++
			mu.Unlock()
		}
	}
	srv.Start()
	defer srv.Close()

	exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
	for range 3 {
		if err := exp.Export(context.Background(), oneLogPayload()); err == nil {
			t.Fatal("want an error")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if newConns != 1 {
		t.Fatalf("got %d connections for 3 requests, want 1 (body not drained)", newConns)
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
	d, ok := RetryDelay(exp.Export(context.Background(), oneLogPayload()))
	// http.TimeFormat has 1 s resolution.
	if !ok || d < 85*time.Second || d > 91*time.Second {
		t.Fatalf("RetryDelay = %v %v, want about 90s", d, ok)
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
		{name: "internal undecodable request", err: status.Error(codes.Internal, "grpc: failed to unmarshal the received message: unexpected EOF"), wantPermanent: true},
		{name: "internal undecodable request, older grpc-go", err: status.Error(codes.Internal, "grpc: error unmarshalling request: proto: cannot parse invalid wire-format data"), wantPermanent: true},
		{name: "unavailable", err: status.Error(codes.Unavailable, "down")},
		{name: "resource exhausted without retry info", err: status.Error(codes.ResourceExhausted, "full")},
		// The gRPC counterpart of HTTP 413: this batch exceeds the server's
		// receive limit, so retrying cannot help.
		{name: "message larger than max", err: status.Error(codes.ResourceExhausted, "grpc: received message larger than max (5242880 vs. 4194304)"), wantPermanent: true},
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

			err = exp.Export(context.Background(), oneLogPayload())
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
