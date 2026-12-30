// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric/noop"
)

// TestHTTPExporterUsesHTTP2WithTLS checks that a custom TLS config (here a
// CA file, as the plugin builds it) does not turn off HTTP/2. A bare
// http.Transport with a TLSClientConfig only speaks HTTP/1.1.
func TestHTTPExporterUsesHTTP2WithTLS(t *testing.T) {
	var mu sync.Mutex
	var proto string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		proto = r.Proto
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, pemBytes, 0o600); err != nil {
		t.Fatalf("write CA: %v", err)
	}
	tlsCfg, err := NewDynamicTLSConfig(TLSSettings{CAFile: caFile})
	if err != nil {
		t.Fatalf("NewDynamicTLSConfig: %v", err)
	}

	exp := NewHTTP(srv.URL, 0, tlsCfg, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
	defer func() { _ = exp.Shutdown(context.Background()) }()
	if err := exp.Export(context.Background(), plog.NewLogs()); err != nil {
		t.Fatalf("Export: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if proto != "HTTP/2.0" {
		t.Fatalf("request used %q, want HTTP/2.0", proto)
	}
}

// TestNewHTTPTransportDefaults checks that the transport starts from Go's
// default transport: proxy from the environment (HTTPS_PROXY, HTTP_PROXY,
// NO_PROXY), dial and TLS handshake timeouts, idle-connection limits, HTTP/2,
// and an HTTP/2 health check. Go reads the proxy variables once per process,
// so the proxy is checked by function identity rather than with t.Setenv.
func TestNewHTTPTransportDefaults(t *testing.T) {
	tr := newHTTPTransport(nil, http.ProxyFromEnvironment)

	if tr.Proxy == nil || reflect.ValueOf(tr.Proxy).Pointer() != reflect.ValueOf(http.ProxyFromEnvironment).Pointer() {
		t.Fatal("Proxy is not http.ProxyFromEnvironment")
	}
	if !tr.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 is off")
	}
	if tr.DialContext == nil || tr.TLSHandshakeTimeout == 0 || tr.IdleConnTimeout == 0 || tr.MaxIdleConns == 0 {
		t.Fatalf("missing default timeouts or limits: %+v", tr)
	}
	// Without a health check, a half-open HTTP/2 connection could block the
	// single consumer for as long as the request timeout (forever with
	// timeout 0).
	if tr.HTTP2 == nil || tr.HTTP2.SendPingTimeout == 0 || tr.HTTP2.PingTimeout == 0 {
		t.Fatalf("HTTP/2 health check not configured: %+v", tr.HTTP2)
	}

	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if tr := newHTTPTransport(cfg, http.ProxyFromEnvironment); tr.TLSClientConfig != cfg {
		t.Fatal("TLSClientConfig not set")
	}
	if def := http.DefaultTransport.(*http.Transport); def.TLSClientConfig == cfg {
		t.Fatal("http.DefaultTransport was modified instead of cloned")
	}
}

// roundTripperFunc adapts a function to http.RoundTripper.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestNewHTTPTransportWhenDefaultIsReplaced checks that a replaced
// http.DefaultTransport (for example by instrumentation) does not panic
// inside the cgo plugin, and that the fallback keeps the same defaults.
func TestNewHTTPTransportWhenDefaultIsReplaced(t *testing.T) {
	orig := http.DefaultTransport
	http.DefaultTransport = roundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	t.Cleanup(func() { http.DefaultTransport = orig })

	tr := newHTTPTransport(nil, http.ProxyFromEnvironment)
	if tr.Proxy == nil || !tr.ForceAttemptHTTP2 || tr.DialContext == nil || tr.TLSHandshakeTimeout == 0 {
		t.Fatalf("fallback transport is missing defaults: %+v", tr)
	}
}

// connectProxy is a minimal HTTP CONNECT proxy. It records the targets it
// tunnels to.
func connectProxy(t *testing.T) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var targets []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		mu.Lock()
		targets = append(targets, r.Host)
		mu.Unlock()
		upstream, err := net.Dial("tcp", r.Host) // #nosec G704 -- test proxy, dials the loopback test collector
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("proxy: no hijacker")
			return
		}
		client, _, err := hj.Hijack()
		if err != nil {
			t.Errorf("proxy: hijack: %v", err)
			return
		}
		_, _ = client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
		go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
		go func() { _, _ = io.Copy(client, upstream); _ = client.Close() }()
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(targets)
	}
}

// tlsCollector starts an HTTPS OTLP endpoint and returns it with a TLS
// config built from a CA file, the way the plugin builds it.
func tlsCollector(t *testing.T) (*httptest.Server, *tls.Config) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, pemBytes, 0o600); err != nil {
		t.Fatalf("write CA: %v", err)
	}
	cfg, err := NewDynamicTLSConfig(TLSSettings{CAFile: caFile})
	if err != nil {
		t.Fatalf("NewDynamicTLSConfig: %v", err)
	}
	return srv, cfg
}

// TestHTTPExporterThroughHTTPProxy checks the common proxy setup: an
// http:// proxy tunnels (CONNECT) to a TLS collector with a private CA, and
// TLS to the collector stays end to end.
func TestHTTPExporterThroughHTTPProxy(t *testing.T) {
	proxy, targets := connectProxy(t)
	collector, tlsCfg := tlsCollector(t)
	proxyURL, _ := url.Parse(proxy.URL)

	exp := newHTTPExporter(collector.URL, 5*time.Second, tlsCfg, noop.NewMeterProvider(), nil,
		slog.New(slog.DiscardHandler), http.ProxyURL(proxyURL))
	defer func() { _ = exp.Shutdown(context.Background()) }()

	if err := exp.Export(context.Background(), plog.NewLogs()); err != nil {
		t.Fatalf("Export through proxy: %v", err)
	}
	want := strings.TrimPrefix(collector.URL, "https://")
	if got := targets(); len(got) != 1 || got[0] != want {
		t.Fatalf("proxy tunnelled to %v, want [%s]", got, want)
	}
}

// TestHTTPExporterRejectsHTTPSProxyWithCustomTLS checks the guard: net/http
// uses the transport's TLS config for the TLS connection to an https://
// proxy too, so the plugin's collector-specific TLS settings would be applied
// to the proxy. That combination fails with a clear error instead.
func TestHTTPExporterRejectsHTTPSProxyWithCustomTLS(t *testing.T) {
	collector, tlsCfg := tlsCollector(t)
	proxyURL, _ := url.Parse("https://proxy.invalid:3128")

	exp := newHTTPExporter(collector.URL, 5*time.Second, tlsCfg, noop.NewMeterProvider(), nil,
		slog.New(slog.DiscardHandler), http.ProxyURL(proxyURL))
	defer func() { _ = exp.Shutdown(context.Background()) }()

	err := exp.Export(context.Background(), plog.NewLogs())
	if err == nil || !strings.Contains(err.Error(), "http://") {
		t.Fatalf("got %v, want an error that says to use an http:// proxy URL", err)
	}
	if IsPermanent(err) {
		t.Fatal("a proxy configuration error must not drop data")
	}

	// Without plugin TLS settings, an https:// proxy is allowed.
	tr := newHTTPTransport(nil, http.ProxyURL(proxyURL))
	req, _ := http.NewRequest(http.MethodPost, collector.URL, nil)
	if u, err := tr.Proxy(req); err != nil || u.String() != proxyURL.String() {
		t.Fatalf("without plugin TLS: got %v %v, want %v", u, err, proxyURL)
	}
}

// TestHTTPExporterLogsProxyAtStartup checks that the exporter says at
// startup whether it uses a proxy (credentials redacted), and warns about an
// https:// proxy combined with plugin TLS settings.
func TestHTTPExporterLogsProxyAtStartup(t *testing.T) {
	tests := []struct {
		name     string
		proxy    string
		tls      bool
		want     string
		wantNot  string
		wantWarn bool
	}{
		{name: "http proxy", proxy: "http://user:secret@proxy.local:3128", want: "proxy.local:3128", wantNot: "secret"}, // #nosec G101 -- fake credential, checks that it is redacted
		{name: "https proxy with plugin TLS", proxy: "https://proxy.local:3128", tls: true, want: "http://", wantWarn: true},
		{name: "no proxy", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			proxy := func(*http.Request) (*url.URL, error) { return nil, nil }
			if tt.proxy != "" {
				u, _ := url.Parse(tt.proxy)
				proxy = http.ProxyURL(u)
			}
			var cfg *tls.Config
			if tt.tls {
				cfg = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			exp := newHTTPExporter("https://collector.local:4318", time.Second, cfg, noop.NewMeterProvider(), nil, logger, proxy)
			_ = exp.Shutdown(context.Background())

			out := buf.String()
			if tt.want == "" && strings.Contains(out, "proxy") {
				t.Fatalf("unexpected proxy log: %s", out)
			}
			if tt.want != "" && !strings.Contains(out, tt.want) {
				t.Fatalf("log %q does not contain %q", out, tt.want)
			}
			if tt.wantNot != "" && strings.Contains(out, tt.wantNot) {
				t.Fatalf("log %q leaks %q", out, tt.wantNot)
			}
			if got := strings.Contains(out, "level=WARN"); got != tt.wantWarn {
				t.Fatalf("WARN logged = %v, want %v: %s", got, tt.wantWarn, out)
			}
		})
	}
}

// TestHTTPExporterShutdownClosesIdleConnections checks that Shutdown reaches
// the transport through the metrics round tripper, so a hot reload does not
// leave the old exporter's keep-alive connections open.
func TestHTTPExporterShutdownClosesIdleConnections(t *testing.T) {
	closed := make(chan struct{}, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateClosed {
			select {
			case closed <- struct{}{}:
			default:
			}
		}
	}
	srv.Start()
	defer srv.Close()

	exp := NewHTTP(srv.URL, 5*time.Second, nil, noop.NewMeterProvider(), nil, slog.New(slog.DiscardHandler))
	if err := exp.Export(context.Background(), plog.NewLogs()); err != nil {
		t.Fatalf("Export: %v", err)
	}
	_ = exp.Shutdown(context.Background())

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("idle connection still open after Shutdown")
	}
}
