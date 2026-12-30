// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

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
// NO_PROXY), dial and TLS handshake timeouts, idle-connection limits, and
// HTTP/2. Go reads the proxy variables once per process, so the proxy is
// checked by function identity rather than with t.Setenv.
func TestNewHTTPTransportDefaults(t *testing.T) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	tr := newHTTPTransport(cfg)

	if tr.Proxy == nil || reflect.ValueOf(tr.Proxy).Pointer() != reflect.ValueOf(http.ProxyFromEnvironment).Pointer() {
		t.Fatal("Proxy is not http.ProxyFromEnvironment")
	}
	if !tr.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 is off")
	}
	if tr.TLSClientConfig != cfg {
		t.Fatal("TLSClientConfig not set")
	}
	if tr.DialContext == nil || tr.TLSHandshakeTimeout == 0 || tr.IdleConnTimeout == 0 || tr.MaxIdleConns == 0 {
		t.Fatalf("missing default timeouts or limits: %+v", tr)
	}
	if def := http.DefaultTransport.(*http.Transport); def.TLSClientConfig == cfg {
		t.Fatal("http.DefaultTransport was modified instead of cloned")
	}
}
