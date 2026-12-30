// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
)

const maxHTTPResponseReadBytes = 1 << 20 // 1 MiB cap on OTLP response body

type httpExporter struct {
	endpoint string
	headers  http.Header
	gzip     *gzipSwitch
	client   *http.Client
	logger   *slog.Logger
	rejected metric.Int64Counter
}

// NewHTTP returns an Exporter that POSTs OTLP/HTTP protobuf to endpoint+"/v1/logs".
// A trailing slash on endpoint is trimmed, and an endpoint that already ends in
// "/v1/logs" is used as-is, so both "https://host" and "https://host/v1/logs"
// resolve to the same target.
// timeout is applied as http.Client.Timeout; zero means no timeout.
// tlsCfg (may be nil) is set on the HTTP transport; nil uses system defaults.
// The transport honours HTTPS_PROXY, HTTP_PROXY, and NO_PROXY.
// mp is used to create request/byte/duration instruments; pass a noop provider to disable.
// headers (may be nil) are attached to every request after Content-Type.
// logger records the proxy in use at startup, and a warning when the backend
// reports an OTLP partial success.
// opts can set the request compression (WithCompression).
func NewHTTP(endpoint string, timeout time.Duration, tlsCfg *tls.Config, mp metric.MeterProvider, headers http.Header, logger *slog.Logger, opts ...Option) Exporter {
	return newHTTPExporter(endpoint, timeout, tlsCfg, mp, headers, logger, http.ProxyFromEnvironment, opts...)
}

// proxyFunc selects the proxy for a request, like http.Transport.Proxy.
type proxyFunc func(*http.Request) (*url.URL, error)

func newHTTPExporter(
	endpoint string,
	timeout time.Duration,
	tlsCfg *tls.Config,
	mp metric.MeterProvider,
	headers http.Header,
	logger *slog.Logger,
	proxy proxyFunc,
	opts ...Option,
) Exporter {
	target := logsEndpoint(endpoint)
	transport := newHTTPTransport(tlsCfg, proxy)
	logProxy(logger, target, proxy, tlsCfg != nil)
	return &httpExporter{
		endpoint: target,
		headers:  headers,
		gzip:     newGzipSwitch(applyOptions(opts).compression, logger, "http"),
		client: &http.Client{
			Timeout:   timeout,
			Transport: newMetricsRoundTripper(transport, mp),
		},
		logger:   logger,
		rejected: newRejectedCounter(mp),
	}
}

// HTTP/2 health check: send a PING after this much read inactivity, and close
// the connection if the PING is not answered in time. Without it, a
// half-open connection (for example after a NAT or conntrack timeout) could
// block the single consumer until the request timeout, or forever with
// timeout 0.
const (
	http2SendPingTimeout = 30 * time.Second
	http2PingTimeout     = 15 * time.Second
)

// newHTTPTransport returns a clone of http.DefaultTransport with tlsCfg and
// proxy set. Starting from the default (instead of a bare http.Transport)
// keeps:
//   - ForceAttemptHTTP2, so a custom TLSClientConfig does not turn off
//     HTTP/2;
//   - dial, keep-alive, and TLS handshake timeouts, and idle-connection
//     limits.
//
// If something has replaced http.DefaultTransport with another
// RoundTripper, an equivalent transport is built instead of panicking inside
// the cgo plugin.
func newHTTPTransport(tlsCfg *tls.Config, proxy proxyFunc) *http.Transport {
	var t *http.Transport
	if def, ok := http.DefaultTransport.(*http.Transport); ok {
		t = def.Clone()
	} else {
		t = &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	t.TLSClientConfig = tlsCfg
	t.Proxy = guardHTTPSProxy(proxy, tlsCfg != nil)
	t.HTTP2 = &http.HTTP2Config{
		SendPingTimeout: http2SendPingTimeout,
		PingTimeout:     http2PingTimeout,
	}
	return t
}

// errHTTPSProxyWithTLS explains why an https:// proxy cannot be used together
// with the plugin's TLS settings.
var errHTTPSProxyWithTLS = errors.New("otlp http: an https:// proxy cannot be combined with the plugin's TLS settings " +
	"(tls_ca_file, tls_cert_file, tls_key_file, tls_insecure_skip_verify), because Go would apply them to the proxy " +
	"connection too; set the proxy URL to http://host:port instead (TLS to the collector stays end to end through " +
	"the CONNECT tunnel)")

// guardHTTPSProxy wraps proxy. net/http uses the transport's TLSClientConfig
// for the TLS connection to an https:// proxy as well as to the collector, so
// the plugin's collector-specific settings (a private CA, a client
// certificate, skip-verify) would be applied to the proxy. With plugin TLS
// settings, an https:// proxy therefore fails with a clear error. An http://
// proxy is not affected: TLS to the collector runs inside the CONNECT tunnel.
func guardHTTPSProxy(proxy proxyFunc, customTLS bool) proxyFunc {
	if proxy == nil || !customTLS {
		return proxy
	}
	return func(req *http.Request) (*url.URL, error) {
		u, err := proxy(req)
		if err == nil && u != nil && u.Scheme == "https" {
			return nil, errHTTPSProxyWithTLS
		}
		return u, err
	}
}

// logProxy logs, once at startup, whether exports to target go through a
// proxy. Credentials in the proxy URL are redacted.
func logProxy(logger *slog.Logger, target string, proxy proxyFunc, customTLS bool) {
	if proxy == nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, target, nil)
	if err != nil {
		return
	}
	u, err := proxy(req)
	if err != nil || u == nil {
		return
	}
	if u.Scheme == "https" && customTLS {
		logger.Warn("otlp http: exports will fail: "+errHTTPSProxyWithTLS.Error(), "proxy", u.Redacted())
		return
	}
	logger.Info("otlp http: exporting through proxy", "proxy", u.Redacted())
}

// logsEndpoint normalizes a configured OTLP/HTTP base into the logs URL,
// avoiding a doubled "//v1/logs" from a trailing slash or a repeated
// "/v1/logs" when the caller already included the signal path.
func logsEndpoint(endpoint string) string {
	trimmed := strings.TrimRight(endpoint, "/")
	if strings.HasSuffix(trimmed, "/v1/logs") {
		return trimmed
	}
	return trimmed + "/v1/logs"
}

func (e *httpExporter) Export(ctx context.Context, logs plog.Logs) error {
	req := plogotlp.NewExportRequestFromLogs(logs)
	body, err := req.MarshalProto()
	if err != nil {
		return fmt.Errorf("marshal proto: %w", err)
	}
	return e.post(ctx, body)
}

// post sends the marshalled request body, gzipped while gzip is on. A 415
// to a gzip request means the backend cannot decode gzip: post then turns
// gzip off for good and sends the same body again uncompressed.
func (e *httpExporter) post(ctx context.Context, body []byte) error {
	useGzip := e.gzip.enabled()
	payload := body
	if useGzip {
		var err error
		if payload, err = gzipBytes(body); err != nil {
			return err
		}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	// User headers first, so they cannot mislabel the body.
	maps.Copy(httpReq.Header, e.headers)
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	if useGzip {
		httpReq.Header.Set("Content-Encoding", "gzip")
	} else {
		httpReq.Header.Del("Content-Encoding")
	}

	resp, err := e.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("http post: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusUnsupportedMediaType && useGzip {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxHTTPResponseReadBytes))
		e.gzip.disable("status 415 to a gzip request")
		return e.post(ctx, body)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return httpStatusError(resp)
	}

	// The backend has already accepted the records (2xx), so parsing the
	// response body is observability-only: a partial-success payload lets us
	// log/count rejected records, but any trouble reading or decoding it must
	// never turn an accepted export into a failure. Returning an error here
	// would preserve the batch and replay already-delivered records forever
	// (see internal/queue/consumer.go). Read unconditionally — chunked or
	// gunzipped responses report ContentLength == -1, so gating on it would
	// silently skip partial-success reporting.
	reader := http.MaxBytesReader(nil, resp.Body, maxHTTPResponseReadBytes)
	data, err := io.ReadAll(reader)
	if err != nil {
		e.logger.Warn("otlp http: reading response body", "err", err)
		return nil
	}
	if len(data) == 0 {
		return nil
	}
	exportResponse := plogotlp.NewExportResponse()
	if err := exportResponse.UnmarshalProto(data); err != nil {
		e.logger.Warn("otlp http: decoding response body", "err", err)
		return nil
	}
	ps := exportResponse.PartialSuccess()
	if ps.RejectedLogRecords() != 0 || ps.ErrorMessage() != "" {
		e.rejected.Add(ctx, ps.RejectedLogRecords(), metric.WithAttributes(
			attribute.String("transport", "http"),
		))
		e.logger.Warn("otlp http partial success",
			"rejected_log_records", ps.RejectedLogRecords(),
			"message", ps.ErrorMessage(),
		)
	}

	return nil
}

func (e *httpExporter) Shutdown(_ context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}

// httpStatusError builds the error for a non-2xx response. It reads (and so
// drains) the response body, which lets the connection be reused for the
// retry.
//   - 413 rejects this batch because of its size: retrying cannot help, so
//     the error is permanent, whoever sends it (collector or proxy).
//   - 400 is permanent only when it carries an OTLP google.rpc.Status body,
//     which is how the collector rejects a payload. Any other 400 (an nginx
//     page for plain HTTP on an HTTPS port, a WAF, a gateway) comes from
//     misconfiguration and hits every batch, so it is retried.
//   - Every other status is retryable. The OTLP spec calls most other 4xx/5xx
//     codes non-retryable, but they mean a wrong endpoint, bad credentials,
//     or a server fault, which affect every batch. Dropping on them would
//     drop all data during a misconfiguration or an outage.
//   - A Retry-After header (seconds or an HTTP date) sets the retry delay.
//
// The error includes the server's message, because for a dropped batch the
// reason is all that is left.
func httpStatusError(resp *http.Response) error {
	msg, isOTLPStatus := responseMessage(resp)
	err := fmt.Errorf("otlp http: status %d", resp.StatusCode)
	if msg != "" {
		err = fmt.Errorf("otlp http: status %d: %s", resp.StatusCode, msg)
	}
	switch {
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		return &PermanentError{Err: err}
	case resp.StatusCode == http.StatusBadRequest && isOTLPStatus:
		return &PermanentError{Err: err}
	}
	if d, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
		return &RetryAfterError{Err: err, Delay: d}
	}
	return err
}

// maxErrorBodySnippet caps how much of a non-OTLP error body goes into an
// error message.
const maxErrorBodySnippet = 256

// responseMessage reads the error response body and returns a message for
// the error, and whether the body is an OTLP google.rpc.Status. Any rest of
// the body beyond the read limit is discarded so the connection can be
// reused.
func responseMessage(resp *http.Response) (string, bool) {
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseReadBytes))
	_, _ = io.Copy(io.Discard, resp.Body)
	if err != nil || len(data) == 0 {
		return "", false
	}
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "application/x-protobuf") {
		var st spb.Status
		if err := proto.Unmarshal(data, &st); err == nil && st.GetMessage() != "" {
			return st.GetMessage(), true
		}
		return "", false
	}
	return bodySnippet(data), false
}

// bodySnippet returns the start of a text body on one line, for logging.
func bodySnippet(data []byte) string {
	if len(data) > maxErrorBodySnippet {
		data = data[:maxErrorBodySnippet]
	}
	return strings.Join(strings.Fields(strings.ToValidUTF8(string(data), "?")), " ")
}

// maxRetryAfter caps a parsed Retry-After value. The consumer applies its own
// lower cap; this one only keeps the conversion from overflowing.
const maxRetryAfter = 24 * time.Hour

// parseRetryAfter parses a Retry-After value: delay seconds or an HTTP date.
func parseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0, false
		}
		return time.Duration(min(secs, int(maxRetryAfter/time.Second))) * time.Second, true
	}
	if when, err := http.ParseTime(v); err == nil {
		return min(max(when.Sub(now), 0), maxRetryAfter), true
	}
	return 0, false
}

// ParseHeaders parses a semicolon-separated list of "Name=Value" pairs into an
// http.Header. An empty string returns an empty header without error. Header
// names are canonicalised via http.CanonicalHeaderKey. Semicolons are used as
// the delimiter (not commas) so that header values containing commas — such as
// "VL-Stream-Fields=host.name,severity" — are parsed correctly.
func ParseHeaders(raw string) (http.Header, error) {
	if raw == "" {
		return http.Header{}, nil
	}
	h := http.Header{}
	for token := range strings.SplitSeq(raw, ";") {
		token = strings.TrimSpace(token)
		name, value, ok := strings.Cut(token, "=")
		if !ok || strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("invalid header %q: expected Name=Value", token)
		}
		h.Set(strings.TrimSpace(name), value)
	}
	return h, nil
}
