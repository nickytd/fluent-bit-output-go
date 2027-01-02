# fluent-bit-output-go

[![CI](https://github.com/nickytd/fluent-bit-output-go/actions/workflows/ci.yml/badge.svg)](https://github.com/nickytd/fluent-bit-output-go/actions/workflows/ci.yml)
[![Release](https://github.com/nickytd/fluent-bit-output-go/actions/workflows/release.yml/badge.svg)](https://github.com/nickytd/fluent-bit-output-go/actions/workflows/release.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/nickytd/fluent-bit-output-go)](go.mod)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/nickytd/fluent-bit-output-go?style=flat)](https://github.com/nickytd/fluent-bit-output-go/releases)

A [Fluent Bit](https://fluentbit.io/) output plugin written in Go, compiled as
a C shared library. It converts log records from Fluent Bit's pipeline into
[OpenTelemetry](https://opentelemetry.io/) [plog.Logs](https://pkg.go.dev/go.opentelemetry.io/collector/pdata/plog#Logs) structures, buffers them
in a persistent [bbolt](https://github.com/etcd-io/bbolt) queue on the local
disk, and forwards them to a configurable OTLP target (gRPC, HTTP, or stdout
for debugging).

![plugin](images/fluent-bit-output-go-d2.svg)

The plugin is distributed as a container image published to GHCR and is
intended to run as a Kubernetes initContainer that copies the compiled `.so`
into a shared volume for a co-located `fluent-bit` container to load with `-e`.

## Features

- Handles **standard flat records** — each record becomes a `LogRecord` inside
  a `ResourceLogs` with fields mapped as attributes.
- Handles **OpenTelemetry envelope log groups** — Fluent Bit's grouping
  mechanism that preserves resource and instrumentation-scope metadata across
  records in a batch.
- Maps well-known fields:
  - `body` / `log` / `message` → `LogRecord.Body`
  - `severity_number` → `LogRecord.SeverityNumber`
  - `severity_text` → `LogRecord.SeverityText`
  - `level` → both severity text and severity number (via a level-to-number
    lookup: `debug`/`info`/`warn`/`error`/…), each only if the record does
    not set `severity_text` / `severity_number` itself
  - `trace_id` (32 hex digits) → `LogRecord.TraceID`
  - `span_id` (16 hex digits) → `LogRecord.SpanID`; a `trace_id` or `span_id`
    in any other form is kept as an attribute
  - everything else → `LogRecord.Attributes`
- Keeps **OTLP fields from Fluent Bit's `opentelemetry` input**. That input
  stores every field of a log record except the body in the record's v2
  metadata. The plugin reads them from there: observed timestamp, severity,
  attributes, trace ID, span ID, flags and event name. The body keeps its type
  (a string, number or bool body from `{"log": …}`, a map body as a map), as
  with the built-in `opentelemetry` output. For these records,
  `resource_attributes` applies to the OTLP record attributes.
- **Resource attribute promotion** via `resource_attributes` — a
  comma-separated list of record field names to route to OTLP resource
  attributes instead of log record attributes. Backends such as
  VictoriaLogs automatically promote resource attributes to stream
  fields (indexed), making this key useful for fields like `host.name`,
  `k8s.namespace.name`, `k8s.pod.name`, `k8s.container.name`.
- **Persistent queue** via bbolt B+ tree — records survive plugin/process
  restarts and endpoint outages, then drain in FIFO order when the endpoint
  recovers. Delivery semantics are **at-least-once**: a record enqueued to
  bbolt is only removed after `exp.Export` returns nil, and a crash after
  export but before delete replays the record on the next start.
- **Configurable export target**: stdout (OTLP JSON, for debugging), OTLP/HTTP,
  or OTLP/gRPC.

## Usage

```bash
make run
# or manually:
fluent-bit -e bin/go-out.so -c fluent-bit.yaml
```

The plugin registers as `go-out`. Configure it in your Fluent Bit pipeline:

```yaml
pipeline:
  outputs:
    - name: go-out
      match: "*"
      # queue_dir: /tmp/fluent-bit-bbolt
      # otlp_grpc: localhost:4317
      # otlp_http: http://localhost:4318
      # otlp_http_headers: "Authorization=Bearer token;X-Tenant=acme;VL-Stream-Fields=host.name,severity"
      # resource_attributes: "host.name,k8s.namespace.name,k8s.pod.name,k8s.container.name"
      # timeout: 10s
      # tls_ca_file: /etc/ssl/certs/ca.pem
      # tls_cert_file: /etc/ssl/certs/client.crt
      # tls_key_file: /etc/ssl/private/client.key
```

## Configuration Keys

| Key | Default | Description |
|-----|---------|-------------|
| `id` | auto-increment | Instance identifier used as a log-line prefix, metric label, and the bbolt filename (`<id>.db`). Must match `[A-Za-z0-9._-]+` and be at most 64 characters. |
| `queue_dir` | `/tmp/fluent-bit-bbolt` | Absolute path to the directory holding the per-instance bbolt file (`<id>.db`). Relative paths are rejected. |
| `otlp_grpc` | *(none)* | OTLP gRPC endpoint (e.g. `localhost:4317`) |
| `otlp_http` | *(none)* | OTLP HTTP base URL (e.g. `http://localhost:4318`; `/v1/logs` is appended automatically) |
| `otlp_http_headers` | *(none)* | Semicolon-separated extra HTTP headers for every OTLP/HTTP request (e.g. `Authorization=Bearer token;X-Tenant=acme`). Semicolons are used as delimiter so header values may contain commas (e.g. `VL-Stream-Fields=host.name,severity`). |
| `timeout` | `10s` | Per-request export timeout. Zero means no timeout. |
| `compression` | `gzip` | Request compression for `otlp_http` and `otlp_grpc`: `gzip` or `none`. The OTLP spec requires every server to accept gzip. Log payloads typically shrink several times over. If the backend shows that it cannot decode gzip (HTTP `415`, or gRPC "Decompressor is not installed"), the exporter logs a warning and sends uncompressed from then on. A non-compliant backend that answers gzip with `400` instead needs `compression: none`. |
| `tls_ca_file` | *(none)* | Path to a PEM CA certificate for verifying the remote endpoint. Re-read on every TLS handshake. |
| `tls_cert_file` | *(none)* | Path to a PEM client certificate for mTLS. Requires `tls_key_file`. Re-read on every TLS handshake. |
| `tls_key_file` | *(none)* | Path to a PEM client key for mTLS. Requires `tls_cert_file`. Re-read on every TLS handshake. |
| `tls_insecure_skip_verify` | *(none)* | Skip TLS certificate verification (`true`/`false`). For testing only. |
| `resource_attributes` | *(none)* | Comma-separated record field names to promote to OTLP resource attributes instead of log record attributes (e.g. `host.name,k8s.namespace.name,k8s.pod.name,k8s.container.name`). Resource attributes become stream fields in VictoriaLogs. |

If neither `otlp_grpc` nor `otlp_http` is set, records are emitted as OTLP
JSON on stdout — useful for local debugging. Setting both is rejected at
init time.

The exporters honour the proxy environment variables of the Fluent Bit
process:

- OTLP/HTTP uses `HTTPS_PROXY` for `https://` endpoints, `HTTP_PROXY` for
  `http://` endpoints, and `NO_PROXY` for exceptions. It logs the proxy in use
  at startup (credentials redacted).
- OTLP/gRPC uses `HTTPS_PROXY` and `NO_PROXY` (grpc-go ignores `HTTP_PROXY`).

Give the proxy itself as an `http://` URL (for example
`HTTPS_PROXY=http://proxy:3128`). TLS to the collector is still end to end
through the CONNECT tunnel. An `https://` proxy URL cannot be combined with
the `tls_*` settings, because Go would apply them to the proxy connection as
well; the plugin warns at startup and the exports fail with an explanation.

OTLP/HTTP uses HTTP/2 when the endpoint supports it over TLS, with a PING
health check that closes dead connections.

## Observability

The plugin starts a small HTTP server exposing:

- `/metrics` — Prometheus text format (via the OTel SDK → Prometheus bridge)
- `/debug/pprof/` — Go pprof profiling endpoints, **disabled by default**

The listen address comes from `FLB_GO_OUT_METRICS_ADDR` (default `:2021`). The
server uses a private registry, so it never pollutes the host process's global
Prometheus registry. If the bind fails, observability is silently disabled and
the plugin keeps running.

The pprof endpoints are only registered when `FLB_GO_OUT_PPROF` is set to a
truthy value (e.g. `true`, `1`). They are off by default so the debug surface
is not exposed unless explicitly opted in.

The telemetry server is a **process-wide singleton**: it is started once on
first load and reused across Fluent Bit hot-reloads — it is deliberately not
stopped or rebound on reload. This avoids a port-release race on `:2021` that
could otherwise leave the endpoint down for the pod's lifetime, and keeps
counters accumulating instead of resetting. It lives until the process exits.

Exported metrics (OTel instrument names; Prometheus applies its own
`_total`/unit suffixes on export):

| Metric | Type | Unit | Description |
|--------|------|------|-------------|
| `flbgoout.queue.enqueued` | counter | `{batch}` | Log batches written to the bbolt queue (label `instance`) |
| `flbgoout.queue.exports` | counter | `{entry}` | Queue entries by export outcome (labels `instance`, `status` = `success`, `failure` (kept for retry), or `dropped`). Entries in one request count individually. |
| `flbgoout.queue.depth` | gauge | `{batch}` | Un-drained log batches currently in the queue (label `instance`) |
| `flbgoout.http.requests` | counter | `{request}` | OTLP/HTTP export requests by outcome (label `status`) |
| `flbgoout.http.bytes_sent` | counter | `By` | Bytes sent in OTLP/HTTP request bodies, as on the wire (compressed when `compression: gzip`) |
| `flbgoout.http.duration` | histogram | `s` | OTLP/HTTP export request duration |
| `flbgoout.export.rejected_log_records` | counter | `{record}` | Log records rejected by the backend via OTLP partial success (label `transport`) |
| `flbgoout.plugin.reloads` | counter | `{reload}` | Fluent Bit plugin hot-reloads observed since process start |
| `flbgoout.plugin.skipped_records` | counter | `{record}` | Malformed log records that could not be decoded and were dropped (labels `instance`, `reason` = `invalid_record`, `invalid_timestamp`, `body_not_map`, `invalid_group_start`) |
| `flbgoout.plugin.corrupt_chunks` | counter | `{chunk}` | Chunks with corrupt or truncated bytes; the rest of such a chunk is dropped (label `instance`) |

## Testing

```bash
make unit-test    # unit tests
make e2e-test     # builds .so, starts otelcol, runs fluent-bit, asserts output
make test         # both
```

E2E tests require `fluent-bit` and `otelcol` on PATH. They start an OTel
Collector with the debug exporter, run Fluent Bit with the plugin exporting
via OTLP/HTTP, and assert that log records (resource attributes, severity,
body) appear in the collector's output.

## How It Works

Each Fluent Bit flush call converts msgpack records to `plog.Logs`, serialises
them with `plog.ProtoMarshaler`, and writes the bytes to a per-instance bbolt
file (`<queue_dir>/<id>.db`) under a monotonically-increasing uint64 key.

A single background goroutine drains the queue in FIFO order, calling
`exp.Export` and deleting each key only after a successful export
(at-least-once semantics). It reads up to 100 entries (3 MiB) at a time and
sends them as one request, which makes catching up on a backlog much faster
(for example 500 entries at 5 ms round trip: 5 requests instead of 500). If
the backend rejects such a request permanently, the consumer splits it in
halves until it finds the rejected entry, and delivers the others. On export failure it enters a capped exponential
backoff (500 ms → 30 s) rather than dropping records. Each sleep is
jittered between half the backoff and the full backoff ("equal jitter"), so
many pods do not retry in lockstep after an outage. When the backend asks for
a delay (HTTP `Retry-After`, gRPC `RetryInfo`), the consumer waits at least
that long (capped at 5 minutes, plus 0–20% jitter).

A batch is dropped only when retrying can never succeed:

- the backend rejected that batch itself:
  - HTTP `400` with an OTLP `google.rpc.Status` body (a `400` without one,
    such as a proxy's HTML error page, is retried);
  - HTTP `413`, or gRPC `ResourceExhausted` for a message over the size
    limit;
  - gRPC `InvalidArgument`;
- the stored payload cannot be decoded.

Dropped batches are logged at ERROR level and counted as
`flbgoout.queue.exports{status="dropped"}`. Every other error is retried,
including authentication errors (`401`/`403`, `Unauthenticated`,
`PermissionDenied`), unknown endpoints, and server faults. These affect every
batch, so dropping on them would lose all data during a misconfiguration or
an outage.

As a safety net, after 3 rejections in a row with no successful export in
between, the plugin assumes the backend is misconfigured. It stops dropping,
keeps the batches, and backs off until an export succeeds.

The exporter backend is one of: stdout JSON (debugging), OTLP/HTTP, or
OTLP/gRPC.

## Container image and Kubernetes deployment

The plugin is published as a multi-arch (`linux/amd64` + `linux/arm64`)
container image on GHCR at `ghcr.io/nickytd/fluent-bit-output-go`.

The image is intentionally minimal — it carries `/plugin/go-out.so` (the
compiled shared library) and a small static `copy-plugin` entrypoint. It is
designed to run as a Kubernetes **initContainer** that copies `go-out.so`
onto a shared `emptyDir`, from which the main `fluent-bit` container then
loads it via `-e`.

## Comparison with Fluent Bit's built-in `opentelemetry` output

Fluent Bit ships a native `opentelemetry` output plugin. This plugin fills gaps that matter for production deployments:

| Capability | Built-in `opentelemetry` | This plugin |
|---|---|---|
| **Persistent queue** | No — in-memory retry only, lost on crash | Yes — bbolt on disk, survives restarts |
| **At-least-once delivery** | No | Yes — record deleted only after successful export |
| **Export failure handling** | Drops after retry budget exhausted | Capped exponential backoff (500 ms → 30 s), no retry budget; drops only batches the backend rejects as invalid (400/413, `InvalidArgument`) |
| **Resource attribute promotion** | No | Yes — `resource_attributes` key routes fields to OTLP resource scope |
| **OTel envelope group support** | Native (built-in processor awareness) | Yes — handles `opentelemetry_envelope` sentinel timestamps |
| **Deployment** | Compiled into Fluent Bit | External `.so` loaded via `-e`, shipped as a container initContainer |

**When to prefer this plugin:** you need durable, at-least-once delivery with automatic replay after endpoint downtime or Fluent Bit restarts, or you want fine-grained control over which fields become OTLP resource attributes.

**When the built-in plugin is sufficient:** you can tolerate in-memory retry semantics and your endpoint is reliably reachable.

## License

Apache-2.0 — see [LICENSE](LICENSE) and [LICENSES/](LICENSES/).
