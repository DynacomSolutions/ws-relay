# ws-relay

`ws-relay` is a lightweight native Rust WebSocket and HTTP relay for zero-downtime backend rollouts.

## Overview

When a backend pod restarts during a deployment, open WebSocket connections usually drop. `ws-relay` sits in front of the backend service and holds downstream browser WebSocket connections open during upstream restarts.

Key features:

- **Zero-drop WebSocket handover (at-most-once for RPC commands):** Keeps the downstream WebSocket open on restart/transient upstream closes (`1001`, `1006`, `1012`, `1013`, or empty close/EOF), forwards deliberate close codes (such as `1000`, `1008`, `4xxx`) to downstream, buffers client frames in a bounded queue, reconnects with persistent exponential backoff, replays recorded subscribe frames, and flushes buffered frames. Non-subscription Effect RPC requests already sent to a dying upstream have at-most-once delivery semantics: if any are still in flight without an `Exit` at handover, `ws-relay` increments `ws_relay_orphaned_requests_total` and closes downstream with `1012` so the client can fail or retry them instead of hanging.
- **Generic subscribe recorder:** Supports prefix and JSON field matchers (`--record-match`, `--unrecord-match`, `--record-key-field`) with no application-specific logic.
- **Streaming HTTP and SSE pass-through:** Proxies HTTP/1.1 and Server-Sent Events without buffering responses, with connect-failure retries for idempotent methods.
- **Production endpoints:** Exposes `/healthz`, `/readyz` (real upstream reachability check), and Prometheus `/metrics`.
- **Clean SIGTERM drain:** Stops accepting new connections, marks `/readyz` unavailable, and closes active connections cleanly without fixed sleep timers.
- **Small footprint:** Static Rust binary built with LTO and symbol stripping, targeting under 20 MiB RSS per replica.

## Quick start

Run `ws-relay` locally against an upstream HTTP and WebSocket server:

```bash
cargo run -- \
  --listen 0.0.0.0:8080 \
  --upstream http://127.0.0.1:3000 \
  --record-match 'json:type=subscribe' \
  --unrecord-match 'json:type=unsubscribe' \
  --record-key-field channel
```

## Configuration

Every CLI flag also accepts an environment variable:

| Flag | Environment variable | Default | Purpose |
| --- | --- | --- | --- |
| `--listen` | `WS_RELAY_LISTEN` | `0.0.0.0:8080` | Bind address for incoming traffic |
| `--health-listen` | `WS_RELAY_HEALTH_LISTEN` | unset | Optional dedicated bind address for `/healthz` and `/readyz` probes (isolated from client traffic and `--max-connections`) |
| `--upstream` | `WS_RELAY_UPSTREAM` | required | Upstream HTTP base URL |
| `--record-match` | `WS_RELAY_RECORD_MATCH` | empty | Comma-separated or repeated subscribe frame matchers |
| `--unrecord-match` | `WS_RELAY_UNRECORD_MATCH` | empty | Comma-separated or repeated unsubscribe frame matchers |
| `--record-key-field` | `WS_RELAY_RECORD_KEY_FIELD` | unset | Optional JSON dot-path key for matching subscribe and unsubscribe frames |
| `--max-recorded-frames` | `WS_RELAY_MAX_RECORDED_FRAMES` | `256` | Maximum recorded subscribe frames per WebSocket |
| `--max-recorded-bytes` | `WS_RELAY_MAX_RECORDED_BYTES` | `262144` | Maximum total bytes of recorded subscribe frames per WebSocket (256 KiB) |
| `--max-buffer-frames` | `WS_RELAY_MAX_BUFFER_FRAMES` | `256` | Maximum client frames buffered during handover |
| `--max-buffer-bytes` | `WS_RELAY_MAX_BUFFER_BYTES` | `1048576` | Maximum buffered bytes during handover per WebSocket (1 MiB) |
| `--max-total-buffer-bytes` | `WS_RELAY_MAX_TOTAL_BUFFER_BYTES` | `33554432` | Shared handover pool across all sessions (32 MiB; a burst of sessions can exhaust it during an outage, dropping further frames and incrementing `ws_relay_buffered_drops_total`) |
| `--max-ws-message-bytes` | `WS_RELAY_MAX_WS_MESSAGE_BYTES` | `4194304` | Maximum WebSocket message size in bytes on downstream and upstream sockets (4 MiB; closes with `1009` on overflow) |
| `--max-ws-frame-bytes` | `WS_RELAY_MAX_WS_FRAME_BYTES` | `4194304` | Maximum single WebSocket frame payload size in bytes on downstream and upstream sockets (4 MiB; closes with `1009` on overflow) |
| `--max-inflight-requests` | `WS_RELAY_MAX_INFLIGHT_REQUESTS` | `1024` | Maximum in-flight non-subscription RPC requests tracked per WebSocket connection (closes with `1008` on overflow) |
| `--max-inflight-request-bytes` | `WS_RELAY_MAX_INFLIGHT_REQUEST_BYTES` | `262144` | Maximum total bytes of in-flight non-subscription RPC request IDs tracked per WebSocket connection (256 KiB; closes with `1008` on overflow) |
| `--max-http-retry-body-bytes` | `WS_RELAY_MAX_HTTP_RETRY_BODY_BYTES` | `1048576` | Maximum bytes buffered per idempotent HTTP request for retries (1 MiB) |
| `--max-total-http-retry-body-bytes` | `WS_RELAY_MAX_TOTAL_HTTP_RETRY_BODY_BYTES` | `8388608` | Shared global byte budget across all concurrent HTTP retry-body buffers (8 MiB) |
| `--max-connections` | `WS_RELAY_MAX_CONNECTIONS` | `256` | Maximum concurrent downstream TCP connections accepted by the relay |
| `--http-header-read-timeout-ms` | `WS_RELAY_HTTP_HEADER_READ_TIMEOUT_MS` | `15000` | Timeout in milliseconds for reading HTTP/1 request headers |
| `--http-max-buf-bytes` | `WS_RELAY_HTTP_MAX_BUF_BYTES` | `32768` | Maximum HTTP/1 read buffer size in bytes per connection (minimum 8192) |
| `--http-body-read-timeout-ms` | `WS_RELAY_HTTP_BODY_READ_TIMEOUT_MS` | `15000` | Timeout in milliseconds for reading buffered HTTP request and response bodies |
| `--shutdown-drain-timeout-ms` | `WS_RELAY_SHUTDOWN_DRAIN_TIMEOUT_MS` | `10000` | Maximum time in milliseconds to drain active connections on SIGTERM before aborting them |
| `--reconnect-initial-ms` | `WS_RELAY_RECONNECT_INITIAL_MS` | `25` | Initial reconnect backoff in milliseconds |
| `--reconnect-max-ms` | `WS_RELAY_RECONNECT_MAX_MS` | `500` | Maximum reconnect backoff in milliseconds |
| `--reconnect-timeout-ms` | `WS_RELAY_RECONNECT_TIMEOUT_MS` | `30000` | Maximum time to reconnect before closing downstream |
| `--ws-connect-timeout-ms` | `WS_RELAY_WS_CONNECT_TIMEOUT_MS` | `5000` | Per-attempt timeout in milliseconds for upstream WebSocket TCP connect, handshake, and replay |
| `--reconnect-stable-ms` | `WS_RELAY_RECONNECT_STABLE_MS` | `5000` | Minimum time in milliseconds a reconnected upstream must stay healthy before reconnect backoff resets and `ws_relay_seamless_handovers_total` increments |
| `--handover-close-codes` | `WS_RELAY_HANDOVER_CLOSE_CODES` | `1001,1006,1012,1013` | Comma-separated upstream WebSocket close codes that trigger handover instead of forwarding to downstream |
| `--http-retry-attempts` | `WS_RELAY_HTTP_RETRY_ATTEMPTS` | `3` | Legacy flag retained for CLI compatibility; idempotent HTTP retries cover the full `--reconnect-timeout-ms` handover window |
| `--http-retry-delay-ms` | `WS_RELAY_HTTP_RETRY_DELAY_MS` | `50` | Initial retry delay in milliseconds for idempotent HTTP retries (doubles up to `--reconnect-max-ms` until `--reconnect-timeout-ms` expires) |
| `--health-path` | `WS_RELAY_HEALTH_PATH` | `/healthz` | Liveness probe path |
| `--ready-path` | `WS_RELAY_READY_PATH` | `/readyz` | Readiness probe path |
| `--metrics-path` | `WS_RELAY_METRICS_PATH` | `/metrics` | Prometheus metrics path |
| `--upstream-ready-path` | `WS_RELAY_UPSTREAM_READY_PATH` | unset | Optional upstream HTTP path probed by `/readyz` |
| `--app-ping-match` (`--app-ping-frame`) | `WS_RELAY_APP_PING_MATCH` | unset | Optional matcher for hold-window application Ping text frames (`{"_tag":"Ping"}`, `exact:<text>`, `prefix:<text>`, or `json:<dot.path>=<value>`) |
| `--app-pong-frame` | `WS_RELAY_APP_PONG_FRAME` | unset | Optional text frame returned to downstream when `--app-ping-match` matches during handover |
| `--ws-ticket-mint-path` | `WS_RELAY_WS_TICKET_MINT_PATH` | empty | Optional HTTP POST path(s) to associate minted WebSocket tickets with reusable Bearer/Cookie credentials for reconnect re-minting |
| `--ws-ticket-query-param` | `WS_RELAY_WS_TICKET_QUERY_PARAM` | `wsTicket` | Query parameter carrying the short-lived WebSocket ticket |
| `--ws-ticket-response-field` | `WS_RELAY_WS_TICKET_RESPONSE_FIELD` | `ticket` | JSON dot-path field containing the minted ticket string |
| `--ws-ticket-cache-max-entries` | `WS_RELAY_WS_TICKET_CACHE_MAX_ENTRIES` | `1024` | Maximum in-memory ticket-to-credential entries |
| `--ws-ticket-pending-ttl-secs` | `WS_RELAY_WS_TICKET_PENDING_TTL_SECS` | `300` | TTL in seconds for unclaimed minted tickets |
| `--ws-ticket-max-response-bytes` | `WS_RELAY_WS_TICKET_MAX_RESPONSE_BYTES` | `65536` | Maximum bytes inspected for mint HTTP request/response bodies |
| `--hold-cache-path` | `WS_RELAY_HOLD_CACHE_PATH` | empty | Optional GET/HEAD/OPTIONS path(s) whose latest `200 OK` (or `200`/`204` for CORS `OPTIONS` preflights) response (without `Set-Cookie`) is served during upstream handover gaps |
| `--hold-cache-fallback-ms` | `WS_RELAY_HOLD_CACHE_FALLBACK_MS` | `400` | Upstream retry budget in milliseconds before falling back to the cached hold-window response |
| `--hold-cache-max-age-secs` | `WS_RELAY_HOLD_CACHE_MAX_AGE_SECS` | `300` | Maximum age in seconds of a cached hold-window response |
| `--hold-cache-max-response-bytes` | `WS_RELAY_HOLD_CACHE_MAX_RESPONSE_BYTES` | `65536` | Maximum response body bytes cached for `--hold-cache-path` |
| `--hold-cache-max-options-entries` | `WS_RELAY_HOLD_CACHE_MAX_OPTIONS_ENTRIES` | `256` | Maximum cached `OPTIONS` CORS preflight variants retained in memory |
| `--omit-forwarded-for` | `WS_RELAY_OMIT_FORWARDED_FOR` | `false` | Strip incoming `X-Forwarded-For` and `Forwarded` headers and do not append `X-Forwarded-For` on proxied HTTP requests, ticket-mint remints, and WebSocket upgrades |

### Frame matcher syntax

- `effect-stream:<tag>`: Records only Effect RPC `Request` frames with this exact tag and a non-empty string `id`. Client `Interrupt` and server `Exit` drop the matching `requestId`. Use only for idempotent subscription reads. This mode owns its key and cancellation rules. Do not mix it with generic matchers or keys.
- `prefix:<text>`: Matches text or binary frames starting with `<text>`.
- `json:<dot.path>=<value>`: Parses text frames as JSON and compares the scalar value at `<dot.path>`.

When `--record-key-field` is set, an unsubscribe frame clears only recorded frames with the same key value. When it is unset, an unsubscribe frame clears all recorded frames for that connection.

## Metrics

`GET /metrics` exposes Prometheus text metrics:

- `ws_relay_active_websockets`
- `ws_relay_websocket_connections_total`
- `ws_relay_upstream_reconnects_total`
- `ws_relay_seamless_handovers_total`
- `ws_relay_failed_handovers_total`
- `ws_relay_initial_connect_failures_total`
- `ws_relay_handover_client_disconnects_total`
- `ws_relay_orphaned_requests_total`
- `ws_relay_buffered_drops_total`
- `ws_relay_hold_app_pongs_total`
- `ws_relay_ws_ticket_remints_total`
- `ws_relay_ws_ticket_remint_failures_total`
- `ws_relay_http_requests_total`
- `ws_relay_http_errors_total`
- `ws_relay_hold_cache_hits_total`
- `ws_relay_hold_cache_slow_hits_total`
- `ws_relay_hold_cache_options_hits_total`

## Kubernetes deployment

A reusable Helm chart lives in `deploy/chart/`. Container images publish to `ghcr.io/dynacomsolutions/ws-relay`. The chart defaults to `appVersion: "main"` (matching the published GHCR branch tag) and sets `service.sessionAffinity: ClientIP` because `WsTicketStore` and `HoldCacheStore` are in-process per replica; if you sit behind an external gateway or ingress, configure sticky routing there as well.

```bash
helm upgrade --install ws-relay deploy/chart \
  --set upstream=http://my-backend:8080 \
  --set "recordMatch[0]=json:type=subscribe" \
  --set "unrecordMatch[0]=json:type=unsubscribe" \
  --set recordKeyField=channel
```

## Development

Run formatting, lint, tests, and Helm validation:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
helm lint deploy/chart
helm template ws-relay deploy/chart >/dev/null
```
