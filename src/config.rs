use clap::Parser;
use http::Uri;
use std::net::SocketAddr;
use std::time::Duration;

use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use crate::recorder::{AppPingMatcher, AppPingPongConfig, FrameMatcher};

/// Minimum HTTP/1 buffer size accepted by hyper's `http1::Builder::max_buf_size`.
pub const MIN_HTTP_MAX_BUF_BYTES: usize = 8_192;

/// Lightweight native Rust WebSocket and HTTP relay for zero-downtime backend rollouts.
#[derive(Debug, Clone, Parser)]
#[command(name = "ws-relay", version, about)]
pub struct Config {
    /// Listen address for incoming HTTP and WebSocket connections.
    #[arg(long, env = "WS_RELAY_LISTEN", default_value = "0.0.0.0:8080")]
    pub listen: SocketAddr,

    /// Optional dedicated listen address for `/healthz` and `/readyz` probes.
    /// When set, probes on this port cannot be starved by client traffic on `--listen`.
    #[arg(long, env = "WS_RELAY_HEALTH_LISTEN")]
    pub health_listen: Option<SocketAddr>,

    /// Upstream HTTP base URL (for example http://127.0.0.1:3000).
    #[arg(long, env = "WS_RELAY_UPSTREAM")]
    pub upstream: String,

    /// Frame matchers that record subscribe frames for replay on reconnect.
    /// Format: "prefix:<text>", "json:<dot.path>=<value>", or "effect-stream:<tag>".
    /// Accepts repeated flags, comma-separated lists, or a JSON array of matcher strings.
    #[arg(long = "record-match", env = "WS_RELAY_RECORD_MATCH")]
    pub record_match: Vec<String>,

    /// Frame matchers that clear matching recorded subscribe frames.
    /// Format: "prefix:<text>" or "json:<dot.path>=<value>".
    /// Accepts repeated flags, comma-separated lists, or a JSON array of matcher strings.
    #[arg(long = "unrecord-match", env = "WS_RELAY_UNRECORD_MATCH")]
    pub unrecord_match: Vec<String>,

    /// Optional JSON dot-path key used to match subscribe and unsubscribe frames.
    #[arg(long, env = "WS_RELAY_RECORD_KEY_FIELD")]
    pub record_key_field: Option<String>,

    /// Maximum number of recorded subscribe frames per WebSocket connection.
    #[arg(long, env = "WS_RELAY_MAX_RECORDED_FRAMES", default_value_t = 256)]
    pub max_recorded_frames: usize,

    /// Maximum total bytes of recorded subscribe frames per WebSocket connection.
    #[arg(long, env = "WS_RELAY_MAX_RECORDED_BYTES", default_value_t = 262_144)]
    pub max_recorded_bytes: usize,

    /// Maximum number of client frames buffered during an upstream handover.
    #[arg(long, env = "WS_RELAY_MAX_BUFFER_FRAMES", default_value_t = 256)]
    pub max_buffer_frames: usize,

    /// Maximum total bytes buffered during an upstream handover per WebSocket connection.
    #[arg(long, env = "WS_RELAY_MAX_BUFFER_BYTES", default_value_t = 1_048_576)]
    pub max_buffer_bytes: usize,

    /// Maximum total bytes buffered across all concurrent WebSocket handover buffers.
    #[arg(
        long,
        env = "WS_RELAY_MAX_TOTAL_BUFFER_BYTES",
        default_value_t = 33_554_432
    )]
    pub max_total_buffer_bytes: usize,

    /// Maximum WebSocket message size in bytes enforced on both downstream and upstream sockets.
    #[arg(
        long,
        env = "WS_RELAY_MAX_WS_MESSAGE_BYTES",
        default_value_t = 4_194_304
    )]
    pub max_ws_message_bytes: usize,

    /// Maximum single WebSocket frame size in bytes enforced on both downstream and upstream sockets.
    #[arg(long, env = "WS_RELAY_MAX_WS_FRAME_BYTES", default_value_t = 4_194_304)]
    pub max_ws_frame_bytes: usize,

    /// Maximum number of in-flight non-subscription RPC requests tracked per WebSocket connection.
    #[arg(long, env = "WS_RELAY_MAX_INFLIGHT_REQUESTS", default_value_t = 1024)]
    pub max_inflight_requests: usize,

    /// Maximum total bytes of in-flight non-subscription RPC request IDs tracked per WebSocket connection.
    #[arg(
        long,
        env = "WS_RELAY_MAX_INFLIGHT_REQUEST_BYTES",
        default_value_t = 262_144
    )]
    pub max_inflight_request_bytes: usize,

    /// Maximum bytes buffered for idempotent HTTP request retries.
    /// Larger idempotent requests bypass buffering and stream directly to upstream.
    #[arg(
        long,
        env = "WS_RELAY_MAX_HTTP_RETRY_BODY_BYTES",
        default_value_t = 1_048_576
    )]
    pub max_http_retry_body_bytes: usize,

    /// Maximum total bytes buffered across all concurrent HTTP retry-body buffers.
    #[arg(
        long,
        env = "WS_RELAY_MAX_TOTAL_HTTP_RETRY_BODY_BYTES",
        default_value_t = 8_388_608
    )]
    pub max_total_http_retry_body_bytes: usize,

    /// Maximum number of concurrent downstream TCP connections accepted by the relay.
    #[arg(long, env = "WS_RELAY_MAX_CONNECTIONS", default_value_t = 256)]
    pub max_connections: usize,

    /// Timeout in milliseconds for reading HTTP/1 request headers from downstream clients.
    #[arg(
        long,
        env = "WS_RELAY_HTTP_HEADER_READ_TIMEOUT_MS",
        default_value_t = 15_000
    )]
    pub http_header_read_timeout_ms: u64,

    /// Maximum HTTP/1 read buffer size in bytes per downstream connection (minimum 8192).
    #[arg(long, env = "WS_RELAY_HTTP_MAX_BUF_BYTES", default_value_t = 32_768)]
    pub http_max_buf_bytes: usize,

    /// Timeout in milliseconds for reading buffered HTTP request/response bodies.
    #[arg(
        long,
        env = "WS_RELAY_HTTP_BODY_READ_TIMEOUT_MS",
        default_value_t = 15_000
    )]
    pub http_body_read_timeout_ms: u64,

    /// Maximum time in milliseconds to drain active connections on SIGTERM before aborting them.
    #[arg(
        long,
        env = "WS_RELAY_SHUTDOWN_DRAIN_TIMEOUT_MS",
        default_value_t = 10_000
    )]
    pub shutdown_drain_timeout_ms: u64,

    /// Initial backoff delay in milliseconds when reconnecting upstream.
    #[arg(long, env = "WS_RELAY_RECONNECT_INITIAL_MS", default_value_t = 25)]
    pub reconnect_initial_ms: u64,

    /// Maximum backoff delay in milliseconds when reconnecting upstream.
    #[arg(long, env = "WS_RELAY_RECONNECT_MAX_MS", default_value_t = 500)]
    pub reconnect_max_ms: u64,

    /// Total time in milliseconds allowed to reconnect upstream before closing downstream.
    #[arg(long, env = "WS_RELAY_RECONNECT_TIMEOUT_MS", default_value_t = 30_000)]
    pub reconnect_timeout_ms: u64,

    /// Per-attempt timeout in milliseconds for upstream WebSocket TCP connect, handshake, and replay.
    #[arg(long, env = "WS_RELAY_WS_CONNECT_TIMEOUT_MS", default_value_t = 5_000)]
    pub ws_connect_timeout_ms: u64,

    /// Minimum time in milliseconds a reconnected upstream must stay healthy before reconnect backoff resets.
    #[arg(long, env = "WS_RELAY_RECONNECT_STABLE_MS", default_value_t = 5_000)]
    pub reconnect_stable_ms: u64,

    /// Upstream WebSocket close codes that trigger zero-drop handover instead of forwarding to downstream.
    #[arg(
        long = "handover-close-codes",
        env = "WS_RELAY_HANDOVER_CLOSE_CODES",
        value_delimiter = ',',
        default_values_t = [1001, 1006, 1012, 1013]
    )]
    pub handover_close_codes: Vec<u16>,

    /// Interval in milliseconds between protocol WebSocket Ping frames sent to downstream clients
    /// for dead-peer detection. Set to 0 to disable protocol keepalive pings.
    #[arg(long, env = "WS_RELAY_WS_PING_INTERVAL_MS", default_value_t = 30_000)]
    pub ws_ping_interval_ms: u64,

    /// Maximum time in milliseconds to wait for a Pong (or any frame) after sending a protocol
    /// Ping before closing an idle/dead peer.
    #[arg(long, env = "WS_RELAY_WS_PONG_TIMEOUT_MS", default_value_t = 10_000)]
    pub ws_pong_timeout_ms: u64,

    /// Write timeout in milliseconds for WebSocket frame sends before treating the peer as stalled.
    #[arg(long, env = "WS_RELAY_WS_WRITE_TIMEOUT_MS", default_value_t = 30_000)]
    pub ws_write_timeout_ms: u64,

    /// TCP keepalive idle time in seconds on accepted and upstream sockets. Set to 0 to disable.
    #[arg(long, env = "WS_RELAY_TCP_KEEPALIVE_SECS", default_value_t = 30)]
    pub tcp_keepalive_secs: u64,

    /// TCP keepalive probe interval in seconds on accepted and upstream sockets.
    #[arg(
        long,
        env = "WS_RELAY_TCP_KEEPALIVE_INTERVAL_SECS",
        default_value_t = 10
    )]
    pub tcp_keepalive_interval_secs: u64,

    /// Legacy retry count flag retained for CLI compatibility; idempotent HTTP retries use
    /// bounded exponential backoff across the full `--reconnect-timeout-ms` handover window.
    #[arg(long, env = "WS_RELAY_HTTP_RETRY_ATTEMPTS", default_value_t = 3)]
    pub http_retry_attempts: usize,

    /// Initial retry delay in milliseconds for idempotent HTTP retries (doubles up to
    /// `--reconnect-max-ms` until `--reconnect-timeout-ms` expires).
    #[arg(long, env = "WS_RELAY_HTTP_RETRY_DELAY_MS", default_value_t = 50)]
    pub http_retry_delay_ms: u64,

    /// Path for the liveness endpoint.
    #[arg(long, env = "WS_RELAY_HEALTH_PATH", default_value = "/healthz")]
    pub health_path: String,

    /// Path for the readiness endpoint.
    #[arg(long, env = "WS_RELAY_READY_PATH", default_value = "/readyz")]
    pub ready_path: String,

    /// Path for the Prometheus metrics endpoint.
    #[arg(long, env = "WS_RELAY_METRICS_PATH", default_value = "/metrics")]
    pub metrics_path: String,

    /// Optional upstream HTTP path probed by the readiness endpoint.
    #[arg(long, env = "WS_RELAY_UPSTREAM_READY_PATH")]
    pub upstream_ready_path: Option<String>,

    /// Optional matcher for application-level WebSocket ping frames answered during handover.
    /// Accepts exact text/JSON (for example `{"_tag":"Ping"}`), `exact:<text>`, `prefix:<text>`,
    /// or `json:<dot.path>=<value>`. Must be paired with `--app-pong-frame`.
    #[arg(long, alias = "app-ping-frame", env = "WS_RELAY_APP_PING_MATCH")]
    pub app_ping_match: Option<String>,

    /// Optional text frame sent back to downstream when `--app-ping-match` matches during handover
    /// (for example `{"_tag":"Pong"}`). Must be paired with `--app-ping-match`.
    #[arg(long, env = "WS_RELAY_APP_PONG_FRAME")]
    pub app_pong_frame: Option<String>,

    /// Optional HTTP POST path(s) whose successful JSON ticket responses are associated with the
    /// caller's Authorization Bearer or Cookie header for re-minting during WebSocket handover
    /// (for example `/api/auth/websocket-ticket/rpc`). Disabled when empty.
    #[arg(
        long = "ws-ticket-mint-path",
        env = "WS_RELAY_WS_TICKET_MINT_PATH",
        value_delimiter = ','
    )]
    pub ws_ticket_mint_path: Vec<String>,

    /// Query parameter name carrying the short-lived WebSocket ticket when `--ws-ticket-mint-path`
    /// is enabled.
    #[arg(
        long,
        env = "WS_RELAY_WS_TICKET_QUERY_PARAM",
        default_value = "wsTicket"
    )]
    pub ws_ticket_query_param: String,

    /// JSON dot-path field containing the minted ticket string in `--ws-ticket-mint-path`
    /// responses.
    #[arg(
        long,
        env = "WS_RELAY_WS_TICKET_RESPONSE_FIELD",
        default_value = "ticket"
    )]
    pub ws_ticket_response_field: String,

    /// Maximum number of ticket-to-credential associations held in memory.
    #[arg(
        long,
        env = "WS_RELAY_WS_TICKET_CACHE_MAX_ENTRIES",
        default_value_t = 1024
    )]
    pub ws_ticket_cache_max_entries: usize,

    /// Time-to-live in seconds for unclaimed minted WebSocket tickets in memory.
    #[arg(
        long,
        env = "WS_RELAY_WS_TICKET_PENDING_TTL_SECS",
        default_value_t = 300
    )]
    pub ws_ticket_pending_ttl_secs: u64,

    /// Maximum bytes buffered when inspecting a mint HTTP response or capturing a mint POST body.
    #[arg(
        long,
        env = "WS_RELAY_WS_TICKET_MAX_RESPONSE_BYTES",
        default_value_t = 65_536
    )]
    pub ws_ticket_max_response_bytes: usize,

    /// Optional HTTP GET/HEAD/OPTIONS path(s) whose latest 200 OK (or 200/204 for OPTIONS
    /// preflights) response may be served from memory during an upstream handover gap after
    /// `--hold-cache-fallback-ms` (for example `/.well-known/t3/environment`). Disabled when empty.
    #[arg(
        long = "hold-cache-path",
        env = "WS_RELAY_HOLD_CACHE_PATH",
        value_delimiter = ','
    )]
    pub hold_cache_path: Vec<String>,

    /// Milliseconds to wait for upstream before serving a fresh cached response for
    /// `--hold-cache-path` during a handover gap.
    #[arg(long, env = "WS_RELAY_HOLD_CACHE_FALLBACK_MS", default_value_t = 400)]
    pub hold_cache_fallback_ms: u64,

    /// Maximum age in seconds of a cached `--hold-cache-path` response eligible for handover
    /// fallback.
    #[arg(long, env = "WS_RELAY_HOLD_CACHE_MAX_AGE_SECS", default_value_t = 300)]
    pub hold_cache_max_age_secs: u64,

    /// Maximum response body size in bytes cached for `--hold-cache-path`.
    #[arg(
        long,
        env = "WS_RELAY_HOLD_CACHE_MAX_RESPONSE_BYTES",
        default_value_t = 65_536
    )]
    pub hold_cache_max_response_bytes: usize,

    /// Maximum number of cached `OPTIONS` CORS preflight variants retained in memory for
    /// `--hold-cache-path`.
    #[arg(
        long,
        env = "WS_RELAY_HOLD_CACHE_MAX_OPTIONS_ENTRIES",
        default_value_t = 256
    )]
    pub hold_cache_max_options_entries: usize,

    /// Optional URL of `t3-init`'s `/handover-routes` endpoint for instant blue-green cutover
    /// with active-thread pinning (for example `http://t3-hq.t3-cluster.svc.cluster.local:3774/handover-routes`).
    /// When set, new connections, MCP requests, and unpinned threads cut over immediately to
    /// `activeTarget` (Pod B), while threads listed in `pinnedThreads` stay pinned to their
    /// draining pod (Pod A) until each turn completes.
    #[arg(long, env = "WS_RELAY_HANDOVER_ROUTES_URL")]
    pub handover_routes_url: Option<String>,

    /// Poll interval in milliseconds for `--handover-routes-url`.
    #[arg(long, env = "WS_RELAY_HANDOVER_ROUTES_POLL_MS", default_value_t = 500)]
    pub handover_routes_poll_ms: u64,

    /// Strip incoming `X-Forwarded-For` and `Forwarded` headers and do not append
    /// `X-Forwarded-For` on proxied HTTP requests, ticket-mint remints, and WebSocket upgrades.
    #[arg(long, env = "WS_RELAY_OMIT_FORWARDED_FOR", default_value_t = false)]
    pub omit_forwarded_for: bool,
}

/// Parsed upstream connection details.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamTarget {
    pub host: String,
    pub port: u16,
    pub authority: String,
    pub ws_scheme: &'static str,
}

impl UpstreamTarget {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let uri: Uri = raw
            .parse()
            .map_err(|err| format!("invalid upstream URI '{raw}': {err}"))?;
        let scheme = uri.scheme_str().unwrap_or("http");
        let (default_port, ws_scheme) = match scheme {
            "http" | "ws" => (80, "ws"),
            "https" | "wss" => {
                return Err(format!(
                    "unsupported upstream scheme '{scheme}': TLS upstreams are not supported (use plain http:// or ws://)"
                ));
            }
            other => return Err(format!("unsupported upstream scheme '{other}'")),
        };
        let authority = uri
            .authority()
            .ok_or_else(|| format!("upstream URI '{raw}' is missing a host"))?;
        let host = authority.host().to_string();
        let port = authority.port_u16().unwrap_or(default_port);
        let authority_str = if port == 80 {
            host.clone()
        } else {
            format!("{host}:{port}")
        };
        Ok(Self {
            host,
            port,
            authority: authority_str,
            ws_scheme,
        })
    }

    pub fn socket_addr_string(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    /// Parses a strict `http://` target URL (requiring an explicit `http` scheme and non-empty
    /// host). Used for `--handover-routes-url` and `/handover-routes` JSON targets.
    pub fn parse_http(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("HTTP target URL cannot be empty".to_string());
        }
        let uri: Uri = trimmed
            .parse()
            .map_err(|err| format!("invalid HTTP URL '{trimmed}': {err}"))?;
        match uri.scheme_str() {
            Some("http") => {}
            Some(other) => {
                return Err(format!(
                    "unsupported HTTP URL scheme '{other}' in '{trimmed}': expected http://"
                ));
            }
            None => {
                return Err(format!(
                    "HTTP URL '{trimmed}' must include an explicit http:// scheme"
                ));
            }
        }
        let authority = uri
            .authority()
            .ok_or_else(|| format!("HTTP URL '{trimmed}' is missing a host"))?;
        let host = authority.host().to_string();
        if host.is_empty() {
            return Err(format!("HTTP URL '{trimmed}' is missing a host"));
        }
        let raw_authority = authority.as_str();
        if raw_authority.contains('@') {
            return Err(format!("HTTP URL '{trimmed}' must not contain userinfo"));
        }
        let raw_port = if let Some(rest) = raw_authority.strip_prefix('[') {
            let close = rest
                .find(']')
                .ok_or_else(|| format!("invalid IPv6 host in HTTP URL '{trimmed}'"))?;
            let after = &rest[close + 1..];
            if after.is_empty() {
                None
            } else if let Some(p) = after.strip_prefix(':') {
                Some(p)
            } else {
                return Err(format!("invalid authority in HTTP URL '{trimmed}'"));
            }
        } else {
            raw_authority.split_once(':').map(|(_, p)| p)
        };
        let port = match raw_port {
            Some(port_str) => {
                if port_str.is_empty() {
                    return Err(format!("empty port in HTTP URL '{trimmed}'"));
                }
                let port: u16 = port_str.parse().map_err(|err| {
                    format!("invalid port '{port_str}' in HTTP URL '{trimmed}': {err}")
                })?;
                if port == 0 {
                    return Err(format!("invalid port 0 in HTTP URL '{trimmed}'"));
                }
                port
            }
            None => 80,
        };
        let authority_str = if port == 80 {
            host.clone()
        } else {
            format!("{host}:{port}")
        };
        Ok(Self {
            host,
            port,
            authority: authority_str,
            ws_scheme: "ws",
        })
    }

    pub fn ws_uri(&self, path_and_query: &str) -> String {
        let pq = if path_and_query.starts_with('/') {
            path_and_query
        } else {
            "/"
        };
        format!("{}://{}{}", self.ws_scheme, self.authority, pq)
    }
}

/// Validated configuration for opt-in WebSocket ticket capture and re-minting on reconnect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsTicketMintConfig {
    pub mint_paths: Vec<String>,
    pub query_param: String,
    pub response_field_path: Vec<String>,
    pub cache_max_entries: usize,
    pub pending_ttl: Duration,
    pub max_response_bytes: usize,
}

impl WsTicketMintConfig {
    pub fn matches_path(&self, path: &str) -> bool {
        self.mint_paths.iter().any(|p| p == path)
    }
}

/// Validated configuration for opt-in hold-window stale response fallback on configured
/// GET/HEAD/OPTIONS paths during upstream handover gaps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldCacheConfig {
    pub paths: Vec<String>,
    pub fallback_after: Duration,
    pub max_age: Duration,
    pub max_response_bytes: usize,
    pub max_options_entries: usize,
}

impl HoldCacheConfig {
    pub fn matches_path(&self, path: &str) -> bool {
        self.paths.iter().any(|p| p == path)
    }
}

/// Validated runtime configuration shared across connections.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub upstream: UpstreamTarget,
    pub record_matchers: Vec<FrameMatcher>,
    pub unrecord_matchers: Vec<FrameMatcher>,
    pub record_key_field: Option<String>,
    pub max_recorded_frames: usize,
    pub max_recorded_bytes: usize,
    pub max_buffer_frames: usize,
    pub max_buffer_bytes: usize,
    pub max_total_buffer_bytes: usize,
    pub max_ws_message_bytes: usize,
    pub max_ws_frame_bytes: usize,
    pub max_inflight_requests: usize,
    pub max_inflight_request_bytes: usize,
    pub max_http_retry_body_bytes: usize,
    pub max_total_http_retry_body_bytes: usize,
    pub max_connections: usize,
    pub http_header_read_timeout: Duration,
    pub http_max_buf_bytes: usize,
    pub http_body_read_timeout: Duration,
    pub shutdown_drain_timeout: Duration,
    pub reconnect_initial: Duration,
    pub reconnect_max: Duration,
    pub reconnect_timeout: Duration,
    pub ws_connect_timeout: Duration,
    pub reconnect_stable: Duration,
    pub handover_close_codes: Vec<u16>,
    pub ws_ping_interval: Option<Duration>,
    pub ws_pong_timeout: Duration,
    pub ws_write_timeout: Duration,
    pub tcp_keepalive_idle: Option<Duration>,
    pub tcp_keepalive_interval: Duration,
    pub http_retry_attempts: usize,
    pub http_retry_delay: Duration,
    pub health_path: String,
    pub ready_path: String,
    pub metrics_path: String,
    pub upstream_ready_path: Option<String>,
    pub app_ping_pong: Option<AppPingPongConfig>,
    pub ws_ticket_mint: Option<WsTicketMintConfig>,
    pub hold_cache: Option<HoldCacheConfig>,
    pub handover_routes_url: Option<String>,
    pub handover_routes_poll_interval: Duration,
    pub handover_router: std::sync::Arc<crate::handover_routes::HandoverRouter>,
    pub omit_forwarded_for: bool,
}

impl RuntimeConfig {
    pub fn match_app_ping(&self, msg: &Message) -> Option<Message> {
        self.app_ping_pong
            .as_ref()
            .and_then(|cfg| cfg.match_pong(msg))
    }

    pub fn websocket_config(&self) -> WebSocketConfig {
        WebSocketConfig::default()
            .read_buffer_size(16 * 1024)
            .write_buffer_size(16 * 1024)
            .max_message_size(Some(self.max_ws_message_bytes))
            .max_frame_size(Some(self.max_ws_frame_bytes))
    }

    pub fn from_config(cfg: &Config) -> Result<Self, String> {
        let upstream = UpstreamTarget::parse(&cfg.upstream)?;
        let record_matchers = expand_matcher_specs(&cfg.record_match)?
            .into_iter()
            .map(|s| FrameMatcher::parse(&s))
            .collect::<Result<Vec<_>, _>>()?;
        let unrecord_matchers = expand_matcher_specs(&cfg.unrecord_match)?
            .into_iter()
            .map(|s| FrameMatcher::parse(&s))
            .collect::<Result<Vec<_>, _>>()?;

        let is_stream = |m: &FrameMatcher| matches!(m, FrameMatcher::EffectStream(_));
        if unrecord_matchers.iter().any(is_stream)
            || (record_matchers.iter().any(is_stream)
                && (!record_matchers.iter().all(is_stream)
                    || !unrecord_matchers.is_empty()
                    || cfg.record_key_field.is_some()))
        {
            return Err("effect-stream matchers manage their own request IDs and cancellations and cannot mix with other matchers or keys".into());
        }

        let app_ping_pong = match (&cfg.app_ping_match, &cfg.app_pong_frame) {
            (None, None) => None,
            (Some(match_spec), Some(pong_frame)) => {
                let matcher = AppPingMatcher::parse(match_spec)?;
                if pong_frame.is_empty() {
                    return Err("--app-pong-frame cannot be empty".into());
                }
                Some(AppPingPongConfig {
                    matcher,
                    pong_frame: pong_frame.clone(),
                })
            }
            _ => {
                return Err(
                    "both --app-ping-match and --app-pong-frame must be set together".into(),
                );
            }
        };

        let mint_paths: Vec<String> = cfg
            .ws_ticket_mint_path
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let ws_ticket_mint = if mint_paths.is_empty() {
            None
        } else {
            for path in &mint_paths {
                if !path.starts_with('/')
                    || path.contains('?')
                    || path.contains('#')
                    || path.chars().any(char::is_whitespace)
                {
                    return Err(format!(
                        "--ws-ticket-mint-path must be a clean HTTP path starting with '/': '{path}'"
                    ));
                }
            }
            let query_param = cfg.ws_ticket_query_param.trim().to_string();
            if query_param.is_empty()
                || query_param.contains('=')
                || query_param.contains('&')
                || query_param.contains('?')
                || query_param.contains('#')
                || query_param.chars().any(char::is_whitespace)
            {
                return Err(format!(
                    "--ws-ticket-query-param is invalid: '{}'",
                    cfg.ws_ticket_query_param
                ));
            }
            let raw_field = cfg.ws_ticket_response_field.trim();
            if raw_field.is_empty()
                || raw_field.starts_with('.')
                || raw_field.ends_with('.')
                || raw_field.contains("..")
            {
                return Err(format!(
                    "--ws-ticket-response-field is malformed: '{}'",
                    cfg.ws_ticket_response_field
                ));
            }
            let response_field_path: Vec<String> =
                raw_field.split('.').map(ToString::to_string).collect();
            if response_field_path.iter().any(|seg| seg.trim().is_empty()) {
                return Err(format!(
                    "--ws-ticket-response-field contains empty segment: '{}'",
                    cfg.ws_ticket_response_field
                ));
            }
            Some(WsTicketMintConfig {
                mint_paths,
                query_param,
                response_field_path,
                cache_max_entries: cfg.ws_ticket_cache_max_entries.max(1),
                pending_ttl: Duration::from_secs(cfg.ws_ticket_pending_ttl_secs.max(1)),
                max_response_bytes: cfg.ws_ticket_max_response_bytes.max(1),
            })
        };

        let hold_cache_paths: Vec<String> = cfg
            .hold_cache_path
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let hold_cache = if hold_cache_paths.is_empty() {
            None
        } else {
            for path in &hold_cache_paths {
                if !path.starts_with('/')
                    || path.contains('?')
                    || path.contains('#')
                    || path.chars().any(char::is_whitespace)
                {
                    return Err(format!(
                        "--hold-cache-path must be a clean HTTP path starting with '/': '{path}'"
                    ));
                }
            }
            Some(HoldCacheConfig {
                paths: hold_cache_paths,
                fallback_after: Duration::from_millis(cfg.hold_cache_fallback_ms.max(1)),
                max_age: Duration::from_secs(cfg.hold_cache_max_age_secs.max(1)),
                max_response_bytes: cfg.hold_cache_max_response_bytes.max(1),
                max_options_entries: cfg.hold_cache_max_options_entries.max(1),
            })
        };

        if cfg.max_total_buffer_bytes == 0 {
            return Err("--max-total-buffer-bytes must be greater than 0".into());
        }
        if cfg.max_connections == 0 {
            return Err("--max-connections must be at least 1".into());
        }
        if cfg.max_connections > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(format!(
                "--max-connections must not exceed {}",
                tokio::sync::Semaphore::MAX_PERMITS
            ));
        }
        if cfg.http_max_buf_bytes < MIN_HTTP_MAX_BUF_BYTES {
            return Err(format!(
                "--http-max-buf-bytes must be at least {MIN_HTTP_MAX_BUF_BYTES}"
            ));
        }
        if cfg.max_ws_message_bytes == 0 {
            return Err("--max-ws-message-bytes must be greater than 0".into());
        }
        if cfg.max_ws_frame_bytes == 0 {
            return Err("--max-ws-frame-bytes must be greater than 0".into());
        }
        if cfg.max_ws_frame_bytes > cfg.max_ws_message_bytes {
            return Err("--max-ws-frame-bytes cannot exceed --max-ws-message-bytes".into());
        }
        if cfg.max_inflight_requests == 0 {
            return Err("--max-inflight-requests must be greater than 0".into());
        }
        if cfg.max_inflight_request_bytes == 0 {
            return Err("--max-inflight-request-bytes must be greater than 0".into());
        }
        for &code in &cfg.handover_close_codes {
            if code < 1000 {
                return Err(format!(
                    "--handover-close-codes contains invalid WebSocket close code: {code}"
                ));
            }
        }
        if cfg.ws_pong_timeout_ms == 0 {
            return Err("--ws-pong-timeout-ms must be greater than 0".into());
        }
        if cfg.ws_write_timeout_ms == 0 {
            return Err("--ws-write-timeout-ms must be greater than 0".into());
        }
        if cfg.tcp_keepalive_interval_secs == 0 {
            return Err("--tcp-keepalive-interval-secs must be greater than 0".into());
        }

        if cfg.handover_routes_poll_ms == 0 {
            return Err("--handover-routes-poll-ms must be greater than 0".into());
        }

        let handover_routes_url = cfg
            .handover_routes_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        if let Some(ref raw_url) = handover_routes_url {
            UpstreamTarget::parse_http(raw_url)
                .map_err(|err| format!("invalid --handover-routes-url: {err}"))?;
        }
        let handover_routes_poll_interval =
            Duration::from_millis(cfg.handover_routes_poll_ms.max(100));
        let handover_router = std::sync::Arc::new(crate::handover_routes::HandoverRouter::new(
            upstream.clone(),
            handover_routes_url.clone(),
            handover_routes_poll_interval,
        ));

        Ok(Self {
            upstream,
            record_matchers,
            unrecord_matchers,
            record_key_field: cfg.record_key_field.clone(),
            max_recorded_frames: cfg.max_recorded_frames.max(1),
            max_recorded_bytes: cfg.max_recorded_bytes,
            max_buffer_frames: cfg.max_buffer_frames,
            max_buffer_bytes: cfg.max_buffer_bytes,
            max_total_buffer_bytes: cfg.max_total_buffer_bytes,
            max_ws_message_bytes: cfg.max_ws_message_bytes,
            max_ws_frame_bytes: cfg.max_ws_frame_bytes,
            max_inflight_requests: cfg.max_inflight_requests,
            max_inflight_request_bytes: cfg.max_inflight_request_bytes,
            max_http_retry_body_bytes: cfg.max_http_retry_body_bytes,
            max_total_http_retry_body_bytes: cfg.max_total_http_retry_body_bytes,
            max_connections: cfg.max_connections,
            http_header_read_timeout: Duration::from_millis(cfg.http_header_read_timeout_ms.max(1)),
            http_max_buf_bytes: cfg.http_max_buf_bytes,
            http_body_read_timeout: Duration::from_millis(cfg.http_body_read_timeout_ms.max(1)),
            shutdown_drain_timeout: Duration::from_millis(cfg.shutdown_drain_timeout_ms.max(1)),
            reconnect_initial: Duration::from_millis(cfg.reconnect_initial_ms.max(1)),
            reconnect_max: Duration::from_millis(
                cfg.reconnect_max_ms.max(cfg.reconnect_initial_ms.max(1)),
            ),
            reconnect_timeout: Duration::from_millis(cfg.reconnect_timeout_ms.max(1)),
            ws_connect_timeout: Duration::from_millis(cfg.ws_connect_timeout_ms.max(1)),
            reconnect_stable: Duration::from_millis(cfg.reconnect_stable_ms),
            handover_close_codes: cfg.handover_close_codes.clone(),
            ws_ping_interval: (cfg.ws_ping_interval_ms > 0)
                .then(|| Duration::from_millis(cfg.ws_ping_interval_ms)),
            ws_pong_timeout: Duration::from_millis(cfg.ws_pong_timeout_ms.max(1)),
            ws_write_timeout: Duration::from_millis(cfg.ws_write_timeout_ms.max(1)),
            tcp_keepalive_idle: (cfg.tcp_keepalive_secs > 0)
                .then(|| Duration::from_secs(cfg.tcp_keepalive_secs)),
            tcp_keepalive_interval: Duration::from_secs(cfg.tcp_keepalive_interval_secs.max(1)),
            http_retry_attempts: cfg.http_retry_attempts.max(1),
            http_retry_delay: Duration::from_millis(cfg.http_retry_delay_ms.max(1)),
            health_path: cfg.health_path.clone(),
            ready_path: cfg.ready_path.clone(),
            metrics_path: cfg.metrics_path.clone(),
            upstream_ready_path: cfg.upstream_ready_path.clone(),
            app_ping_pong,
            ws_ticket_mint,
            hold_cache,
            handover_routes_url,
            handover_routes_poll_interval,
            handover_router,
            omit_forwarded_for: cfg.omit_forwarded_for,
        })
    }
}

/// Expands raw CLI/env matcher specifications into individual matcher strings.
///
/// Supports:
/// - Repeated CLI flags (`--record-match 'prefix:{"a":1,"b":2}' --record-match 'json:type=sub'`)
/// - A JSON string array (`'["prefix:{\"a\":1,\"b\":2}","json:type=sub"]'`)
/// - Comma-separated lists (`'effect-stream:a,effect-stream:b'`), while preserving commas inside
///   a single `prefix:` spec when the comma is not followed by a known matcher scheme.
fn expand_matcher_specs(raw_specs: &[String]) -> Result<Vec<String>, String> {
    let mut expanded = Vec::new();
    for raw in raw_specs {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('[') {
            let items: Vec<String> = serde_json::from_str(trimmed).map_err(|err| {
                format!("invalid JSON array for frame matcher list '{raw}': {err}")
            })?;
            for item in items {
                let item_trimmed = item.trim();
                if !item_trimmed.is_empty() {
                    expanded.push(item_trimmed.to_string());
                }
            }
            continue;
        }
        // Split comma-separated matcher lists while preserving commas inside any `prefix:` matcher
        // (whether `prefix:` appears first or after other schemes like `json:` / `effect-stream:`).
        let parts: Vec<&str> = trimmed.split(',').collect();
        let mut current: Option<String> = None;
        for part in parts {
            let candidate = part.trim_start();
            let starts_scheme = candidate.starts_with("prefix:")
                || candidate.starts_with("json:")
                || candidate.starts_with("effect-stream:");
            if let Some(ref mut cur) = current {
                if starts_scheme {
                    let finished = cur.trim();
                    if !finished.is_empty() {
                        expanded.push(finished.to_string());
                    }
                    *cur = candidate.to_string();
                } else if cur.starts_with("prefix:") {
                    cur.push(',');
                    cur.push_str(part);
                } else {
                    let finished = cur.trim();
                    if !finished.is_empty() {
                        expanded.push(finished.to_string());
                    }
                    let next = part.trim();
                    if !next.is_empty() {
                        *cur = next.to_string();
                    } else {
                        current = None;
                    }
                }
            } else {
                let next = if starts_scheme {
                    candidate
                } else {
                    part.trim()
                };
                if !next.is_empty() {
                    current = Some(next.to_string());
                }
            }
        }
        if let Some(cur) = current {
            let finished = cur.trim();
            if !finished.is_empty() {
                expanded.push(finished.to_string());
            }
        }
    }
    Ok(expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_target_rejects_tls_schemes() {
        for raw in [
            "https://example.com",
            "https://127.0.0.1:8443",
            "wss://example.com/ws",
            "wss://127.0.0.1:8443",
        ] {
            let err = UpstreamTarget::parse(raw).expect_err(&format!("expected {raw} to fail"));
            assert!(
                err.contains("TLS upstreams are not supported"),
                "unexpected error for {raw}: {err}"
            );
        }

        let http_target = UpstreamTarget::parse("http://127.0.0.1:3773").unwrap();
        assert_eq!(http_target.host, "127.0.0.1");
        assert_eq!(http_target.port, 3773);
        assert_eq!(http_target.ws_scheme, "ws");

        let ws_target = UpstreamTarget::parse("ws://example.com").unwrap();
        assert_eq!(ws_target.port, 80);
        assert_eq!(ws_target.authority, "example.com");
        assert_eq!(ws_target.ws_scheme, "ws");
    }

    #[test]
    fn omit_forwarded_for_defaults_false_and_parses_flag() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        let default_cfg = RuntimeConfig::from_config(&Config::parse_from(base)).unwrap();
        assert!(!default_cfg.omit_forwarded_for);

        let enabled_cfg = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--omit-forwarded-for"]),
        ))
        .unwrap();
        assert!(enabled_cfg.omit_forwarded_for);
    }

    #[test]
    fn app_ping_pong_config_requires_pair_and_non_empty_values() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        // Default unset succeeds with None.
        let cfg = RuntimeConfig::from_config(&Config::parse_from(base)).unwrap();
        assert!(cfg.app_ping_pong.is_none());
        assert!(cfg.ws_ticket_mint.is_none());

        // Setting both succeeds (both --app-ping-match and alias --app-ping-frame).
        let cfg = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--app-ping-match",
            r#"{"_tag":"Ping"}"#,
            "--app-pong-frame",
            r#"{"_tag":"Pong"}"#,
        ])))
        .unwrap();
        assert!(cfg.app_ping_pong.is_some());

        let cfg_alias = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--app-ping-frame",
            r#"{"_tag":"Ping"}"#,
            "--app-pong-frame",
            r#"{"_tag":"Pong"}"#,
        ])))
        .unwrap();
        assert!(cfg_alias.app_ping_pong.is_some());

        // Setting only one fails.
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(
                base.into_iter()
                    .chain(["--app-ping-match", r#"{"_tag":"Ping"}"#]),
            ))
            .is_err()
        );
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(
                base.into_iter()
                    .chain(["--app-pong-frame", r#"{"_tag":"Pong"}"#]),
            ))
            .is_err()
        );
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
                "--app-ping-match",
                r#"{"_tag":"Ping"}"#,
                "--app-pong-frame",
                "",
            ])))
            .is_err()
        );
    }

    #[test]
    fn ws_ticket_mint_config_validates_paths_param_and_field() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        let cfg = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--ws-ticket-mint-path",
            "/api/auth/websocket-ticket/rpc,/api/auth/websocket-ticket",
            "--ws-ticket-query-param",
            "wsTicket",
            "--ws-ticket-response-field",
            "ticket",
        ])))
        .unwrap();
        let mint = cfg.ws_ticket_mint.unwrap();
        assert_eq!(
            mint.mint_paths,
            vec![
                "/api/auth/websocket-ticket/rpc",
                "/api/auth/websocket-ticket"
            ]
        );
        assert_eq!(mint.query_param, "wsTicket");
        assert_eq!(mint.response_field_path, vec!["ticket"]);

        // Invalid path (missing leading slash or contains query).
        for bad_path in ["api/auth/ticket", "/api/auth/ticket?foo=1", "/bad path"] {
            assert!(
                RuntimeConfig::from_config(&Config::parse_from(
                    base.into_iter().chain(["--ws-ticket-mint-path", bad_path]),
                ))
                .is_err()
            );
        }

        // Invalid query param or response field.
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
                "--ws-ticket-mint-path",
                "/api/auth/websocket-ticket/rpc",
                "--ws-ticket-query-param",
                "bad=key",
            ])))
            .is_err()
        );
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
                "--ws-ticket-mint-path",
                "/api/auth/websocket-ticket/rpc",
                "--ws-ticket-response-field",
                "data..ticket",
            ])))
            .is_err()
        );
    }

    #[test]
    fn hold_cache_config_validates_paths() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        // Empty default and whitespace-only values leave hold_cache disabled.
        let cfg = RuntimeConfig::from_config(&Config::parse_from(base)).unwrap();
        assert!(cfg.hold_cache.is_none());

        let cfg_blank = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--hold-cache-path", "   "]),
        ))
        .unwrap();
        assert!(cfg_blank.hold_cache.is_none());

        // Valid paths populate HoldCacheConfig.
        let cfg = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--hold-cache-path",
            "/.well-known/t3/environment, /api/health",
            "--hold-cache-fallback-ms",
            "250",
            "--hold-cache-max-age-secs",
            "90",
            "--hold-cache-max-response-bytes",
            "4096",
            "--hold-cache-max-options-entries",
            "128",
        ])))
        .unwrap();
        let hc = cfg.hold_cache.expect("hold_cache enabled");
        assert_eq!(hc.paths, vec!["/.well-known/t3/environment", "/api/health"]);
        assert!(hc.matches_path("/.well-known/t3/environment"));
        assert!(hc.matches_path("/api/health"));
        assert!(!hc.matches_path("/other"));
        assert_eq!(hc.fallback_after, Duration::from_millis(250));
        assert_eq!(hc.max_age, Duration::from_secs(90));
        assert_eq!(hc.max_response_bytes, 4096);
        assert_eq!(hc.max_options_entries, 128);

        // Invalid paths (missing leading '/', '?', '#', or whitespace) fail validation.
        for bad_path in [
            "well-known/t3/environment",
            "/.well-known/t3/environment?foo=1",
            "/.well-known/t3/environment#frag",
            "/bad path",
            "/bad\tpath",
        ] {
            assert!(
                RuntimeConfig::from_config(&Config::parse_from(
                    base.into_iter().chain(["--hold-cache-path", bad_path]),
                ))
                .is_err(),
                "expected invalid --hold-cache-path '{bad_path}' to fail"
            );
        }
    }

    #[test]
    fn http_bounds_and_drain_config_defaults_and_validation() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];
        let parsed_default = Config::parse_from(base);
        assert!(parsed_default.health_listen.is_none());
        let cfg = RuntimeConfig::from_config(&parsed_default).unwrap();
        assert_eq!(cfg.max_connections, 256);
        assert_eq!(cfg.max_total_buffer_bytes, 33_554_432);
        assert_eq!(cfg.http_header_read_timeout, Duration::from_secs(15));
        assert_eq!(cfg.http_max_buf_bytes, 32_768);
        assert_eq!(cfg.http_body_read_timeout, Duration::from_secs(15));
        assert_eq!(cfg.max_total_http_retry_body_bytes, 8_388_608);
        assert_eq!(cfg.shutdown_drain_timeout, Duration::from_secs(10));

        let parsed_health =
            Config::parse_from(base.into_iter().chain(["--health-listen", "0.0.0.0:8081"]));
        assert_eq!(
            parsed_health.health_listen,
            Some("0.0.0.0:8081".parse().unwrap())
        );

        assert!(
            RuntimeConfig::from_config(&Config::parse_from(
                base.into_iter().chain(["--max-total-buffer-bytes", "0"]),
            ))
            .is_err()
        );
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(
                base.into_iter().chain(["--max-connections", "0"]),
            ))
            .is_err()
        );
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(
                base.into_iter().chain(["--http-max-buf-bytes", "4096"]),
            ))
            .is_err()
        );
        let custom = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--max-total-buffer-bytes",
            "4194304",
            "--max-connections",
            "64",
            "--http-header-read-timeout-ms",
            "2500",
            "--http-max-buf-bytes",
            "16384",
            "--http-body-read-timeout-ms",
            "3000",
            "--max-total-http-retry-body-bytes",
            "524288",
            "--shutdown-drain-timeout-ms",
            "1500",
        ])))
        .unwrap();
        assert_eq!(custom.max_total_buffer_bytes, 4_194_304);
        assert_eq!(custom.max_connections, 64);
        assert_eq!(custom.http_header_read_timeout, Duration::from_millis(2500));
        assert_eq!(custom.http_max_buf_bytes, 16_384);
        assert_eq!(custom.http_body_read_timeout, Duration::from_millis(3000));
        assert_eq!(custom.max_total_http_retry_body_bytes, 524_288);
        assert_eq!(custom.shutdown_drain_timeout, Duration::from_millis(1500));
    }

    #[test]
    fn ws_limits_timeouts_and_handover_close_codes_config_validation() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        let defaults = RuntimeConfig::from_config(&Config::parse_from(base)).unwrap();
        assert_eq!(defaults.max_ws_message_bytes, 4_194_304);
        assert_eq!(defaults.max_ws_frame_bytes, 4_194_304);
        assert_eq!(defaults.max_inflight_requests, 1024);
        assert_eq!(defaults.max_inflight_request_bytes, 262_144);
        assert_eq!(defaults.ws_connect_timeout, Duration::from_secs(5));
        assert_eq!(defaults.reconnect_stable, Duration::from_secs(5));
        assert_eq!(defaults.handover_close_codes, vec![1001, 1006, 1012, 1013]);
        let ws_cfg = defaults.websocket_config();
        assert_eq!(ws_cfg.read_buffer_size, 16 * 1024);
        assert_eq!(ws_cfg.write_buffer_size, 16 * 1024);
        assert_eq!(ws_cfg.max_message_size, Some(4_194_304));
        assert_eq!(ws_cfg.max_frame_size, Some(4_194_304));

        let custom = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--max-ws-message-bytes",
            "65536",
            "--max-ws-frame-bytes",
            "16384",
            "--max-inflight-requests",
            "128",
            "--max-inflight-request-bytes",
            "8192",
            "--ws-connect-timeout-ms",
            "1500",
            "--reconnect-stable-ms",
            "2000",
            "--handover-close-codes",
            "1001,1012",
        ])))
        .unwrap();
        assert_eq!(custom.max_ws_message_bytes, 65_536);
        assert_eq!(custom.max_ws_frame_bytes, 16_384);
        assert_eq!(custom.max_inflight_requests, 128);
        assert_eq!(custom.max_inflight_request_bytes, 8_192);
        assert_eq!(custom.ws_connect_timeout, Duration::from_millis(1_500));
        assert_eq!(custom.reconnect_stable, Duration::from_millis(2_000));
        assert_eq!(custom.handover_close_codes, vec![1001, 1012]);

        // Zero message/frame/in-flight limits or frame > message fail validation.
        for bad_args in [
            ["--max-ws-message-bytes", "0"].as_slice(),
            ["--max-ws-frame-bytes", "0"].as_slice(),
            ["--max-inflight-requests", "0"].as_slice(),
            ["--max-inflight-request-bytes", "0"].as_slice(),
            [
                "--max-ws-message-bytes",
                "1024",
                "--max-ws-frame-bytes",
                "2048",
            ]
            .as_slice(),
            ["--handover-close-codes", "999"].as_slice(),
            ["--ws-pong-timeout-ms", "0"].as_slice(),
            ["--ws-write-timeout-ms", "0"].as_slice(),
            ["--tcp-keepalive-interval-secs", "0"].as_slice(),
        ] {
            assert!(
                RuntimeConfig::from_config(&Config::parse_from(
                    base.into_iter().chain(bad_args.iter().copied()),
                ))
                .is_err(),
                "expected invalid args {bad_args:?} to fail"
            );
        }
    }

    #[test]
    fn f32_record_matchers_reject_unknown_schemes_and_preserve_commas_in_prefixes() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        // Unknown / mistyped scheme must be rejected at config parse time instead of being
        // silently treated as a literal prefix.
        for bad in ["jsn:type=subscribe", "subscribe", "regex:^foo"] {
            assert!(
                RuntimeConfig::from_config(&Config::parse_from(
                    base.into_iter().chain(["--record-match", bad]),
                ))
                .is_err(),
                "expected unknown matcher scheme {bad:?} to be rejected"
            );
        }

        // Prefix containing a comma inside JSON is preserved intact as a single matcher.
        let comma_prefix = r#"prefix:{"type":"subscribe","channel":"alpha""#;
        let cfg = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--record-match", comma_prefix]),
        ))
        .unwrap();
        assert_eq!(cfg.record_matchers.len(), 1);
        assert!(cfg.record_matchers[0].matches(
            &tokio_tungstenite::tungstenite::Message::Text(
                r#"{"type":"subscribe","channel":"alpha","extra":1}"#.into()
            ),
            None
        ));

        // JSON array syntax allows multiple comma-containing matchers in a single flag/env var.
        let json_array = r#"["prefix:{\"a\":1,\"b\":2","json:type=subscribe"]"#;
        let cfg_array = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--record-match", json_array]),
        ))
        .unwrap();
        assert_eq!(cfg_array.record_matchers.len(), 2);

        // Comma-separated known schemes still work for backward compatibility.
        let cfg_csv = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter()
                .chain(["--record-match", "json:type=sub,json:type=watch"]),
        ))
        .unwrap();
        assert_eq!(cfg_csv.record_matchers.len(), 2);

        // L1: Mixed matcher list where a later `prefix:` matcher contains commas.
        let mixed = r#"json:type=sub,prefix:{"type":"watch","channel":"alpha",json:type=ping"#;
        let cfg_mixed = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--record-match", mixed]),
        ))
        .unwrap();
        assert_eq!(cfg_mixed.record_matchers.len(), 3);
        assert!(cfg_mixed.record_matchers[1].matches(
            &tokio_tungstenite::tungstenite::Message::Text(
                r#"{"type":"watch","channel":"alpha","extra":1}"#.into()
            ),
            None
        ));
    }

    #[test]
    fn m4_handover_routes_config_rejects_invalid_url_and_zero_poll_ms() {
        let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

        // Valid http:// URLs succeed.
        let ok_cfg = RuntimeConfig::from_config(&Config::parse_from(base.into_iter().chain([
            "--handover-routes-url",
            "http://127.0.0.1:3774/handover-routes",
            "--handover-routes-poll-ms",
            "250",
        ])))
        .unwrap();
        assert_eq!(
            ok_cfg.handover_routes_url.as_deref(),
            Some("http://127.0.0.1:3774/handover-routes")
        );
        assert_eq!(
            ok_cfg.handover_routes_poll_interval,
            Duration::from_millis(250)
        );

        // Zero poll interval must be rejected at startup.
        let zero_poll = RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--handover-routes-poll-ms", "0"]),
        ));
        assert!(
            zero_poll.is_err(),
            "expected --handover-routes-poll-ms 0 to be rejected"
        );

        // Non-http schemes, missing host, or invalid URIs must be rejected at startup.
        for bad_url in [
            "https://127.0.0.1:3774/handover-routes",
            "ws://127.0.0.1:3774/handover-routes",
            "ftp://127.0.0.1:3774/handover-routes",
            "127.0.0.1:3774/handover-routes",
            "http:///handover-routes",
            "http://",
            "http://10.0.0.1:99999/handover-routes",
            "http://10.0.0.1:abc/handover-routes",
            "http://10.0.0.1:0/handover-routes",
            "http://10.0.0.1:/handover-routes",
            "not a valid uri",
        ] {
            let res = RuntimeConfig::from_config(&Config::parse_from(
                base.into_iter().chain(["--handover-routes-url", bad_url]),
            ));
            assert!(
                res.is_err(),
                "expected invalid --handover-routes-url {bad_url:?} to be rejected"
            );
        }
    }
}
