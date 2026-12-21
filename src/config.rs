use clap::Parser;
use http::Uri;
use std::net::SocketAddr;
use std::time::Duration;

use crate::recorder::FrameMatcher;

/// Lightweight native Rust WebSocket and HTTP relay for zero-downtime backend rollouts.
#[derive(Debug, Clone, Parser)]
#[command(name = "ws-relay", version, about)]
pub struct Config {
    /// Listen address for incoming HTTP and WebSocket connections.
    #[arg(long, env = "WS_RELAY_LISTEN", default_value = "0.0.0.0:8080")]
    pub listen: SocketAddr,

    /// Upstream HTTP base URL (for example http://127.0.0.1:3000).
    #[arg(long, env = "WS_RELAY_UPSTREAM")]
    pub upstream: String,

    /// Frame matchers that record subscribe frames for replay on reconnect.
    /// Format: "prefix:<text>" or "json:<dot.path>=<value>".
    #[arg(
        long = "record-match",
        env = "WS_RELAY_RECORD_MATCH",
        value_delimiter = ','
    )]
    pub record_match: Vec<String>,

    /// Frame matchers that clear matching recorded subscribe frames.
    /// Format: "prefix:<text>" or "json:<dot.path>=<value>".
    #[arg(
        long = "unrecord-match",
        env = "WS_RELAY_UNRECORD_MATCH",
        value_delimiter = ','
    )]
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

    /// Maximum total bytes buffered during an upstream handover.
    #[arg(long, env = "WS_RELAY_MAX_BUFFER_BYTES", default_value_t = 1_048_576)]
    pub max_buffer_bytes: usize,

    /// Maximum bytes buffered for idempotent HTTP request retries.
    /// Larger idempotent requests bypass buffering and stream directly to upstream.
    #[arg(
        long,
        env = "WS_RELAY_MAX_HTTP_RETRY_BODY_BYTES",
        default_value_t = 1_048_576
    )]
    pub max_http_retry_body_bytes: usize,

    /// Initial backoff delay in milliseconds when reconnecting upstream.
    #[arg(long, env = "WS_RELAY_RECONNECT_INITIAL_MS", default_value_t = 25)]
    pub reconnect_initial_ms: u64,

    /// Maximum backoff delay in milliseconds when reconnecting upstream.
    #[arg(long, env = "WS_RELAY_RECONNECT_MAX_MS", default_value_t = 500)]
    pub reconnect_max_ms: u64,

    /// Total time in milliseconds allowed to reconnect upstream before closing downstream.
    #[arg(long, env = "WS_RELAY_RECONNECT_TIMEOUT_MS", default_value_t = 30_000)]
    pub reconnect_timeout_ms: u64,

    /// Connect retry attempts for idempotent HTTP requests.
    #[arg(long, env = "WS_RELAY_HTTP_RETRY_ATTEMPTS", default_value_t = 3)]
    pub http_retry_attempts: usize,

    /// Initial retry delay in milliseconds for idempotent HTTP connect retries.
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
}

/// Parsed upstream connection details.
#[derive(Debug, Clone)]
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
            "https" | "wss" => (443, "wss"),
            other => return Err(format!("unsupported upstream scheme '{other}'")),
        };
        let authority = uri
            .authority()
            .ok_or_else(|| format!("upstream URI '{raw}' is missing a host"))?;
        let host = authority.host().to_string();
        let port = authority.port_u16().unwrap_or(default_port);
        let authority_str =
            if (scheme == "http" && port == 80) || (scheme == "https" && port == 443) {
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

    pub fn ws_uri(&self, path_and_query: &str) -> String {
        let pq = if path_and_query.starts_with('/') {
            path_and_query
        } else {
            "/"
        };
        format!("{}://{}{}", self.ws_scheme, self.authority, pq)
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
    pub max_http_retry_body_bytes: usize,
    pub reconnect_initial: Duration,
    pub reconnect_max: Duration,
    pub reconnect_timeout: Duration,
    pub http_retry_attempts: usize,
    pub http_retry_delay: Duration,
    pub health_path: String,
    pub ready_path: String,
    pub metrics_path: String,
    pub upstream_ready_path: Option<String>,
}

impl RuntimeConfig {
    pub fn from_config(cfg: &Config) -> Result<Self, String> {
        let upstream = UpstreamTarget::parse(&cfg.upstream)?;
        let record_matchers = cfg
            .record_match
            .iter()
            .filter(|s| !s.trim().is_empty())
            .map(|s| FrameMatcher::parse(s))
            .collect::<Result<Vec<_>, _>>()?;
        let unrecord_matchers = cfg
            .unrecord_match
            .iter()
            .filter(|s| !s.trim().is_empty())
            .map(|s| FrameMatcher::parse(s))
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
        Ok(Self {
            upstream,
            record_matchers,
            unrecord_matchers,
            record_key_field: cfg.record_key_field.clone(),
            max_recorded_frames: cfg.max_recorded_frames.max(1),
            max_recorded_bytes: cfg.max_recorded_bytes,
            max_buffer_frames: cfg.max_buffer_frames,
            max_buffer_bytes: cfg.max_buffer_bytes,
            max_http_retry_body_bytes: cfg.max_http_retry_body_bytes,
            reconnect_initial: Duration::from_millis(cfg.reconnect_initial_ms.max(1)),
            reconnect_max: Duration::from_millis(
                cfg.reconnect_max_ms.max(cfg.reconnect_initial_ms.max(1)),
            ),
            reconnect_timeout: Duration::from_millis(cfg.reconnect_timeout_ms.max(1)),
            http_retry_attempts: cfg.http_retry_attempts.max(1),
            http_retry_delay: Duration::from_millis(cfg.http_retry_delay_ms.max(1)),
            health_path: cfg.health_path.clone(),
            ready_path: cfg.ready_path.clone(),
            metrics_path: cfg.metrics_path.clone(),
            upstream_ready_path: cfg.upstream_ready_path.clone(),
        })
    }
}
