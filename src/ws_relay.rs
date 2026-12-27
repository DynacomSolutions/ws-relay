use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{
    CONNECTION, HOST, HeaderName, HeaderValue, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY,
    SEC_WEBSOCKET_PROTOCOL, SET_COOKIE, UPGRADE,
};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::error::CapacityError;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{WebSocketStream, client_async_with_config};
use tracing::{debug, info, warn};

use crate::config::{RuntimeConfig, WsTicketMintConfig};
use crate::http_proxy::{RemintError, remint_ws_ticket_once};
use crate::metrics::Metrics;
use crate::recorder::{
    BufferPushOutcome, FrameBuffer, FrameRecorder, GlobalHandoverBufferBudget,
    InFlightLimitExceeded, ObserveOutcome,
};
use crate::ticket_store::{TicketLease, WsTicketStore, extract_query_param, replace_query_param};

type ProxyBody = BoxBody<Bytes, hyper::Error>;
type DownstreamWs = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;
type UpstreamWs = WebSocketStream<TcpStream>;

const WS_WRITER_QUEUE_CAPACITY: usize = 64;

struct ActiveWsGuard {
    metrics: Arc<Metrics>,
}

impl ActiveWsGuard {
    fn new(metrics: Arc<Metrics>) -> Self {
        metrics.active_websockets.fetch_add(1, Ordering::Relaxed);
        metrics
            .websocket_connections_total
            .fetch_add(1, Ordering::Relaxed);
        Self { metrics }
    }
}

impl Drop for ActiveWsGuard {
    fn drop(&mut self) {
        self.metrics
            .active_websockets
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// Redacts all query parameter values (and userinfo/fragment if present) from a URI string so
/// secrets like `wsTicket`, `dpop`, `token`, `auth`, `key`, and `secret` never appear in logs.
pub fn redact_uri_str(raw: &str) -> String {
    let (without_frag, frag) = match raw.split_once('#') {
        Some((before, f)) => (before, Some(f)),
        None => (raw, None),
    };
    let (base, query) = match without_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (without_frag, None),
    };

    // Strip any userinfo (`user:pass@host`) from authority if present.
    let safe_base = if let Some((scheme, rest)) = base.split_once("://") {
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let (authority, path) = rest.split_at(authority_end);
        if let Some((_, host_port)) = authority.rsplit_once('@') {
            format!("{scheme}://[REDACTED]@{host_port}{path}")
        } else {
            base.to_string()
        }
    } else {
        base.to_string()
    };

    let mut out = safe_base;
    if let Some(q) = query {
        let mut redacted_pairs = Vec::new();
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            if let Some((key, _val)) = pair.split_once('=') {
                redacted_pairs.push(format!("{key}=[REDACTED]"));
            } else {
                redacted_pairs.push("[REDACTED]".to_string());
            }
        }
        if !redacted_pairs.is_empty() {
            out.push('?');
            out.push_str(&redacted_pairs.join("&"));
        }
    }
    if frag.is_some() {
        out.push_str("#[REDACTED]");
    }
    out
}

/// Redacts query parameter values from an `http::Uri` for safe logging.
pub fn redact_uri(uri: &http::Uri) -> String {
    redact_uri_str(&uri.to_string())
}

struct UpstreamConnectSpec {
    socket_addr: String,
    ws_uri: String,
    forwarded_headers: Vec<(HeaderName, HeaderValue)>,
    ticket_lease: Option<TicketLease>,
}

impl UpstreamConnectSpec {
    fn has_cookie_auth(&self) -> bool {
        self.forwarded_headers
            .iter()
            .any(|(name, val)| name.as_str() == "cookie" && !val.is_empty())
    }

    fn has_authorization_header(&self) -> bool {
        self.forwarded_headers
            .iter()
            .any(|(name, val)| name.as_str() == "authorization" && !val.is_empty())
    }

    fn has_bearer_auth(&self) -> bool {
        self.forwarded_headers.iter().any(|(name, val)| {
            name.as_str() == "authorization"
                && val
                    .to_str()
                    .ok()
                    .is_some_and(|s| s.len() > 7 && s[..7].eq_ignore_ascii_case("bearer "))
        })
    }

    fn has_dpop_authorization(&self) -> bool {
        self.forwarded_headers.iter().any(|(name, val)| {
            name.as_str() == "authorization"
                && val
                    .to_str()
                    .ok()
                    .is_some_and(|s| s.len() > 5 && s[..5].eq_ignore_ascii_case("dpop "))
        })
    }

    fn has_dpop_auth_header(&self) -> bool {
        self.has_dpop_authorization()
            || self
                .forwarded_headers
                .iter()
                .any(|(name, val)| name.as_str() == "dpop" && !val.is_empty())
    }

    fn has_persistent_credential(&self) -> bool {
        self.has_cookie_auth() || self.has_bearer_auth() || self.has_dpop_authorization()
    }

    fn attach_ticket_lease_if_eligible(
        &mut self,
        mint_cfg: Option<&WsTicketMintConfig>,
        ticket_store: Option<&Arc<WsTicketStore>>,
    ) {
        let (Some(mint_cfg), Some(store)) = (mint_cfg, ticket_store) else {
            return;
        };
        let Some(ticket) = extract_query_param(&self.ws_uri, &mint_cfg.query_param) else {
            return;
        };
        // If the WebSocket upgrade already carries an explicit Authorization header (Bearer or
        // DPoP), reconnect uses that header directly and does not need ticket re-minting.
        // Do NOT treat an arbitrary `Cookie` header as disabling ticket re-minting: browsers and
        // proxies routinely send unrelated cookies (theme, analytics, LB stickiness) alongside a
        // minted `wsTicket`, so attaching the known lease ensures handover re-mints cleanly.
        if self.has_bearer_auth() || self.has_dpop_authorization() {
            store.discard_pending(&ticket);
        } else {
            // `WsTicketStore` only records credentials from non-DPoP reusable Bearer/Cookie mint
            // POSTs (`MintCredential::has_capturable_credential`), so attaching by ticket is safe
            // even when the initial WebSocket URI also carried a one-shot `dpop` query parameter
            // or unrelated cookies.
            self.ticket_lease = store.attach(&ticket);
        }
    }

    fn redacted_uri(&self) -> String {
        redact_uri_str(&self.ws_uri)
    }

    fn prepare_for_reconnect(&mut self, ticket_query_param: Option<&str>) {
        // When a stored mint credential lease is attached for re-minting on reconnect, strip the
        // initial short-lived ticket and any one-shot `dpop` proof from the reconnect spec so
        // neither an expired ticket nor a stale proof is replayed alongside the freshly minted
        // ticket. This takes precedence over any unrelated `Cookie` header on the upgrade.
        if self.ticket_lease.is_some() {
            let param = ticket_query_param.unwrap_or("wsTicket");
            let mut drop_keys = vec![param, "dpop"];
            if param != "wsTicket" {
                drop_keys.push("wsTicket");
            }
            self.ws_uri = strip_query_params(&self.ws_uri, &drop_keys);
            self.forwarded_headers
                .retain(|(name, _)| name.as_str() != "dpop");
            return;
        }

        if self.has_persistent_credential() {
            // Only strip `dpop` when Cookie session auth is present and NO Authorization/DPoP
            // header is used (so Cookie-only reconnects drop the expired ticket and its one-shot
            // proof). When `Authorization: Bearer ...` or `Authorization: DPoP ...` is present,
            // keep `dpop` intact because proof-bound credentials require it on reconnect.
            let mut drop_keys = vec!["wsTicket"];
            if let Some(param) = ticket_query_param
                && param != "wsTicket"
            {
                drop_keys.push(param);
            }
            if self.has_cookie_auth()
                && !self.has_authorization_header()
                && !self.has_dpop_auth_header()
            {
                drop_keys.push("dpop");
            }
            self.ws_uri = strip_query_params(&self.ws_uri, &drop_keys);
        }
    }
}

fn strip_query_params(uri: &str, drop_keys: &[&str]) -> String {
    let Some((base, query)) = uri.split_once('?') else {
        return uri.to_string();
    };
    let kept: Vec<&str> = query
        .split('&')
        .filter(|pair| {
            if pair.is_empty() {
                return false;
            }
            let key = pair.split_once('=').map_or(*pair, |(k, _)| k);
            !drop_keys.contains(&key)
        })
        .collect();
    if kept.is_empty() {
        base.to_string()
    } else {
        format!("{base}?{}", kept.join("&"))
    }
}

pub fn is_websocket_upgrade(req: &Request<Incoming>) -> bool {
    let has_upgrade_ws = req
        .headers()
        .get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));

    let has_connection_upgrade = req
        .headers()
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| {
            v.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("upgrade"))
        });

    has_upgrade_ws && has_connection_upgrade
}

#[allow(clippy::too_many_arguments)]
pub async fn handle_websocket_upgrade(
    req: Request<Incoming>,
    peer_addr: SocketAddr,
    config: Arc<RuntimeConfig>,
    metrics: Arc<Metrics>,
    ticket_store: Option<Arc<WsTicketStore>>,
    handover_buffer_budget: Arc<GlobalHandoverBufferBudget>,
    shutdown: watch::Receiver<bool>,
    drain_guard: mpsc::Sender<()>,
) -> Response<ProxyBody> {
    let Some(client_key) = req
        .headers()
        .get(SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing Sec-WebSocket-Key\n");
    };

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let ws_uri = config.upstream.ws_uri(path_and_query);
    let forwarded_headers = collect_forwarded_ws_headers(req.headers(), peer_addr);

    let mut spec = UpstreamConnectSpec {
        socket_addr: config.upstream.socket_addr_string(),
        ws_uri,
        forwarded_headers,
        ticket_lease: None,
    };

    let (upstream_ws, upstream_resp) = match connect_initial_upstream(
        &spec,
        &config,
        shutdown.clone(),
    )
    .await
    {
        Ok(pair) => pair,
        Err(InitialConnectError::HttpRejected(resp)) => {
            metrics
                .initial_connect_failures_total
                .fetch_add(1, Ordering::Relaxed);
            warn!(
                status = resp.status().as_u16(),
                upstream = %spec.redacted_uri(),
                "initial upstream websocket upgrade rejected by upstream"
            );
            return forward_upstream_ws_rejection(*resp);
        }
        Err(InitialConnectError::ShuttingDown) => {
            debug!(upstream = %spec.redacted_uri(), "initial upstream websocket connect aborted due to shutdown");
            return text_response(StatusCode::SERVICE_UNAVAILABLE, "relay shutting down\n");
        }
        Err(InitialConnectError::Failed(err)) => {
            metrics
                .initial_connect_failures_total
                .fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %spec.redacted_uri(), "initial upstream websocket connect failed");
            return text_response(StatusCode::BAD_GATEWAY, "upstream websocket unavailable\n");
        }
    };

    spec.attach_ticket_lease_if_eligible(config.ws_ticket_mint.as_ref(), ticket_store.as_ref());

    // Strip short-lived `wsTicket` on subsequent handover reconnects when a persistent credential
    // (Cookie or Authorization header) or a re-mint lease is present. Only strip `dpop` when
    // Cookie-only auth or a non-DPoP ticket re-mint lease is used; proof-bound Bearer/DPoP
    // credentials retain `dpop`.
    spec.prepare_for_reconnect(
        config
            .ws_ticket_mint
            .as_ref()
            .map(|mint_cfg| mint_cfg.query_param.as_str()),
    );

    let accept_key = derive_accept_key(client_key.as_bytes());
    let mut resp_builder = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "Upgrade")
        .header(SEC_WEBSOCKET_ACCEPT, accept_key);

    if let Some(proto) = upstream_resp.headers().get(SEC_WEBSOCKET_PROTOCOL) {
        resp_builder = resp_builder.header(SEC_WEBSOCKET_PROTOCOL, proto);
    }
    for cookie in upstream_resp.headers().get_all(SET_COOKIE) {
        resp_builder = resp_builder.header(SET_COOKIE, cookie);
    }

    let response = match resp_builder.body(empty_body()) {
        Ok(resp) => resp,
        Err(err) => {
            warn!(error = %err, "failed to build 101 websocket upgrade response");
            return text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "upgrade response error\n",
            );
        }
    };

    let on_upgrade = hyper::upgrade::on(req);
    tokio::spawn(async move {
        let _drain = drain_guard;
        match on_upgrade.await {
            Ok(upgraded) => {
                let ws_config = config.websocket_config();
                let downstream_ws = WebSocketStream::from_raw_socket(
                    TokioIo::new(upgraded),
                    Role::Server,
                    Some(ws_config),
                )
                .await;
                run_relay_session(
                    downstream_ws,
                    upstream_ws,
                    spec,
                    config,
                    metrics,
                    handover_buffer_budget,
                    shutdown,
                )
                .await;
            }
            Err(err) => {
                warn!(error = %err, "downstream websocket upgrade failed");
            }
        }
    });

    response
}

fn collect_forwarded_ws_headers(
    headers: &http::HeaderMap,
    peer_addr: SocketAddr,
) -> Vec<(HeaderName, HeaderValue)> {
    let mut out = Vec::new();
    let mut existing_xff: Option<String> = None;
    let mut has_xfh = false;

    let incoming_host = headers
        .get(HOST)
        .filter(|v| !v.as_bytes().iter().all(|b| b.is_ascii_whitespace()))
        .cloned();

    for (name, value) in headers {
        let lower = name.as_str();
        if matches!(
            lower,
            "host"
                | "connection"
                | "upgrade"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-extensions"
                | "sec-websocket-accept"
                | "content-length"
                | "transfer-encoding"
                | "keep-alive"
                | "proxy-connection"
                | "te"
                | "trailers"
        ) {
            continue;
        }
        if lower == "x-forwarded-for" {
            if let Ok(s) = value.to_str() {
                existing_xff = Some(s.to_string());
            }
            continue;
        }
        if lower == "x-forwarded-host" {
            if value.as_bytes().iter().all(|b| b.is_ascii_whitespace()) {
                continue;
            }
            has_xfh = true;
        }
        out.push((name.clone(), value.clone()));
    }

    if let Some(host_val) = incoming_host {
        if !has_xfh {
            out.push((
                HeaderName::from_static("x-forwarded-host"),
                host_val.clone(),
            ));
        }
        out.push((HOST, host_val));
    }

    let xff_val = match existing_xff {
        Some(prev) if !prev.is_empty() => format!("{prev}, {}", peer_addr.ip()),
        _ => peer_addr.ip().to_string(),
    };
    if let Ok(hv) = HeaderValue::from_str(&xff_val) {
        out.push((HeaderName::from_static("x-forwarded-for"), hv));
    }

    out
}

/// Structured error from a single upstream WebSocket connect/handshake attempt.
enum WsConnectError {
    /// Upstream returned a non-101 HTTP response (e.g. 401/403/404/429/503).
    HttpRejected(Box<tungstenite::http::Response<Option<Vec<u8>>>>),
    /// Transport, DNS, timeout, or protocol error.
    Other(String),
}

impl std::fmt::Display for WsConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HttpRejected(resp) => {
                write!(
                    f,
                    "upstream ws handshake rejected with HTTP {}",
                    resp.status().as_u16()
                )
            }
            Self::Other(msg) => f.write_str(msg),
        }
    }
}

/// Returns true for 4xx client errors that are transient and safe to retry during handover
/// (`408 Request Timeout`, `425 Too Early`, `429 Too Many Requests`).
fn is_retryable_client_error(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
    )
}

fn is_non_retryable_ws_connect_error(err: &WsConnectError) -> bool {
    match err {
        WsConnectError::HttpRejected(resp) => {
            let status = resp.status();
            status.is_client_error() && !is_retryable_client_error(status)
        }
        WsConnectError::Other(_) => false,
    }
}

fn is_hop_by_hop_response_header(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

fn forward_upstream_ws_rejection(
    resp: tungstenite::http::Response<Option<Vec<u8>>>,
) -> Response<ProxyBody> {
    let status = resp.status();
    let mut builder = Response::builder().status(status);
    for (name, value) in resp.headers() {
        if !is_hop_by_hop_response_header(name.as_str()) {
            builder = builder.header(name, value);
        }
    }
    let body_bytes = resp.into_body().map(Bytes::from).unwrap_or_default();
    match builder.body(
        Full::new(body_bytes)
            .map_err(|never| match never {})
            .boxed(),
    ) {
        Ok(r) => r,
        Err(_) => text_response(status, "upstream rejected websocket upgrade\n"),
    }
}

fn is_message_too_long(err: &tungstenite::Error) -> bool {
    matches!(
        err,
        tungstenite::Error::Capacity(CapacityError::MessageTooLong { .. })
    )
}

fn should_handover_on_close(frame: Option<&CloseFrame>, handover_codes: &[u16]) -> bool {
    match frame {
        None => true,
        Some(cf) => handover_codes.contains(&u16::from(cf.code)),
    }
}

#[derive(Debug, Clone)]
struct ReconnectBackoff {
    initial: Duration,
    max: Duration,
    stable_after: Duration,
    current_delay: Duration,
    needs_pre_dial_sleep: bool,
}

impl ReconnectBackoff {
    fn new(initial: Duration, max: Duration, stable_after: Duration) -> Self {
        Self {
            initial,
            max,
            stable_after,
            current_delay: initial,
            needs_pre_dial_sleep: false,
        }
    }

    fn on_disconnect(&mut self, uptime: Duration) {
        if uptime >= self.stable_after {
            self.current_delay = self.initial;
            self.needs_pre_dial_sleep = false;
        }
    }

    fn should_sleep_before_first_attempt(&self) -> bool {
        self.needs_pre_dial_sleep
    }

    fn next_delay(&mut self) -> Duration {
        let wait = self.current_delay;
        self.current_delay = self.current_delay.saturating_mul(2).min(self.max);
        wait
    }

    fn on_reconnected(&mut self) {
        self.needs_pre_dial_sleep = true;
    }
}

enum InitialConnectError {
    ShuttingDown,
    HttpRejected(Box<tungstenite::http::Response<Option<Vec<u8>>>>),
    Failed(String),
}

impl From<WsConnectError> for InitialConnectError {
    fn from(err: WsConnectError) -> Self {
        match err {
            WsConnectError::HttpRejected(resp) => Self::HttpRejected(resp),
            WsConnectError::Other(msg) => Self::Failed(msg),
        }
    }
}

async fn connect_initial_upstream(
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(UpstreamWs, tungstenite::handshake::client::Response), InitialConnectError> {
    let deadline = Instant::now() + config.reconnect_timeout;
    let mut delay = config.reconnect_initial;

    loop {
        if *shutdown.borrow() {
            return Err(InitialConnectError::ShuttingDown);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(InitialConnectError::Failed(
                "initial upstream websocket connect timed out".to_string(),
            ));
        }
        let attempt_timeout = deadline
            .saturating_duration_since(now)
            .min(config.ws_connect_timeout);

        let connect_fut = connect_upstream_once(spec, config, attempt_timeout);
        tokio::pin!(connect_fut);

        let last_err = loop {
            tokio::select! {
                res = &mut connect_fut => {
                    match res {
                        Ok(pair) => return Ok(pair),
                        Err(err) => {
                            if is_non_retryable_ws_connect_error(&err) {
                                return Err(err.into());
                            }
                            break err;
                        }
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return Err(InitialConnectError::ShuttingDown);
                    }
                }
            }
        };

        let now = Instant::now();
        if now >= deadline {
            return Err(last_err.into());
        }
        let sleep_for = delay.min(deadline - now);
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return Err(InitialConnectError::ShuttingDown);
                }
            }
        }
        delay = (delay * 2).min(config.reconnect_max);
    }
}

fn build_upstream_ws_request_for_uri(
    ws_uri: &str,
    forwarded_headers: &[(HeaderName, HeaderValue)],
) -> Result<tungstenite::handshake::client::Request, String> {
    let mut request = ws_uri.into_client_request().map_err(|err| {
        format!(
            "invalid upstream ws request '{}': {err}",
            redact_uri_str(ws_uri)
        )
    })?;

    for (name, value) in forwarded_headers {
        if name == HOST {
            request.headers_mut().insert(HOST, value.clone());
        } else {
            request.headers_mut().append(name.clone(), value.clone());
        }
    }

    Ok(request)
}

#[cfg(test)]
fn build_upstream_ws_request(
    spec: &UpstreamConnectSpec,
) -> Result<tungstenite::handshake::client::Request, String> {
    build_upstream_ws_request_for_uri(&spec.ws_uri, &spec.forwarded_headers)
}

async fn connect_upstream_once_with_uri(
    socket_addr: &str,
    ws_uri: &str,
    forwarded_headers: &[(HeaderName, HeaderValue)],
    config: &RuntimeConfig,
    timeout: Duration,
) -> Result<(UpstreamWs, tungstenite::handshake::client::Response), WsConnectError> {
    if timeout.is_zero() {
        return Err(WsConnectError::Other(format!(
            "upstream websocket connect to {socket_addr} timed out"
        )));
    }

    let request = build_upstream_ws_request_for_uri(ws_uri, forwarded_headers)
        .map_err(WsConnectError::Other)?;
    let ws_config = config.websocket_config();

    tokio::time::timeout(timeout, async move {
        let stream = TcpStream::connect(socket_addr).await.map_err(|err| {
            WsConnectError::Other(format!("tcp connect to {socket_addr} failed: {err}"))
        })?;
        let _ = stream.set_nodelay(true);
        crate::apply_tcp_keepalive(&stream, config);

        client_async_with_config(request, stream, Some(ws_config))
            .await
            .map_err(|err| match err {
                tungstenite::Error::Http(resp) => WsConnectError::HttpRejected(Box::new(resp)),
                other => WsConnectError::Other(format!("upstream ws handshake failed: {other}")),
            })
    })
    .await
    .map_err(|_| {
        WsConnectError::Other(format!(
            "upstream websocket connect to {socket_addr} timed out"
        ))
    })?
}

async fn connect_upstream_once(
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    timeout: Duration,
) -> Result<(UpstreamWs, tungstenite::handshake::client::Response), WsConnectError> {
    connect_upstream_once_with_uri(
        &spec.socket_addr,
        &spec.ws_uri,
        &spec.forwarded_headers,
        config,
        timeout,
    )
    .await
}

enum UpstreamConnectError {
    Retryable(String),
    NonRetryable(String),
}

async fn connect_for_reconnect(
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    metrics: &Metrics,
    attempt_deadline: Instant,
) -> Result<(UpstreamWs, tungstenite::handshake::client::Response), UpstreamConnectError> {
    if let (Some(lease), Some(mint_cfg)) = (&spec.ticket_lease, &config.ws_ticket_mint) {
        let mint_timeout = attempt_deadline.saturating_duration_since(Instant::now());
        if mint_timeout.is_zero() {
            return Err(UpstreamConnectError::Retryable(
                "reconnect timeout elapsed before ticket re-mint".to_string(),
            ));
        }

        let mint_result = tokio::time::timeout(
            mint_timeout,
            remint_ws_ticket_once(config, mint_cfg, lease.credential()),
        )
        .await;

        let fresh_ticket = match mint_result {
            Ok(Ok(ticket)) => {
                metrics
                    .ws_ticket_remints_total
                    .fetch_add(1, Ordering::Relaxed);
                ticket
            }
            Ok(Err(RemintError::Connect(err))) => {
                return Err(UpstreamConnectError::Retryable(err));
            }
            Ok(Err(RemintError::NonRetryable(err))) => {
                metrics
                    .ws_ticket_remint_failures_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(UpstreamConnectError::NonRetryable(err));
            }
            Ok(Err(RemintError::Retryable(err))) => {
                metrics
                    .ws_ticket_remint_failures_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(UpstreamConnectError::Retryable(err));
            }
            Err(_) => {
                metrics
                    .ws_ticket_remint_failures_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(UpstreamConnectError::Retryable(
                    "upstream ticket mint timed out".to_string(),
                ));
            }
        };

        let fresh_uri = replace_query_param(&spec.ws_uri, &mint_cfg.query_param, &fresh_ticket);
        let ws_timeout = attempt_deadline.saturating_duration_since(Instant::now());
        return connect_upstream_once_with_uri(
            &spec.socket_addr,
            &fresh_uri,
            &spec.forwarded_headers,
            config,
            ws_timeout,
        )
        .await
        .map_err(|err| {
            if is_non_retryable_ws_connect_error(&err) {
                UpstreamConnectError::NonRetryable(err.to_string())
            } else {
                UpstreamConnectError::Retryable(err.to_string())
            }
        });
    }

    let ws_timeout = attempt_deadline.saturating_duration_since(Instant::now());
    connect_upstream_once(spec, config, ws_timeout)
        .await
        .map_err(|err| {
            if is_non_retryable_ws_connect_error(&err) {
                UpstreamConnectError::NonRetryable(err.to_string())
            } else {
                UpstreamConnectError::Retryable(err.to_string())
            }
        })
}

enum ReconnectOutcome {
    Reconnected(Box<UpstreamWs>),
    DownstreamClosed,
}

type DownstreamReadHalf = futures_util::stream::SplitStream<DownstreamWs>;
type DownstreamWriteHalf = futures_util::stream::SplitSink<DownstreamWs, Message>;
type UpstreamReadHalf = futures_util::stream::SplitStream<UpstreamWs>;
type UpstreamWriteHalf = futures_util::stream::SplitSink<UpstreamWs, Message>;

enum DownstreamOutItem {
    Msg(Message),
    /// Flush any protocol control frames auto-queued by tungstenite (e.g. auto-Pong).
    Flush,
}

struct DownstreamWriter {
    tx: mpsc::Sender<DownstreamOutItem>,
    handle: tokio::task::JoinHandle<()>,
}

impl DownstreamWriter {
    fn spawn(
        mut sink: DownstreamWriteHalf,
        write_timeout: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<DownstreamOutItem>(WS_WRITER_QUEUE_CAPACITY);
        let handle = tokio::spawn(async move {
            loop {
                let next_item = tokio::select! {
                    biased;
                    item = rx.recv() => item,
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            // Best-effort close frame on shutdown with a short bounded timeout so a
                            // non-reading client can never stall SIGTERM drain.
                            let _ = tokio::time::timeout(
                                write_timeout.min(Duration::from_millis(250)),
                                sink.send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Away,
                                    reason: "relay shutting down".into(),
                                }))),
                            )
                            .await;
                            break;
                        }
                        continue;
                    }
                };
                let Some(item) = next_item else {
                    break;
                };
                match item {
                    DownstreamOutItem::Flush => {
                        let flush_res = tokio::select! {
                            res = tokio::time::timeout(write_timeout, sink.flush()) => res,
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    break;
                                }
                                continue;
                            }
                        };
                        if !matches!(flush_res, Ok(Ok(()))) {
                            break;
                        }
                    }
                    DownstreamOutItem::Msg(msg) => {
                        let is_close = matches!(msg, Message::Close(_));
                        if is_close {
                            // Never abort an in-progress Close frame on shutdown; flush it within
                            // a short bounded timeout so the client receives Close(1001) cleanly.
                            let _ = tokio::time::timeout(
                                write_timeout.min(Duration::from_millis(500)),
                                sink.send(msg),
                            )
                            .await;
                            break;
                        }
                        let send_res = tokio::select! {
                            res = tokio::time::timeout(write_timeout, sink.send(msg)) => res,
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    let _ = tokio::time::timeout(
                                        write_timeout.min(Duration::from_millis(250)),
                                        sink.send(Message::Close(Some(CloseFrame {
                                            code: CloseCode::Away,
                                            reason: "relay shutting down".into(),
                                        }))),
                                    )
                                    .await;
                                    break;
                                }
                                continue;
                            }
                        };
                        if !matches!(send_res, Ok(Ok(()))) {
                            break;
                        }
                    }
                }
            }
        });
        Self { tx, handle }
    }

    fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    async fn send(&self, msg: Message) -> bool {
        self.tx.send(DownstreamOutItem::Msg(msg)).await.is_ok()
    }

    async fn flush(&self) -> bool {
        self.tx.send(DownstreamOutItem::Flush).await.is_ok()
    }

    /// Attempts to queue a frame without blocking; if the queue is full, waits up to `timeout`
    /// while watching `shutdown`.
    async fn send_or_shutdown(
        &self,
        msg: Message,
        timeout: Duration,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        tokio::select! {
            res = tokio::time::timeout(timeout, self.tx.send(DownstreamOutItem::Msg(msg))) => {
                matches!(res, Ok(Ok(())))
            }
            changed = shutdown.changed() => {
                !(changed.is_err() || *shutdown.borrow())
            }
        }
    }

    async fn send_close(&self, frame: Option<CloseFrame>) {
        let _ = tokio::time::timeout(
            Duration::from_millis(250),
            self.tx.send(DownstreamOutItem::Msg(Message::Close(frame))),
        )
        .await;
    }

    async fn finish(self) {
        drop(self.tx);
        let _ = tokio::time::timeout(Duration::from_millis(300), self.handle).await;
    }
}

enum UpstreamOutItem {
    /// Data frame from downstream that may need rollback/buffering if upstream write fails.
    Data {
        msg: Message,
        was_recorded: bool,
        pending_rpc: crate::recorder::PendingRpcEvents,
    },
    /// Control frame (Close).
    Control(Message),
    /// Flush any protocol control frames auto-queued by tungstenite (e.g. auto-Pong).
    Flush,
}

struct UpstreamFailedItem {
    msg: Message,
    was_recorded: bool,
    pending_rpc: crate::recorder::PendingRpcEvents,
}

struct UpstreamWriter {
    tx: mpsc::Sender<UpstreamOutItem>,
    handle: tokio::task::JoinHandle<Vec<UpstreamFailedItem>>,
}

impl UpstreamWriter {
    fn spawn(
        mut sink: UpstreamWriteHalf,
        write_timeout: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<UpstreamOutItem>(WS_WRITER_QUEUE_CAPACITY);
        let handle = tokio::spawn(async move {
            let drain_remaining =
                |rx: &mut mpsc::Receiver<UpstreamOutItem>, failed: &mut Vec<UpstreamFailedItem>| {
                    rx.close();
                    while let Ok(item) = rx.try_recv() {
                        if let UpstreamOutItem::Data {
                            msg,
                            was_recorded,
                            pending_rpc,
                        } = item
                        {
                            failed.push(UpstreamFailedItem {
                                msg,
                                was_recorded,
                                pending_rpc,
                            });
                        }
                    }
                };

            loop {
                let next_item = tokio::select! {
                    biased;
                    item = rx.recv() => item,
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            let _ = tokio::time::timeout(
                                write_timeout.min(Duration::from_millis(250)),
                                sink.close(),
                            )
                            .await;
                            return Vec::new();
                        }
                        continue;
                    }
                };
                let Some(item) = next_item else {
                    return Vec::new();
                };
                match item {
                    UpstreamOutItem::Flush => {
                        let res = tokio::select! {
                            r = tokio::time::timeout(write_timeout, sink.flush()) => r,
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    return Vec::new();
                                }
                                continue;
                            }
                        };
                        if !matches!(res, Ok(Ok(()))) {
                            let mut failed = Vec::new();
                            drain_remaining(&mut rx, &mut failed);
                            return failed;
                        }
                    }
                    UpstreamOutItem::Control(msg) => {
                        let is_close = matches!(msg, Message::Close(_));
                        let res = tokio::select! {
                            r = tokio::time::timeout(write_timeout, sink.send(msg)) => r,
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    return Vec::new();
                                }
                                continue;
                            }
                        };
                        match res {
                            Ok(Ok(())) if !is_close => {}
                            Ok(Ok(())) => return Vec::new(),
                            Ok(Err(_)) | Err(_) => {
                                let mut failed = Vec::new();
                                drain_remaining(&mut rx, &mut failed);
                                return failed;
                            }
                        }
                    }
                    UpstreamOutItem::Data {
                        msg,
                        was_recorded,
                        pending_rpc,
                    } => {
                        let res = tokio::select! {
                            r = tokio::time::timeout(write_timeout, sink.send(msg.clone())) => r,
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    return Vec::new();
                                }
                                continue;
                            }
                        };
                        match res {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) | Err(_) => {
                                let mut failed = vec![UpstreamFailedItem {
                                    msg,
                                    was_recorded,
                                    pending_rpc,
                                }];
                                drain_remaining(&mut rx, &mut failed);
                                return failed;
                            }
                        }
                    }
                }
            }
        });
        Self { tx, handle }
    }

    async fn close_and_drop(self, frame: Option<CloseFrame>) {
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            self.tx
                .send(UpstreamOutItem::Control(Message::Close(frame))),
        )
        .await;
        drop(self.tx);
        let _ = tokio::time::timeout(Duration::from_millis(250), self.handle).await;
    }
}

enum RelayLoopExit {
    /// Upstream failed or closed with a handover-eligible code. Contains any unsent frames
    /// returned by the upstream writer task (already in send order).
    Reconnect(Vec<UpstreamFailedItem>),
    /// Session should end; close upstream with the optional frame and finish downstream.
    CloseSession(Option<CloseFrame>),
    /// Session should end; drop upstream without sending a close frame and finish downstream.
    DropSession,
}

fn flush_eviction_metrics(recorder: &mut FrameRecorder, metrics: &Metrics) {
    let evicted = recorder.take_evicted_count();
    if evicted > 0 {
        metrics
            .recorded_evictions_total
            .fetch_add(evicted, Ordering::Relaxed);
    }
}

/// Pushes `msg` into the handover buffer while handling F-09 overflow semantics:
/// - Logs a warning and increments `ws_relay_buffered_drops_total` whenever any frame is dropped.
/// - If a frame can never fit (`FrameTooLarge`), closes downstream with 1009 instead of silently
///   leaving a hole in the client stream.
/// - If an evicted or unbuffered frame is a tracked RPC `Request`, closes downstream with 1012
///   because seamless handover is no longer possible.
///
/// Returns `true` if the session may continue, or `false` if downstream was closed.
async fn push_handover_buffer_checked(
    down_writer: &DownstreamWriter,
    msg: Message,
    recorder: &FrameRecorder,
    buffer: &mut FrameBuffer,
    metrics: &Metrics,
    spec: &UpstreamConnectSpec,
) -> bool {
    let frame_has_rpc_request = |m: &Message| -> bool {
        recorder
            .prepare_sent_request(m)
            .map(|p| p.has_request())
            .unwrap_or(false)
    };

    let incoming_is_rpc = frame_has_rpc_request(&msg);
    match buffer.push_checked(msg) {
        BufferPushOutcome::Buffered => true,
        BufferPushOutcome::FrameTooLarge { size, limit } => {
            metrics.buffered_drops_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                frame_bytes = size,
                max_buffer_bytes = limit,
                upstream = %spec.redacted_uri(),
                "handover buffer cannot fit client frame; closing downstream with 1009 to avoid silent drop"
            );
            down_writer
                .send_close(Some(CloseFrame {
                    code: CloseCode::Size,
                    reason: "handover buffer limit exceeded".into(),
                }))
                .await;
            false
        }
        BufferPushOutcome::BufferedWithEvictions {
            evicted_frames,
            evicted_messages,
        } => {
            metrics
                .buffered_drops_total
                .fetch_add(evicted_frames, Ordering::Relaxed);
            let evicted_rpc = evicted_messages.iter().any(frame_has_rpc_request);
            warn!(
                evicted_frames,
                evicted_rpc,
                upstream = %spec.redacted_uri(),
                "handover buffer full; evicted oldest buffered client frame(s)"
            );
            if evicted_rpc {
                down_writer
                    .send_close(Some(CloseFrame {
                        code: CloseCode::Restart,
                        reason: "handover buffer overflow dropped RPC request".into(),
                    }))
                    .await;
                return false;
            }
            true
        }
        BufferPushOutcome::GlobalBudgetExhausted {
            evicted_frames,
            evicted_messages,
        } => {
            metrics
                .buffered_drops_total
                .fetch_add(evicted_frames + 1, Ordering::Relaxed);
            let evicted_rpc = incoming_is_rpc || evicted_messages.iter().any(frame_has_rpc_request);
            warn!(
                dropped_frames = evicted_frames + 1,
                dropped_rpc = evicted_rpc,
                upstream = %spec.redacted_uri(),
                "global handover buffer budget exhausted; dropped client frame(s)"
            );
            if evicted_rpc {
                down_writer
                    .send_close(Some(CloseFrame {
                        code: CloseCode::Restart,
                        reason: "handover buffer budget exhausted for RPC request".into(),
                    }))
                    .await;
                return false;
            }
            true
        }
    }
}

/// Helper managing periodic protocol WebSocket Pings and Pong timeout for dead-peer detection.
struct DownstreamKeepalive {
    interval: Option<Duration>,
    pong_timeout: Duration,
    awaiting_pong: bool,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl DownstreamKeepalive {
    fn new(interval: Option<Duration>, pong_timeout: Duration) -> Self {
        let timer = interval.map(|d| Box::pin(tokio::time::sleep(d)));
        Self {
            interval,
            pong_timeout,
            awaiting_pong: false,
            timer,
        }
    }

    fn on_activity(&mut self) {
        self.awaiting_pong = false;
        if let Some(d) = self.interval {
            self.timer = Some(Box::pin(tokio::time::sleep(d)));
        }
    }

    async fn tick(&mut self) {
        if let Some(t) = self.timer.as_mut() {
            t.await;
        } else {
            std::future::pending::<()>().await;
        }
    }

    /// Called when `tick()` fires. Returns `true` if a Ping should be sent, or `false` if the
    /// peer failed to answer the previous Ping within `pong_timeout` (dead peer).
    fn on_timeout(&mut self) -> bool {
        if self.awaiting_pong {
            self.timer = None;
            false
        } else {
            self.awaiting_pong = true;
            self.timer = Some(Box::pin(tokio::time::sleep(self.pong_timeout)));
            true
        }
    }
}

async fn run_relay_session(
    downstream: DownstreamWs,
    mut upstream: UpstreamWs,
    spec: UpstreamConnectSpec,
    config: Arc<RuntimeConfig>,
    metrics: Arc<Metrics>,
    handover_buffer_budget: Arc<GlobalHandoverBufferBudget>,
    mut shutdown: watch::Receiver<bool>,
) {
    let _guard = ActiveWsGuard::new(Arc::clone(&metrics));
    let mut recorder = FrameRecorder::new(
        config.record_matchers.clone(),
        config.unrecord_matchers.clone(),
        config.record_key_field.as_deref(),
        config.max_recorded_frames,
        config.max_recorded_bytes,
    )
    .with_in_flight_limits(
        config.max_inflight_requests,
        config.max_inflight_request_bytes,
    );
    let mut buffer = FrameBuffer::with_global_budget(
        config.max_buffer_frames,
        config.max_buffer_bytes,
        handover_buffer_budget,
    );
    let mut backoff = ReconnectBackoff::new(
        config.reconnect_initial,
        config.reconnect_max,
        config.reconnect_stable,
    );
    let mut connected_at = Instant::now();
    let mut pending_handover_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;

    let (down_sink, mut down_read) = downstream.split();
    let down_writer = DownstreamWriter::spawn(down_sink, config.ws_write_timeout, shutdown.clone());
    let mut keepalive = DownstreamKeepalive::new(config.ws_ping_interval, config.ws_pong_timeout);

    loop {
        let (up_sink, mut up_read): (UpstreamWriteHalf, UpstreamReadHalf) = upstream.split();
        let up_writer = UpstreamWriter::spawn(up_sink, config.ws_write_timeout, shutdown.clone());
        let up_tx = up_writer.tx;
        let mut up_handle = up_writer.handle;
        let down_tx = down_writer.tx.clone();
        let mut up_handle_finished = false;

        let exit = loop {
            // Only read from downstream when upstream writer has queue capacity, and only read
            // from upstream when downstream writer has queue capacity. This prevents two-way TCP
            // backpressure deadlocks while keeping memory strictly bounded.
            let can_accept_down = !up_tx.is_closed() && up_tx.capacity() > 0;
            let can_accept_up = !down_tx.is_closed() && down_tx.capacity() > 0;

            tokio::select! {
                _ = async {
                    if let Some(sleep) = pending_handover_sleep.as_mut() {
                        sleep.await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    pending_handover_sleep = None;
                    metrics
                        .seamless_handovers_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                _ = keepalive.tick() => {
                    if keepalive.on_timeout() {
                        if down_tx.try_send(DownstreamOutItem::Msg(Message::Ping(Bytes::new()))).is_err()
                            && down_tx.is_closed()
                        {
                            break RelayLoopExit::DropSession;
                        }
                    } else {
                        warn!(
                            upstream = %spec.redacted_uri(),
                            pong_timeout_ms = config.ws_pong_timeout.as_millis() as u64,
                            "downstream websocket peer missed protocol ping/pong keepalive; closing session"
                        );
                        down_writer
                            .send_close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: "ping timeout".into(),
                            }))
                            .await;
                        break RelayLoopExit::DropSession;
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        down_writer
                            .send_close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: "relay shutting down".into(),
                            }))
                            .await;
                        break RelayLoopExit::DropSession;
                    }
                }
                writer_done = &mut up_handle => {
                    up_handle_finished = true;
                    let failed = writer_done.unwrap_or_default();
                    break RelayLoopExit::Reconnect(failed);
                }
                down_item = down_read.next(), if can_accept_down => {
                    match down_item {
                        Some(Ok(Message::Ping(_))) => {
                            keepalive.on_activity();
                            if !down_writer.flush().await {
                                break RelayLoopExit::CloseSession(None);
                            }
                        }
                        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {
                            keepalive.on_activity();
                        }
                        Some(Ok(Message::Close(frame))) => {
                            down_writer.send_close(frame.clone()).await;
                            break RelayLoopExit::CloseSession(frame);
                        }
                        Some(Ok(msg @ (Message::Text(_) | Message::Binary(_)))) => {
                            keepalive.on_activity();
                            let (outcome, pending_rpc) = match recorder.observe_and_prepare(&msg) {
                                Ok(res) => res,
                                Err(err) => {
                                    warn!(
                                        error = %err,
                                        upstream = %spec.redacted_uri(),
                                        "downstream exceeded in-flight RPC request limit; closing with 1008"
                                    );
                                    down_writer
                                        .send_close(Some(CloseFrame {
                                            code: CloseCode::Policy,
                                            reason: "in-flight request limit exceeded".into(),
                                        }))
                                        .await;
                                    break RelayLoopExit::CloseSession(None);
                                }
                            };
                            flush_eviction_metrics(&mut recorder, &metrics);
                            let was_recorded = outcome != ObserveOutcome::Ignored;
                            if !was_recorded
                                && let Err(err) = recorder.commit_sent_request(&pending_rpc)
                            {
                                warn!(
                                    error = %err,
                                    upstream = %spec.redacted_uri(),
                                    "downstream exceeded in-flight RPC request limit; closing with 1008"
                                );
                                down_writer
                                    .send_close(Some(CloseFrame {
                                        code: CloseCode::Policy,
                                        reason: "in-flight request limit exceeded".into(),
                                    }))
                                    .await;
                                break RelayLoopExit::CloseSession(None);
                            }
                            if let Err(mpsc::error::TrySendError::Closed(UpstreamOutItem::Data {
                                msg,
                                was_recorded,
                                pending_rpc,
                            })) = up_tx.try_send(UpstreamOutItem::Data {
                                msg,
                                was_recorded,
                                pending_rpc,
                            }) {
                                debug!("upstream writer channel closed; starting handover");
                                let mut failed = (&mut up_handle).await.unwrap_or_default();
                                up_handle_finished = true;
                                failed.push(UpstreamFailedItem {
                                    msg,
                                    was_recorded,
                                    pending_rpc,
                                });
                                break RelayLoopExit::Reconnect(failed);
                            }
                        }
                        Some(Err(err)) if is_message_too_long(&err) => {
                            warn!(error = %err, "downstream websocket message exceeded size limit; closing with 1009");
                            down_writer
                                .send_close(Some(CloseFrame {
                                    code: CloseCode::Size,
                                    reason: "message too big".into(),
                                }))
                                .await;
                            break RelayLoopExit::CloseSession(None);
                        }
                        None | Some(Err(_)) => {
                            break RelayLoopExit::CloseSession(None);
                        }
                    }
                }
                up_item = up_read.next(), if can_accept_up => {
                    match up_item {
                        Some(Ok(Message::Ping(_))) => {
                            if up_tx.try_send(UpstreamOutItem::Flush).is_err() && up_tx.is_closed() {
                                let failed = (&mut up_handle).await.unwrap_or_default();
                                up_handle_finished = true;
                                break RelayLoopExit::Reconnect(failed);
                            }
                        }
                        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                        Some(Ok(msg @ (Message::Text(_) | Message::Binary(_)))) => {
                            recorder.observe_upstream(&msg);
                            if down_tx.try_send(DownstreamOutItem::Msg(msg)).is_err()
                                && down_tx.is_closed()
                            {
                                break RelayLoopExit::CloseSession(None);
                            }
                        }
                        Some(Ok(Message::Close(frame))) => {
                            if should_handover_on_close(frame.as_ref(), &config.handover_close_codes) {
                                info!(?frame, upstream = %spec.redacted_uri(), "upstream closed websocket with restart/transient code; holding downstream open");
                                break RelayLoopExit::Reconnect(Vec::new());
                            }
                            info!(?frame, upstream = %spec.redacted_uri(), "upstream closed websocket with deliberate close code; forwarding to downstream");
                            down_writer.send_close(frame).await;
                            break RelayLoopExit::DropSession;
                        }
                        None => {
                            info!(upstream = %spec.redacted_uri(), "upstream websocket EOF; holding downstream open");
                            break RelayLoopExit::Reconnect(Vec::new());
                        }
                        Some(Err(err)) if is_message_too_long(&err) => {
                            warn!(error = %err, upstream = %spec.redacted_uri(), "upstream websocket message exceeded size limit; closing downstream with 1009");
                            down_writer
                                .send_close(Some(CloseFrame {
                                    code: CloseCode::Size,
                                    reason: "upstream message too big".into(),
                                }))
                                .await;
                            break RelayLoopExit::CloseSession(Some(CloseFrame {
                                code: CloseCode::Size,
                                reason: "message too big".into(),
                            }));
                        }
                        Some(Err(err)) => {
                            info!(error = %err, upstream = %spec.redacted_uri(), "upstream websocket error; holding downstream open");
                            break RelayLoopExit::Reconnect(Vec::new());
                        }
                    }
                }
                // If both writer queues are momentarily full, wake up as soon as either acquires
                // capacity or closes, without busy-looping.
                permit = up_tx.reserve(), if !can_accept_down && !up_tx.is_closed() => {
                    if permit.is_err() {
                        let failed = (&mut up_handle).await.unwrap_or_default();
                        up_handle_finished = true;
                        break RelayLoopExit::Reconnect(failed);
                    }
                }
                permit = down_tx.reserve(), if !can_accept_up && !down_tx.is_closed() => {
                    if permit.is_err() {
                        break RelayLoopExit::CloseSession(None);
                    }
                }
                // Downstream writer task exited unexpectedly (e.g. write timeout or TCP reset).
                _ = down_tx.closed() => {
                    break RelayLoopExit::CloseSession(None);
                }
            }
        };

        drop(down_tx);
        let failed_items = match exit {
            RelayLoopExit::Reconnect(mut failed) => {
                drop(up_tx);
                if !up_handle_finished
                    && let Ok(Ok(more)) =
                        tokio::time::timeout(Duration::from_millis(200), &mut up_handle).await
                {
                    failed.extend(more);
                }
                failed
            }
            RelayLoopExit::CloseSession(frame) => {
                let writer = UpstreamWriter {
                    tx: up_tx,
                    handle: up_handle,
                };
                writer.close_and_drop(frame).await;
                down_writer.finish().await;
                return;
            }
            RelayLoopExit::DropSession => {
                drop(up_tx);
                if !up_handle_finished {
                    let _ = tokio::time::timeout(Duration::from_millis(250), &mut up_handle).await;
                }
                down_writer.finish().await;
                return;
            }
        };

        // Roll back and buffer any frames that failed to send to upstream.
        for failed in failed_items {
            if !failed.was_recorded {
                recorder.rollback_sent_request(&failed.pending_rpc);
                if let Some(pong) = config.match_app_ping(&failed.msg) {
                    metrics.hold_app_pongs_total.fetch_add(1, Ordering::Relaxed);
                    if !down_writer
                        .send_or_shutdown(pong, config.ws_write_timeout, &mut shutdown)
                        .await
                    {
                        down_writer.finish().await;
                        return;
                    }
                } else if !push_handover_buffer_checked(
                    &down_writer,
                    failed.msg,
                    &recorder,
                    &mut buffer,
                    &metrics,
                    &spec,
                )
                .await
                {
                    down_writer.finish().await;
                    return;
                }
            }
        }

        // Disconnecting before `reconnect_stable` cancels the pending seamless handover credit.
        let _ = pending_handover_sleep.take();

        if close_if_orphaned_requests(&down_writer, &mut recorder, &metrics, &spec).await {
            down_writer.finish().await;
            return;
        }

        backoff.on_disconnect(connected_at.elapsed());

        match reconnect_upstream(
            &mut down_read,
            &down_writer,
            &mut keepalive,
            &spec,
            &config,
            &metrics,
            &mut recorder,
            &mut buffer,
            &mut backoff,
            &mut shutdown,
        )
        .await
        {
            ReconnectOutcome::Reconnected(new_upstream) => {
                upstream = *new_upstream;
                connected_at = Instant::now();
                if config.reconnect_stable.is_zero() {
                    metrics
                        .seamless_handovers_total
                        .fetch_add(1, Ordering::Relaxed);
                    pending_handover_sleep = None;
                } else {
                    pending_handover_sleep = Some(Box::pin(tokio::time::sleep_until(
                        connected_at + config.reconnect_stable,
                    )));
                }
            }
            ReconnectOutcome::DownstreamClosed => {
                down_writer.finish().await;
                return;
            }
        }
    }
}

const MAX_LOGGED_ORPHANED_IDS: usize = 10;
const MAX_LOGGED_ORPHANED_ID_CHARS: usize = 64;

fn format_orphaned_id_sample(orphaned: &[String]) -> Vec<String> {
    orphaned
        .iter()
        .take(MAX_LOGGED_ORPHANED_IDS)
        .map(|id| {
            let mut chars = id.chars();
            let prefix: String = chars
                .by_ref()
                .take(MAX_LOGGED_ORPHANED_ID_CHARS - 3)
                .collect();
            if chars.clone().nth(3).is_some() {
                format!("{prefix}...")
            } else {
                id.clone()
            }
        })
        .collect()
}

async fn close_if_orphaned_requests(
    down_writer: &DownstreamWriter,
    recorder: &mut FrameRecorder,
    metrics: &Metrics,
    spec: &UpstreamConnectSpec,
) -> bool {
    let orphaned = recorder.take_orphaned_requests();
    if orphaned.is_empty() {
        return false;
    }
    metrics
        .orphaned_requests_total
        .fetch_add(orphaned.len() as u64, Ordering::Relaxed);
    let sample = format_orphaned_id_sample(&orphaned);
    warn!(
        orphaned_count = orphaned.len(),
        orphaned_sample = ?sample,
        upstream = %spec.redacted_uri(),
        "upstream disconnected with orphaned in-flight RPC requests; closing downstream with 1012"
    );
    down_writer
        .send_close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "upstream handover orphaned in-flight requests".into(),
        }))
        .await;
    true
}

#[allow(clippy::too_many_arguments)]
async fn sleep_during_handover(
    wait: Duration,
    down_read: &mut DownstreamReadHalf,
    down_writer: &DownstreamWriter,
    keepalive: &mut DownstreamKeepalive,
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    recorder: &mut FrameRecorder,
    buffer: &mut FrameBuffer,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
) -> HandoverDownstreamState {
    let sleep_fut = tokio::time::sleep(wait);
    tokio::pin!(sleep_fut);

    loop {
        tokio::select! {
            _ = &mut sleep_fut => return HandoverDownstreamState::Open,
            _ = keepalive.tick() => {
                if keepalive.on_timeout() {
                    if down_writer
                        .tx
                        .try_send(DownstreamOutItem::Msg(Message::Ping(Bytes::new())))
                        .is_err()
                        && down_writer.is_closed()
                    {
                        return HandoverDownstreamState::ClientDisconnected;
                    }
                } else {
                    warn!(
                        upstream = %spec.redacted_uri(),
                        "downstream websocket peer missed ping/pong during handover; closing"
                    );
                    down_writer
                        .send_close(Some(CloseFrame {
                            code: CloseCode::Away,
                            reason: "ping timeout".into(),
                        }))
                        .await;
                    return HandoverDownstreamState::RelayClosed;
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    down_writer
                        .send_close(Some(CloseFrame {
                            code: CloseCode::Away,
                            reason: "relay shutting down".into(),
                        }))
                        .await;
                    return HandoverDownstreamState::RelayClosed;
                }
            }
            _ = down_writer.tx.closed() => return HandoverDownstreamState::ClientDisconnected,
            down_item = down_read.next() => {
                let state = handle_downstream_during_handover(
                    down_writer,
                    keepalive,
                    down_item,
                    spec,
                    config,
                    recorder,
                    buffer,
                    metrics,
                )
                .await;
                if state != HandoverDownstreamState::Open {
                    return state;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconnect_upstream(
    down_read: &mut DownstreamReadHalf,
    down_writer: &DownstreamWriter,
    keepalive: &mut DownstreamKeepalive,
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    metrics: &Metrics,
    recorder: &mut FrameRecorder,
    buffer: &mut FrameBuffer,
    backoff: &mut ReconnectBackoff,
    shutdown: &mut watch::Receiver<bool>,
) -> ReconnectOutcome {
    let deadline = Instant::now() + config.reconnect_timeout;

    if backoff.should_sleep_before_first_attempt() {
        let now = Instant::now();
        if now < deadline {
            let wait = backoff.next_delay().min(deadline - now);
            match sleep_during_handover(
                wait,
                down_read,
                down_writer,
                keepalive,
                spec,
                config,
                recorder,
                buffer,
                metrics,
                shutdown,
            )
            .await
            {
                HandoverDownstreamState::Open => {}
                HandoverDownstreamState::ClientDisconnected => {
                    if !*shutdown.borrow() {
                        metrics
                            .handover_client_disconnects_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    return ReconnectOutcome::DownstreamClosed;
                }
                HandoverDownstreamState::RelayClosed => {
                    return ReconnectOutcome::DownstreamClosed;
                }
            }
        }
    }

    while Instant::now() < deadline {
        metrics
            .upstream_reconnects_total
            .fetch_add(1, Ordering::Relaxed);

        let now = Instant::now();
        let attempt_remaining = deadline.saturating_duration_since(now);
        let attempt_deadline = now + attempt_remaining.min(config.ws_connect_timeout);
        let connect_fut = connect_for_reconnect(spec, config, metrics, attempt_deadline);
        tokio::pin!(connect_fut);

        let connect_result = loop {
            tokio::select! {
                res = &mut connect_fut => break Some(res),
                _ = keepalive.tick() => {
                    if keepalive.on_timeout() {
                        if down_writer.tx.try_send(DownstreamOutItem::Msg(Message::Ping(Bytes::new()))).is_err()
                            && down_writer.is_closed()
                        {
                            if !*shutdown.borrow() {
                                metrics
                                    .handover_client_disconnects_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            return ReconnectOutcome::DownstreamClosed;
                        }
                    } else {
                        warn!(
                            upstream = %spec.redacted_uri(),
                            "downstream websocket peer missed ping/pong during reconnect; closing"
                        );
                        down_writer
                            .send_close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: "ping timeout".into(),
                            }))
                            .await;
                        return ReconnectOutcome::DownstreamClosed;
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        down_writer
                            .send_close(Some(CloseFrame {
                                code: CloseCode::Away,
                                reason: "relay shutting down".into(),
                            }))
                            .await;
                        return ReconnectOutcome::DownstreamClosed;
                    }
                }
                _ = down_writer.tx.closed() => {
                    if !*shutdown.borrow() {
                        metrics
                            .handover_client_disconnects_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    return ReconnectOutcome::DownstreamClosed;
                }
                down_item = down_read.next() => {
                    match handle_downstream_during_handover(
                        down_writer,
                        keepalive,
                        down_item,
                        spec,
                        config,
                        recorder,
                        buffer,
                        metrics,
                    )
                    .await
                    {
                        HandoverDownstreamState::Open => {}
                        HandoverDownstreamState::ClientDisconnected => {
                            if !*shutdown.borrow() {
                                metrics
                                    .handover_client_disconnects_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            return ReconnectOutcome::DownstreamClosed;
                        }
                        HandoverDownstreamState::RelayClosed => {
                            return ReconnectOutcome::DownstreamClosed;
                        }
                    }
                }
            }
        };

        match connect_result {
            Some(Ok((mut new_upstream, _))) => {
                let replay_result = {
                    let replay_fut = tokio::time::timeout_at(
                        attempt_deadline,
                        replay_and_flush(&mut new_upstream, recorder, buffer, metrics),
                    );
                    tokio::pin!(replay_fut);
                    loop {
                        tokio::select! {
                            res = &mut replay_fut => break res,
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    down_writer
                                        .send_close(Some(CloseFrame {
                                            code: CloseCode::Away,
                                            reason: "relay shutting down".into(),
                                        }))
                                        .await;
                                    return ReconnectOutcome::DownstreamClosed;
                                }
                            }
                        }
                    }
                };

                match replay_result {
                    Ok(Ok(())) => {
                        backoff.on_reconnected();
                        info!(upstream = %spec.redacted_uri(), "upstream websocket handover reconnected");
                        return ReconnectOutcome::Reconnected(Box::new(new_upstream));
                    }
                    Ok(Err(ReplayFlushError::InFlightLimitExceeded(err))) => {
                        warn!(
                            error = %err,
                            upstream = %spec.redacted_uri(),
                            "downstream exceeded in-flight RPC request limit during replay; closing with 1008"
                        );
                        down_writer
                            .send_close(Some(CloseFrame {
                                code: CloseCode::Policy,
                                reason: "in-flight request limit exceeded".into(),
                            }))
                            .await;
                        let _ = new_upstream.close(None).await;
                        return ReconnectOutcome::DownstreamClosed;
                    }
                    Ok(Err(ReplayFlushError::Upstream(err))) => {
                        debug!(error = %err, upstream = %spec.redacted_uri(), "replay or flush failed on fresh upstream; retrying");
                        if close_if_orphaned_requests(down_writer, recorder, metrics, spec).await {
                            return ReconnectOutcome::DownstreamClosed;
                        }
                    }
                    Err(_) => {
                        debug!(upstream = %spec.redacted_uri(), "replay or flush timed out on fresh upstream; retrying");
                        if close_if_orphaned_requests(down_writer, recorder, metrics, spec).await {
                            return ReconnectOutcome::DownstreamClosed;
                        }
                    }
                }
            }
            Some(Err(UpstreamConnectError::NonRetryable(err))) => {
                // Explicit 4xx rejection from the new upstream (e.g. 401 expired wsTicket /
                // revoked Bearer token / replayed DPoP proof): retrying the exact same credentials
                // will never succeed, so close downstream promptly to let the client re-auth
                // instead of hanging for the full reconnect_timeout.
                metrics
                    .failed_handovers_total
                    .fetch_add(1, Ordering::Relaxed);
                warn!(error = %err, upstream = %spec.redacted_uri(), "upstream websocket reconnect rejected; closing downstream for immediate client re-auth");
                down_writer
                    .send_close(Some(CloseFrame {
                        code: CloseCode::Away,
                        reason: "upstream auth refresh required".into(),
                    }))
                    .await;
                return ReconnectOutcome::DownstreamClosed;
            }
            Some(Err(UpstreamConnectError::Retryable(err))) => {
                debug!(error = %err, upstream = %spec.redacted_uri(), "upstream websocket reconnect attempt failed; retrying");
            }
            None => {}
        }

        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let wait = backoff.next_delay().min(deadline - now);
        match sleep_during_handover(
            wait,
            down_read,
            down_writer,
            keepalive,
            spec,
            config,
            recorder,
            buffer,
            metrics,
            shutdown,
        )
        .await
        {
            HandoverDownstreamState::Open => {}
            HandoverDownstreamState::ClientDisconnected => {
                if !*shutdown.borrow() {
                    metrics
                        .handover_client_disconnects_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                return ReconnectOutcome::DownstreamClosed;
            }
            HandoverDownstreamState::RelayClosed => {
                return ReconnectOutcome::DownstreamClosed;
            }
        }
    }

    metrics
        .failed_handovers_total
        .fetch_add(1, Ordering::Relaxed);
    warn!(upstream = %spec.redacted_uri(), "upstream websocket reconnect timed out");
    down_writer
        .send_close(Some(CloseFrame {
            code: CloseCode::Error,
            reason: "upstream reconnect timeout".into(),
        }))
        .await;
    ReconnectOutcome::DownstreamClosed
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandoverDownstreamState {
    Open,
    ClientDisconnected,
    RelayClosed,
}

#[allow(clippy::too_many_arguments)]
async fn handle_downstream_during_handover(
    down_writer: &DownstreamWriter,
    keepalive: &mut DownstreamKeepalive,
    item: Option<Result<Message, tungstenite::Error>>,
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    recorder: &mut FrameRecorder,
    buffer: &mut FrameBuffer,
    metrics: &Metrics,
) -> HandoverDownstreamState {
    match item {
        Some(Ok(Message::Ping(_))) => {
            keepalive.on_activity();
            if down_writer.flush().await {
                HandoverDownstreamState::Open
            } else {
                HandoverDownstreamState::ClientDisconnected
            }
        }
        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {
            keepalive.on_activity();
            HandoverDownstreamState::Open
        }
        Some(Ok(Message::Close(frame))) => {
            down_writer.send_close(frame).await;
            HandoverDownstreamState::ClientDisconnected
        }
        Some(Ok(msg @ (Message::Text(_) | Message::Binary(_)))) => {
            keepalive.on_activity();
            if let Some(pong) = config.match_app_ping(&msg) {
                metrics.hold_app_pongs_total.fetch_add(1, Ordering::Relaxed);
                return if down_writer.send(pong).await {
                    HandoverDownstreamState::Open
                } else {
                    HandoverDownstreamState::ClientDisconnected
                };
            }
            if recorder.observe_unrecord_only(&msg) {
                return HandoverDownstreamState::Open;
            }
            // F-13: Keep all remaining gap frames (commands AND new subscriptions) in the
            // ordered handover buffer instead of recording new subscriptions directly into
            // `recorder` during the gap. That guarantees pre-gap subscriptions are replayed
            // first, followed by all gap frames in exact client order, with recorder updated as
            // each gap frame is flushed.
            if push_handover_buffer_checked(down_writer, msg, recorder, buffer, metrics, spec).await
            {
                HandoverDownstreamState::Open
            } else {
                HandoverDownstreamState::RelayClosed
            }
        }
        Some(Err(err)) if is_message_too_long(&err) => {
            warn!(error = %err, "downstream websocket message exceeded size limit during handover; closing with 1009");
            down_writer
                .send_close(Some(CloseFrame {
                    code: CloseCode::Size,
                    reason: "message too big".into(),
                }))
                .await;
            HandoverDownstreamState::RelayClosed
        }
        None | Some(Err(_)) => HandoverDownstreamState::ClientDisconnected,
    }
}

enum ReplayFlushError {
    Upstream(tungstenite::Error),
    InFlightLimitExceeded(InFlightLimitExceeded),
}

async fn replay_and_flush(
    upstream: &mut UpstreamWs,
    recorder: &mut FrameRecorder,
    buffer: &mut FrameBuffer,
    metrics: &Metrics,
) -> Result<(), ReplayFlushError> {
    for frame in recorder.replay_frames() {
        upstream
            .send(frame)
            .await
            .map_err(ReplayFlushError::Upstream)?;
    }
    while let Some(frame) = buffer.front() {
        let (outcome, pending) = recorder
            .observe_and_prepare(frame)
            .map_err(ReplayFlushError::InFlightLimitExceeded)?;
        flush_eviction_metrics(recorder, metrics);
        if outcome == ObserveOutcome::Ignored && pending.has_request() {
            // Track non-subscription RPC requests and remove them from the buffer BEFORE
            // `send().await` so if `timeout_at` cancels an in-progress write (which may have
            // partially delivered bytes), the request is never replayed a second time and is
            // counted as orphaned to close downstream with 1012.
            let frame = buffer.pop_front().expect("front frame just checked");
            recorder
                .commit_sent_request(&pending)
                .map_err(ReplayFlushError::InFlightLimitExceeded)?;
            upstream
                .send(frame)
                .await
                .map_err(ReplayFlushError::Upstream)?;
        } else {
            // Subscriptions, unsubscriptions, and untracked non-RPC frames remain at the front
            // of the buffer until `send().await` succeeds so cancellation by `timeout_at`
            // preserves them for the next reconnect.
            let frame = frame.clone();
            upstream
                .send(frame)
                .await
                .map_err(ReplayFlushError::Upstream)?;
            let _ = buffer.pop_front();
            if outcome == ObserveOutcome::Ignored {
                let _ = recorder
                    .commit_sent_request(&pending)
                    .map_err(ReplayFlushError::InFlightLimitExceeded)?;
            }
        }
    }
    Ok(())
}

fn empty_body() -> ProxyBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

fn text_response(status: StatusCode, body: &'static str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(
            Full::new(Bytes::from_static(body.as_bytes()))
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("static text response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn test_peer() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)), 54321)
    }

    #[test]
    fn ws_request_preserves_single_host_and_sets_x_forwarded_host() {
        let mut incoming = http::HeaderMap::new();
        incoming.insert(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"));
        incoming.insert(
            http::header::COOKIE,
            HeaderValue::from_static("session=abc"),
        );
        incoming.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-1"),
        );

        let forwarded = collect_forwarded_ws_headers(&incoming, test_peer());
        let spec = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0.t3-cluster.svc.cluster.local:3773/ws".to_string(),
            forwarded_headers: forwarded,
            ticket_lease: None,
        };
        let req = build_upstream_ws_request(&spec).expect("build ws request");

        let hosts: Vec<&str> = req
            .headers()
            .get_all(HOST)
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(hosts, vec!["t3.hq0.dynacom.dev"]);
        assert_eq!(
            req.headers().get("x-forwarded-host").unwrap(),
            "t3.hq0.dynacom.dev"
        );
        assert_eq!(
            req.headers().get(http::header::COOKIE).unwrap(),
            "session=abc"
        );
        assert_eq!(
            req.headers().get(http::header::AUTHORIZATION).unwrap(),
            "Bearer tok-1"
        );
    }

    #[test]
    fn ws_request_keeps_existing_x_forwarded_host() {
        let mut incoming = http::HeaderMap::new();
        incoming.insert(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"));
        incoming.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("edge.dynacom.dev"),
        );

        let forwarded = collect_forwarded_ws_headers(&incoming, test_peer());
        let spec = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0.t3-cluster.svc.cluster.local:3773/ws".to_string(),
            forwarded_headers: forwarded,
            ticket_lease: None,
        };
        let req = build_upstream_ws_request(&spec).expect("build ws request");

        assert_eq!(req.headers().get(HOST).unwrap(), "t3.hq0.dynacom.dev");
        assert_eq!(
            req.headers().get("x-forwarded-host").unwrap(),
            "edge.dynacom.dev"
        );
    }

    #[test]
    fn ws_request_falls_back_to_upstream_authority_when_host_absent() {
        let incoming = http::HeaderMap::new();
        let forwarded = collect_forwarded_ws_headers(&incoming, test_peer());
        let spec = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0.t3-cluster.svc.cluster.local:3773/ws".to_string(),
            forwarded_headers: forwarded,
            ticket_lease: None,
        };
        let req = build_upstream_ws_request(&spec).expect("build ws request");

        let hosts: Vec<&str> = req
            .headers()
            .get_all(HOST)
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(hosts, vec!["t3-hq0.t3-cluster.svc.cluster.local:3773"]);
        assert!(req.headers().get("x-forwarded-host").is_none());
    }

    #[test]
    fn prepare_for_reconnect_handles_cookie_bearer_dpop_and_ticket_only() {
        // Cookie-only auth: strip both wsTicket and dpop so reconnect uses the long-lived Cookie.
        let mut cookie_only = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0:3773/ws?wsTicket=abc.def&orchestrationProtocol=2&dpop=xyz"
                .to_string(),
            forwarded_headers: vec![(
                http::header::COOKIE,
                HeaderValue::from_static("t3_session=longlived"),
            )],
            ticket_lease: None,
        };
        cookie_only.prepare_for_reconnect(None);
        assert_eq!(
            cookie_only.ws_uri,
            "ws://t3-hq0:3773/ws?orchestrationProtocol=2"
        );

        // Bearer + DPoP: strip wsTicket, but KEEP dpop because proof-bound Bearer credentials
        // require the dpop proof on reconnect.
        let mut bearer_with_dpop = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0:3773/ws?wsTicket=abc.def&dpop=proof-jwt&orchestrationProtocol=2"
                .to_string(),
            forwarded_headers: vec![(
                http::header::AUTHORIZATION,
                HeaderValue::from_static("Bearer tok-long"),
            )],
            ticket_lease: None,
        };
        bearer_with_dpop.prepare_for_reconnect(None);
        assert_eq!(
            bearer_with_dpop.ws_uri,
            "ws://t3-hq0:3773/ws?dpop=proof-jwt&orchestrationProtocol=2"
        );

        // Cookie + Authorization: Bearer (or DPoP): keep dpop because Authorization is present.
        let mut cookie_and_bearer_dpop = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0:3773/ws?wsTicket=abc.def&dpop=proof-jwt".to_string(),
            forwarded_headers: vec![
                (
                    http::header::COOKIE,
                    HeaderValue::from_static("t3_session=longlived"),
                ),
                (
                    http::header::AUTHORIZATION,
                    HeaderValue::from_static("DPoP bound-token"),
                ),
            ],
            ticket_lease: None,
        };
        cookie_and_bearer_dpop.prepare_for_reconnect(None);
        assert_eq!(
            cookie_and_bearer_dpop.ws_uri,
            "ws://t3-hq0:3773/ws?dpop=proof-jwt"
        );

        // Bearer without dpop: strips wsTicket cleanly.
        let mut with_bearer = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0:3773/ws?wsTicket=abc.def".to_string(),
            forwarded_headers: vec![(
                http::header::AUTHORIZATION,
                HeaderValue::from_static("Bearer tok-long"),
            )],
            ticket_lease: None,
        };
        with_bearer.prepare_for_reconnect(None);
        assert_eq!(with_bearer.ws_uri, "ws://t3-hq0:3773/ws");

        // wsTicket + dpop without Cookie or Authorization: keep both intact.
        let mut ticket_and_dpop = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0:3773/ws?wsTicket=abc.def&dpop=proof-jwt&orchestrationProtocol=2"
                .to_string(),
            forwarded_headers: vec![(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"))],
            ticket_lease: None,
        };
        ticket_and_dpop.prepare_for_reconnect(None);
        assert_eq!(
            ticket_and_dpop.ws_uri,
            "ws://t3-hq0:3773/ws?wsTicket=abc.def&dpop=proof-jwt&orchestrationProtocol=2"
        );

        // Ticket lease attached (no persistent WS headers): strip stale wsTicket so reconnect
        // always re-mints a fresh ticket and never replays the old one.
        let store = Arc::new(WsTicketStore::new(8, Duration::from_secs(60)));
        let mut mint_headers = http::HeaderMap::new();
        mint_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-desktop"),
        );
        let cred = crate::ticket_store::MintCredential::from_http_request(
            &"/api/auth/websocket-ticket/rpc".parse().unwrap(),
            &mint_headers,
            Bytes::new(),
        )
        .unwrap();
        store.insert("old-ticket".to_string(), cred);
        let lease = store.attach("old-ticket").unwrap();

        let mut ticket_leased = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq0:3773/ws?wsTicket=old-ticket&orchestrationProtocol=2".to_string(),
            forwarded_headers: vec![(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"))],
            ticket_lease: Some(lease),
        };
        ticket_leased.prepare_for_reconnect(Some("wsTicket"));
        assert_eq!(
            ticket_leased.ws_uri,
            "ws://t3-hq0:3773/ws?orchestrationProtocol=2"
        );
        drop(ticket_leased);
        assert!(store.is_empty());
    }

    #[test]
    fn attach_ticket_lease_handles_dpop_query_param_with_ws_ticket_without_discarding_lease() {
        let store = Arc::new(WsTicketStore::new(8, Duration::from_secs(60)));
        let mint_cfg = WsTicketMintConfig {
            mint_paths: vec!["/api/auth/websocket-ticket/rpc".to_string()],
            query_param: "wsTicket".to_string(),
            response_field_path: vec!["ticket".to_string()],
            cache_max_entries: 8,
            pending_ttl: Duration::from_secs(60),
            max_response_bytes: 16_384,
        };

        let mut mint_headers = http::HeaderMap::new();
        mint_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-desktop"),
        );
        let cred = crate::ticket_store::MintCredential::from_http_request(
            &"/api/auth/websocket-ticket/rpc".parse().unwrap(),
            &mint_headers,
            Bytes::new(),
        )
        .unwrap();
        store.insert("ticket-with-dpop".to_string(), cred);

        // Initial WS URI carries both wsTicket and one-shot dpop query param (no persistent
        // Cookie/Authorization header). Lease must attach instead of being discarded, and
        // prepare_for_reconnect must strip both the expired wsTicket and stale dpop so reconnect
        // re-mints cleanly without replaying either into a 401.
        let mut spec = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq:3773/ws?wsTicket=ticket-with-dpop&dpop=stale-proof&orchestrationProtocol=2"
                .to_string(),
            forwarded_headers: vec![
                (HOST, HeaderValue::from_static("t3.hq.dynacom.dev")),
                (
                    HeaderName::from_static("dpop"),
                    HeaderValue::from_static("stale-header-proof"),
                ),
            ],
            ticket_lease: None,
        };
        spec.attach_ticket_lease_if_eligible(Some(&mint_cfg), Some(&store));
        assert!(
            spec.ticket_lease.is_some(),
            "reusable minted ticket lease must attach even when dpop query param is present"
        );
        spec.prepare_for_reconnect(Some(&mint_cfg.query_param));
        assert_eq!(
            spec.ws_uri, "ws://t3-hq:3773/ws?orchestrationProtocol=2",
            "both expired wsTicket and stale dpop must be stripped before reconnect re-mint"
        );
        assert!(
            spec.forwarded_headers
                .iter()
                .all(|(name, _)| name.as_str() != "dpop"),
            "stale bare dpop header must be stripped when re-minting with non-DPoP lease"
        );
        drop(spec);
        assert!(store.is_empty());

        // F-12: Arbitrary Cookie headers (e.g. theme/analytics cookies) must NOT disable ticket
        // re-minting when the client explicitly minted and presented a wsTicket.
        let cred_cookie = crate::ticket_store::MintCredential::from_http_request(
            &"/api/auth/websocket-ticket/rpc".parse().unwrap(),
            &mint_headers,
            Bytes::new(),
        )
        .unwrap();
        store.insert("ticket-cookie".to_string(), cred_cookie);
        let mut cookie_spec = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri:
                "ws://t3-hq:3773/ws?wsTicket=ticket-cookie&dpop=stale-proof&orchestrationProtocol=2"
                    .to_string(),
            forwarded_headers: vec![(http::header::COOKIE, HeaderValue::from_static("theme=dark"))],
            ticket_lease: None,
        };
        cookie_spec.attach_ticket_lease_if_eligible(Some(&mint_cfg), Some(&store));
        assert!(
            cookie_spec.ticket_lease.is_some(),
            "unrelated Cookie header must not disable ticket re-minting"
        );
        cookie_spec.prepare_for_reconnect(Some(&mint_cfg.query_param));
        assert_eq!(
            cookie_spec.ws_uri,
            "ws://t3-hq:3773/ws?orchestrationProtocol=2"
        );
        drop(cookie_spec);
        assert!(store.is_empty());

        // Explicit Authorization: Bearer header takes precedence over ticket re-minting and
        // discards the pending ticket entry.
        let cred_bearer = crate::ticket_store::MintCredential::from_http_request(
            &"/api/auth/websocket-ticket/rpc".parse().unwrap(),
            &mint_headers,
            Bytes::new(),
        )
        .unwrap();
        store.insert("ticket-bearer".to_string(), cred_bearer);
        let mut bearer_spec = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri:
                "ws://t3-hq:3773/ws?wsTicket=ticket-bearer&dpop=stale-proof&orchestrationProtocol=2"
                    .to_string(),
            forwarded_headers: vec![(
                http::header::AUTHORIZATION,
                HeaderValue::from_static("Bearer longlived-token"),
            )],
            ticket_lease: None,
        };
        bearer_spec.attach_ticket_lease_if_eligible(Some(&mint_cfg), Some(&store));
        assert!(bearer_spec.ticket_lease.is_none());
        assert!(store.is_empty());
        bearer_spec.prepare_for_reconnect(Some(&mint_cfg.query_param));
        assert_eq!(
            bearer_spec.ws_uri,
            "ws://t3-hq:3773/ws?dpop=stale-proof&orchestrationProtocol=2"
        );

        // When a ticket was NOT stored (for example a DPoP-bound mint POST rejected by
        // MintCredential::has_capturable_credential), attach returns None safely.
        let mut uncaptured = UpstreamConnectSpec {
            socket_addr: "127.0.0.1:3773".to_string(),
            ws_uri: "ws://t3-hq:3773/ws?wsTicket=uncaptured-dpop-ticket&dpop=proof".to_string(),
            forwarded_headers: vec![(HOST, HeaderValue::from_static("t3.hq.dynacom.dev"))],
            ticket_lease: None,
        };
        uncaptured.attach_ticket_lease_if_eligible(Some(&mint_cfg), Some(&store));
        assert!(uncaptured.ticket_lease.is_none());
    }

    #[test]
    fn redact_uri_strips_all_secret_query_values_userinfo_and_fragments() {
        let raw = "ws://user:supersecret@t3-hq0:3773/ws?wsTicket=ticket-secret-123&dpop=eyJ.dpop.sig&token=tok-999&auth=a1&key=k2&secret=s3&custom=val4#frag-secret";
        let redacted = redact_uri_str(raw);
        assert_eq!(
            redacted,
            "ws://[REDACTED]@t3-hq0:3773/ws?wsTicket=[REDACTED]&dpop=[REDACTED]&token=[REDACTED]&auth=[REDACTED]&key=[REDACTED]&secret=[REDACTED]&custom=[REDACTED]#[REDACTED]"
        );
        for leaked in [
            "supersecret",
            "ticket-secret-123",
            "eyJ.dpop.sig",
            "tok-999",
            "a1",
            "k2",
            "s3",
            "val4",
            "frag-secret",
        ] {
            assert!(
                !redacted.contains(leaked),
                "redacted URI leaked '{leaked}': {redacted}"
            );
        }

        // Plain URI without query passes through intact.
        let plain: http::Uri = "/api/v1/threads".parse().unwrap();
        assert_eq!(redact_uri(&plain), "/api/v1/threads");

        // Relative URI with sensitive query params.
        let rel: http::Uri = "/ws?wsTicket=secret-ticket&dpop=secret-proof&bareflag"
            .parse()
            .unwrap();
        let rel_redacted = redact_uri(&rel);
        assert_eq!(
            rel_redacted,
            "/ws?wsTicket=[REDACTED]&dpop=[REDACTED]&[REDACTED]"
        );
        assert!(!rel_redacted.contains("secret-ticket"));
        assert!(!rel_redacted.contains("secret-proof"));
        assert!(!rel_redacted.contains("bareflag"));
    }

    #[test]
    fn handover_close_code_classification_separates_restart_from_deliberate_closes() {
        let defaults = [1001u16, 1006, 1012, 1013];

        // Empty close frame (no status code) triggers handover.
        assert!(should_handover_on_close(None, &defaults));

        // Restart/transient codes trigger handover.
        for code in [
            CloseCode::Away,
            CloseCode::Abnormal,
            CloseCode::Restart,
            CloseCode::Again,
        ] {
            let cf = CloseFrame {
                code,
                reason: "restart".into(),
            };
            assert!(
                should_handover_on_close(Some(&cf), &defaults),
                "expected code {code:?} to trigger handover"
            );
        }

        // Deliberate close codes must forward to downstream instead of reconnecting.
        for code in [
            CloseCode::Normal,
            CloseCode::Protocol,
            CloseCode::Policy,
            CloseCode::Size,
            CloseCode::Error,
            CloseCode::Library(4001),
            CloseCode::Library(4403),
        ] {
            let cf = CloseFrame {
                code,
                reason: "deliberate".into(),
            };
            assert!(
                !should_handover_on_close(Some(&cf), &defaults),
                "expected code {code:?} to forward without reconnect"
            );
        }
    }

    #[test]
    fn reconnect_backoff_persists_across_rapid_handovers_and_resets_after_stable_uptime() {
        let mut backoff = ReconnectBackoff::new(
            Duration::from_millis(25),
            Duration::from_millis(200),
            Duration::from_secs(5),
        );

        // Initial disconnect dials immediately without pre-dial sleep.
        backoff.on_disconnect(Duration::from_millis(10));
        assert!(!backoff.should_sleep_before_first_attempt());
        backoff.on_reconnected();

        // Immediate rapid disconnect (< stable_after) requires pre-dial sleep with exponential growth.
        backoff.on_disconnect(Duration::from_millis(5));
        assert!(backoff.should_sleep_before_first_attempt());
        assert_eq!(backoff.next_delay(), Duration::from_millis(25));
        backoff.on_reconnected();

        backoff.on_disconnect(Duration::from_millis(5));
        assert!(backoff.should_sleep_before_first_attempt());
        assert_eq!(backoff.next_delay(), Duration::from_millis(50));
        backoff.on_reconnected();

        backoff.on_disconnect(Duration::from_millis(5));
        assert_eq!(backoff.next_delay(), Duration::from_millis(100));
        backoff.on_reconnected();

        backoff.on_disconnect(Duration::from_millis(5));
        assert_eq!(backoff.next_delay(), Duration::from_millis(200));
        backoff.on_reconnected();

        // Capped at max.
        backoff.on_disconnect(Duration::from_millis(5));
        assert_eq!(backoff.next_delay(), Duration::from_millis(200));
        backoff.on_reconnected();

        // Once the new upstream stays healthy for >= stable_after, backoff resets cleanly.
        backoff.on_disconnect(Duration::from_secs(5));
        assert!(!backoff.should_sleep_before_first_attempt());
        assert_eq!(backoff.next_delay(), Duration::from_millis(25));
    }

    #[test]
    fn format_orphaned_id_sample_caps_count_and_truncates_long_ids() {
        let mut ids: Vec<String> = (0..15).map(|i| format!("req-{i}")).collect();
        ids[0] = "a".repeat(64);
        ids[1] = "b".repeat(120);
        ids[2] = "é".repeat(80);

        let sample = format_orphaned_id_sample(&ids);
        assert_eq!(sample.len(), MAX_LOGGED_ORPHANED_IDS);
        assert_eq!(sample[0], "a".repeat(64));
        assert_eq!(sample[1], format!("{}...", "b".repeat(61)));
        assert_eq!(sample[1].chars().count(), MAX_LOGGED_ORPHANED_ID_CHARS);
        assert_eq!(sample[2], format!("{}...", "é".repeat(61)));
        assert_eq!(sample[2].chars().count(), MAX_LOGGED_ORPHANED_ID_CHARS);
        assert_eq!(sample[9], "req-9");
    }
}
