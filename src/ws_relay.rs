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
    FrameBuffer, FrameRecorder, GlobalHandoverBufferBudget, InFlightLimitExceeded, ObserveOutcome,
};
use crate::ticket_store::{TicketLease, WsTicketStore, extract_query_param, replace_query_param};

type ProxyBody = BoxBody<Bytes, hyper::Error>;
type DownstreamWs = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;
type UpstreamWs = WebSocketStream<TcpStream>;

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
        if self.has_persistent_credential() {
            store.discard_pending(&ticket);
        } else {
            // `WsTicketStore` only records credentials from non-DPoP reusable Bearer/Cookie mint
            // POSTs (`MintCredential::has_capturable_credential`), so attaching by ticket is safe
            // even when the initial WebSocket URI also carried a one-shot `dpop` query parameter.
            self.ticket_lease = store.attach(&ticket);
        }
    }

    fn redacted_uri(&self) -> String {
        redact_uri_str(&self.ws_uri)
    }

    fn prepare_for_reconnect(&mut self, ticket_query_param: Option<&str>) {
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
            return;
        }

        // When a stored mint credential lease is attached for re-minting on reconnect, strip the
        // initial short-lived ticket and any one-shot `dpop` proof from the reconnect spec so
        // neither an expired ticket nor a stale proof is replayed alongside the freshly minted
        // ticket.
        if self.ticket_lease.is_some() {
            let param = ticket_query_param.unwrap_or("wsTicket");
            let mut drop_keys = vec![param, "dpop"];
            if param != "wsTicket" {
                drop_keys.push("wsTicket");
            }
            self.ws_uri = strip_query_params(&self.ws_uri, &drop_keys);
            self.forwarded_headers
                .retain(|(name, _)| name.as_str() != "dpop");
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
                | "x-forwarded-for"
        ) {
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

    let xff_val = crate::http_proxy::format_forwarded_for(headers, peer_addr);
    if let Ok(hv) = HeaderValue::from_str(&xff_val) {
        out.push((HeaderName::from_static("x-forwarded-for"), hv));
    }

    out
}

fn is_non_retryable_ws_handshake_error(err: &str) -> bool {
    // Do not retry explicit 4xx client rejections (for example 401/403/404) for the full
    // reconnect timeout; only retry transport errors and 5xx handover responses.
    err.contains("HTTP error: 4")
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
    Failed(String),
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
                            if is_non_retryable_ws_handshake_error(&err) {
                                return Err(InitialConnectError::Failed(err));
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
            return Err(InitialConnectError::Failed(last_err));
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
) -> Result<(UpstreamWs, tungstenite::handshake::client::Response), String> {
    if timeout.is_zero() {
        return Err(format!(
            "upstream websocket connect to {socket_addr} timed out"
        ));
    }

    let request = build_upstream_ws_request_for_uri(ws_uri, forwarded_headers)?;
    let ws_config = config.websocket_config();

    tokio::time::timeout(timeout, async move {
        let stream = TcpStream::connect(socket_addr)
            .await
            .map_err(|err| format!("tcp connect to {socket_addr} failed: {err}"))?;
        let _ = stream.set_nodelay(true);

        client_async_with_config(request, stream, Some(ws_config))
            .await
            .map_err(|err| format!("upstream ws handshake failed: {err}"))
    })
    .await
    .map_err(|_| format!("upstream websocket connect to {socket_addr} timed out"))?
}

async fn connect_upstream_once(
    spec: &UpstreamConnectSpec,
    config: &RuntimeConfig,
    timeout: Duration,
) -> Result<(UpstreamWs, tungstenite::handshake::client::Response), String> {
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
            if is_non_retryable_ws_handshake_error(&err) {
                UpstreamConnectError::NonRetryable(err)
            } else {
                UpstreamConnectError::Retryable(err)
            }
        });
    }

    let ws_timeout = attempt_deadline.saturating_duration_since(Instant::now());
    connect_upstream_once(spec, config, ws_timeout)
        .await
        .map_err(|err| {
            if is_non_retryable_ws_handshake_error(&err) {
                UpstreamConnectError::NonRetryable(err)
            } else {
                UpstreamConnectError::Retryable(err)
            }
        })
}

enum ReconnectOutcome {
    Reconnected(Box<UpstreamWs>),
    DownstreamClosed,
}

async fn run_relay_session(
    mut downstream: DownstreamWs,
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

    loop {
        let needs_reconnect = loop {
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
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        let _ = downstream.send(Message::Close(Some(CloseFrame {
                            code: CloseCode::Away,
                            reason: "relay shutting down".into(),
                        }))).await;
                        let _ = upstream.close(None).await;
                        return;
                    }
                }
                down_item = downstream.next() => {
                    match down_item {
                        Some(Ok(Message::Ping(payload))) => {
                            if downstream.send(Message::Pong(payload)).await.is_err() {
                                let _ = upstream.close(None).await;
                                return;
                            }
                        }
                        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                        Some(Ok(Message::Close(frame))) => {
                            let _ = upstream.send(Message::Close(frame.clone())).await;
                            let _ = downstream.send(Message::Close(frame)).await;
                            return;
                        }
                        Some(Ok(msg @ (Message::Text(_) | Message::Binary(_)))) => {
                            let (outcome, pending_rpc) = match recorder.observe_and_prepare(&msg) {
                                Ok(res) => res,
                                Err(err) => {
                                    warn!(
                                        error = %err,
                                        upstream = %spec.redacted_uri(),
                                        "downstream exceeded in-flight RPC request limit; closing with 1008"
                                    );
                                    let _ = downstream
                                        .send(Message::Close(Some(CloseFrame {
                                            code: CloseCode::Policy,
                                            reason: "in-flight request limit exceeded".into(),
                                        })))
                                        .await;
                                    let _ = upstream.close(None).await;
                                    return;
                                }
                            };
                            if let Err(err) = upstream.send(msg.clone()).await {
                                debug!(error = %err, "upstream send failed; starting handover");
                                if let Some(pong) = config.match_app_ping(&msg) {
                                    metrics
                                        .hold_app_pongs_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    if downstream.send(pong).await.is_err() {
                                        return;
                                    }
                                } else if outcome == ObserveOutcome::Ignored {
                                    let dropped = buffer.push(msg);
                                    if dropped > 0 {
                                        metrics.buffered_drops_total.fetch_add(dropped, Ordering::Relaxed);
                                    }
                                }
                                break true;
                            }
                            if outcome == ObserveOutcome::Ignored
                                && let Err(err) = recorder.commit_sent_request(pending_rpc)
                            {
                                warn!(
                                    error = %err,
                                    upstream = %spec.redacted_uri(),
                                    "downstream exceeded in-flight RPC request limit; closing with 1008"
                                );
                                let _ = downstream
                                    .send(Message::Close(Some(CloseFrame {
                                        code: CloseCode::Policy,
                                        reason: "in-flight request limit exceeded".into(),
                                    })))
                                    .await;
                                let _ = upstream.close(None).await;
                                return;
                            }
                        }
                        Some(Err(err)) if is_message_too_long(&err) => {
                            warn!(error = %err, "downstream websocket message exceeded size limit; closing with 1009");
                            let _ = downstream
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Size,
                                    reason: "message too big".into(),
                                })))
                                .await;
                            let _ = upstream.close(None).await;
                            return;
                        }
                        None | Some(Err(_)) => {
                            let _ = upstream.close(None).await;
                            return;
                        }
                    }
                }
                up_item = upstream.next() => {
                    match up_item {
                        Some(Ok(Message::Ping(payload))) => {
                            if upstream.send(Message::Pong(payload)).await.is_err() {
                                break true;
                            }
                        }
                        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                        Some(Ok(msg @ (Message::Text(_) | Message::Binary(_)))) => {
                            recorder.observe_upstream(&msg);
                            if downstream.send(msg).await.is_err() {
                                let _ = upstream.close(None).await;
                                return;
                            }
                        }
                        Some(Ok(Message::Close(frame))) => {
                            if should_handover_on_close(frame.as_ref(), &config.handover_close_codes) {
                                info!(?frame, upstream = %spec.redacted_uri(), "upstream closed websocket with restart/transient code; holding downstream open");
                                break true;
                            }
                            info!(?frame, upstream = %spec.redacted_uri(), "upstream closed websocket with deliberate close code; forwarding to downstream");
                            let _ = downstream.send(Message::Close(frame)).await;
                            return;
                        }
                        None => {
                            info!(upstream = %spec.redacted_uri(), "upstream websocket EOF; holding downstream open");
                            break true;
                        }
                        Some(Err(err)) if is_message_too_long(&err) => {
                            warn!(error = %err, upstream = %spec.redacted_uri(), "upstream websocket message exceeded size limit; closing downstream with 1009");
                            let _ = upstream
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Size,
                                    reason: "message too big".into(),
                                })))
                                .await;
                            let _ = downstream
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Size,
                                    reason: "upstream message too big".into(),
                                })))
                                .await;
                            return;
                        }
                        Some(Err(err)) => {
                            info!(error = %err, upstream = %spec.redacted_uri(), "upstream websocket error; holding downstream open");
                            break true;
                        }
                    }
                }
            }
        };

        if !needs_reconnect {
            return;
        }

        // Disconnecting before `reconnect_stable` cancels the pending seamless handover credit.
        let _ = pending_handover_sleep.take();

        if close_if_orphaned_requests(&mut downstream, &mut recorder, &metrics, &spec).await {
            return;
        }

        backoff.on_disconnect(connected_at.elapsed());

        match reconnect_upstream(
            &mut downstream,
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
    downstream: &mut DownstreamWs,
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
    let _ = downstream
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "upstream handover orphaned in-flight requests".into(),
        })))
        .await;
    true
}

#[allow(clippy::too_many_arguments)]
async fn sleep_during_handover(
    wait: Duration,
    downstream: &mut DownstreamWs,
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
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    let _ = downstream.send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Away,
                        reason: "relay shutting down".into(),
                    }))).await;
                    return HandoverDownstreamState::RelayClosed;
                }
            }
            down_item = downstream.next() => {
                let state = handle_downstream_during_handover(downstream, down_item, config, recorder, buffer, metrics).await;
                if state != HandoverDownstreamState::Open {
                    return state;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconnect_upstream(
    downstream: &mut DownstreamWs,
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
                wait, downstream, config, recorder, buffer, metrics, shutdown,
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
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        let _ = downstream.send(Message::Close(Some(CloseFrame {
                            code: CloseCode::Away,
                            reason: "relay shutting down".into(),
                        }))).await;
                        return ReconnectOutcome::DownstreamClosed;
                    }
                }
                down_item = downstream.next() => {
                    match handle_downstream_during_handover(downstream, down_item, config, recorder, buffer, metrics).await {
                        HandoverDownstreamState::Open => {}
                        HandoverDownstreamState::ClientDisconnected => {
                            metrics
                                .handover_client_disconnects_total
                                .fetch_add(1, Ordering::Relaxed);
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
                        replay_and_flush(&mut new_upstream, recorder, buffer),
                    );
                    tokio::pin!(replay_fut);
                    loop {
                        tokio::select! {
                            res = &mut replay_fut => break res,
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    let _ = downstream.send(Message::Close(Some(CloseFrame {
                                        code: CloseCode::Away,
                                        reason: "relay shutting down".into(),
                                    }))).await;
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
                        let _ = downstream
                            .send(Message::Close(Some(CloseFrame {
                                code: CloseCode::Policy,
                                reason: "in-flight request limit exceeded".into(),
                            })))
                            .await;
                        let _ = new_upstream.close(None).await;
                        return ReconnectOutcome::DownstreamClosed;
                    }
                    Ok(Err(ReplayFlushError::Upstream(err))) => {
                        debug!(error = %err, upstream = %spec.redacted_uri(), "replay or flush failed on fresh upstream; retrying");
                        if close_if_orphaned_requests(downstream, recorder, metrics, spec).await {
                            return ReconnectOutcome::DownstreamClosed;
                        }
                    }
                    Err(_) => {
                        debug!(upstream = %spec.redacted_uri(), "replay or flush timed out on fresh upstream; retrying");
                        if close_if_orphaned_requests(downstream, recorder, metrics, spec).await {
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
                let _ = downstream
                    .send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Away,
                        reason: "upstream auth refresh required".into(),
                    })))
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
            wait, downstream, config, recorder, buffer, metrics, shutdown,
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
    let _ = downstream
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Error,
            reason: "upstream reconnect timeout".into(),
        })))
        .await;
    ReconnectOutcome::DownstreamClosed
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandoverDownstreamState {
    Open,
    ClientDisconnected,
    RelayClosed,
}

async fn handle_downstream_during_handover(
    downstream: &mut DownstreamWs,
    item: Option<Result<Message, tungstenite::Error>>,
    config: &RuntimeConfig,
    recorder: &mut FrameRecorder,
    buffer: &mut FrameBuffer,
    metrics: &Metrics,
) -> HandoverDownstreamState {
    match item {
        Some(Ok(Message::Ping(payload))) => {
            if downstream.send(Message::Pong(payload)).await.is_ok() {
                HandoverDownstreamState::Open
            } else {
                HandoverDownstreamState::ClientDisconnected
            }
        }
        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => HandoverDownstreamState::Open,
        Some(Ok(Message::Close(frame))) => {
            let _ = downstream.send(Message::Close(frame)).await;
            HandoverDownstreamState::ClientDisconnected
        }
        Some(Ok(msg @ (Message::Text(_) | Message::Binary(_)))) => {
            if let Some(pong) = config.match_app_ping(&msg) {
                metrics.hold_app_pongs_total.fetch_add(1, Ordering::Relaxed);
                return if downstream.send(pong).await.is_ok() {
                    HandoverDownstreamState::Open
                } else {
                    HandoverDownstreamState::ClientDisconnected
                };
            }
            if recorder.observe(&msg) == ObserveOutcome::Ignored {
                let dropped = buffer.push(msg);
                if dropped > 0 {
                    metrics
                        .buffered_drops_total
                        .fetch_add(dropped, Ordering::Relaxed);
                }
            }
            HandoverDownstreamState::Open
        }
        Some(Err(err)) if is_message_too_long(&err) => {
            warn!(error = %err, "downstream websocket message exceeded size limit during handover; closing with 1009");
            let _ = downstream
                .send(Message::Close(Some(CloseFrame {
                    code: CloseCode::Size,
                    reason: "message too big".into(),
                })))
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
) -> Result<(), ReplayFlushError> {
    for frame in recorder.replay_frames() {
        upstream
            .send(frame)
            .await
            .map_err(ReplayFlushError::Upstream)?;
    }
    while let Some(frame) = buffer.front() {
        let pending = recorder
            .prepare_sent_request(frame)
            .map_err(ReplayFlushError::InFlightLimitExceeded)?;
        if pending.has_request() {
            // Track non-subscription RPC requests and remove them from the buffer BEFORE
            // `send().await` so if `timeout_at` cancels an in-progress write (which may have
            // partially delivered bytes), the request is never replayed a second time and is
            // counted as orphaned to close downstream with 1012.
            let frame = buffer.pop_front().expect("front frame just checked");
            recorder
                .commit_sent_request(pending)
                .map_err(ReplayFlushError::InFlightLimitExceeded)?;
            upstream
                .send(frame)
                .await
                .map_err(ReplayFlushError::Upstream)?;
        } else {
            // Untracked (non-RPC) frames remain at the front of the buffer until `send().await`
            // succeeds so cancellation by `timeout_at` preserves them for the next reconnect.
            let frame = frame.clone();
            upstream
                .send(frame)
                .await
                .map_err(ReplayFlushError::Upstream)?;
            let _ = buffer.pop_front();
            let _ = recorder
                .commit_sent_request(pending)
                .map_err(ReplayFlushError::InFlightLimitExceeded)?;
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

        // When persistent Cookie auth is present alongside wsTicket + dpop, discard the pending
        // ticket entry and strip wsTicket + dpop so Cookie auth is used on reconnect.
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
            forwarded_headers: vec![(
                http::header::COOKIE,
                HeaderValue::from_static("t3_session=longlived"),
            )],
            ticket_lease: None,
        };
        cookie_spec.attach_ticket_lease_if_eligible(Some(&mint_cfg), Some(&store));
        assert!(cookie_spec.ticket_lease.is_none());
        assert!(store.is_empty());
        cookie_spec.prepare_for_reconnect(Some(&mint_cfg.query_param));
        assert_eq!(
            cookie_spec.ws_uri,
            "ws://t3-hq:3773/ws?orchestrationProtocol=2"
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

    #[test]
    fn collect_forwarded_ws_headers_joins_repeated_xff_lines() {
        let mut headers = http::HeaderMap::new();
        headers.append(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("6.6.6.6"),
        );
        headers.append(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("203.0.113.9"),
        );
        let peer: SocketAddr = "10.0.0.5:43210".parse().unwrap();

        let forwarded = collect_forwarded_ws_headers(&headers, peer);
        let xff_vals: Vec<&str> = forwarded
            .iter()
            .filter(|(k, _)| k.as_str() == "x-forwarded-for")
            .map(|(_, v)| v.to_str().unwrap())
            .collect();
        assert_eq!(xff_vals, vec!["6.6.6.6, 203.0.113.9, 10.0.0.5"]);
    }
}
