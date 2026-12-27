use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HOST, HeaderName, HeaderValue, ORIGIN,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Body, Incoming};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::config::{HoldCacheConfig, RuntimeConfig, WsTicketMintConfig};
use crate::hold_cache::{HoldCacheKey, HoldCacheStore, filter_options_cache_headers};
use crate::metrics::Metrics;
use crate::recorder::GlobalHandoverBufferBudget;
use crate::ticket_store::{MintCredential, WsTicketStore, extract_ticket_from_json};
use crate::ws_relay::{handle_websocket_upgrade, is_websocket_upgrade, redact_uri};

pub type ProxyBody = BoxBody<Bytes, hyper::Error>;

/// Shared byte budget bounding total memory held across all concurrent HTTP retry-body buffers.
#[derive(Debug)]
pub struct RetryBodyBudget {
    max_bytes: usize,
    used_bytes: AtomicUsize,
}

impl RetryBodyBudget {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: AtomicUsize::new(0),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    pub fn available(&self) -> usize {
        self.max_bytes.saturating_sub(self.used_bytes())
    }
}

/// RAII reservation against a [`RetryBodyBudget`] that releases its bytes on drop.
#[derive(Debug)]
struct RetryBodyReservation {
    budget: Arc<RetryBodyBudget>,
    reserved: usize,
}

impl RetryBodyReservation {
    fn new(budget: Arc<RetryBodyBudget>) -> Self {
        Self {
            budget,
            reserved: 0,
        }
    }

    fn try_reserve(&mut self, additional: usize) -> bool {
        if additional == 0 {
            return true;
        }
        let mut current = self.budget.used_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(additional) else {
                return false;
            };
            if next > self.budget.max_bytes {
                return false;
            }
            match self.budget.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.reserved += additional;
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for RetryBodyReservation {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.budget
                .used_bytes
                .fetch_sub(self.reserved, Ordering::Release);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn handle_request(
    req: Request<Incoming>,
    peer_addr: SocketAddr,
    config: Arc<RuntimeConfig>,
    metrics: Arc<Metrics>,
    ticket_store: Option<Arc<WsTicketStore>>,
    hold_cache: Option<Arc<HoldCacheStore>>,
    retry_body_budget: Arc<RetryBodyBudget>,
    handover_buffer_budget: Arc<GlobalHandoverBufferBudget>,
    shutdown: watch::Receiver<bool>,
    drain_guard: mpsc::Sender<()>,
) -> Result<Response<ProxyBody>, std::convert::Infallible> {
    let path = req.uri().path();

    if req.method() == Method::GET || req.method() == Method::HEAD {
        if path == config.health_path {
            return Ok(text_response(StatusCode::OK, "ok\n".to_string()));
        }
        if path == config.ready_path {
            return Ok(handle_readyz(&config, &shutdown).await);
        }
        if path == config.metrics_path {
            let body = metrics.render_prometheus();
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")
                .body(full_body(body))
                .expect("metrics response"));
        }
    }

    if is_websocket_upgrade(&req) {
        return Ok(handle_websocket_upgrade(
            req,
            peer_addr,
            config,
            metrics,
            ticket_store,
            handover_buffer_budget,
            shutdown,
            drain_guard,
        )
        .await);
    }

    Ok(proxy_http_streaming(
        req,
        peer_addr,
        &config,
        &metrics,
        ticket_store,
        hold_cache,
        &retry_body_budget,
        shutdown,
    )
    .await)
}

pub(crate) async fn handle_readyz(
    config: &RuntimeConfig,
    shutdown: &watch::Receiver<bool>,
) -> Response<ProxyBody> {
    if *shutdown.borrow() {
        return text_response(StatusCode::SERVICE_UNAVAILABLE, "draining\n".to_string());
    }

    // By default the relay stays Ready while upstream restarts so Kubernetes keeps it in Service
    // endpoints and lets it buffer/retry traffic across the handover. Only probe upstream when
    // an explicit upstream readiness path is configured.
    let Some(ref ready_path) = config.upstream_ready_path else {
        return text_response(StatusCode::OK, "ready\n".to_string());
    };

    let addr = config.upstream.socket_addr_string();
    let probe = tokio::time::timeout(Duration::from_secs(2), async {
        let stream = TcpStream::connect(&addr).await.map_err(|e| e.to_string())?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| e.to_string())?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let probe_req = Request::builder()
            .method(Method::GET)
            .uri(ready_path.as_str())
            .header(HOST, config.upstream.authority.as_str())
            .body(Full::new(Bytes::new()))
            .map_err(|e| e.to_string())?;
        let resp = sender
            .send_request(probe_req)
            .await
            .map_err(|e| e.to_string())?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!("upstream returned {}", resp.status()))
        }
    })
    .await;

    match probe {
        Ok(Ok(())) => text_response(StatusCode::OK, "ready\n".to_string()),
        _ => text_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream not ready\n".to_string(),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn proxy_http_streaming(
    req: Request<Incoming>,
    peer_addr: SocketAddr,
    config: &RuntimeConfig,
    metrics: &Metrics,
    ticket_store: Option<Arc<WsTicketStore>>,
    hold_cache: Option<Arc<HoldCacheStore>>,
    retry_body_budget: &Arc<RetryBodyBudget>,
    shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    metrics.http_requests_total.fetch_add(1, Ordering::Relaxed);

    let (mut parts, body) = req.into_parts();
    sanitize_request_headers(&mut parts.headers, &config.upstream.authority, peer_addr);

    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    if let Ok(new_uri) = path_and_query.parse() {
        parts.uri = new_uri;
    }

    // Opt-in hold-window fallback cache for configured read-only metadata/probe paths and their
    // CORS OPTIONS preflights. Proxies live requests when upstream is reachable and refreshes the
    // cached 200 OK (or 200/204 for OPTIONS) response. During an upstream handover gap, serves the
    // fresh cached response after `fallback_after` so short-budget client probes and preflights do
    // not time out.
    if matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS)
        && parts.uri.query().is_none()
        && (parts.method != Method::OPTIONS
            || should_buffer_idempotent_body(&parts.headers, &body, 0))
        && let (Some(hc_cfg), Some(hc_store)) = (&config.hold_cache, hold_cache.as_ref())
        && hc_cfg.matches_path(parts.uri.path())
        && let Some(cache_key) =
            HoldCacheKey::for_request(&parts.method, parts.uri.path(), &parts.headers)
    {
        return proxy_hold_cached_http(
            parts, cache_key, config, hc_cfg, hc_store, metrics, shutdown,
        )
        .await;
    }

    // Opt-in WebSocket ticket mint interception: when configured and the POST request carries
    // a reusable Bearer/Cookie credential (never DPoP), proxy the request, capture the minted
    // ticket from the 2xx JSON response, and store the association in memory without logging
    // any credential or ticket values.
    if parts.method == Method::POST
        && let (Some(mint_cfg), Some(store)) = (&config.ws_ticket_mint, ticket_store.as_ref())
        && mint_cfg.matches_path(parts.uri.path())
        && MintCredential::has_capturable_credential(&parts.headers)
        && should_buffer_idempotent_body(&parts.headers, &body, mint_cfg.max_response_bytes)
    {
        return proxy_ws_ticket_mint_http(
            parts,
            body,
            config,
            mint_cfg,
            store,
            metrics,
            retry_body_budget,
            shutdown,
        )
        .await;
    }

    // Idempotent methods (GET, HEAD, OPTIONS) can safely retry when a dying upstream accepts TCP
    // right before SIGTERM and drops the connection mid-request (connection closed before message
    // completed / reset). Buffer bodies up to `config.max_http_retry_body_bytes` so the request can
    // be re-dispatched across the handover window with zero 502s. Larger bodies (known upfront via
    // Content-Length or size_hint) bypass buffering and stream directly to upstream.
    if is_idempotent_method(&parts.method)
        && should_buffer_idempotent_body(&parts.headers, &body, config.max_http_retry_body_bytes)
    {
        return proxy_idempotent_http(parts, body, config, metrics, retry_body_budget, shutdown)
            .await;
    }

    // For non-idempotent methods (POST/PUT/PATCH/DELETE) or oversized idempotent bodies, retrying
    // TCP connect + HTTP/1 client handshake before any request bytes are transmitted is always
    // safe; once bytes are written we do not blindly replay the request.
    let redacted_uri = redact_uri(&parts.uri);
    let mut sender = match connect_http_upstream(config, shutdown).await {
        Ok(sender) => sender,
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP connect failed");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            );
        }
    };

    let upstream_req = Request::from_parts(parts, body);
    match sender.send_request(upstream_req).await {
        Ok(resp) => {
            let (mut resp_parts, resp_body) = resp.into_parts();
            strip_hop_by_hop_headers(&mut resp_parts.headers);
            Response::from_parts(resp_parts, resp_body.boxed())
        }
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP request failed");
            text_response(
                StatusCode::BAD_GATEWAY,
                "upstream request error\n".to_string(),
            )
        }
    }
}

/// Error returned when attempting to re-mint a fresh WebSocket ticket on upstream.
#[derive(Debug)]
pub enum RemintError {
    /// Upstream TCP socket is not reachable yet (normal during a pod handover gap).
    Connect(String),
    /// Upstream explicitly rejected the mint request (for example 401/403/404) or returned an
    /// unusable payload; retrying the same credentials will not recover.
    NonRetryable(String),
    /// Transient transport, timeout, or 5xx handover failure after connecting.
    Retryable(String),
}

impl std::fmt::Display for RemintError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(msg) | Self::NonRetryable(msg) | Self::Retryable(msg) => f.write_str(msg),
        }
    }
}

/// Calls the configured upstream mint endpoint once using the stored session credential to obtain
/// a fresh short-lived WebSocket ticket. Never logs credentials or ticket values.
pub async fn remint_ws_ticket_once(
    config: &RuntimeConfig,
    mint_cfg: &WsTicketMintConfig,
    credential: &MintCredential,
) -> Result<String, RemintError> {
    let addr = config.upstream.socket_addr_string();
    let stream = TcpStream::connect(&addr)
        .await
        .map_err(|err| RemintError::Connect(format!("tcp connect to {addr} failed: {err}")))?;
    let _ = stream.set_nodelay(true);

    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|err| RemintError::Retryable(format!("http1 handshake failed: {err}")))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut req_builder = Request::builder()
        .method(Method::POST)
        .uri(credential.mint_uri.as_str())
        .header(http::header::ACCEPT_ENCODING, "identity")
        .header(http::header::CONNECTION, "close");

    if let Some(ref host) = credential.host {
        req_builder = req_builder.header(HOST, host.clone());
    } else if let Ok(host_val) = HeaderValue::from_str(&config.upstream.authority) {
        req_builder = req_builder.header(HOST, host_val);
    }
    if let Some(ref xfh) = credential.x_forwarded_host {
        req_builder = req_builder.header("x-forwarded-host", xfh.clone());
    }
    if let Some(ref xff) = credential.x_forwarded_for {
        req_builder = req_builder.header("x-forwarded-for", xff.clone());
    }
    if let Some(ref origin) = credential.origin {
        req_builder = req_builder.header(ORIGIN, origin.clone());
    }
    if let Some(ref ct) = credential.content_type {
        req_builder = req_builder.header(CONTENT_TYPE, ct.clone());
    }
    if let Some(ref auth) = credential.authorization {
        req_builder = req_builder.header(AUTHORIZATION, auth.clone());
    }
    if let Some(ref cookie) = credential.cookie {
        req_builder = req_builder.header(COOKIE, cookie.clone());
    }

    let req = req_builder
        .body(Full::new(credential.request_body.clone()))
        .map_err(|err| RemintError::NonRetryable(format!("failed to build mint request: {err}")))?;

    let resp = sender
        .send_request(req)
        .await
        .map_err(|err| RemintError::Retryable(format!("upstream ticket mint failed: {err}")))?;

    let status = resp.status();
    if matches!(
        status,
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
    ) {
        return Err(RemintError::Retryable(format!(
            "upstream ticket mint returned transient HTTP {}",
            status.as_u16()
        )));
    }
    if status.is_client_error() {
        return Err(RemintError::NonRetryable(format!(
            "upstream ticket mint rejected with HTTP {}",
            status.as_u16()
        )));
    }
    if !status.is_success() {
        return Err(RemintError::Retryable(format!(
            "upstream ticket mint returned HTTP {}",
            status.as_u16()
        )));
    }

    let body = collect_body_bounded_with_timeout(
        resp.into_body(),
        mint_cfg.max_response_bytes,
        config.http_body_read_timeout,
    )
    .await
    .map_err(|err| match err {
        BodyCollectError::TooLarge | BodyCollectError::BudgetExceeded => RemintError::NonRetryable(
            "upstream ticket mint response exceeded byte limit".to_string(),
        ),
        BodyCollectError::TimedOut => {
            RemintError::Retryable("upstream ticket mint response timed out".to_string())
        }
        BodyCollectError::Read(msg) => {
            RemintError::Retryable(format!("failed reading upstream ticket mint body: {msg}"))
        }
    })?;

    extract_ticket_from_json(&body, &mint_cfg.response_field_path).ok_or_else(|| {
        RemintError::NonRetryable(
            "upstream ticket mint response missing expected ticket field".into(),
        )
    })
}

#[allow(clippy::too_many_arguments)]
async fn proxy_ws_ticket_mint_http(
    parts: http::request::Parts,
    body: Incoming,
    config: &RuntimeConfig,
    mint_cfg: &WsTicketMintConfig,
    store: &WsTicketStore,
    metrics: &Metrics,
    retry_body_budget: &Arc<RetryBodyBudget>,
    shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    let redacted_uri = redact_uri(&parts.uri);
    let (body_bytes, _budget_guard) = match collect_body_with_budget(
        body,
        mint_cfg.max_response_bytes,
        retry_body_budget,
        config.http_body_read_timeout,
    )
    .await
    {
        Ok(pair) => pair,
        Err(BodyCollectError::TooLarge) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                max_bytes = mint_cfg.max_response_bytes,
                "ws-ticket mint HTTP request body exceeded buffer cap"
            );
            return text_response_close(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request body too large\n".to_string(),
            );
        }
        Err(BodyCollectError::BudgetExceeded) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                budget_bytes = retry_body_budget.max_bytes(),
                "ws-ticket mint HTTP request body exceeded global retry buffer budget"
            );
            return text_response_close(
                StatusCode::SERVICE_UNAVAILABLE,
                "retry body buffer budget exceeded\n".to_string(),
            );
        }
        Err(BodyCollectError::TimedOut) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                timeout_ms = config.http_body_read_timeout.as_millis() as u64,
                "ws-ticket mint HTTP request body read timed out"
            );
            return text_response_close(
                StatusCode::REQUEST_TIMEOUT,
                "request body read timed out\n".to_string(),
            );
        }
        Err(BodyCollectError::Read(err)) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, uri = %redacted_uri, "failed reading ws-ticket mint request body");
            return text_response_close(
                StatusCode::BAD_REQUEST,
                "invalid request body\n".to_string(),
            );
        }
    };

    let credential =
        MintCredential::from_http_request(&parts.uri, &parts.headers, body_bytes.clone());

    let deadline = Instant::now() + config.reconnect_timeout;
    let mut sender = match connect_http_upstream_buffered(config, deadline, shutdown).await {
        Ok(sender) => sender,
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP connect failed");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            );
        }
    };

    let mut req_builder = Request::builder()
        .method(parts.method.clone())
        .uri(parts.uri.clone())
        .version(parts.version);
    if let Some(headers) = req_builder.headers_mut() {
        *headers = parts.headers.clone();
        // Ask upstream for an uncompressed JSON response so ws-relay can inspect the ticket
        // payload without mutating client semantics.
        headers.insert(
            http::header::ACCEPT_ENCODING,
            HeaderValue::from_static("identity"),
        );
    }
    let upstream_req = match req_builder.body(Full::new(body_bytes)) {
        Ok(req) => req,
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, uri = %redacted_uri, "failed to build upstream ws-ticket mint request");
            return text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "request build error\n".to_string(),
            );
        }
    };

    let resp = match sender.send_request(upstream_req).await {
        Ok(resp) => resp,
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP request failed");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream request error\n".to_string(),
            );
        }
    };

    let (mut resp_parts, resp_body) = resp.into_parts();
    strip_hop_by_hop_headers(&mut resp_parts.headers);

    let Some(cred) = credential else {
        return Response::from_parts(resp_parts, resp_body.boxed());
    };
    if !resp_parts.status.is_success() {
        return Response::from_parts(resp_parts, resp_body.boxed());
    }

    // If Content-Length is explicitly larger than our inspection cap, pass through untouched.
    if let Some(cl) = resp_parts
        .headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        && cl > mint_cfg.max_response_bytes as u64
    {
        return Response::from_parts(resp_parts, resp_body.boxed());
    }

    match collect_body_bounded_with_timeout(
        resp_body,
        mint_cfg.max_response_bytes,
        config.http_body_read_timeout,
    )
    .await
    {
        Ok(resp_bytes) => {
            if let Some(ticket) =
                extract_ticket_from_json(&resp_bytes, &mint_cfg.response_field_path)
            {
                store.insert(ticket, cred);
                debug!(uri = %redacted_uri, "associated minted ws ticket with caller credential");
            }
            resp_parts.headers.remove(http::header::TRANSFER_ENCODING);
            resp_parts
                .headers
                .insert(CONTENT_LENGTH, HeaderValue::from(resp_bytes.len()));
            Response::from_parts(
                resp_parts,
                Full::new(resp_bytes)
                    .map_err(|never| match never {})
                    .boxed(),
            )
        }
        Err(BodyCollectError::TooLarge | BodyCollectError::BudgetExceeded) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(uri = %redacted_uri, "upstream ws-ticket mint response exceeded inspection cap");
            text_response(
                StatusCode::BAD_GATEWAY,
                "upstream response too large\n".to_string(),
            )
        }
        Err(BodyCollectError::TimedOut) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(uri = %redacted_uri, "timed out reading upstream ws-ticket mint response");
            text_response(
                StatusCode::BAD_GATEWAY,
                "upstream response timed out\n".to_string(),
            )
        }
        Err(BodyCollectError::Read(err)) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, uri = %redacted_uri, "failed reading upstream ws-ticket mint response");
            text_response(
                StatusCode::BAD_GATEWAY,
                "upstream response error\n".to_string(),
            )
        }
    }
}

fn is_idempotent_method(method: &Method) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

fn should_buffer_idempotent_body(
    headers: &http::HeaderMap,
    body: &Incoming,
    max_bytes: usize,
) -> bool {
    if let Some(cl) = headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        && cl > max_bytes as u64
    {
        return false;
    }
    body.size_hint().lower() <= max_bytes as u64
}

#[derive(Debug)]
enum BodyCollectError {
    TooLarge,
    BudgetExceeded,
    TimedOut,
    Read(String),
}

async fn collect_body_bounded<B>(mut body: B, max_bytes: usize) -> Result<Bytes, BodyCollectError>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    if body.size_hint().lower() > max_bytes as u64 {
        return Err(BodyCollectError::TooLarge);
    }
    let mut out = BytesMut::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|err| BodyCollectError::Read(err.to_string()))?;
        if let Ok(data) = frame.into_data() {
            if out.len().saturating_add(data.len()) > max_bytes {
                return Err(BodyCollectError::TooLarge);
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out.freeze())
}

async fn collect_body_bounded_with_timeout<B>(
    body: B,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Bytes, BodyCollectError>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    match tokio::time::timeout(timeout, collect_body_bounded(body, max_bytes)).await {
        Ok(res) => res,
        Err(_) => Err(BodyCollectError::TimedOut),
    }
}

async fn collect_body_with_budget<B>(
    mut body: B,
    max_bytes: usize,
    budget: &Arc<RetryBodyBudget>,
    timeout: Duration,
) -> Result<(Bytes, RetryBodyReservation), BodyCollectError>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let lower = body.size_hint().lower();
    if lower > max_bytes as u64 {
        return Err(BodyCollectError::TooLarge);
    }
    if lower > budget.available() as u64 {
        return Err(BodyCollectError::BudgetExceeded);
    }

    let collect_fut = async {
        let mut reservation = RetryBodyReservation::new(Arc::clone(budget));
        let mut out = BytesMut::new();
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|err| BodyCollectError::Read(err.to_string()))?;
            if let Ok(data) = frame.into_data() {
                if out.len().saturating_add(data.len()) > max_bytes {
                    return Err(BodyCollectError::TooLarge);
                }
                if !reservation.try_reserve(data.len()) {
                    return Err(BodyCollectError::BudgetExceeded);
                }
                out.extend_from_slice(&data);
            }
        }
        Ok((out.freeze(), reservation))
    };

    match tokio::time::timeout(timeout, collect_fut).await {
        Ok(res) => res,
        Err(_) => Err(BodyCollectError::TimedOut),
    }
}

#[allow(clippy::too_many_arguments)]
async fn proxy_hold_cached_http(
    parts: http::request::Parts,
    cache_key: HoldCacheKey,
    config: &RuntimeConfig,
    hc_cfg: &HoldCacheConfig,
    hc_store: &HoldCacheStore,
    metrics: &Metrics,
    mut shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    let redacted_uri = redact_uri(&parts.uri);
    let cached = hc_store.get_fresh(&cache_key, hc_cfg.max_age);
    let attempt_timeout = if cached.is_some() {
        hc_cfg.fallback_after.min(config.reconnect_timeout)
    } else {
        config.reconnect_timeout
    };
    let deadline = Instant::now() + attempt_timeout;
    let mut delay = config.reconnect_initial;
    let mut last_err = String::from("upstream unavailable");

    loop {
        if *shutdown.borrow() {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            return text_response(StatusCode::BAD_GATEWAY, "relay shutting down\n".to_string());
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }

        let mut sender =
            match connect_http_upstream_buffered(config, deadline, shutdown.clone()).await {
                Ok(sender) => sender,
                Err(err) => {
                    if *shutdown.borrow() {
                        metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                        return text_response(
                            StatusCode::BAD_GATEWAY,
                            "relay shutting down\n".to_string(),
                        );
                    }
                    last_err = err;
                    break;
                }
            };

        let mut req_builder = Request::builder()
            .method(parts.method.clone())
            .uri(parts.uri.clone())
            .version(parts.version);
        if let Some(headers) = req_builder.headers_mut() {
            *headers = parts.headers.clone();
            if matches!(parts.method, Method::GET | Method::OPTIONS) {
                // Request uncompressed identity encoding so cached payloads are safe to serve to
                // any subsequent client regardless of its Accept-Encoding header.
                headers.insert(
                    http::header::ACCEPT_ENCODING,
                    HeaderValue::from_static("identity"),
                );
            }
        }
        let upstream_req = match req_builder.body(Full::new(Bytes::new())) {
            Ok(req) => req,
            Err(err) => {
                metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                warn!(error = %err, uri = %redacted_uri, "failed to build upstream hold-cache request");
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "request build error\n".to_string(),
                );
            }
        };

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }

        let send_res = tokio::time::timeout(remaining, sender.send_request(upstream_req)).await;
        match send_res {
            Ok(Ok(resp)) => {
                let (mut resp_parts, resp_body) = resp.into_parts();
                strip_hop_by_hop_headers(&mut resp_parts.headers);

                let cacheable = is_hold_cacheable_response(
                    &parts.method,
                    resp_parts.status,
                    &resp_parts.headers,
                );
                if matches!(parts.method, Method::GET | Method::OPTIONS) && cacheable {
                    if resp_parts.status == StatusCode::NO_CONTENT {
                        let mut cached_headers = filter_options_cache_headers(&resp_parts.headers);
                        HoldCacheStore::normalize_content_length(
                            &mut cached_headers,
                            StatusCode::NO_CONTENT,
                            0,
                        );
                        hc_store.insert(cache_key, resp_parts.status, cached_headers, Bytes::new());
                        return Response::from_parts(
                            resp_parts,
                            Full::new(Bytes::new())
                                .map_err(|never| match never {})
                                .boxed(),
                        );
                    }

                    let exceeds_cl = resp_parts
                        .headers
                        .get(CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .is_some_and(|cl| cl > hc_cfg.max_response_bytes as u64);
                    if exceeds_cl {
                        return Response::from_parts(resp_parts, resp_body.boxed());
                    }

                    let body_res = if cached.is_some() {
                        let body_remaining = deadline.saturating_duration_since(Instant::now());
                        if body_remaining.is_zero() {
                            last_err =
                                "timed out before reading upstream response body".to_string();
                            break;
                        }
                        tokio::time::timeout(
                            body_remaining,
                            collect_body_bounded(resp_body, hc_cfg.max_response_bytes),
                        )
                        .await
                    } else {
                        Ok(collect_body_bounded_with_timeout(
                            resp_body,
                            hc_cfg.max_response_bytes,
                            config.http_body_read_timeout,
                        )
                        .await)
                    };

                    match body_res {
                        Ok(Ok(resp_bytes)) => {
                            HoldCacheStore::normalize_content_length(
                                &mut resp_parts.headers,
                                resp_parts.status,
                                resp_bytes.len(),
                            );
                            let cached_headers = if parts.method == Method::OPTIONS {
                                let mut filtered =
                                    filter_options_cache_headers(&resp_parts.headers);
                                HoldCacheStore::normalize_content_length(
                                    &mut filtered,
                                    resp_parts.status,
                                    resp_bytes.len(),
                                );
                                filtered
                            } else {
                                resp_parts.headers.clone()
                            };
                            hc_store.insert(
                                cache_key,
                                resp_parts.status,
                                cached_headers,
                                resp_bytes.clone(),
                            );
                            return Response::from_parts(
                                resp_parts,
                                Full::new(resp_bytes)
                                    .map_err(|never| match never {})
                                    .boxed(),
                            );
                        }
                        Ok(Err(BodyCollectError::TooLarge | BodyCollectError::BudgetExceeded)) => {
                            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                            warn!(uri = %redacted_uri, "upstream hold-cache response exceeded size cap");
                            return text_response(
                                StatusCode::BAD_GATEWAY,
                                "upstream response too large\n".to_string(),
                            );
                        }
                        Ok(Err(BodyCollectError::TimedOut)) => {
                            last_err = "timed out reading upstream response body".to_string();
                        }
                        Ok(Err(BodyCollectError::Read(err))) => {
                            last_err = format!("failed reading upstream response body: {err}");
                        }
                        Err(_) => {
                            last_err = "timed out reading upstream response body".to_string();
                            break;
                        }
                    }
                } else {
                    return Response::from_parts(resp_parts, resp_body.boxed());
                }
            }
            Ok(Err(err)) => {
                last_err = err.to_string();
            }
            Err(_) => {
                last_err = "upstream request timed out during hold window".to_string();
                break;
            }
        }

        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let sleep_for = delay.min(deadline - now);
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                    return text_response(
                        StatusCode::BAD_GATEWAY,
                        "relay shutting down\n".to_string(),
                    );
                }
            }
        }
        delay = (delay * 2).min(config.reconnect_max);
    }

    if let Some(entry) = cached {
        metrics
            .hold_cache_hits_total
            .fetch_add(1, Ordering::Relaxed);
        if parts.method == Method::OPTIONS {
            metrics
                .hold_cache_options_hits_total
                .fetch_add(1, Ordering::Relaxed);
        }
        debug!(
            method = %parts.method,
            uri = %redacted_uri,
            error = %last_err,
            "serving cached response during upstream handover gap"
        );
        let mut resp_builder = Response::builder().status(entry.status);
        if let Some(headers) = resp_builder.headers_mut() {
            *headers = entry.headers;
            headers.insert(
                HeaderName::from_static("x-ws-relay-cache"),
                HeaderValue::from_static("hold-stale"),
            );
        }
        let resp_bytes = if parts.method == Method::HEAD || entry.status == StatusCode::NO_CONTENT {
            Bytes::new()
        } else {
            entry.body
        };
        return resp_builder
            .body(
                Full::new(resp_bytes)
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .expect("cached hold response");
    }

    metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
    warn!(error = %last_err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream hold-cache HTTP request failed");
    text_response(
        StatusCode::BAD_GATEWAY,
        "upstream unavailable\n".to_string(),
    )
}

async fn proxy_idempotent_http(
    parts: http::request::Parts,
    body: Incoming,
    config: &RuntimeConfig,
    metrics: &Metrics,
    retry_body_budget: &Arc<RetryBodyBudget>,
    mut shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    let redacted_uri = redact_uri(&parts.uri);
    let (body_bytes, _budget_guard) = match collect_body_with_budget(
        body,
        config.max_http_retry_body_bytes,
        retry_body_budget,
        config.http_body_read_timeout,
    )
    .await
    {
        Ok(pair) => pair,
        Err(BodyCollectError::TooLarge) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                max_bytes = config.max_http_retry_body_bytes,
                "idempotent HTTP request body exceeded retry buffer cap"
            );
            return text_response_close(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request body too large\n".to_string(),
            );
        }
        Err(BodyCollectError::BudgetExceeded) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                budget_bytes = retry_body_budget.max_bytes(),
                "idempotent HTTP request body exceeded global retry buffer budget"
            );
            return text_response_close(
                StatusCode::SERVICE_UNAVAILABLE,
                "retry body buffer budget exceeded\n".to_string(),
            );
        }
        Err(BodyCollectError::TimedOut) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                timeout_ms = config.http_body_read_timeout.as_millis() as u64,
                "idempotent HTTP request body read timed out"
            );
            return text_response_close(
                StatusCode::REQUEST_TIMEOUT,
                "request body read timed out\n".to_string(),
            );
        }
        Err(BodyCollectError::Read(err)) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, uri = %redacted_uri, "failed reading downstream HTTP request body");
            return text_response_close(
                StatusCode::BAD_REQUEST,
                "invalid request body\n".to_string(),
            );
        }
    };

    let deadline = Instant::now() + config.reconnect_timeout;
    let mut delay = config.reconnect_initial;

    loop {
        if *shutdown.borrow() {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            return text_response(StatusCode::BAD_GATEWAY, "relay shutting down\n".to_string());
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP handover retry timed out");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            );
        }

        let mut sender = match connect_http_upstream_buffered(config, deadline, shutdown.clone())
            .await
        {
            Ok(sender) => sender,
            Err(err) => {
                metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                warn!(error = %err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP connect failed");
                return text_response(
                    StatusCode::BAD_GATEWAY,
                    "upstream unavailable\n".to_string(),
                );
            }
        };

        let mut req_builder = Request::builder()
            .method(parts.method.clone())
            .uri(parts.uri.clone())
            .version(parts.version);
        if let Some(headers) = req_builder.headers_mut() {
            *headers = parts.headers.clone();
        }
        let upstream_req = match req_builder.body(Full::new(body_bytes.clone())) {
            Ok(req) => req,
            Err(err) => {
                metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                warn!(error = %err, uri = %redacted_uri, "failed to build upstream HTTP request");
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "request build error\n".to_string(),
                );
            }
        };

        match sender.send_request(upstream_req).await {
            Ok(resp) => {
                let (mut resp_parts, resp_body) = resp.into_parts();
                strip_hop_by_hop_headers(&mut resp_parts.headers);
                return Response::from_parts(resp_parts, resp_body.boxed());
            }
            Err(err) => {
                let now = Instant::now();
                if now >= deadline {
                    metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                    warn!(error = %err, upstream = %config.upstream.authority, uri = %redacted_uri, "upstream HTTP request failed after retries");
                    return text_response(
                        StatusCode::BAD_GATEWAY,
                        "upstream request error\n".to_string(),
                    );
                }
                let sleep_for = delay.min(deadline - now);
                tokio::select! {
                    _ = tokio::time::sleep(sleep_for) => {}
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                            return text_response(
                                StatusCode::BAD_GATEWAY,
                                "relay shutting down\n".to_string(),
                            );
                        }
                    }
                }
                delay = (delay * 2).min(config.reconnect_max);
            }
        }
    }
}

async fn connect_http_upstream_buffered(
    config: &RuntimeConfig,
    deadline: Instant,
    mut shutdown: watch::Receiver<bool>,
) -> Result<hyper::client::conn::http1::SendRequest<Full<Bytes>>, String> {
    let addr = config.upstream.socket_addr_string();
    let mut delay = config.reconnect_initial;

    loop {
        if *shutdown.borrow() {
            return Err("relay shutting down".to_string());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("tcp connect to {addr} timed out"));
        }
        let last_err = match tokio::time::timeout(remaining, TcpStream::connect(&addr)).await {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                let handshake_remaining = deadline.saturating_duration_since(Instant::now());
                if handshake_remaining.is_zero() {
                    return Err("http1 handshake timed out".to_string());
                }
                match tokio::time::timeout(
                    handshake_remaining,
                    hyper::client::conn::http1::handshake(TokioIo::new(stream)),
                )
                .await
                {
                    Ok(Ok((sender, conn))) => {
                        tokio::spawn(async move {
                            let _ = conn.await;
                        });
                        return Ok(sender);
                    }
                    Ok(Err(err)) => format!("http1 handshake failed: {err}"),
                    Err(_) => return Err("http1 handshake timed out".to_string()),
                }
            }
            Ok(Err(err)) => format!("tcp connect to {addr} failed: {err}"),
            Err(_) => return Err(format!("tcp connect to {addr} timed out")),
        };

        let now = Instant::now();
        if now >= deadline {
            return Err(last_err);
        }
        let sleep_for = delay.min(deadline - now);
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return Err("relay shutting down".to_string());
                }
            }
        }
        delay = (delay * 2).min(config.reconnect_max);
    }
}

async fn connect_http_upstream(
    config: &RuntimeConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<hyper::client::conn::http1::SendRequest<Incoming>, String> {
    let addr = config.upstream.socket_addr_string();
    let deadline = Instant::now() + config.reconnect_timeout;
    let mut delay = config.reconnect_initial;

    loop {
        if *shutdown.borrow() {
            return Err("relay shutting down".to_string());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("tcp connect to {addr} timed out"));
        }
        let last_err = match tokio::time::timeout(remaining, TcpStream::connect(&addr)).await {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                let handshake_remaining = deadline.saturating_duration_since(Instant::now());
                if handshake_remaining.is_zero() {
                    return Err("http1 handshake timed out".to_string());
                }
                match tokio::time::timeout(
                    handshake_remaining,
                    hyper::client::conn::http1::handshake(TokioIo::new(stream)),
                )
                .await
                {
                    Ok(Ok((sender, conn))) => {
                        tokio::spawn(async move {
                            let _ = conn.await;
                        });
                        return Ok(sender);
                    }
                    Ok(Err(err)) => format!("http1 handshake failed: {err}"),
                    Err(_) => return Err("http1 handshake timed out".to_string()),
                }
            }
            Ok(Err(err)) => format!("tcp connect to {addr} failed: {err}"),
            Err(_) => return Err(format!("tcp connect to {addr} timed out")),
        };

        let now = Instant::now();
        if now >= deadline {
            return Err(last_err);
        }
        let sleep_for = delay.min(deadline - now);
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return Err("relay shutting down".to_string());
                }
            }
        }
        delay = (delay * 2).min(config.reconnect_max);
    }
}

fn is_hold_cacheable_response(
    method: &Method,
    status: StatusCode,
    headers: &http::HeaderMap,
) -> bool {
    let status_ok = if *method == Method::OPTIONS {
        matches!(status, StatusCode::OK | StatusCode::NO_CONTENT)
    } else {
        status == StatusCode::OK
    };
    if !status_ok {
        return false;
    }
    if headers.contains_key(http::header::SET_COOKIE) {
        return false;
    }
    for val in headers.get_all(http::header::CACHE_CONTROL) {
        let Ok(s) = val.to_str() else {
            return false;
        };
        for token in s.split(|c: char| c == ',' || c == ';' || c == '=' || c.is_ascii_whitespace())
        {
            if token.eq_ignore_ascii_case("private") || token.eq_ignore_ascii_case("no-store") {
                return false;
            }
        }
    }
    for val in headers.get_all(http::header::VARY) {
        let Ok(s) = val.to_str() else {
            return false;
        };
        for token in s.split(|c: char| c == ',' || c.is_ascii_whitespace()) {
            if token.eq_ignore_ascii_case("cookie")
                || token.eq_ignore_ascii_case("authorization")
                || token == "*"
            {
                return false;
            }
        }
    }
    for val in headers.get_all(http::header::CONTENT_ENCODING) {
        let Ok(s) = val.to_str() else {
            return false;
        };
        let mut saw_token = false;
        for token in s.split(|c: char| c == ',' || c.is_ascii_whitespace()) {
            if token.is_empty() {
                continue;
            }
            saw_token = true;
            if !token.eq_ignore_ascii_case("identity") {
                return false;
            }
        }
        if !saw_token {
            return false;
        }
    }
    true
}

fn sanitize_request_headers(
    headers: &mut http::HeaderMap,
    upstream_authority: &str,
    peer_addr: SocketAddr,
) {
    strip_hop_by_hop_headers(headers);

    let incoming_host = headers
        .get(HOST)
        .filter(|v| !v.as_bytes().iter().all(|b| b.is_ascii_whitespace()))
        .cloned();

    let xfh_name = HeaderName::from_static("x-forwarded-host");
    if let Some(host_val) = incoming_host {
        let has_xfh = headers
            .get(&xfh_name)
            .is_some_and(|v| !v.as_bytes().iter().all(|b| b.is_ascii_whitespace()));
        if !has_xfh {
            headers.insert(xfh_name, host_val);
        }
    } else if let Ok(host_val) = HeaderValue::from_str(upstream_authority) {
        headers.insert(HOST, host_val);
    }

    let xff_name = HeaderName::from_static("x-forwarded-for");
    let new_xff = match headers.get(&xff_name).and_then(|v| v.to_str().ok()) {
        Some(prev) if !prev.is_empty() => format!("{prev}, {}", peer_addr.ip()),
        _ => peer_addr.ip().to_string(),
    };
    if let Ok(val) = HeaderValue::from_str(&new_xff) {
        headers.insert(xff_name, val);
    }
}

fn strip_hop_by_hop_headers(headers: &mut http::HeaderMap) {
    let extra_connection_headers: Vec<HeaderName> = headers
        .get_all(http::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();

    for name in extra_connection_headers {
        headers.remove(name);
    }

    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailers",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn full_body(data: String) -> ProxyBody {
    Full::new(Bytes::from(data))
        .map_err(|never| match never {})
        .boxed()
}

fn text_response(status: StatusCode, body: String) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(full_body(body))
        .expect("text response")
}

fn text_response_close(status: StatusCode, body: String) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(http::header::CONNECTION, "close")
        .body(full_body(body))
        .expect("text close response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn test_peer() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)), 43210)
    }

    #[test]
    fn sanitize_preserves_host_and_sets_x_forwarded_host() {
        let mut headers = http::HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"));
        headers.insert(
            HeaderName::from_static("dpop"),
            HeaderValue::from_static("eyJ0eXAiOiJkcG9wK2p3dCJ9.payload.sig"),
        );
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("DPoP access-token-123"),
        );

        sanitize_request_headers(
            &mut headers,
            "t3-hq0.t3-cluster.svc.cluster.local:3773",
            test_peer(),
        );

        assert_eq!(headers.get(HOST).unwrap(), "t3.hq0.dynacom.dev");
        assert_eq!(
            headers.get("x-forwarded-host").unwrap(),
            "t3.hq0.dynacom.dev"
        );
        assert_eq!(
            headers.get("dpop").unwrap(),
            "eyJ0eXAiOiJkcG9wK2p3dCJ9.payload.sig"
        );
        assert_eq!(
            headers.get(http::header::AUTHORIZATION).unwrap(),
            "DPoP access-token-123"
        );
    }

    #[test]
    fn sanitize_keeps_existing_x_forwarded_host() {
        let mut headers = http::HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"));
        headers.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("edge.dynacom.dev"),
        );

        sanitize_request_headers(
            &mut headers,
            "t3-hq0.t3-cluster.svc.cluster.local:3773",
            test_peer(),
        );

        assert_eq!(headers.get(HOST).unwrap(), "t3.hq0.dynacom.dev");
        assert_eq!(headers.get("x-forwarded-host").unwrap(), "edge.dynacom.dev");
    }

    #[test]
    fn sanitize_falls_back_to_upstream_authority_when_host_absent_or_empty() {
        let mut absent = http::HeaderMap::new();
        sanitize_request_headers(
            &mut absent,
            "t3-hq0.t3-cluster.svc.cluster.local:3773",
            test_peer(),
        );
        assert_eq!(
            absent.get(HOST).unwrap(),
            "t3-hq0.t3-cluster.svc.cluster.local:3773"
        );
        assert!(absent.get("x-forwarded-host").is_none());

        let mut empty = http::HeaderMap::new();
        empty.insert(HOST, HeaderValue::from_static("   "));
        sanitize_request_headers(
            &mut empty,
            "t3-hq0.t3-cluster.svc.cluster.local:3773",
            test_peer(),
        );
        assert_eq!(
            empty.get(HOST).unwrap(),
            "t3-hq0.t3-cluster.svc.cluster.local:3773"
        );
        assert!(empty.get("x-forwarded-host").is_none());
    }

    #[tokio::test]
    async fn collect_body_bounded_enforces_limit() {
        let small = Full::new(Bytes::from_static(b"hello"));
        let collected = collect_body_bounded(small, 5)
            .await
            .expect("body within limit succeeds");
        assert_eq!(collected, Bytes::from_static(b"hello"));

        let oversized = Full::new(Bytes::from_static(b"hello!"));
        assert!(matches!(
            collect_body_bounded(oversized, 5).await,
            Err(BodyCollectError::TooLarge)
        ));
    }

    #[tokio::test]
    async fn retry_body_budget_tracks_and_releases_on_drop() {
        let budget = Arc::new(RetryBodyBudget::new(10));
        assert_eq!(budget.available(), 10);

        let (b1, guard1) = collect_body_with_budget(
            Full::new(Bytes::from_static(b"123456")),
            10,
            &budget,
            Duration::from_secs(1),
        )
        .await
        .expect("first reservation fits");
        assert_eq!(b1, Bytes::from_static(b"123456"));
        assert_eq!(budget.used_bytes(), 6);
        assert_eq!(budget.available(), 4);

        // Second request exceeding remaining 4 bytes fails with BudgetExceeded and leaks nothing.
        assert!(matches!(
            collect_body_with_budget(
                Full::new(Bytes::from_static(b"12345")),
                10,
                &budget,
                Duration::from_secs(1),
            )
            .await,
            Err(BodyCollectError::BudgetExceeded)
        ));
        assert_eq!(budget.used_bytes(), 6);

        // Empty body always succeeds even when budget is partially or fully used.
        let (b_empty, guard_empty) =
            collect_body_with_budget(Full::new(Bytes::new()), 10, &budget, Duration::from_secs(1))
                .await
                .expect("empty body always fits");
        assert!(b_empty.is_empty());
        drop(guard_empty);

        // Dropping guard1 returns the 6 bytes to the global budget.
        drop(guard1);
        assert_eq!(budget.used_bytes(), 0);
        assert_eq!(budget.available(), 10);
    }

    #[test]
    fn hold_cache_rejects_private_cache_hazards() {
        assert!(is_hold_cacheable_response(
            &Method::GET,
            StatusCode::OK,
            &http::HeaderMap::new()
        ));
        assert!(!is_hold_cacheable_response(
            &Method::GET,
            StatusCode::NO_CONTENT,
            &http::HeaderMap::new()
        ));
        assert!(is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::OK,
            &http::HeaderMap::new()
        ));
        assert!(is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::NO_CONTENT,
            &http::HeaderMap::new()
        ));
        assert!(!is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::FORBIDDEN,
            &http::HeaderMap::new()
        ));

        let mut set_cookie = http::HeaderMap::new();
        set_cookie.insert(
            http::header::SET_COOKIE,
            HeaderValue::from_static("sid=1; HttpOnly"),
        );
        assert!(!is_hold_cacheable_response(
            &Method::GET,
            StatusCode::OK,
            &set_cookie
        ));
        assert!(!is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::NO_CONTENT,
            &set_cookie
        ));

        for cc in [
            "private",
            "Public, PRIVATE, max-age=60",
            "private=\"Set-Cookie\"",
            "no-store",
            "no-cache, No-Store; must-revalidate",
        ] {
            let mut h = http::HeaderMap::new();
            h.insert(http::header::CACHE_CONTROL, HeaderValue::from_static(cc));
            assert!(
                !is_hold_cacheable_response(&Method::GET, StatusCode::OK, &h),
                "Cache-Control '{cc}' must not be cached"
            );
            assert!(
                !is_hold_cacheable_response(&Method::OPTIONS, StatusCode::NO_CONTENT, &h),
                "OPTIONS Cache-Control '{cc}' must not be cached"
            );
        }

        let mut cc_ok = http::HeaderMap::new();
        cc_ok.insert(
            http::header::CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=60"),
        );
        assert!(is_hold_cacheable_response(
            &Method::GET,
            StatusCode::OK,
            &cc_ok
        ));
        assert!(is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::NO_CONTENT,
            &cc_ok
        ));

        for vary in [
            "Cookie",
            "Origin, cookie",
            "Authorization",
            "*",
            "Accept-Encoding, *",
        ] {
            let mut h = http::HeaderMap::new();
            h.insert(http::header::VARY, HeaderValue::from_static(vary));
            assert!(
                !is_hold_cacheable_response(&Method::GET, StatusCode::OK, &h),
                "Vary '{vary}' must not be cached"
            );
            assert!(
                !is_hold_cacheable_response(&Method::OPTIONS, StatusCode::NO_CONTENT, &h),
                "OPTIONS Vary '{vary}' must not be cached"
            );
        }

        let mut vary_ok = http::HeaderMap::new();
        vary_ok.insert(
            http::header::VARY,
            HeaderValue::from_static("Accept-Encoding, Origin"),
        );
        assert!(is_hold_cacheable_response(
            &Method::GET,
            StatusCode::OK,
            &vary_ok
        ));
        assert!(is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::NO_CONTENT,
            &vary_ok
        ));

        for enc in ["gzip", "br", "deflate", "gzip, identity", ""] {
            let mut h = http::HeaderMap::new();
            h.insert(
                http::header::CONTENT_ENCODING,
                HeaderValue::from_static(enc),
            );
            assert!(
                !is_hold_cacheable_response(&Method::GET, StatusCode::OK, &h),
                "Content-Encoding '{enc}' must not be cached"
            );
        }

        for enc in ["identity", "IDENTITY", " identity "] {
            let mut h = http::HeaderMap::new();
            h.insert(
                http::header::CONTENT_ENCODING,
                HeaderValue::from_static(enc),
            );
            assert!(
                is_hold_cacheable_response(&Method::GET, StatusCode::OK, &h),
                "Content-Encoding '{enc}' should be cacheable"
            );
        }
    }

    #[tokio::test]
    async fn connect_http_upstream_buffered_returns_on_expired_deadline() {
        use clap::Parser;

        let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = reserved.local_addr().unwrap();
        drop(reserved);

        let cli = crate::config::Config::parse_from([
            "ws-relay",
            "--upstream",
            &format!("http://{addr}"),
            "--reconnect-initial-ms",
            "500",
            "--reconnect-max-ms",
            "500",
        ]);
        let cfg = RuntimeConfig::from_config(&cli).unwrap();
        let (_tx, rx) = watch::channel(false);

        let expired_deadline = Instant::now();
        let res = connect_http_upstream_buffered(&cfg, expired_deadline, rx.clone()).await;
        assert!(res.is_err());

        let short_deadline = Instant::now() + Duration::from_millis(60);
        let start = Instant::now();
        let res = connect_http_upstream_buffered(&cfg, short_deadline, rx).await;
        assert!(res.is_err());
        assert!(
            start.elapsed() < Duration::from_millis(400),
            "connect_http_upstream_buffered exceeded short deadline: {:?}",
            start.elapsed()
        );
    }
}
