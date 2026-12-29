use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HOST, HeaderName, HeaderValue, ORIGIN,
    TRANSFER_ENCODING,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Body, Frame, Incoming};
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::config::{HoldCacheConfig, RuntimeConfig, UpstreamTarget, WsTicketMintConfig};
use crate::hold_cache::{
    CachedResponse, HoldCacheKey, HoldCacheStore, RefreshOutcome, RefreshRole,
    filter_options_cache_headers,
};
use crate::metrics::Metrics;
use crate::recorder::GlobalHandoverBufferBudget;
use crate::ticket_store::{MintCredential, WsTicketStore, extract_ticket_from_json};
use crate::ws_relay::{handle_websocket_upgrade, is_websocket_upgrade, redact_uri};

pub type ProxyBody = BoxBody<Bytes, hyper::Error>;

/// Default maximum number of idle HTTP/1.1 upstream keep-alive connections retained in the pool.
pub const DEFAULT_HTTP_POOL_MAX_IDLE: usize = 32;

/// Default maximum time an idle HTTP/1.1 upstream connection remains eligible for reuse.
pub const DEFAULT_HTTP_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum time to wait for response headers on a reused pooled HTTP/1.1 connection before
/// treating the socket as dead/blackholed and retrying on a fresh connection.
const POOLED_SEND_HEADER_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum time for a single upstream HTTP TCP connect / HTTP/1.1 handshake attempt before timing
/// out and retrying (re-resolving handover routes on the next attempt). Prevents a blackholed
/// pod IP from consuming the entire reconnect window instead of failing over.
const HTTP_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);

fn pooled_header_wait_timeout(remaining: Duration) -> Duration {
    let half = remaining / 2;
    let budget = if half.is_zero() { remaining } else { half };
    POOLED_SEND_HEADER_TIMEOUT.min(budget)
}

fn target_pool_key(target: &UpstreamTarget) -> String {
    format!("{}:{}", target.host.to_ascii_lowercase(), target.port)
}

struct PooledSender {
    target_key: String,
    sender: SendRequest<ProxyBody>,
    idle_since: Instant,
}

/// Lightweight HTTP/1.1 keep-alive connection pool keyed by upstream `(host, port)` target.
#[derive(Debug)]
pub struct UpstreamHttpPool {
    max_idle: usize,
    idle_timeout: Duration,
    idle: Mutex<Vec<PooledSender>>,
}

impl std::fmt::Debug for PooledSender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PooledSender")
            .field("target_key", &self.target_key)
            .field("idle_since", &self.idle_since)
            .finish()
    }
}

impl Default for UpstreamHttpPool {
    fn default() -> Self {
        Self::new(DEFAULT_HTTP_POOL_MAX_IDLE, DEFAULT_HTTP_POOL_IDLE_TIMEOUT)
    }
}

impl UpstreamHttpPool {
    pub fn new(max_idle: usize, idle_timeout: Duration) -> Self {
        Self {
            max_idle,
            idle_timeout,
            idle: Mutex::new(Vec::new()),
        }
    }

    pub fn idle_len(&self) -> usize {
        self.idle.lock().map(|g| g.len()).unwrap_or(0)
    }

    fn checkout(&self, target_key: &str) -> Option<SendRequest<ProxyBody>> {
        let now = Instant::now();
        let mut guard = self.idle.lock().ok()?;
        guard.retain(|entry| {
            now.duration_since(entry.idle_since) <= self.idle_timeout && !entry.sender.is_closed()
        });
        let pos = guard
            .iter()
            .rposition(|entry| entry.target_key == target_key && entry.sender.is_ready())?;
        Some(guard.remove(pos).sender)
    }

    fn checkin(&self, target_key: String, sender: SendRequest<ProxyBody>) {
        if self.max_idle == 0 || sender.is_closed() {
            return;
        }
        let now = Instant::now();
        if let Ok(mut guard) = self.idle.lock() {
            guard.retain(|entry| {
                now.duration_since(entry.idle_since) <= self.idle_timeout
                    && !entry.sender.is_closed()
            });
            if guard.len() >= self.max_idle {
                guard.remove(0);
            }
            guard.push(PooledSender {
                target_key,
                sender,
                idle_since: now,
            });
        }
    }
}

/// Body wrapper that returns a keep-alive HTTP/1.1 upstream `SendRequest` to the pool once the
/// response body reaches clean EOF. If dropped early or on error, the connection is discarded.
struct PooledResponseBody<B> {
    inner: B,
    pool: Option<Arc<UpstreamHttpPool>>,
    target_key: Option<String>,
    sender: Option<SendRequest<ProxyBody>>,
}

impl<B> PooledResponseBody<B> {
    fn new(
        inner: B,
        pool: Arc<UpstreamHttpPool>,
        target_key: String,
        sender: SendRequest<ProxyBody>,
    ) -> Self {
        Self {
            inner,
            pool: Some(pool),
            target_key: Some(target_key),
            sender: Some(sender),
        }
    }

    fn return_sender(&mut self) {
        if let (Some(pool), Some(target_key), Some(sender)) =
            (self.pool.take(), self.target_key.take(), self.sender.take())
        {
            pool.checkin(target_key, sender);
        }
    }

    fn discard_sender(&mut self) {
        self.pool.take();
        self.target_key.take();
        self.sender.take();
    }
}

impl<B> Body for PooledResponseBody<B>
where
    B: Body<Data = Bytes, Error = hyper::Error> + Unpin,
{
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        match &poll {
            Poll::Ready(None) => self.return_sender(),
            Poll::Ready(Some(Err(_))) => self.discard_sender(),
            _ => {}
        }
        if matches!(poll, Poll::Ready(Some(Ok(_)))) && self.inner.is_end_stream() {
            self.return_sender();
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

/// Body wrapper that replays already-collected prefix bytes before streaming the rest of the live
/// upstream response body without buffering or returning 502.
struct PrefixThenBody<B> {
    prefix: Option<Bytes>,
    first_overflow: Option<Bytes>,
    rest: B,
}

impl<B> PrefixThenBody<B> {
    fn new(prefix: Bytes, first_overflow: Option<Bytes>, rest: B) -> Self {
        Self {
            prefix: (!prefix.is_empty()).then_some(prefix),
            first_overflow: first_overflow.filter(|b| !b.is_empty()),
            rest,
        }
    }
}

impl<B> Body for PrefixThenBody<B>
where
    B: Body<Data = Bytes, Error = hyper::Error> + Unpin,
{
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(chunk) = self.prefix.take() {
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        if let Some(chunk) = self.first_overflow.take() {
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        Pin::new(&mut self.rest).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.is_none() && self.first_overflow.is_none() && self.rest.is_end_stream()
    }
}

fn empty_proxy_body() -> ProxyBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

fn bytes_proxy_body(bytes: Bytes) -> ProxyBody {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}

fn finish_buffered_sender(
    pool: &Arc<UpstreamHttpPool>,
    target_key: String,
    sender: SendRequest<ProxyBody>,
) {
    pool.checkin(target_key, sender);
}

fn wrap_streaming_response(
    resp: Response<Incoming>,
    pool: Arc<UpstreamHttpPool>,
    target_key: String,
    sender: SendRequest<ProxyBody>,
) -> Response<ProxyBody> {
    let (mut resp_parts, resp_body) = resp.into_parts();
    strip_hop_by_hop_headers(&mut resp_parts.headers);
    if resp_body.is_end_stream() {
        pool.checkin(target_key, sender);
        Response::from_parts(resp_parts, resp_body.boxed())
    } else {
        Response::from_parts(
            resp_parts,
            PooledResponseBody::new(resp_body, pool, target_key, sender).boxed(),
        )
    }
}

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
    http_pool: Arc<UpstreamHttpPool>,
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
        config,
        metrics,
        ticket_store,
        hold_cache,
        http_pool,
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

    let deadline = Instant::now() + Duration::from_secs(2);
    let probe = tokio::time::timeout(Duration::from_secs(2), async {
        // Always probe upstream on a fresh connection so stale idle keep-alive sockets never
        // trigger false 503 readiness flaps against a healthy upstream.
        let (mut sender, target) = connect_http_upstream_fresh_for(
            config,
            || config.handover_router.active_target(),
            deadline,
            shutdown.clone(),
        )
        .await?;
        let probe_req = Request::builder()
            .method(Method::GET)
            .uri(ready_path.as_str())
            .header(HOST, target.authority.as_str())
            .header(http::header::CONNECTION, "close")
            .body(empty_proxy_body())
            .map_err(|e| e.to_string())?;
        let resp = sender
            .send_request(probe_req)
            .await
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else {
            Err(format!("upstream returned {status}"))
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
    config: Arc<RuntimeConfig>,
    metrics: Arc<Metrics>,
    ticket_store: Option<Arc<WsTicketStore>>,
    hold_cache: Option<Arc<HoldCacheStore>>,
    http_pool: Arc<UpstreamHttpPool>,
    retry_body_budget: &Arc<RetryBodyBudget>,
    shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    metrics.http_requests_total.fetch_add(1, Ordering::Relaxed);

    let (mut parts, body) = req.into_parts();
    let thread_id = crate::handover_routes::extract_thread_id_from_http(&parts.headers, &parts.uri);
    let initial_target = config
        .handover_router
        .resolve_for_thread(thread_id.as_deref());
    let had_incoming_host = parts
        .headers
        .get(HOST)
        .is_some_and(|v| !v.as_bytes().iter().all(|b| b.is_ascii_whitespace()));
    sanitize_request_headers(
        &mut parts.headers,
        &initial_target.authority,
        peer_addr,
        config.omit_forwarded_for,
    );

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
    // cached 200 OK (or 200/204 for OPTIONS) response. Requests with a body, Authorization/Cookie
    // (for GET/HEAD), or query string bypass the hold cache so they never hang or leak data.
    if matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS)
        && parts.uri.query().is_none()
        && is_empty_request_body(&parts.headers, &body)
        && let (Some(hc_cfg), Some(hc_store)) = (&config.hold_cache, hold_cache.as_ref())
        && hc_cfg.matches_path(parts.uri.path())
        && let Some(cache_key) =
            HoldCacheKey::for_request(&parts.method, parts.uri.path(), &parts.headers)
    {
        return proxy_hold_cached_http(
            parts,
            thread_id,
            had_incoming_host,
            cache_key,
            Arc::clone(&config),
            hc_cfg.clone(),
            Arc::clone(hc_store),
            Arc::clone(&metrics),
            http_pool,
            shutdown,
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
            thread_id.as_deref(),
            had_incoming_host,
            &config,
            mint_cfg,
            store,
            &metrics,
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
        return proxy_idempotent_http(
            parts,
            body,
            thread_id.as_deref(),
            had_incoming_host,
            &config,
            &metrics,
            &http_pool,
            retry_body_budget,
            shutdown,
        )
        .await;
    }

    // For non-idempotent methods (POST/PUT/PATCH/DELETE) or oversized/streamed idempotent bodies,
    // always open a fresh upstream connection instead of checking out a pooled socket so a stale
    // keep-alive connection cannot cause an unrecoverable 502. Retrying TCP connect + HTTP/1
    // handshake before any request bytes are transmitted is always safe; once bytes are written
    // we do not blindly replay the request.
    let redacted_uri = redact_uri(&parts.uri);
    let deadline = Instant::now() + config.reconnect_timeout;
    let (mut sender, target) = match connect_http_upstream_fresh_for(
        &config,
        || {
            config
                .handover_router
                .resolve_for_thread(thread_id.as_deref())
        },
        deadline,
        shutdown.clone(),
    )
    .await
    {
        Ok(pair) => pair,
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %initial_target.authority, uri = %redacted_uri, "upstream HTTP connect failed");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            );
        }
    };
    if !had_incoming_host && let Ok(host_val) = HeaderValue::from_str(&target.authority) {
        parts.headers.insert(HOST, host_val);
    }

    let upstream_req = Request::from_parts(parts, body.boxed());
    match sender.send_request(upstream_req).await {
        Ok(resp) => {
            let (mut resp_parts, resp_body) = resp.into_parts();
            strip_hop_by_hop_headers(&mut resp_parts.headers);
            Response::from_parts(resp_parts, resp_body.boxed())
        }
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %target.authority, uri = %redacted_uri, "upstream HTTP request failed");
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

fn build_remint_request(
    target: &UpstreamTarget,
    credential: &MintCredential,
    omit_forwarded_for: bool,
) -> Result<Request<Full<Bytes>>, RemintError> {
    let mut req_builder = Request::builder()
        .method(Method::POST)
        .uri(credential.mint_uri.as_str())
        .header(http::header::ACCEPT_ENCODING, "identity")
        .header(http::header::CONNECTION, "close");

    if let Some(ref host) = credential.host {
        req_builder = req_builder.header(HOST, host.clone());
    } else if let Ok(host_val) = HeaderValue::from_str(&target.authority) {
        req_builder = req_builder.header(HOST, host_val);
    }
    if let Some(ref xfh) = credential.x_forwarded_host {
        req_builder = req_builder.header("x-forwarded-host", xfh.clone());
    }
    if !omit_forwarded_for && let Some(ref xff) = credential.x_forwarded_for {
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

    req_builder
        .body(Full::new(credential.request_body.clone()))
        .map_err(|err| RemintError::NonRetryable(format!("failed to build mint request: {err}")))
}

/// Calls the configured upstream mint endpoint once using the stored session credential to obtain
/// a fresh short-lived WebSocket ticket against the exact resolved `target` that the WebSocket
/// upgrade will connect to. Never logs credentials or ticket values.
pub async fn remint_ws_ticket_once(
    config: &RuntimeConfig,
    target: &UpstreamTarget,
    mint_cfg: &WsTicketMintConfig,
    credential: &MintCredential,
) -> Result<String, RemintError> {
    let addr = target.socket_addr_string();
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

    let req = build_remint_request(target, credential, config.omit_forwarded_for)?;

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
    thread_id: Option<&str>,
    had_incoming_host: bool,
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

    let credential = MintCredential::from_http_request_with_options(
        &parts.uri,
        &parts.headers,
        body_bytes.clone(),
        config.omit_forwarded_for,
    );

    let deadline = Instant::now() + config.reconnect_timeout;
    let (mut sender, target) = match connect_http_upstream_fresh_for(
        config,
        || config.handover_router.resolve_for_thread(thread_id),
        deadline,
        shutdown.clone(),
    )
    .await
    {
        Ok(pair) => pair,
        Err(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            let target_auth = config
                .handover_router
                .resolve_for_thread(thread_id)
                .authority;
            warn!(error = %err, upstream = %target_auth, uri = %redacted_uri, "upstream HTTP connect failed");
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
        if !had_incoming_host && let Ok(host_val) = HeaderValue::from_str(&target.authority) {
            headers.insert(HOST, host_val);
        }
        // Ask upstream for an uncompressed JSON response so ws-relay can inspect the ticket
        // payload without mutating client semantics.
        headers.insert(
            http::header::ACCEPT_ENCODING,
            HeaderValue::from_static("identity"),
        );
    }
    let upstream_req = match req_builder.body(bytes_proxy_body(body_bytes)) {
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

    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
        warn!(upstream = %target.authority, uri = %redacted_uri, "upstream ws-ticket mint request timed out");
        return text_response(
            StatusCode::BAD_GATEWAY,
            "upstream unavailable\n".to_string(),
        );
    }

    let resp = match tokio::time::timeout(remaining, sender.send_request(upstream_req)).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, upstream = %target.authority, uri = %redacted_uri, "upstream HTTP request failed");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream request error\n".to_string(),
            );
        }
        Err(_) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(upstream = %target.authority, uri = %redacted_uri, "upstream HTTP request timed out");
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

    match tokio::time::timeout(
        config.http_body_read_timeout,
        collect_body_or_stream(resp_body, mint_cfg.max_response_bytes),
    )
    .await
    {
        Ok(Ok(BodyOrStream::Complete(resp_bytes))) => {
            if let Some(ticket) =
                extract_ticket_from_json(&resp_bytes, &mint_cfg.response_field_path)
            {
                store.insert(ticket, cred);
                debug!(uri = %redacted_uri, "associated minted ws ticket with caller credential");
            }
            resp_parts.headers.remove(TRANSFER_ENCODING);
            resp_parts
                .headers
                .insert(CONTENT_LENGTH, HeaderValue::from(resp_bytes.len()));
            Response::from_parts(resp_parts, bytes_proxy_body(resp_bytes))
        }
        Ok(Ok(BodyOrStream::Overflow {
            prefix,
            first_overflow,
            rest,
        })) => {
            debug!(
                uri = %redacted_uri,
                max_bytes = mint_cfg.max_response_bytes,
                "upstream ws-ticket mint response exceeded inspection cap; streaming through"
            );
            let stream = PrefixThenBody::new(prefix, first_overflow, rest);
            Response::from_parts(resp_parts, stream.boxed())
        }
        Err(_) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(uri = %redacted_uri, "timed out reading upstream ws-ticket mint response");
            text_response(
                StatusCode::BAD_GATEWAY,
                "upstream response timed out\n".to_string(),
            )
        }
        Ok(Err(err)) => {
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

fn is_empty_request_body(headers: &http::HeaderMap, body: &Incoming) -> bool {
    if headers.contains_key(TRANSFER_ENCODING) {
        return false;
    }
    if let Some(cl) = headers.get(CONTENT_LENGTH) {
        return cl
            .to_str()
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .is_some_and(|n| n == 0);
    }
    body.is_end_stream()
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

enum BodyOrStream<B> {
    Complete(Bytes),
    Overflow {
        prefix: Bytes,
        first_overflow: Option<Bytes>,
        rest: B,
    },
}

async fn collect_body_or_stream<B>(mut body: B, max_bytes: usize) -> Result<BodyOrStream<B>, String>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    if body.size_hint().lower() > max_bytes as u64 {
        return Ok(BodyOrStream::Overflow {
            prefix: Bytes::new(),
            first_overflow: None,
            rest: body,
        });
    }
    let mut out = BytesMut::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|err| err.to_string())?;
        if let Ok(data) = frame.into_data() {
            if out.len().saturating_add(data.len()) > max_bytes {
                return Ok(BodyOrStream::Overflow {
                    prefix: out.freeze(),
                    first_overflow: Some(data),
                    rest: body,
                });
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(BodyOrStream::Complete(out.freeze()))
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

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

enum LiveHoldOutcome {
    Response {
        response: Response<ProxyBody>,
        cached: Option<CachedResponse>,
    },
    ConnectFailed(String),
    UpstreamFailed(String),
}

#[allow(clippy::too_many_arguments)]
async fn fetch_hold_cached_live(
    parts: http::request::Parts,
    thread_id: Option<&str>,
    had_incoming_host: bool,
    cache_key: HoldCacheKey,
    config: &RuntimeConfig,
    hc_cfg: &HoldCacheConfig,
    hc_store: &HoldCacheStore,
    http_pool: &Arc<UpstreamHttpPool>,
    connected: Option<&AtomicBool>,
    deadline: Instant,
    mut shutdown: watch::Receiver<bool>,
) -> LiveHoldOutcome {
    let redacted_uri = redact_uri(&parts.uri);
    let mut delay = config.reconnect_initial;
    let max_delay = config.reconnect_max.max(config.reconnect_initial);
    let mut last_err = String::from("upstream unavailable");
    let mut saw_connect_success = false;
    let mut force_fresh = false;

    loop {
        if *shutdown.borrow() {
            return LiveHoldOutcome::UpstreamFailed("relay shutting down".to_string());
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }

        let (mut sender, target, reused) = if force_fresh {
            match connect_http_upstream_fresh_for(
                config,
                || config.handover_router.resolve_for_thread(thread_id),
                deadline,
                shutdown.clone(),
            )
            .await
            {
                Ok((sender, target)) => (sender, target, false),
                Err(err) => {
                    if *shutdown.borrow() {
                        return LiveHoldOutcome::UpstreamFailed("relay shutting down".to_string());
                    }
                    last_err = err;
                    break;
                }
            }
        } else {
            match connect_http_upstream_pooled_for(
                config,
                http_pool,
                || config.handover_router.resolve_for_thread(thread_id),
                deadline,
                shutdown.clone(),
            )
            .await
            {
                Ok(triple) => triple,
                Err(err) => {
                    if *shutdown.borrow() {
                        return LiveHoldOutcome::UpstreamFailed("relay shutting down".to_string());
                    }
                    last_err = err;
                    break;
                }
            }
        };
        let pool_key = target_pool_key(&target);
        saw_connect_success = true;
        if let Some(flag) = connected {
            flag.store(true, Ordering::Release);
        }

        let mut req_builder = Request::builder()
            .method(parts.method.clone())
            .uri(parts.uri.clone())
            .version(parts.version);
        if let Some(headers) = req_builder.headers_mut() {
            *headers = parts.headers.clone();
            if !had_incoming_host && let Ok(host_val) = HeaderValue::from_str(&target.authority) {
                headers.insert(HOST, host_val);
            }
            if matches!(parts.method, Method::GET | Method::OPTIONS) {
                // Request uncompressed identity encoding so cached payloads are safe to serve to
                // any subsequent client regardless of its Accept-Encoding header.
                headers.insert(
                    http::header::ACCEPT_ENCODING,
                    HeaderValue::from_static("identity"),
                );
            }
        }
        let upstream_req = match req_builder.body(empty_proxy_body()) {
            Ok(req) => req,
            Err(err) => {
                warn!(error = %err, uri = %redacted_uri, "failed to build upstream hold-cache request");
                return LiveHoldOutcome::Response {
                    response: text_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "request build error\n".to_string(),
                    ),
                    cached: None,
                };
            }
        };

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }

        let send_timeout = if reused {
            pooled_header_wait_timeout(remaining)
        } else {
            remaining
        };
        let send_res = tokio::time::timeout(send_timeout, sender.send_request(upstream_req)).await;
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
                        finish_buffered_sender(http_pool, pool_key, sender);
                        let mut cached_headers = filter_options_cache_headers(&resp_parts.headers);
                        HoldCacheStore::normalize_content_length(
                            &mut cached_headers,
                            StatusCode::NO_CONTENT,
                            0,
                        );
                        let cached_entry = CachedResponse {
                            status: resp_parts.status,
                            headers: cached_headers.clone(),
                            body: Bytes::new(),
                            cached_at: std::time::Instant::now(),
                        };
                        hc_store.insert(cache_key, resp_parts.status, cached_headers, Bytes::new());
                        return LiveHoldOutcome::Response {
                            response: Response::from_parts(resp_parts, empty_proxy_body()),
                            cached: Some(cached_entry),
                        };
                    }

                    let exceeds_cl = resp_parts
                        .headers
                        .get(CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .is_some_and(|cl| cl > hc_cfg.max_response_bytes as u64);
                    if exceeds_cl {
                        return LiveHoldOutcome::Response {
                            response: wrap_streaming_response(
                                Response::from_parts(resp_parts, resp_body),
                                Arc::clone(http_pool),
                                pool_key,
                                sender,
                            ),
                            cached: None,
                        };
                    }

                    let body_timeout = config.http_body_read_timeout.min(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .max(Duration::from_millis(1)),
                    );
                    match tokio::time::timeout(
                        body_timeout,
                        collect_body_or_stream(resp_body, hc_cfg.max_response_bytes),
                    )
                    .await
                    {
                        Ok(Ok(BodyOrStream::Complete(resp_bytes))) => {
                            finish_buffered_sender(http_pool, pool_key, sender);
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
                            let cached_entry = CachedResponse {
                                status: resp_parts.status,
                                headers: cached_headers.clone(),
                                body: resp_bytes.clone(),
                                cached_at: std::time::Instant::now(),
                            };
                            hc_store.insert(
                                cache_key,
                                resp_parts.status,
                                cached_headers,
                                resp_bytes.clone(),
                            );
                            return LiveHoldOutcome::Response {
                                response: Response::from_parts(
                                    resp_parts,
                                    bytes_proxy_body(resp_bytes),
                                ),
                                cached: Some(cached_entry),
                            };
                        }
                        Ok(Ok(BodyOrStream::Overflow {
                            prefix,
                            first_overflow,
                            rest,
                        })) => {
                            debug!(
                                uri = %redacted_uri,
                                max_bytes = hc_cfg.max_response_bytes,
                                "upstream hold-cache response exceeded size cap; streaming through"
                            );
                            let stream = PrefixThenBody::new(prefix, first_overflow, rest);
                            let pooled = PooledResponseBody::new(
                                stream,
                                Arc::clone(http_pool),
                                pool_key,
                                sender,
                            );
                            return LiveHoldOutcome::Response {
                                response: Response::from_parts(resp_parts, pooled.boxed()),
                                cached: None,
                            };
                        }
                        Err(_) => {
                            if let Some(flag) = connected {
                                flag.store(false, Ordering::Release);
                            }
                            last_err = "timed out reading upstream response body".to_string();
                            force_fresh = true;
                        }
                        Ok(Err(err)) => {
                            if let Some(flag) = connected {
                                flag.store(false, Ordering::Release);
                            }
                            last_err = format!("failed reading upstream response body: {err}");
                        }
                    }
                } else {
                    return LiveHoldOutcome::Response {
                        response: wrap_streaming_response(
                            Response::from_parts(resp_parts, resp_body),
                            Arc::clone(http_pool),
                            pool_key,
                            sender,
                        ),
                        cached: None,
                    };
                }
            }
            Ok(Err(err)) => {
                if let Some(flag) = connected {
                    flag.store(false, Ordering::Release);
                }
                last_err = err.to_string();
                if reused {
                    force_fresh = true;
                    continue;
                }
            }
            Err(_) => {
                if let Some(flag) = connected {
                    flag.store(false, Ordering::Release);
                }
                if reused {
                    last_err =
                        "pooled upstream connection timed out waiting for headers".to_string();
                    force_fresh = true;
                    continue;
                }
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
            _ = wait_for_shutdown(&mut shutdown) => {
                return LiveHoldOutcome::UpstreamFailed("relay shutting down".to_string());
            }
        }
        delay = (delay * 2).min(max_delay);
    }

    if saw_connect_success {
        LiveHoldOutcome::UpstreamFailed(last_err)
    } else {
        LiveHoldOutcome::ConnectFailed(last_err)
    }
}

fn build_hold_live_response(method: &Method, entry: CachedResponse) -> Response<ProxyBody> {
    let mut resp_builder = Response::builder().status(entry.status);
    if let Some(headers) = resp_builder.headers_mut() {
        *headers = entry.headers;
    }
    let resp_bytes = if *method == Method::HEAD || entry.status == StatusCode::NO_CONTENT {
        Bytes::new()
    } else {
        entry.body
    };
    resp_builder
        .body(bytes_proxy_body(resp_bytes))
        .expect("coalesced hold response")
}

fn build_hold_stale_response(method: &Method, entry: CachedResponse) -> Response<ProxyBody> {
    let mut resp_builder = Response::builder().status(entry.status);
    if let Some(headers) = resp_builder.headers_mut() {
        *headers = entry.headers;
        headers.insert(
            HeaderName::from_static("x-ws-relay-cache"),
            HeaderValue::from_static("hold-stale"),
        );
    }
    let resp_bytes = if *method == Method::HEAD || entry.status == StatusCode::NO_CONTENT {
        Bytes::new()
    } else {
        entry.body
    };
    resp_builder
        .body(bytes_proxy_body(resp_bytes))
        .expect("cached hold response")
}

#[allow(clippy::too_many_arguments)]
async fn proxy_hold_cached_http(
    parts: http::request::Parts,
    thread_id: Option<String>,
    had_incoming_host: bool,
    cache_key: HoldCacheKey,
    config: Arc<RuntimeConfig>,
    hc_cfg: HoldCacheConfig,
    hc_store: Arc<HoldCacheStore>,
    metrics: Arc<Metrics>,
    http_pool: Arc<UpstreamHttpPool>,
    shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    let redacted_uri = redact_uri(&parts.uri);
    let method = parts.method.clone();
    let cached = hc_store.get_fresh(&cache_key, hc_cfg.max_age);
    let full_deadline = Instant::now() + config.reconnect_timeout;

    if let Some(entry) = cached {
        let fallback_after = hc_cfg.fallback_after.min(config.reconnect_timeout);

        match hc_store.begin_or_join_refresh(&cache_key) {
            RefreshRole::Leader(refresh_guard) => {
                let (tx, rx) = oneshot::channel();
                let connected = Arc::new(AtomicBool::new(false));
                let bg_connected = Arc::clone(&connected);
                let bg_config = Arc::clone(&config);
                let bg_hc_cfg = hc_cfg.clone();
                let bg_hc_store = Arc::clone(&hc_store);
                let bg_pool = Arc::clone(&http_pool);
                let bg_shutdown = shutdown.clone();
                let bg_cache_key = cache_key.clone();
                let bg_uri = redacted_uri.clone();
                let bg_thread_id = thread_id.clone();
                let task = tokio::spawn(async move {
                    let outcome = fetch_hold_cached_live(
                        parts,
                        bg_thread_id.as_deref(),
                        had_incoming_host,
                        bg_cache_key,
                        &bg_config,
                        &bg_hc_cfg,
                        &bg_hc_store,
                        &bg_pool,
                        Some(&bg_connected),
                        full_deadline,
                        bg_shutdown,
                    )
                    .await;
                    let shared_outcome = match &outcome {
                        LiveHoldOutcome::Response {
                            cached: Some(fresh),
                            ..
                        } => RefreshOutcome::Cached(fresh.clone()),
                        LiveHoldOutcome::Response { cached: None, .. } => RefreshOutcome::NotCached,
                        LiveHoldOutcome::ConnectFailed(_) | LiveHoldOutcome::UpstreamFailed(_) => {
                            RefreshOutcome::Failed
                        }
                    };
                    refresh_guard.finish(shared_outcome);
                    if tx.send(outcome).is_err() {
                        debug!(uri = %bg_uri, "background hold-cache refresh completed after stale fallback");
                    }
                });
                let abort_handle = task.abort_handle();

                match tokio::time::timeout(fallback_after, rx).await {
                    Ok(Ok(LiveHoldOutcome::Response { response, .. })) => return response,
                    Ok(Ok(LiveHoldOutcome::ConnectFailed(err)))
                    | Ok(Ok(LiveHoldOutcome::UpstreamFailed(err))) => {
                        metrics
                            .hold_cache_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                        if method == Method::OPTIONS {
                            metrics
                                .hold_cache_options_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        debug!(
                            method = %method,
                            uri = %redacted_uri,
                            error = %err,
                            "serving cached response during upstream handover gap"
                        );
                        return build_hold_stale_response(&method, entry);
                    }
                    Ok(Err(_)) => {
                        metrics
                            .hold_cache_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                        if method == Method::OPTIONS {
                            metrics
                                .hold_cache_options_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return build_hold_stale_response(&method, entry);
                    }
                    Err(_) => {
                        metrics
                            .hold_cache_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                        if method == Method::OPTIONS {
                            metrics
                                .hold_cache_options_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        if connected.load(Ordering::Acquire) {
                            // Upstream connected and has not failed yet (just slower than fallback_after):
                            // serve the cached response now while the spawned live request finishes and
                            // refreshes the cache.
                            metrics
                                .hold_cache_slow_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                            debug!(
                                method = %method,
                                uri = %redacted_uri,
                                fallback_ms = fallback_after.as_millis() as u64,
                                "upstream slower than fallback_after; serving stale entry while background refresh completes"
                            );
                        } else {
                            // Upstream is unreachable (outage): abort the retry task immediately so the
                            // refresh guard is released for the next request when the new pod comes up.
                            abort_handle.abort();
                            debug!(
                                method = %method,
                                uri = %redacted_uri,
                                fallback_ms = fallback_after.as_millis() as u64,
                                "upstream unreachable within fallback_after; serving stale entry"
                            );
                        }
                        return build_hold_stale_response(&method, entry);
                    }
                }
            }
            RefreshRole::Follower(mut watch_rx) => {
                // Coalesce onto the in-flight refresh up to `fallback_after` instead of returning
                // stale data immediately while a healthy upstream is still answering within budget.
                let fallback_deadline = Instant::now() + fallback_after;
                let wait_res = tokio::time::timeout(fallback_after, async {
                    loop {
                        if let Some(outcome) = watch_rx.borrow().clone() {
                            return Ok(outcome);
                        }
                        if watch_rx.changed().await.is_err() {
                            return Err(());
                        }
                    }
                })
                .await;

                match wait_res {
                    Ok(Ok(RefreshOutcome::Cached(fresh))) => {
                        return build_hold_live_response(&method, fresh);
                    }
                    Ok(Ok(RefreshOutcome::NotCached)) => {
                        // Leader received a live non-cacheable response; fetch directly within the
                        // remaining fallback budget rather than serving stale data.
                        match fetch_hold_cached_live(
                            parts,
                            thread_id.as_deref(),
                            had_incoming_host,
                            cache_key,
                            &config,
                            &hc_cfg,
                            &hc_store,
                            &http_pool,
                            None,
                            fallback_deadline,
                            shutdown,
                        )
                        .await
                        {
                            LiveHoldOutcome::Response { response, .. } => return response,
                            LiveHoldOutcome::ConnectFailed(_)
                            | LiveHoldOutcome::UpstreamFailed(_) => {
                                metrics
                                    .hold_cache_hits_total
                                    .fetch_add(1, Ordering::Relaxed);
                                if method == Method::OPTIONS {
                                    metrics
                                        .hold_cache_options_hits_total
                                        .fetch_add(1, Ordering::Relaxed);
                                }
                                return build_hold_stale_response(&method, entry);
                            }
                        }
                    }
                    Ok(Ok(RefreshOutcome::Failed)) | Ok(Err(_)) => {
                        metrics
                            .hold_cache_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                        if method == Method::OPTIONS {
                            metrics
                                .hold_cache_options_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return build_hold_stale_response(&method, entry);
                    }
                    Err(_) => {
                        metrics
                            .hold_cache_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                        metrics
                            .hold_cache_slow_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                        if method == Method::OPTIONS {
                            metrics
                                .hold_cache_options_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return build_hold_stale_response(&method, entry);
                    }
                }
            }
            RefreshRole::Saturated => {
                metrics
                    .hold_cache_hits_total
                    .fetch_add(1, Ordering::Relaxed);
                metrics
                    .hold_cache_slow_hits_total
                    .fetch_add(1, Ordering::Relaxed);
                if method == Method::OPTIONS {
                    metrics
                        .hold_cache_options_hits_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                return build_hold_stale_response(&method, entry);
            }
        }
    }

    match fetch_hold_cached_live(
        parts,
        thread_id.as_deref(),
        had_incoming_host,
        cache_key,
        &config,
        &hc_cfg,
        &hc_store,
        &http_pool,
        None,
        full_deadline,
        shutdown,
    )
    .await
    {
        LiveHoldOutcome::Response { response, .. } => response,
        LiveHoldOutcome::ConnectFailed(err) | LiveHoldOutcome::UpstreamFailed(err) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            let target_auth = config
                .handover_router
                .resolve_for_thread(thread_id.as_deref())
                .authority;
            warn!(error = %err, upstream = %target_auth, uri = %redacted_uri, "upstream hold-cache HTTP request failed");
            text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn proxy_idempotent_http(
    parts: http::request::Parts,
    body: Incoming,
    thread_id: Option<&str>,
    had_incoming_host: bool,
    config: &RuntimeConfig,
    metrics: &Metrics,
    http_pool: &Arc<UpstreamHttpPool>,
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
    let mut delay = config.http_retry_delay;
    let max_delay = config.reconnect_max.max(config.http_retry_delay);
    let mut send_attempts: usize = 0;
    let mut force_fresh = false;

    loop {
        if *shutdown.borrow() {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            return text_response(StatusCode::BAD_GATEWAY, "relay shutting down\n".to_string());
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            let target_auth = config
                .handover_router
                .resolve_for_thread(thread_id)
                .authority;
            warn!(upstream = %target_auth, uri = %redacted_uri, "upstream HTTP handover retry timed out");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            );
        }

        let (mut sender, target, reused) = if force_fresh {
            match connect_http_upstream_fresh_for(
                config,
                || config.handover_router.resolve_for_thread(thread_id),
                deadline,
                shutdown.clone(),
            )
            .await
            {
                Ok((sender, target)) => (sender, target, false),
                Err(err) => {
                    metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                    let target_auth = config
                        .handover_router
                        .resolve_for_thread(thread_id)
                        .authority;
                    warn!(error = %err, upstream = %target_auth, uri = %redacted_uri, "upstream HTTP connect failed");
                    return text_response(
                        StatusCode::BAD_GATEWAY,
                        "upstream unavailable\n".to_string(),
                    );
                }
            }
        } else {
            match connect_http_upstream_pooled_for(
                config,
                http_pool,
                || config.handover_router.resolve_for_thread(thread_id),
                deadline,
                shutdown.clone(),
            )
            .await
            {
                Ok(triple) => triple,
                Err(err) => {
                    metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                    let target_auth = config
                        .handover_router
                        .resolve_for_thread(thread_id)
                        .authority;
                    warn!(error = %err, upstream = %target_auth, uri = %redacted_uri, "upstream HTTP connect failed");
                    return text_response(
                        StatusCode::BAD_GATEWAY,
                        "upstream unavailable\n".to_string(),
                    );
                }
            }
        };
        let pool_key = target_pool_key(&target);

        let mut req_builder = Request::builder()
            .method(parts.method.clone())
            .uri(parts.uri.clone())
            .version(parts.version);
        if let Some(headers) = req_builder.headers_mut() {
            *headers = parts.headers.clone();
            if !had_incoming_host && let Ok(host_val) = HeaderValue::from_str(&target.authority) {
                headers.insert(HOST, host_val);
            }
        }
        let upstream_req = match req_builder.body(bytes_proxy_body(body_bytes.clone())) {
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

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(upstream = %target.authority, uri = %redacted_uri, "upstream HTTP handover retry timed out");
            return text_response(
                StatusCode::BAD_GATEWAY,
                "upstream unavailable\n".to_string(),
            );
        }

        let send_timeout = if reused {
            pooled_header_wait_timeout(remaining)
        } else {
            remaining
        };
        match tokio::time::timeout(send_timeout, sender.send_request(upstream_req)).await {
            Ok(Ok(resp)) => {
                return wrap_streaming_response(resp, Arc::clone(http_pool), pool_key, sender);
            }
            Ok(Err(err)) => {
                // Retry immediately on a fresh connection when a pooled keep-alive socket was
                // closed by upstream before reuse.
                if reused {
                    force_fresh = true;
                    continue;
                }
                send_attempts += 1;
                let now = Instant::now();
                if now >= deadline {
                    metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        error = %err,
                        upstream = %target.authority,
                        uri = %redacted_uri,
                        attempts = send_attempts,
                        "upstream HTTP request failed after retries"
                    );
                    return text_response(
                        StatusCode::BAD_GATEWAY,
                        "upstream request error\n".to_string(),
                    );
                }
                let sleep_for = delay.min(deadline - now);
                tokio::select! {
                    _ = tokio::time::sleep(sleep_for) => {}
                    _ = wait_for_shutdown(&mut shutdown) => {
                        metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                        return text_response(
                            StatusCode::BAD_GATEWAY,
                            "relay shutting down\n".to_string(),
                        );
                    }
                }
                delay = (delay * 2).min(max_delay);
            }
            Err(_) => {
                // If a reused pooled connection went silent/blackholed, discard it and retry on a
                // fresh connection within the remaining deadline.
                if reused {
                    force_fresh = true;
                    continue;
                }
                metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
                warn!(
                    upstream = %target.authority,
                    uri = %redacted_uri,
                    attempts = send_attempts + 1,
                    "upstream HTTP request timed out"
                );
                return text_response(
                    StatusCode::BAD_GATEWAY,
                    "upstream request error\n".to_string(),
                );
            }
        }
    }
}

async fn connect_http_upstream_pooled_for<F>(
    config: &RuntimeConfig,
    http_pool: &Arc<UpstreamHttpPool>,
    resolve_target: F,
    deadline: Instant,
    shutdown: watch::Receiver<bool>,
) -> Result<(SendRequest<ProxyBody>, UpstreamTarget, bool), String>
where
    F: Fn() -> UpstreamTarget,
{
    let target = resolve_target();
    let pool_key = target_pool_key(&target);
    if let Some(sender) = http_pool.checkout(&pool_key) {
        return Ok((sender, target, true));
    }
    let (sender, connected_target) =
        connect_http_upstream_fresh_for(config, resolve_target, deadline, shutdown).await?;
    Ok((sender, connected_target, false))
}

async fn connect_http_upstream_fresh_for<F>(
    config: &RuntimeConfig,
    resolve_target: F,
    deadline: Instant,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(SendRequest<ProxyBody>, UpstreamTarget), String>
where
    F: Fn() -> UpstreamTarget,
{
    let mut delay = config.reconnect_initial;

    loop {
        if *shutdown.borrow() {
            return Err("relay shutting down".to_string());
        }
        let target = resolve_target();
        let addr = target.socket_addr_string();
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("tcp connect to {addr} timed out"));
        }
        let attempt_timeout = remaining.min(HTTP_CONNECT_ATTEMPT_TIMEOUT);
        let connect_res = tokio::select! {
            res = tokio::time::timeout(attempt_timeout, TcpStream::connect(&addr)) => res,
            _ = wait_for_shutdown(&mut shutdown) => {
                return Err("relay shutting down".to_string());
            }
        };
        let last_err = match connect_res {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                let handshake_remaining = deadline
                    .saturating_duration_since(Instant::now())
                    .min(HTTP_CONNECT_ATTEMPT_TIMEOUT);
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
                        return Ok((sender, target));
                    }
                    Ok(Err(err)) => format!("http1 handshake failed: {err}"),
                    Err(_) => "http1 handshake timed out".to_string(),
                }
            }
            Ok(Err(err)) => format!("tcp connect to {addr} failed: {err}"),
            Err(_) => format!("tcp connect to {addr} timed out"),
        };

        let now = Instant::now();
        if now >= deadline {
            return Err(last_err);
        }
        let sleep_for = delay.min(deadline - now);
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = wait_for_shutdown(&mut shutdown) => {
                return Err("relay shutting down".to_string());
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
            if token.is_empty() {
                continue;
            }
            let covered_by_key = token.eq_ignore_ascii_case("origin")
                || token.eq_ignore_ascii_case("host")
                || token.eq_ignore_ascii_case("x-forwarded-host")
                || token.eq_ignore_ascii_case("x-forwarded-proto")
                || token.eq_ignore_ascii_case("x-forwarded-port")
                || token.eq_ignore_ascii_case("accept-encoding")
                || (*method == Method::OPTIONS
                    && (token.eq_ignore_ascii_case("access-control-request-method")
                        || token.eq_ignore_ascii_case("access-control-request-headers")));
            if !covered_by_key {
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

/// Joins all `X-Forwarded-For` header lines in order and appends `peer_addr`'s IP.
pub(crate) fn format_forwarded_for(headers: &http::HeaderMap, peer_addr: SocketAddr) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for val in headers.get_all("x-forwarded-for") {
        if let Ok(s) = val.to_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed);
            }
        }
    }
    let peer = peer_addr.ip().to_string();
    if parts.is_empty() {
        peer
    } else {
        format!("{}, {peer}", parts.join(", "))
    }
}

fn sanitize_request_headers(
    headers: &mut http::HeaderMap,
    upstream_authority: &str,
    peer_addr: SocketAddr,
    omit_forwarded_for: bool,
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
    if omit_forwarded_for {
        headers.remove(&xff_name);
        headers.remove(http::header::FORWARDED);
    } else {
        let new_xff = format_forwarded_for(headers, peer_addr);
        if let Ok(val) = HeaderValue::from_str(&new_xff) {
            headers.insert(xff_name, val);
        }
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
            false,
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
            false,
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
            false,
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
            false,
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

    #[test]
    fn sanitize_joins_repeated_x_forwarded_for_lines() {
        let mut headers = http::HeaderMap::new();
        headers.append(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("6.6.6.6"),
        );
        headers.append(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("203.0.113.9"),
        );

        sanitize_request_headers(
            &mut headers,
            "t3-hq0.t3-cluster.svc.cluster.local:3773",
            test_peer(),
            false,
        );

        let vals: Vec<&str> = headers
            .get_all("x-forwarded-for")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(vals, vec!["6.6.6.6, 203.0.113.9, 10.0.0.5"]);
    }

    #[test]
    fn sanitize_preserves_forwarded_when_omit_disabled() {
        let mut headers = http::HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("app.example.com"));
        headers.insert(
            http::header::FORWARDED,
            HeaderValue::from_static("for=203.0.113.9;proto=https"),
        );
        headers.insert(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("203.0.113.9"),
        );

        sanitize_request_headers(&mut headers, "127.0.0.1:3000", test_peer(), false);

        assert_eq!(
            headers.get(http::header::FORWARDED).unwrap(),
            "for=203.0.113.9;proto=https"
        );
        assert_eq!(
            headers.get("x-forwarded-for").unwrap(),
            "203.0.113.9, 10.0.0.5"
        );
    }

    #[test]
    fn sanitize_omits_forwarded_for_and_forwarded_when_enabled() {
        let mut headers = http::HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("app.example.com"));
        headers.append(
            HeaderName::from_bytes(b"X-Forwarded-For").unwrap(),
            HeaderValue::from_static("6.6.6.6"),
        );
        headers.append(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("203.0.113.9"),
        );
        headers.append(
            HeaderName::from_bytes(b"Forwarded").unwrap(),
            HeaderValue::from_static("for=6.6.6.6"),
        );
        headers.append(
            http::header::FORWARDED,
            HeaderValue::from_static("for=203.0.113.9;proto=https"),
        );

        sanitize_request_headers(&mut headers, "127.0.0.1:3000", test_peer(), true);

        assert!(headers.get("x-forwarded-for").is_none());
        assert!(headers.get(http::header::FORWARDED).is_none());
        assert_eq!(headers.get(HOST).unwrap(), "app.example.com");
        assert_eq!(headers.get("x-forwarded-host").unwrap(), "app.example.com");
    }

    #[test]
    fn build_remint_request_respects_omit_forwarded_for() {
        let target = UpstreamTarget::parse("http://127.0.0.1:3000").unwrap();
        let uri: http::Uri = "/api/auth/websocket-ticket/rpc".parse().unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("app.example.com"));
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer secret-token"),
        );
        headers.insert(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("203.0.113.9"),
        );
        headers.insert(
            http::header::FORWARDED,
            HeaderValue::from_static("for=203.0.113.9"),
        );

        let cred = MintCredential::from_http_request(&uri, &headers, Bytes::new()).unwrap();

        let default_req = build_remint_request(&target, &cred, false).unwrap();
        assert_eq!(
            default_req.headers().get("x-forwarded-for").unwrap(),
            "203.0.113.9"
        );
        assert!(default_req.headers().get(http::header::FORWARDED).is_none());

        let omitted_req = build_remint_request(&target, &cred, true).unwrap();
        assert!(omitted_req.headers().get("x-forwarded-for").is_none());
        assert!(omitted_req.headers().get(http::header::FORWARDED).is_none());
        assert_eq!(omitted_req.headers().get(HOST).unwrap(), "app.example.com");
    }

    #[test]
    fn hold_cache_rejects_uncovered_vary_headers() {
        let mut custom_vary = http::HeaderMap::new();
        custom_vary.insert(http::header::VARY, HeaderValue::from_static("X-Tenant-Id"));
        assert!(!is_hold_cacheable_response(
            &Method::GET,
            StatusCode::OK,
            &custom_vary
        ));
        assert!(!is_hold_cacheable_response(
            &Method::OPTIONS,
            StatusCode::NO_CONTENT,
            &custom_vary
        ));

        let mut host_vary = http::HeaderMap::new();
        host_vary.insert(
            http::header::VARY,
            HeaderValue::from_static("Host, X-Forwarded-Host, Origin, Accept-Encoding"),
        );
        assert!(is_hold_cacheable_response(
            &Method::GET,
            StatusCode::OK,
            &host_vary
        ));
    }

    #[tokio::test]
    async fn connect_http_upstream_pooled_returns_on_expired_deadline() {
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
        let pool = Arc::new(UpstreamHttpPool::default());
        let (_tx, rx) = watch::channel(false);

        let expired_deadline = Instant::now();
        let res = connect_http_upstream_pooled_for(
            &cfg,
            &pool,
            || cfg.handover_router.active_target(),
            expired_deadline,
            rx.clone(),
        )
        .await;
        assert!(res.is_err());

        let short_deadline = Instant::now() + Duration::from_millis(60);
        let start = Instant::now();
        let res = connect_http_upstream_pooled_for(
            &cfg,
            &pool,
            || cfg.handover_router.active_target(),
            short_deadline,
            rx,
        )
        .await;
        assert!(res.is_err());
        assert!(
            start.elapsed() < Duration::from_millis(400),
            "connect_http_upstream_pooled exceeded short deadline: {:?}",
            start.elapsed()
        );
    }
}
