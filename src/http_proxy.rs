use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::header::{CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderName, HeaderValue};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Body, Incoming};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tracing::warn;

use crate::config::RuntimeConfig;
use crate::metrics::Metrics;
use crate::ws_relay::{handle_websocket_upgrade, is_websocket_upgrade, redact_uri};

pub type ProxyBody = BoxBody<Bytes, hyper::Error>;

pub async fn handle_request(
    req: Request<Incoming>,
    peer_addr: SocketAddr,
    config: Arc<RuntimeConfig>,
    metrics: Arc<Metrics>,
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
            shutdown,
            drain_guard,
        )
        .await);
    }

    Ok(proxy_http_streaming(req, peer_addr, &config, &metrics, shutdown).await)
}

async fn handle_readyz(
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

async fn proxy_http_streaming(
    req: Request<Incoming>,
    peer_addr: SocketAddr,
    config: &RuntimeConfig,
    metrics: &Metrics,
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

    // Idempotent methods (GET, HEAD, OPTIONS) can safely retry when a dying upstream accepts TCP
    // right before SIGTERM and drops the connection mid-request (connection closed before message
    // completed / reset). Buffer bodies up to `config.max_http_retry_body_bytes` so the request can
    // be re-dispatched across the handover window with zero 502s. Larger bodies (known upfront via
    // Content-Length or size_hint) bypass buffering and stream directly to upstream.
    if is_idempotent_method(&parts.method)
        && should_buffer_idempotent_body(&parts.headers, &body, config.max_http_retry_body_bytes)
    {
        return proxy_idempotent_http(parts, body, config, metrics, shutdown).await;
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

async fn proxy_idempotent_http(
    parts: http::request::Parts,
    body: Incoming,
    config: &RuntimeConfig,
    metrics: &Metrics,
    mut shutdown: watch::Receiver<bool>,
) -> Response<ProxyBody> {
    let redacted_uri = redact_uri(&parts.uri);
    let body_bytes = match collect_body_bounded(body, config.max_http_retry_body_bytes).await {
        Ok(bytes) => bytes,
        Err(BodyCollectError::TooLarge) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                uri = %redacted_uri,
                max_bytes = config.max_http_retry_body_bytes,
                "idempotent HTTP request body exceeded retry buffer cap"
            );
            return text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request body too large\n".to_string(),
            );
        }
        Err(BodyCollectError::Read(err)) => {
            metrics.http_errors_total.fetch_add(1, Ordering::Relaxed);
            warn!(error = %err, uri = %redacted_uri, "failed reading downstream HTTP request body");
            return text_response(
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
        let last_err = match TcpStream::connect(&addr).await {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
                    Ok((sender, conn)) => {
                        tokio::spawn(async move {
                            let _ = conn.await;
                        });
                        return Ok(sender);
                    }
                    Err(err) => format!("http1 handshake failed: {err}"),
                }
            }
            Err(err) => format!("tcp connect to {addr} failed: {err}"),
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
        let last_err = match TcpStream::connect(&addr).await {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
                    Ok((sender, conn)) => {
                        tokio::spawn(async move {
                            let _ = conn.await;
                        });
                        return Ok(sender);
                    }
                    Err(err) => format!("http1 handshake failed: {err}"),
                }
            }
            Err(err) => format!("tcp connect to {addr} failed: {err}"),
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
}
