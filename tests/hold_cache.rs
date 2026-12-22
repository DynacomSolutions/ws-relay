use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use http::header::{
    CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HeaderName, HeaderValue, SET_COOKIE, VARY,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use ws_relay::config::{Config, RuntimeConfig};
use ws_relay::serve;

async fn spawn_http_backend(
    addr: SocketAddr,
    body_text: &'static str,
    set_cookie: bool,
) -> (watch::Sender<bool>, JoinHandle<()>) {
    let extra = if set_cookie {
        vec![(SET_COOKIE, "sid=secret; HttpOnly")]
    } else {
        vec![]
    };
    spawn_http_backend_with_headers(addr, body_text, extra).await
}

async fn spawn_http_backend_with_headers(
    addr: SocketAddr,
    body_text: &'static str,
    extra_headers: Vec<(HeaderName, &'static str)>,
) -> (watch::Sender<bool>, JoinHandle<()>) {
    let listener = TcpListener::bind(addr).await.expect("bind backend");
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let Ok((stream, _)) = accept_res else {
                        break;
                    };
                    let extra_headers = extra_headers.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let extra_headers = extra_headers.clone();
                            async move {
                                let mut builder = Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json");
                                for (name, val) in extra_headers {
                                    builder = builder.header(name, val);
                                }
                                let bytes = if req.method() == Method::HEAD {
                                    Bytes::new()
                                } else {
                                    Bytes::from_static(body_text.as_bytes())
                                };
                                Ok::<_, Infallible>(builder.body(Full::new(bytes)).unwrap())
                            }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
    });
    (stop_tx, handle)
}

async fn send_http(
    addr: SocketAddr,
    method: Method,
    path: &str,
) -> (StatusCode, http::HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect relay");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr.to_string())
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = sender.send_request(req).await.expect("send request");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, body)
}

#[tokio::test]
async fn hold_cache_serves_stale_during_handover_and_refreshes_after_swap() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = reserve.local_addr().unwrap();
    drop(reserve);

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "100",
        "--reconnect-timeout-ms",
        "15000",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "150",
        "--hold-cache-max-age-secs",
        "60",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Phase 1: Pod 1 is live; relay proxies and caches the 200 OK body.
    let (pod1_stop, pod1_task) =
        spawn_http_backend(back_addr, r#"{"version":"pod-1"}"#, false).await;

    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), br#"{"version":"pod-1"}"#);
    assert!(headers.get("x-ws-relay-cache").is_none());

    // Phase 2: Pod 1 stops (upstream unreachable during swap gap).
    let _ = pod1_stop.send(true);
    let _ = pod1_task.await;

    // GET must succeed well within a strict 2-second probe budget by serving the cached 200 OK.
    let start = Instant::now();
    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    let elapsed = start.elapsed();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), br#"{"version":"pod-1"}"#);
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "expected fast hold-cache fallback, took {elapsed:?}"
    );

    // HEAD also succeeds with empty body and hold-stale marker.
    let (status, headers, body) =
        send_http(front_addr, Method::HEAD, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty());
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );

    // Metrics report 2 hold-cache hits.
    let (m_status, _, m_body) = send_http(front_addr, Method::GET, "/metrics").await;
    assert_eq!(m_status, StatusCode::OK);
    let metrics_text = String::from_utf8(m_body.to_vec()).unwrap();
    assert!(
        metrics_text.contains("ws_relay_hold_cache_hits_total 2"),
        "expected hold cache hits metric == 2, got:\n{metrics_text}"
    );

    // Phase 3: Pod 2 starts with new payload; relay immediately returns fresh live response.
    let (pod2_stop, pod2_task) =
        spawn_http_backend(back_addr, r#"{"version":"pod-2"}"#, false).await;

    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), br#"{"version":"pod-2"}"#);
    assert!(headers.get("x-ws-relay-cache").is_none());

    let _ = pod2_stop.send(true);
    let _ = pod2_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_never_caches_responses_with_set_cookie() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = reserve.local_addr().unwrap();
    drop(reserve);

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
        "--reconnect-timeout-ms",
        "200",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "100",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    let (pod1_stop, pod1_task) = spawn_http_backend(back_addr, r#"{"cookie":true}"#, true).await;

    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers.contains_key(SET_COOKIE));
    assert_eq!(body.as_ref(), br#"{"cookie":true}"#);

    let _ = pod1_stop.send(true);
    let _ = pod1_task.await;

    // Because Set-Cookie responses are never cached, upstream unavailability returns 502 after timeout.
    let (status, headers, _) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(headers.get("x-ws-relay-cache").is_none());

    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

async fn assert_header_prevents_hold_caching(header_name: HeaderName, header_value: &'static str) {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = reserve.local_addr().unwrap();
    drop(reserve);

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
        "--reconnect-timeout-ms",
        "150",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "100",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    let (pod1_stop, pod1_task) = spawn_http_backend_with_headers(
        back_addr,
        r#"{"sensitive":true}"#,
        vec![(header_name.clone(), header_value)],
    )
    .await;

    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(&header_name).and_then(|v| v.to_str().ok()),
        Some(header_value)
    );
    assert_eq!(body.as_ref(), br#"{"sensitive":true}"#);

    let _ = pod1_stop.send(true);
    let _ = pod1_task.await;

    // Because the response carried a private/non-identity cache hazard, it must not be cached.
    let (status, headers, _) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(headers.get("x-ws-relay-cache").is_none());

    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_never_caches_private_cache_hazards() {
    assert_header_prevents_hold_caching(CACHE_CONTROL, "private").await;
    assert_header_prevents_hold_caching(CACHE_CONTROL, "no-store").await;
    assert_header_prevents_hold_caching(VARY, "Cookie").await;
    assert_header_prevents_hold_caching(CONTENT_ENCODING, "gzip").await;
}

#[tokio::test]
async fn hold_cache_expires_after_max_age_secs() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = reserve.local_addr().unwrap();
    drop(reserve);

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
        "--reconnect-timeout-ms",
        "150",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "100",
        "--hold-cache-max-age-secs",
        "1",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    let (pod1_stop, pod1_task) =
        spawn_http_backend(back_addr, r#"{"version":"pod-1"}"#, false).await;

    let (status, _, body) = send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), br#"{"version":"pod-1"}"#);

    let _ = pod1_stop.send(true);
    let _ = pod1_task.await;

    // Wait past --hold-cache-max-age-secs=1 so the cached entry expires.
    tokio::time::sleep(Duration::from_millis(1150)).await;

    let (status, headers, _) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(headers.get("x-ws-relay-cache").is_none());

    let (m_status, _, m_body) = send_http(front_addr, Method::GET, "/metrics").await;
    assert_eq!(m_status, StatusCode::OK);
    let metrics_text = String::from_utf8(m_body.to_vec()).unwrap();
    assert!(
        metrics_text.contains("ws_relay_hold_cache_hits_total 0"),
        "expected expired hold cache to record 0 hits, got:\n{metrics_text}"
    );

    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_serves_stale_within_budget_when_upstream_body_stalls() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = reserve.local_addr().unwrap();
    drop(reserve);

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
        "--reconnect-timeout-ms",
        "5000",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "150",
        "--hold-cache-max-age-secs",
        "60",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Seed hold cache while pod 1 is healthy.
    let (pod1_stop, pod1_task) =
        spawn_http_backend(back_addr, r#"{"version":"pod-1"}"#, false).await;
    let (status, _, body) = send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), br#"{"version":"pod-1"}"#);
    let _ = pod1_stop.send(true);
    let _ = pod1_task.await;

    // Start a stalled upstream that sends 200 OK headers right away but never finishes the body.
    let stalled_listener = TcpListener::bind(back_addr).await.unwrap();
    let (stalled_stop, mut stalled_rx) = watch::channel(false);
    let stalled_task = tokio::spawn(async move {
        let mut held_streams = Vec::new();
        loop {
            tokio::select! {
                _ = stalled_rx.changed() => {
                    if *stalled_rx.borrow() {
                        break;
                    }
                }
                accept_res = stalled_listener.accept() => {
                    let Ok((mut stream, _)) = accept_res else {
                        break;
                    };
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial")
                        .await;
                    held_streams.push(stream);
                }
            }
        }
    });

    let start = Instant::now();
    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    let elapsed = start.elapsed();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), br#"{"version":"pod-1"}"#);
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "expected stalled-body hold-cache fallback within budget, took {elapsed:?}"
    );

    let _ = stalled_stop.send(true);
    let _ = stalled_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}
