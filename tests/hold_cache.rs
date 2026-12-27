use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use http::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_MAX_AGE, ACCESS_CONTROL_REQUEST_HEADERS,
    ACCESS_CONTROL_REQUEST_METHOD, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HeaderName,
    HeaderValue, ORIGIN, SET_COOKIE, VARY,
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
        let mut conns = tokio::task::JoinSet::new();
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
                    conns.spawn(async move {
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
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });
    (stop_tx, handle)
}

async fn send_http(
    addr: SocketAddr,
    method: Method,
    path: &str,
) -> (StatusCode, http::HeaderMap, Bytes) {
    send_http_with_headers(addr, method, path, &[]).await
}

async fn send_http_with_headers(
    addr: SocketAddr,
    method: Method,
    path: &str,
    extra_headers: &[(HeaderName, &str)],
) -> (StatusCode, http::HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect relay");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let has_host = extra_headers
        .iter()
        .any(|(name, _)| *name == http::header::HOST);
    let mut builder = Request::builder().method(method).uri(path);
    if !has_host {
        builder = builder.header("host", addr.to_string());
    }
    for (name, val) in extra_headers {
        builder = builder.header(name, *val);
    }
    let req = builder.body(Full::new(Bytes::new())).unwrap();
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

async fn spawn_cors_backend(
    addr: SocketAddr,
    options_status: StatusCode,
    extra_headers: Vec<(HeaderName, &'static str)>,
) -> (watch::Sender<bool>, JoinHandle<()>) {
    let listener = TcpListener::bind(addr).await.expect("bind cors backend");
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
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
                    conns.spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let extra_headers = extra_headers.clone();
                            async move {
                                let origin = req
                                    .headers()
                                    .get(ORIGIN)
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("*")
                                    .to_string();
                                let req_method = req
                                    .headers()
                                    .get(ACCESS_CONTROL_REQUEST_METHOD)
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("GET")
                                    .to_string();
                                let mut builder = Response::builder()
                                    .status(options_status)
                                    .header(ACCESS_CONTROL_ALLOW_ORIGIN, origin)
                                    .header(
                                        ACCESS_CONTROL_ALLOW_METHODS,
                                        format!("{req_method}, HEAD, OPTIONS"),
                                    )
                                    .header(
                                        ACCESS_CONTROL_ALLOW_HEADERS,
                                        "authorization, content-type",
                                    )
                                    .header(ACCESS_CONTROL_ALLOW_CREDENTIALS, "true")
                                    .header(ACCESS_CONTROL_MAX_AGE, "600")
                                    .header(
                                        VARY,
                                        "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
                                    );
                                for (name, val) in extra_headers {
                                    builder = builder.header(name, val);
                                }
                                let body = if options_status == StatusCode::NO_CONTENT {
                                    Bytes::new()
                                } else {
                                    Bytes::from_static(b"ok")
                                };
                                Ok::<_, Infallible>(builder.body(Full::new(body)).unwrap())
                            }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });
    (stop_tx, handle)
}

#[tokio::test]
async fn hold_cache_serves_options_preflight_during_outage_and_isolates_origins() {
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
        "300",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "100",
        "--hold-cache-max-age-secs",
        "60",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Phase 1: Pod 1 is live and answers OPTIONS preflights with 204 No Content and per-Origin CORS headers.
    let (pod1_stop, pod1_task) =
        spawn_cors_backend(back_addr, StatusCode::NO_CONTENT, vec![]).await;

    let origin_a_headers = [
        (ORIGIN, "app://t3-desktop"),
        (ACCESS_CONTROL_REQUEST_METHOD, "GET"),
        (
            ACCESS_CONTROL_REQUEST_HEADERS,
            "Authorization, Content-Type",
        ),
    ];
    let origin_b_headers = [
        (ORIGIN, "https://t3.hq0.dynacom.dev"),
        (ACCESS_CONTROL_REQUEST_METHOD, "GET"),
        (ACCESS_CONTROL_REQUEST_HEADERS, "Authorization"),
    ];

    let (status_a, headers_a, body_a) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_a_headers,
    )
    .await;
    assert_eq!(status_a, StatusCode::NO_CONTENT);
    assert!(body_a.is_empty());
    assert!(headers_a.get("x-ws-relay-cache").is_none());
    assert_eq!(
        headers_a.get(ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("app://t3-desktop"))
    );

    let (status_b, headers_b, _) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_b_headers,
    )
    .await;
    assert_eq!(status_b, StatusCode::NO_CONTENT);
    assert_eq!(
        headers_b.get(ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("https://t3.hq0.dynacom.dev"))
    );

    // Phase 2: Pod 1 stops (upstream outage / handover gap).
    let _ = pod1_stop.send(true);
    let _ = pod1_task.await;

    // Origin A (with reordered, differently cased Access-Control-Request-Headers) hits hold-cache in <1s.
    let origin_a_normalized = [
        (ORIGIN, "app://t3-desktop"),
        (ACCESS_CONTROL_REQUEST_METHOD, "get"),
        (
            ACCESS_CONTROL_REQUEST_HEADERS,
            "content-type, authorization",
        ),
    ];
    let start = Instant::now();
    let (status, headers, body) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_a_normalized,
    )
    .await;
    let elapsed = start.elapsed();
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );
    assert_eq!(
        headers.get(ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("app://t3-desktop"))
    );
    assert_eq!(
        headers.get(ACCESS_CONTROL_ALLOW_METHODS),
        Some(&HeaderValue::from_static("GET, HEAD, OPTIONS"))
    );
    assert_eq!(
        headers.get(ACCESS_CONTROL_ALLOW_HEADERS),
        Some(&HeaderValue::from_static("authorization, content-type"))
    );
    assert_eq!(
        headers.get(ACCESS_CONTROL_ALLOW_CREDENTIALS),
        Some(&HeaderValue::from_static("true"))
    );
    assert_eq!(
        headers.get(VARY),
        Some(&HeaderValue::from_static(
            "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
        ))
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "expected OPTIONS preflight hold-cache fallback < 1s, took {elapsed:?}"
    );

    // Origin B gets its own cached Access-Control-Allow-Origin (no cross-contamination from Origin A).
    let (status_b_cached, headers_b_cached, _) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_b_headers,
    )
    .await;
    assert_eq!(status_b_cached, StatusCode::NO_CONTENT);
    assert_eq!(
        headers_b_cached.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );
    assert_eq!(
        headers_b_cached.get(ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("https://t3.hq0.dynacom.dev"))
    );

    // An uncached third Origin must NOT receive Origin A or Origin B's cached response.
    let origin_c_headers = [
        (ORIGIN, "https://unseen.example.com"),
        (ACCESS_CONTROL_REQUEST_METHOD, "GET"),
        (
            ACCESS_CONTROL_REQUEST_HEADERS,
            "Authorization, Content-Type",
        ),
    ];
    let (status_c, headers_c, _) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_c_headers,
    )
    .await;
    assert_eq!(status_c, StatusCode::BAD_GATEWAY);
    assert!(headers_c.get("x-ws-relay-cache").is_none());
    assert!(headers_c.get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

    // Metrics report 2 total hold-cache hits and 2 OPTIONS hold-cache hits.
    let (m_status, _, m_body) = send_http(front_addr, Method::GET, "/metrics").await;
    assert_eq!(m_status, StatusCode::OK);
    let metrics_text = String::from_utf8(m_body.to_vec()).unwrap();
    assert!(
        metrics_text.contains("ws_relay_hold_cache_hits_total 2"),
        "expected hold cache hits == 2, got:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("ws_relay_hold_cache_options_hits_total 2"),
        "expected OPTIONS hold cache hits == 2, got:\n{metrics_text}"
    );

    // Phase 3: Pod 2 starts returning 200 OK for OPTIONS; live response refreshes cache.
    let (pod2_stop, pod2_task) = spawn_cors_backend(back_addr, StatusCode::OK, vec![]).await;
    let (status_live, headers_live, body_live) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_a_headers,
    )
    .await;
    assert_eq!(status_live, StatusCode::OK);
    assert_eq!(body_live.as_ref(), b"ok");
    assert!(headers_live.get("x-ws-relay-cache").is_none());

    let _ = pod2_stop.send(true);
    let _ = pod2_task.await;

    // Subsequent outage serves the refreshed 200 OK OPTIONS response from hold-cache.
    let (status_200_cached, headers_200_cached, body_200_cached) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &origin_a_headers,
    )
    .await;
    assert_eq!(status_200_cached, StatusCode::OK);
    assert_eq!(body_200_cached.as_ref(), b"ok");
    assert_eq!(
        headers_200_cached.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );

    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_never_caches_options_with_private_hazards() {
    for (header_name, header_value) in [
        (SET_COOKIE, "sid=secret; HttpOnly"),
        (CACHE_CONTROL, "private"),
        (CACHE_CONTROL, "no-store"),
    ] {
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

        let (pod1_stop, pod1_task) = spawn_cors_backend(
            back_addr,
            StatusCode::NO_CONTENT,
            vec![(header_name.clone(), header_value)],
        )
        .await;

        let req_headers = [
            (ORIGIN, "app://t3-desktop"),
            (ACCESS_CONTROL_REQUEST_METHOD, "GET"),
        ];
        let (status, _, _) = send_http_with_headers(
            front_addr,
            Method::OPTIONS,
            "/.well-known/t3/environment",
            &req_headers,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let _ = pod1_stop.send(true);
        let _ = pod1_task.await;

        let (status_down, headers_down, _) = send_http_with_headers(
            front_addr,
            Method::OPTIONS,
            "/.well-known/t3/environment",
            &req_headers,
        )
        .await;
        assert_eq!(
            status_down,
            StatusCode::BAD_GATEWAY,
            "OPTIONS response with {header_name}: {header_value} must not be cached"
        );
        assert!(headers_down.get("x-ws-relay-cache").is_none());

        let _ = relay_stop.send(true);
        let _ = relay_task.await;
    }
}

#[tokio::test]
async fn hold_cache_isolates_host_origin_and_bypasses_authorization() {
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

    // Upstream echoes Host, Origin, and Authorization into JSON body.
    let listener = TcpListener::bind(back_addr).await.unwrap();
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let Ok((stream, _)) = accept_res else { break; };
                    conns.spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(|req: Request<Incoming>| async move {
                            let host = req
                                .headers()
                                .get("host")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let origin = req
                                .headers()
                                .get(ORIGIN)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let auth = req
                                .headers()
                                .get(http::header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let body = format!("{host}|{origin}|{auth}");
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/plain")
                                    .header(ACCESS_CONTROL_ALLOW_ORIGIN, origin)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });

    // Seed with evil.test + Authorization: Bearer alice (must NOT populate shared cache).
    let (status, _, body) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "evil.test"),
            (ORIGIN, "https://evil.test"),
            (http::header::AUTHORIZATION, "Bearer alice"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"evil.test|https://evil.test|Bearer alice");

    // Seed anonymous good.test entry.
    let (status, _, body) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "good.test"),
            (ORIGIN, "https://good.test"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"good.test|https://good.test|");

    let _ = pod_stop.send(true);
    let _ = pod_task.await;

    // During outage, good.test gets its own cached entry.
    let (status, headers, body) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "good.test"),
            (ORIGIN, "https://good.test"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"good.test|https://good.test|");
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );

    // evil.test was only sent with Authorization, so it must NOT be served from cache.
    let (status, headers, _) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "evil.test"),
            (ORIGIN, "https://evil.test"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(headers.get("x-ws-relay-cache").is_none());

    // Anonymous request for other.test must NOT receive good.test's cached entry.
    let (status, headers, _) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "other.test"),
            (ORIGIN, "https://other.test"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(headers.get("x-ws-relay-cache").is_none());

    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_streams_oversized_chunked_response_instead_of_502() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-timeout-ms",
        "1000",
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-max-response-bytes",
        "1024",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Raw chunked response of 4096 bytes (> 1024 byte cap) with no Content-Length.
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        let chunk = "x".repeat(512);
        let chunk_hex = format!("{:x}", chunk.len());
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((mut stream, _)) = accept_res else { break; };
                    let chunk = chunk.clone();
                    let chunk_hex = chunk_hex.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let _ = stream.read(&mut buf).await;
                        let mut raw = String::from(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                        );
                        for _ in 0..8 {
                            raw.push_str(&format!("{chunk_hex}\r\n{chunk}\r\n"));
                        }
                        raw.push_str("0\r\n\r\n");
                        let _ = stream.write_all(raw.as_bytes()).await;
                    });
                }
            }
        }
    });

    let (status, _, body) = send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.len(), 4096);
    assert!(body.iter().all(|&b| b == b'x'));

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn idempotent_get_and_cold_hold_cache_survive_one_second_accept_and_drop_handover() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let started = Instant::now();
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((mut stream, _)) = accept_res else { break; };
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        // Accept and drop for the first 1000ms (simulating draining pod handover),
                        // then answer 200 OK from the new pod.
                        if started.elapsed() >= Duration::from_millis(1000) {
                            let body = b"new-pod";
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                            let _ = stream.write_all(body).await;
                        }
                    });
                }
            }
        }
    });

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--http-retry-attempts",
        "2",
        "--http-retry-delay-ms",
        "50",
        "--reconnect-max-ms",
        "200",
        "--reconnect-timeout-ms",
        "4000",
        "--hold-cache-path",
        "/.well-known/t3/environment",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Both a regular idempotent GET and a cold hold-cache GET must survive the 1s drop window.
    let (r_get, r_hold) = tokio::join!(
        send_http(front_addr, Method::GET, "/handover"),
        send_http(front_addr, Method::GET, "/.well-known/t3/environment"),
    );
    assert_eq!(
        r_get.0,
        StatusCode::OK,
        "regular GET must survive 1s handover"
    );
    assert_eq!(r_get.2.as_ref(), b"new-pod");
    assert_eq!(
        r_hold.0,
        StatusCode::OK,
        "cold hold-cache GET must survive 1s handover"
    );
    assert_eq!(r_hold.2.as_ref(), b"new-pod");

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_refreshes_in_background_when_upstream_slower_than_fallback() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let count_srv = Arc::clone(&count);
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((stream, _)) = accept_res else { break; };
                    let count_srv = Arc::clone(&count_srv);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |_req: Request<Incoming>| {
                            let n = count_srv.fetch_add(1, Ordering::Relaxed) + 1;
                            async move {
                                let body = if n == 1 {
                                    "v1"
                                } else {
                                    tokio::time::sleep(Duration::from_millis(220)).await;
                                    "v2"
                                };
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(CONTENT_TYPE, "text/plain")
                                        .body(Full::new(Bytes::from(body)))
                                        .unwrap(),
                                )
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

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "80",
        "--hold-cache-max-age-secs",
        "60",
        "--reconnect-timeout-ms",
        "3000",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Seed v1 quickly.
    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"v1");
    assert!(headers.get("x-ws-relay-cache").is_none());

    // Request 2 hits slow upstream (220ms > 80ms fallback): gets stale v1 promptly while background
    // refresh completes and stores v2.
    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"v1");
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );

    // Wait for background refresh to finish storing v2.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Request 3 hits slow upstream again, gets the REFRESHED v2 from hold cache.
    let (status, headers, body) =
        send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"v2");
    assert_eq!(
        headers.get("x-ws-relay-cache"),
        Some(&HeaderValue::from_static("hold-stale"))
    );

    // Metrics report slow hits separately.
    let (m_status, _, m_body) = send_http(front_addr, Method::GET, "/metrics").await;
    assert_eq!(m_status, StatusCode::OK);
    let metrics_text = String::from_utf8(m_body.to_vec()).unwrap();
    assert!(
        metrics_text.contains("ws_relay_hold_cache_slow_hits_total 2"),
        "expected hold cache slow hits metric == 2, got:\n{metrics_text}"
    );

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_get_with_body_bypasses_cache_and_succeeds() {
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((stream, _)) = accept_res else { break; };
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(|req: Request<Incoming>| async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/plain")
                                    .body(Full::new(body))
                                    .unwrap(),
                            )
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
    });

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--reconnect-timeout-ms",
        "2000",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    let stream = TcpStream::connect(front_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::GET)
        .uri("/.well-known/t3/environment")
        .header("host", front_addr.to_string())
        .body(Full::new(Bytes::from_static(b"hello")))
        .unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(2), sender.send_request(req))
        .await
        .expect("GET with body must not hang")
        .expect("send request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"hello");

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn http_proxy_reuses_upstream_tcp_connections() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_srv = Arc::clone(&accepted);
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((stream, _)) = accept_res else { break; };
                    accepted_srv.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(|_req: Request<Incoming>| async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/plain")
                                    .body(Full::new(Bytes::from_static(b"ok")))
                                    .unwrap(),
                            )
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
    });

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    for _ in 0..10 {
        let (status, _, body) = send_http(front_addr, Method::GET, "/ping").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"ok");
    }

    assert_eq!(
        accepted.load(Ordering::Relaxed),
        1,
        "expected 10 sequential HTTP requests to reuse 1 upstream TCP connection"
    );

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

async fn read_one_raw_http_request(stream: &mut TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..pos]).to_string();
            let cl = head
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if buf.len() >= pos + 4 + cl {
                return Some(head);
            }
        }
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn spawn_one_shot_upstream(silent_on_second: bool) -> (SocketAddr, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = watch::channel(false);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() { break; }
                }
                accept_res = listener.accept() => {
                    let Ok((mut stream, _)) = accept_res else { break; };
                    tokio::spawn(async move {
                        if read_one_raw_http_request(&mut stream).await.is_none() {
                            return;
                        }
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
                        if stream.write_all(resp).await.is_err() {
                            return;
                        }
                        if read_one_raw_http_request(&mut stream).await.is_some() && silent_on_second {
                            tokio::time::sleep(Duration::from_secs(30)).await;
                        }
                    });
                }
            }
        }
    });
    (addr, stop_tx)
}

#[tokio::test]
async fn non_idempotent_post_uses_fresh_connection_not_stale_pooled_socket() {
    let (back_addr, pod_stop) = spawn_one_shot_upstream(false).await;
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Seed the pool with an idempotent GET whose keep-alive socket dies on the next request.
    let (status, _, body) = send_http(front_addr, Method::GET, "/seed").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"ok");
    tokio::time::sleep(Duration::from_millis(50)).await;

    // POST must open a fresh connection and succeed instead of hitting the stale pooled socket.
    let stream = TcpStream::connect(front_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri("/submit")
        .header(http::header::HOST, front_addr.to_string())
        .body(Full::new(Bytes::from_static(b"payload")))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(resp_body.as_ref(), b"ok");

    let _ = pod_stop.send(true);
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn idempotent_get_recovers_from_silent_blackholed_pooled_connection() {
    let (back_addr, pod_stop) = spawn_one_shot_upstream(true).await;
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--reconnect-timeout-ms",
        "1200",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Seed the pool with a connection that goes silent on request #2.
    let (status, _, _) = send_http(front_addr, Method::GET, "/first").await;
    assert_eq!(status, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Request #2 must time out the blackholed pooled socket within reconnect_timeout and retry on a
    // fresh upstream connection, returning 200 OK instead of hanging.
    let start = Instant::now();
    let (status, _, body) = tokio::time::timeout(
        Duration::from_secs(3),
        send_http(front_addr, Method::GET, "/second"),
    )
    .await
    .expect("GET on silent pooled connection must not hang");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"ok");
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "recovery took too long: {:?}",
        start.elapsed()
    );

    let _ = pod_stop.send(true);
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn readyz_uses_fresh_connections_and_never_flaps_on_one_shot_upstream() {
    let (back_addr, pod_stop) = spawn_one_shot_upstream(false).await;
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--upstream-ready-path",
        "/ready",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    for i in 0..4 {
        let (status, _, _) = send_http(front_addr, Method::GET, "/readyz").await;
        assert_eq!(
            status,
            StatusCode::OK,
            "/readyz probe #{i} returned false 503 against healthy upstream"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let _ = pod_stop.send(true);
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_concurrent_requests_to_healthy_upstream_do_not_serve_stale() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((stream, _)) = accept_res else { break; };
                    let hits_srv = Arc::clone(&hits_srv);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |_req: Request<Incoming>| {
                            let n = hits_srv.fetch_add(1, Ordering::SeqCst);
                            async move {
                                if n > 0 {
                                    // 100ms is well below the 400ms fallback_after threshold.
                                    tokio::time::sleep(Duration::from_millis(100)).await;
                                }
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(CONTENT_TYPE, "text/plain")
                                        .body(Full::new(Bytes::from(format!("n={n}"))))
                                        .unwrap(),
                                )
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

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--hold-cache-path",
        "/.well-known/t3/environment",
        "--hold-cache-fallback-ms",
        "400",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    // Seed cache.
    let (s0, _, b0) = send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(s0, StatusCode::OK);
    assert_eq!(b0.as_ref(), b"n=0");

    // 4 concurrent requests against a healthy 100ms upstream (< 400ms fallback) must all receive
    // fresh live data (0 hold-stale, 0 slow_hits).
    let f = || send_http(front_addr, Method::GET, "/.well-known/t3/environment");
    let (r1, r2, r3, r4) = tokio::join!(f(), f(), f(), f());
    for (idx, (status, headers, body)) in [r1, r2, r3, r4].into_iter().enumerate() {
        assert_eq!(status, StatusCode::OK, "request #{idx} failed");
        assert!(
            headers.get("x-ws-relay-cache").is_none(),
            "request #{idx} unexpectedly got hold-stale on healthy upstream"
        );
        assert_eq!(body.as_ref(), b"n=1", "request #{idx} got stale body");
    }

    let (_, _, m_body) = send_http(front_addr, Method::GET, "/metrics").await;
    let metrics_text = String::from_utf8(m_body.to_vec()).unwrap();
    assert!(
        metrics_text.contains("ws_relay_hold_cache_slow_hits_total 0"),
        "expected 0 slow hits for healthy concurrent requests, got:\n{metrics_text}"
    );

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn hold_cache_options_isolates_tenants_by_host_and_get_isolates_forwarded_proto() {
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

    let listener = TcpListener::bind(back_addr).await.unwrap();
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = listener.accept() => {
                    let Ok((stream, _)) = accept_res else { break; };
                    conns.spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(|req: Request<Incoming>| async move {
                            let host = req.headers().get("host").and_then(|v| v.to_str().ok()).unwrap_or("");
                            let proto = req.headers().get("x-forwarded-proto").and_then(|v| v.to_str().ok()).unwrap_or("");
                            let body = format!("host={host} proto={proto}");
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/plain")
                                    .header(ACCESS_CONTROL_ALLOW_ORIGIN, "https://app.example")
                                    .header(http::header::VARY, "Host, Origin")
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });

    // Seed OPTIONS for tenant-a and GET with X-Forwarded-Proto: evil.
    let (s_opt, _, _) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "tenant-a.example"),
            (ORIGIN, "https://app.example"),
            (ACCESS_CONTROL_REQUEST_METHOD, "GET"),
        ],
    )
    .await;
    assert_eq!(s_opt, StatusCode::OK);

    let (s_get, _, b_get) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "app.example"),
            (HeaderName::from_static("x-forwarded-proto"), "evil"),
        ],
    )
    .await;
    assert_eq!(s_get, StatusCode::OK);
    assert_eq!(b_get.as_ref(), b"host=app.example proto=evil");

    // Take upstream down.
    let _ = pod_stop.send(true);
    let _ = pod_task.await;

    // M3: OPTIONS for tenant-b must NOT receive tenant-a's cached preflight.
    let (s_b, h_b, _) = send_http_with_headers(
        front_addr,
        Method::OPTIONS,
        "/.well-known/t3/environment",
        &[
            (http::header::HOST, "tenant-b.example"),
            (ORIGIN, "https://app.example"),
            (ACCESS_CONTROL_REQUEST_METHOD, "GET"),
        ],
    )
    .await;
    assert_eq!(s_b, StatusCode::BAD_GATEWAY);
    assert!(h_b.get("x-ws-relay-cache").is_none());

    // M4: GET without X-Forwarded-Proto: evil must NOT receive the poisoned response.
    let (s_victim, h_victim, _) = send_http_with_headers(
        front_addr,
        Method::GET,
        "/.well-known/t3/environment",
        &[(http::header::HOST, "app.example")],
    )
    .await;
    assert_eq!(s_victim, StatusCode::BAD_GATEWAY);
    assert!(h_victim.get("x-ws-relay-cache").is_none());

    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}

#[tokio::test]
async fn cold_hold_cache_retries_after_body_read_timeout_within_reconnect_window() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back.local_addr().unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts);
    let (pod_stop, mut pod_rx) = watch::channel(false);
    let pod_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = pod_rx.changed() => {
                    if *pod_rx.borrow() { break; }
                }
                accept_res = back.accept() => {
                    let Ok((mut stream, _)) = accept_res else { break; };
                    let attempts_clone = Arc::clone(&attempts_clone);
                    let mut stop_rx = pod_rx.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        let attempt = attempts_clone.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            // Send headers claiming a 10-byte body, then stall without sending
                            // the body so the relay hits http_body_read_timeout.
                            let _ = stream
                                .write_all(
                                    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 10\r\nConnection: close\r\n\r\n",
                                )
                                .await;
                            let _ = stop_rx.changed().await;
                        } else {
                            let body = b"recovered!";
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                            let _ = stream.write_all(body).await;
                        }
                    });
                }
            }
        }
    });

    let args = [
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--http-body-read-timeout-ms",
        "180",
        "--http-retry-delay-ms",
        "50",
        "--reconnect-max-ms",
        "200",
        "--reconnect-timeout-ms",
        "1500",
        "--hold-cache-path",
        "/.well-known/t3/environment",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (relay_stop, relay_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(config, front, relay_rx));

    let (status, _, body) = send_http(front_addr, Method::GET, "/.well-known/t3/environment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), b"recovered!");
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "expected cold hold-cache request to retry after body timeout"
    );

    let _ = pod_stop.send(true);
    let _ = pod_task.await;
    let _ = relay_stop.send(true);
    let _ = relay_task.await;
}
