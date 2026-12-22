use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use http::header::{CONTENT_TYPE, HeaderValue, SET_COOKIE};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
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
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| async move {
                            let mut builder = Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json");
                            if set_cookie {
                                builder = builder.header(SET_COOKIE, "sid=secret; HttpOnly");
                            }
                            let bytes = if req.method() == Method::HEAD {
                                Bytes::new()
                            } else {
                                Bytes::from_static(body_text.as_bytes())
                            };
                            Ok::<_, Infallible>(builder.body(Full::new(bytes)).unwrap())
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
