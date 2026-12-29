use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{CONTENT_TYPE, HOST, SEC_WEBSOCKET_PROTOCOL};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::server::{
    Request as WsServerRequest, Response as WsServerResponse,
};

use ws_relay::config::{Config, RuntimeConfig};
use ws_relay::serve;

struct MockWsUpstream {
    shutdown_tx: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockWsUpstream {
    async fn start(
        addr: SocketAddr,
        tag: &'static str,
        received_tx: mpsc::UnboundedSender<(String, Option<String>, String)>,
    ) -> Self {
        let listener = TcpListener::bind(addr)
            .await
            .expect("bind mock ws upstream");
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            tokio::select! {
                _ = &mut shutdown_rx => {}
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        return;
                    };
                    let mut captured_uri = String::new();
                    let mut captured_proto: Option<String> = None;

                    let ws = accept_hdr_async(
                        stream,
                        |req: &WsServerRequest, mut resp: WsServerResponse| {
                            captured_uri = req.uri().to_string();
                            if let Some(proto) = req.headers().get(SEC_WEBSOCKET_PROTOCOL) {
                                captured_proto = proto.to_str().ok().map(ToString::to_string);
                                resp.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, proto.clone());
                            }
                            Ok(resp)
                        },
                    )
                    .await
                    .expect("accept upstream ws");

                    let (mut write, mut read) = ws.split();
                    loop {
                        tokio::select! {
                            _ = &mut shutdown_rx => {
                                let _ = write.send(Message::Close(None)).await;
                                break;
                            }
                            item = read.next() => {
                                match item {
                                    Some(Ok(Message::Text(text))) => {
                                        let _ = received_tx.send((
                                            captured_uri.clone(),
                                            captured_proto.clone(),
                                            text.to_string(),
                                        ));
                                        let reply = format!("{tag}:{text}");
                                        if write.send(Message::Text(reply.into())).await.is_err() {
                                            break;
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = write.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        });

        Self {
            shutdown_tx,
            handle,
        }
    }

    async fn stop(self) {
        let _ = self.shutdown_tx.send(());
        let _ = self.handle.await;
    }
}

async fn http_get(addr: SocketAddr, path: &str) -> (StatusCode, String) {
    let stream = TcpStream::connect(addr).await.expect("connect relay");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(HOST, addr.to_string())
        .body(Full::new(Bytes::new()))
        .expect("build request");
    let resp = sender.send_request(req).await.expect("send request");
    let status = resp.status();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    (status, String::from_utf8_lossy(&body).to_string())
}

async fn wait_for_metrics_contains(addr: SocketAddr, needle: &str, timeout: Duration) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let (_, body) = http_get(addr, "/metrics").await;
        if body.contains(needle) {
            return body;
        }
        if tokio::time::Instant::now() >= deadline {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn zero_drop_websocket_handover_replays_subscribe_and_flushes_buffer() {
    // Reserve a port for upstream A and later reuse it for upstream B.
    let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = probe_listener.local_addr().unwrap();
    drop(probe_listener);

    let (rx_a_tx, mut rx_a_rx) = mpsc::unbounded_channel();
    let upstream_a = MockWsUpstream::start(upstream_addr, "A", rx_a_tx).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec!["json:type=subscribe".to_string()],
        unrecord_match: vec!["json:type=unsubscribe".to_string()],
        record_key_field: Some("channel".to_string()),
        max_recorded_frames: 32,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 256,
        max_buffer_bytes: 1_048_576,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 20,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    // Open one downstream WebSocket client with path, query string, and subprotocol.
    let mut ws_req = format!("ws://{relay_addr}/ws/stream?token=xyz")
        .into_client_request()
        .unwrap();
    ws_req
        .headers_mut()
        .insert(SEC_WEBSOCKET_PROTOCOL, "v1".parse().unwrap());
    let (mut client_ws, resp) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("client connect to relay");
    assert_eq!(
        resp.headers()
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|v| v.to_str().ok()),
        Some("v1")
    );

    // Send subscribe frame and verify upstream A receives it and replies.
    let sub_frame = r#"{"type":"subscribe","channel":"events"}"#;
    client_ws
        .send(Message::Text(sub_frame.into()))
        .await
        .expect("send subscribe");

    let (uri_a, proto_a, msg_a) = tokio::time::timeout(Duration::from_secs(2), rx_a_rx.recv())
        .await
        .expect("upstream A receive timeout")
        .expect("upstream A message");
    assert_eq!(uri_a, "/ws/stream?token=xyz");
    assert_eq!(proto_a.as_deref(), Some("v1"));
    assert_eq!(msg_a, sub_frame);

    let reply_a = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("client receive timeout")
        .expect("stream item")
        .expect("ws message");
    assert_eq!(reply_a, Message::Text(format!("A:{sub_frame}").into()));

    // Stop upstream A cleanly while keeping the downstream client socket open.
    upstream_a.stop().await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Send a client frame while upstream is down (must be buffered by ws-relay).
    let buffered_frame = r#"{"type":"msg","seq":1}"#;
    client_ws
        .send(Message::Text(buffered_frame.into()))
        .await
        .expect("send buffered frame during outage");

    // Start upstream B on the same address to simulate a new backend pod.
    let (rx_b_tx, mut rx_b_rx) = mpsc::unbounded_channel();
    let upstream_b = MockWsUpstream::start(upstream_addr, "B", rx_b_tx).await;

    // Verify upstream B receives the replayed subscribe frame FIRST, then the buffered frame.
    let (uri_b1, proto_b1, msg_b1) = tokio::time::timeout(Duration::from_secs(3), rx_b_rx.recv())
        .await
        .expect("upstream B replay timeout")
        .expect("upstream B first message");
    assert_eq!(uri_b1, "/ws/stream?token=xyz");
    assert_eq!(proto_b1.as_deref(), Some("v1"));
    assert_eq!(msg_b1, sub_frame);

    let (_, _, msg_b2) = tokio::time::timeout(Duration::from_secs(3), rx_b_rx.recv())
        .await
        .expect("upstream B buffered timeout")
        .expect("upstream B second message");
    assert_eq!(msg_b2, buffered_frame);

    // Send another frame after switchover over the exact same WebSocket.
    let post_frame = r#"{"type":"msg","seq":2}"#;
    client_ws
        .send(Message::Text(post_frame.into()))
        .await
        .expect("send post-handover frame");

    let (_, _, msg_b3) = tokio::time::timeout(Duration::from_secs(2), rx_b_rx.recv())
        .await
        .expect("upstream B post-handover timeout")
        .expect("upstream B third message");
    assert_eq!(msg_b3, post_frame);

    // Verify client receives all three replies from upstream B with zero close events.
    let mut replies = Vec::new();
    for _ in 0..3 {
        let frame = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
            .await
            .expect("client receive from B timeout")
            .expect("client stream open")
            .expect("no ws error");
        assert!(
            !matches!(frame, Message::Close(_)),
            "unexpected close frame during handover: {frame:?}"
        );
        replies.push(frame);
    }
    assert_eq!(
        replies,
        vec![
            Message::Text(format!("B:{sub_frame}").into()),
            Message::Text(format!("B:{buffered_frame}").into()),
            Message::Text(format!("B:{post_frame}").into()),
        ]
    );

    // Check Prometheus metrics confirm 1 seamless handover (after stability window) and 0 failures.
    let metrics_body = wait_for_metrics_contains(
        relay_addr,
        "ws_relay_seamless_handovers_total 1",
        Duration::from_secs(2),
    )
    .await;
    assert!(
        metrics_body.contains("ws_relay_seamless_handovers_total 1"),
        "metrics missing seamless handover count:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_failed_handovers_total 0"),
        "metrics reported failed handover:\n{metrics_body}"
    );

    let _ = client_ws.close(None).await;
    upstream_b.stop().await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn http_sse_streaming_and_health_endpoints_work() {
    // Start a mock HTTP + SSE upstream server.
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let (sse_release_tx, sse_release_rx) = oneshot::channel::<()>();
    let sse_release_rx = std::sync::Arc::new(tokio::sync::Mutex::new(Some(sse_release_rx)));

    let upstream_task = tokio::spawn(async move {
        while let Ok((stream, _)) = upstream_listener.accept().await {
            let release_rx = std::sync::Arc::clone(&sse_release_rx);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let release_rx = std::sync::Arc::clone(&release_rx);
                    async move {
                        if req.uri().path() == "/events" {
                            let rx_opt = release_rx.lock().await.take();
                            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, hyper::Error>>(4);
                            tokio::spawn(async move {
                                let _ = tx
                                    .send(Ok(Frame::data(Bytes::from_static(b"data: first\n\n"))))
                                    .await;
                                if let Some(wait) = rx_opt {
                                    let _ = wait.await;
                                }
                                let _ = tx
                                    .send(Ok(Frame::data(Bytes::from_static(b"data: second\n\n"))))
                                    .await;
                            });
                            let stream = tokio_stream_from_mpsc(rx);
                            let resp = Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "text/event-stream")
                                .body(http_body_util::BodyExt::boxed(StreamBody::new(stream)))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(resp)
                        } else {
                            let body = format!("echo:{}", req.uri());
                            let resp = Response::builder()
                                .status(StatusCode::OK)
                                .body(
                                    Full::new(Bytes::from(body))
                                        .map_err(|never| match never {})
                                        .boxed(),
                                )
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 1_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 5_000,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    // Check /healthz and /readyz.
    let (health_status, health_body) = http_get(relay_addr, "/healthz").await;
    assert_eq!(health_status, StatusCode::OK);
    assert_eq!(health_body, "ok\n");

    let (ready_status, ready_body) = http_get(relay_addr, "/readyz").await;
    assert_eq!(ready_status, StatusCode::OK);
    assert_eq!(ready_body, "ready\n");

    // Check normal HTTP pass-through.
    let (echo_status, echo_body) = http_get(relay_addr, "/api/hello?a=1").await;
    assert_eq!(echo_status, StatusCode::OK);
    assert_eq!(echo_body, "echo:/api/hello?a=1");

    // Check streaming SSE pass-through (first chunk arrives BEFORE upstream closes).
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let sse_req = Request::builder()
        .method(Method::GET)
        .uri("/events")
        .header(HOST, relay_addr.to_string())
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut sse_resp = sender.send_request(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert_eq!(
        sse_resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );

    let first_chunk = tokio::time::timeout(Duration::from_secs(2), sse_resp.body_mut().frame())
        .await
        .expect("first SSE chunk must arrive without buffering")
        .expect("chunk present")
        .expect("chunk ok")
        .into_data()
        .expect("data frame");
    assert_eq!(first_chunk, Bytes::from_static(b"data: first\n\n"));

    // Release second SSE chunk and verify it arrives.
    let _ = sse_release_tx.send(());
    let second_chunk = tokio::time::timeout(Duration::from_secs(2), sse_resp.body_mut().frame())
        .await
        .expect("second SSE chunk timeout")
        .expect("chunk present")
        .expect("chunk ok")
        .into_data()
        .expect("data frame");
    assert_eq!(second_chunk, Bytes::from_static(b"data: second\n\n"));

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    upstream_task.abort();
}

#[tokio::test]
async fn http_proxy_preserves_host_dpop_and_auth_headers_and_falls_back_when_absent() {
    use http::header::AUTHORIZATION;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let upstream_task = tokio::spawn(async move {
        while let Ok((stream, _)) = upstream_listener.accept().await {
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let host = req
                        .headers()
                        .get(HOST)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let xfh = req
                        .headers()
                        .get("x-forwarded-host")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let dpop = req
                        .headers()
                        .get("dpop")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let auth = req
                        .headers()
                        .get(AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let body = format!(
                        "method={};path={};host={host};xfh={xfh};dpop={dpop};auth={auth}",
                        req.method(),
                        req.uri()
                    );
                    let resp = Response::builder()
                        .status(StatusCode::OK)
                        .body(
                            Full::new(Bytes::from(body))
                                .map_err(|never| match never {})
                                .boxed(),
                        )
                        .unwrap();
                    Ok::<_, std::convert::Infallible>(resp)
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 1_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 5_000,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    // POST /oauth/token preserves Host, DPoP, and Authorization.
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let post_req = Request::builder()
        .method(Method::POST)
        .uri("/oauth/token")
        .header(HOST, "t3.hq0.dynacom.dev")
        .header("dpop", "proof-jwt-token")
        .header(AUTHORIZATION, "DPoP access-token")
        .body(Full::new(Bytes::from_static(b"grant_type=refresh_token")))
        .unwrap();
    let post_resp = sender.send_request(post_req).await.unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);
    let post_body = post_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        String::from_utf8_lossy(&post_body),
        "method=POST;path=/oauth/token;host=t3.hq0.dynacom.dev;xfh=t3.hq0.dynacom.dev;dpop=proof-jwt-token;auth=DPoP access-token"
    );

    // GET request preserves Host and keeps an existing x-forwarded-host.
    let get_req = Request::builder()
        .method(Method::GET)
        .uri("/api/me")
        .header(HOST, "t3.hq0.dynacom.dev")
        .header("x-forwarded-host", "edge.dynacom.dev")
        .header(AUTHORIZATION, "Bearer abc")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let get_resp = sender.send_request(get_req).await.unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_body = get_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        String::from_utf8_lossy(&get_body),
        "method=GET;path=/api/me;host=t3.hq0.dynacom.dev;xfh=edge.dynacom.dev;dpop=;auth=Bearer abc"
    );

    // HTTP/1.0 request without Host falls back to upstream authority.
    let mut raw_stream = TcpStream::connect(relay_addr).await.unwrap();
    raw_stream
        .write_all(b"GET /no-host HTTP/1.0\r\n\r\n")
        .await
        .unwrap();
    let mut raw_resp = Vec::new();
    raw_stream.read_to_end(&mut raw_resp).await.unwrap();
    let raw_text = String::from_utf8_lossy(&raw_resp);
    let expected_fallback =
        format!("method=GET;path=/no-host;host={upstream_addr};xfh=;dpop=;auth=");
    assert!(
        raw_text.ends_with(&expected_fallback),
        "unexpected response without Host:\n{raw_text}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    upstream_task.abort();
}

#[tokio::test]
async fn websocket_upgrade_preserves_host_cookie_and_authorization() {
    use http::header::{AUTHORIZATION, COOKIE};

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let (hdr_tx, hdr_rx) =
        oneshot::channel::<(Vec<String>, Option<String>, Option<String>, Option<String>)>();

    let upstream_task = tokio::spawn(async move {
        let (stream, _) = upstream_listener.accept().await.unwrap();
        let mut hdr_tx = Some(hdr_tx);
        let mut ws = accept_hdr_async(
            stream,
            move |req: &WsServerRequest, resp: WsServerResponse| {
                let hosts: Vec<String> = req
                    .headers()
                    .get_all(HOST)
                    .iter()
                    .filter_map(|v| v.to_str().ok().map(ToString::to_string))
                    .collect();
                let xfh = req
                    .headers()
                    .get("x-forwarded-host")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let cookie = req
                    .headers()
                    .get(COOKIE)
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let auth = req
                    .headers()
                    .get(AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                if let Some(tx) = hdr_tx.take() {
                    let _ = tx.send((hosts, xfh, cookie, auth));
                }
                Ok(resp)
            },
        )
        .await
        .expect("accept upstream ws");
        let _ = ws.close(None).await;
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 1_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 5_000,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    let mut ws_req = format!("ws://{relay_addr}/ws")
        .into_client_request()
        .unwrap();
    ws_req
        .headers_mut()
        .insert(HOST, "t3.hq0.dynacom.dev".parse().unwrap());
    ws_req
        .headers_mut()
        .insert(COOKIE, "sid=xyz789".parse().unwrap());
    ws_req
        .headers_mut()
        .insert(AUTHORIZATION, "DPoP ws-token".parse().unwrap());

    let (mut client_ws, _) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("connect to relay");

    let (hosts, xfh, cookie, auth) = tokio::time::timeout(Duration::from_secs(2), hdr_rx)
        .await
        .expect("receive headers timeout")
        .expect("headers channel");
    assert_eq!(hosts, vec!["t3.hq0.dynacom.dev".to_string()]);
    assert_eq!(xfh.as_deref(), Some("t3.hq0.dynacom.dev"));
    assert_eq!(cookie.as_deref(), Some("sid=xyz789"));
    assert_eq!(auth.as_deref(), Some("DPoP ws-token"));

    let _ = client_ws.close(None).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), upstream_task).await;
}

#[tokio::test]
async fn readyz_stays_ready_and_http_and_new_ws_survive_upstream_handover_gap() {
    use http::header::{CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, UPGRADE};
    use hyper::body::Incoming;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    use tokio_tungstenite::tungstenite::protocol::Role;

    // Reserve a free port, then drop the listener so upstream is temporarily unreachable (simulating
    // a backend pod handover where the old pod stopped listening before the new pod bound the port).
    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserved.local_addr().unwrap();
    drop(reserved);

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    // 1. /readyz MUST stay 200 OK while upstream is down so Kubernetes keeps the relay in Service endpoints.
    let (ready_status, ready_body) = http_get(relay_addr, "/readyz").await;
    assert_eq!(ready_status, StatusCode::OK);
    assert_eq!(ready_body, "ready\n");

    // 2. Start HTTP GET, HTTP POST, and a brand-new WebSocket connect while upstream is down.
    let get_task = tokio::spawn(http_get(relay_addr, "/api/after-handover"));
    let post_task = tokio::spawn(async move {
        let stream = TcpStream::connect(relay_addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method(Method::POST)
            .uri("/api/submit")
            .header(HOST, relay_addr.to_string())
            .body(Full::new(Bytes::from_static(b"hello-post")))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&body).to_string())
    });
    let ws_task = tokio::spawn(async move {
        let ws_url = format!("ws://{relay_addr}/ws");
        let (mut ws, resp) = tokio_tungstenite::connect_async(ws_url)
            .await
            .expect("new ws connects once upstream returns");
        let _ = ws.close(None).await;
        resp.status()
    });

    // Keep upstream down for 400 ms (longer than the old 150 ms 3-attempt limit), then start upstream.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let upstream_listener = TcpListener::bind(upstream_addr).await.unwrap();
    let upstream_task = tokio::spawn(async move {
        for _ in 0..3 {
            let Ok((stream, _)) = upstream_listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = service_fn(|req: Request<Incoming>| async move {
                    if req
                        .headers()
                        .get(UPGRADE)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
                    {
                        let key = req
                            .headers()
                            .get(SEC_WEBSOCKET_KEY)
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string();
                        let accept = derive_accept_key(key.as_bytes());
                        let on_upgrade = hyper::upgrade::on(req);
                        tokio::spawn(async move {
                            if let Ok(upgraded) = on_upgrade.await {
                                let mut ws = WebSocketStream::from_raw_socket(
                                    TokioIo::new(upgraded),
                                    Role::Server,
                                    None,
                                )
                                .await;
                                let _ = ws.next().await;
                            }
                        });
                        return Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::SWITCHING_PROTOCOLS)
                                .header(UPGRADE, "websocket")
                                .header(CONNECTION, "Upgrade")
                                .header(SEC_WEBSOCKET_ACCEPT, accept)
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        );
                    }
                    let method = req.method().clone();
                    let path = req.uri().path().to_string();
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    let reply = format!("{method}:{path}:{}", String::from_utf8_lossy(&body));
                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(Full::new(Bytes::from(reply)))
                            .unwrap(),
                    )
                });
                let _ = http1::Builder::new()
                    .serve_connection(io, service)
                    .with_upgrades()
                    .await;
            });
        }
    });

    let (get_status, get_body) = tokio::time::timeout(Duration::from_secs(3), get_task)
        .await
        .expect("GET timeout")
        .unwrap();
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(get_body, "GET:/api/after-handover:");

    let (post_status, post_body) = tokio::time::timeout(Duration::from_secs(3), post_task)
        .await
        .expect("POST timeout")
        .unwrap();
    assert_eq!(post_status, StatusCode::OK);
    assert_eq!(post_body, "POST:/api/submit:hello-post");

    let ws_status = tokio::time::timeout(Duration::from_secs(3), ws_task)
        .await
        .expect("WS timeout")
        .unwrap();
    assert_eq!(ws_status, StatusCode::SWITCHING_PROTOCOLS);

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), upstream_task).await;
}

#[tokio::test]
async fn idempotent_http_get_retries_after_mid_request_upstream_disconnect() {
    use tokio::io::AsyncWriteExt;

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserved.local_addr().unwrap();
    drop(reserved);

    // First listener accepts the TCP connection and immediately closes it without replying,
    // simulating a dying backend pod closing sockets right as SIGTERM arrives.
    let dying_listener = TcpListener::bind(upstream_addr).await.unwrap();
    let dying_task = tokio::spawn(async move {
        if let Ok((mut stream, _)) = dying_listener.accept().await {
            let _ = stream.shutdown().await;
            drop(stream);
        }
        drop(dying_listener);
        // Simulate a 300 ms handover gap before the replacement pod binds the address.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let replacement = TcpListener::bind(upstream_addr).await.unwrap();
        if let Ok((stream, _)) = replacement.accept().await {
            let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                let body = format!("recovered:{}", req.uri());
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(body)))
                        .unwrap(),
                )
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    let (status, body) = tokio::time::timeout(
        Duration::from_secs(3),
        http_get(relay_addr, "/.well-known/t3/environment"),
    )
    .await
    .expect("GET retry timeout");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "recovered:/.well-known/t3/environment");

    let (_, metrics_body) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics_body.contains("ws_relay_http_errors_total 0"),
        "expected 0 HTTP errors after transparent handover retry:\n{metrics_body}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), dying_task).await;
}

#[tokio::test]
async fn ws_reconnect_fails_fast_on_upstream_401_instead_of_hanging_until_timeout() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserved.local_addr().unwrap();
    drop(reserved);

    let (rx_a_tx, _rx_a_rx) = mpsc::unbounded_channel();
    let upstream_a = MockWsUpstream::start(upstream_addr, "A", rx_a_tx).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 30_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 5_000,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    let (mut client_ws, _) =
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws?wsTicket=expired"))
            .await
            .expect("initial connect");

    upstream_a.stop().await;

    // Replacement server responds 401 Unauthorized to the expired ticket.
    let reject_listener = TcpListener::bind(upstream_addr).await.unwrap();
    let reject_task = tokio::spawn(async move {
        if let Ok((mut stream, _)) = reject_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let _ = stream
                .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });

    // Downstream must close promptly (<< 30s reconnect_timeout) so client can re-mint a fresh ticket.
    let frame = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("must not wait for 30s reconnect_timeout on 401");
    assert!(
        matches!(frame, Some(Ok(Message::Close(_))) | None),
        "expected close frame on 401, got: {frame:?}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), reject_task).await;
}

#[tokio::test]
async fn idempotent_http_oversized_body_streams_directly_or_rejects_chunked_overflow() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let upstream_task = tokio::spawn(async move {
        while let Ok((stream, _)) = upstream_listener.accept().await {
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    let reply = format!("len={}", body.len());
                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(Full::new(Bytes::from(reply)))
                            .unwrap(),
                    )
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 16,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 1_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 5_000,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    // 1. Known Content-Length > cap (32 > 16): bypasses retry buffer and streams directly.
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let big_body = Bytes::from(vec![b'a'; 32]);
    let req = Request::builder()
        .method(Method::GET)
        .uri("/large-known")
        .header(HOST, relay_addr.to_string())
        .body(Full::new(big_body))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(String::from_utf8_lossy(&resp_body), "len=32");

    // 2. Chunked GET without Content-Length exceeding cap (32 > 16): fails safely with 413 instead of OOM.
    let mut raw = TcpStream::connect(relay_addr).await.unwrap();
    raw.write_all(
        b"GET /large-chunked HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n20\r\n0123456789abcdef0123456789abcdef\r\n0\r\n\r\n",
    )
    .await
    .unwrap();
    let mut raw_resp = Vec::new();
    raw.read_to_end(&mut raw_resp).await.unwrap();
    let raw_text = String::from_utf8_lossy(&raw_resp);
    assert!(
        raw_text.starts_with("HTTP/1.1 413"),
        "expected 413 Payload Too Large for oversized chunked idempotent body, got:\n{raw_text}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    upstream_task.abort();
}

struct MpscFrameStream(mpsc::Receiver<Result<Frame<Bytes>, hyper::Error>>);

fn tokio_stream_from_mpsc(
    rx: mpsc::Receiver<Result<Frame<Bytes>, hyper::Error>>,
) -> MpscFrameStream {
    MpscFrameStream(rx)
}

impl futures_util::Stream for MpscFrameStream {
    type Item = Result<Frame<Bytes>, hyper::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

#[tokio::test]
async fn hold_window_app_ping_pong_answers_client_without_buffering_or_replaying() {
    let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = probe_listener.local_addr().unwrap();
    drop(probe_listener);

    let (rx_a_tx, mut rx_a_rx) = mpsc::unbounded_channel();
    let upstream_a = MockWsUpstream::start(upstream_addr, "A", rx_a_tx).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: Some(r#"{"_tag":"Ping"}"#.to_string()),
        app_pong_frame: Some(r#"{"_tag":"Pong"}"#.to_string()),
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    let (mut client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect("connect to relay");

    // While upstream A is healthy, Ping is forwarded normally to upstream A (NOT intercepted).
    let ping = r#"{"_tag":"Ping"}"#;
    client_ws.send(Message::Text(ping.into())).await.unwrap();
    let (_, _, seen_a) = tokio::time::timeout(Duration::from_secs(2), rx_a_rx.recv())
        .await
        .expect("upstream A ping timeout")
        .expect("upstream A ping");
    assert_eq!(seen_a, ping);
    let reply_a = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("client reply from A timeout")
        .unwrap()
        .unwrap();
    assert_eq!(reply_a, Message::Text(format!("A:{ping}").into()));

    // Stop upstream A to enter the handover hold window.
    upstream_a.stop().await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Send two app Ping frames (one with whitespace variation) and one regular frame during hold.
    client_ws.send(Message::Text(ping.into())).await.unwrap();
    let pong_1 = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("hold pong 1 timeout")
        .unwrap()
        .unwrap();
    assert_eq!(pong_1, Message::Text(r#"{"_tag":"Pong"}"#.into()));

    let buffered_msg = r#"{"_tag":"Request","id":"99"}"#;
    client_ws
        .send(Message::Text(buffered_msg.into()))
        .await
        .unwrap();

    client_ws
        .send(Message::Text(r#"{ "_tag": "Ping" }"#.into()))
        .await
        .unwrap();
    let pong_2 = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("hold pong 2 timeout")
        .unwrap()
        .unwrap();
    assert_eq!(pong_2, Message::Text(r#"{"_tag":"Pong"}"#.into()));

    // Bring up upstream B and verify ONLY the non-ping buffered frame is flushed (never pings).
    let (rx_b_tx, mut rx_b_rx) = mpsc::unbounded_channel();
    let upstream_b = MockWsUpstream::start(upstream_addr, "B", rx_b_tx).await;

    let (_, _, first_b) = tokio::time::timeout(Duration::from_secs(3), rx_b_rx.recv())
        .await
        .expect("upstream B receive timeout")
        .expect("upstream B message");
    assert_eq!(first_b, buffered_msg);

    let reply_b = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("client reply from B timeout")
        .unwrap()
        .unwrap();
    assert_eq!(reply_b, Message::Text(format!("B:{buffered_msg}").into()));

    // Send a post-handover frame and verify no queued pings preceded it.
    let post_msg = r#"{"_tag":"After"}"#;
    client_ws
        .send(Message::Text(post_msg.into()))
        .await
        .unwrap();
    let (_, _, second_b) = tokio::time::timeout(Duration::from_secs(2), rx_b_rx.recv())
        .await
        .expect("upstream B second receive timeout")
        .expect("upstream B second message");
    assert_eq!(second_b, post_msg);

    let metrics_body = wait_for_metrics_contains(
        relay_addr,
        "ws_relay_seamless_handovers_total 1",
        Duration::from_secs(2),
    )
    .await;
    assert!(
        metrics_body.contains("ws_relay_hold_app_pongs_total 2"),
        "expected 2 synthesized hold pongs in metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_seamless_handovers_total 1"),
        "expected 1 seamless handover in metrics:\n{metrics_body}"
    );

    let _ = client_ws.close(None).await;
    upstream_b.stop().await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn hold_window_buffers_app_ping_unchanged_when_responder_disabled() {
    let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = probe_listener.local_addr().unwrap();
    drop(probe_listener);

    let (rx_a_tx, _rx_a_rx) = mpsc::unbounded_channel();
    let upstream_a = MockWsUpstream::start(upstream_addr, "A", rx_a_tx).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec![],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 1024,
        ws_ticket_pending_ttl_secs: 300,
        ws_ticket_max_response_bytes: 65_536,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(runtime_cfg, relay_listener, shutdown_rx));

    let (mut client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect("connect to relay");

    upstream_a.stop().await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // With app ping/pong unset, sending {"_tag":"Ping"} must NOT synthesize a Pong and MUST buffer.
    let ping = r#"{"_tag":"Ping"}"#;
    client_ws.send(Message::Text(ping.into())).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(120), client_ws.next())
            .await
            .is_err(),
        "default config must not synthesize app pong"
    );

    let (rx_b_tx, mut rx_b_rx) = mpsc::unbounded_channel();
    let upstream_b = MockWsUpstream::start(upstream_addr, "B", rx_b_tx).await;

    let (_, _, replayed_ping) = tokio::time::timeout(Duration::from_secs(3), rx_b_rx.recv())
        .await
        .expect("upstream B buffered ping timeout")
        .expect("upstream B buffered ping");
    assert_eq!(replayed_ping, ping);

    let _ = client_ws.close(None).await;
    upstream_b.stop().await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Starts a mock upstream that serves both `POST /api/auth/websocket-ticket/rpc` (validating
/// `Authorization: Bearer <expected_token>`) and `GET /ws?wsTicket=<allowed_ticket>` (rejecting
/// any other or expired ticket with 401 Unauthorized).
async fn start_ticket_auth_upstream(
    addr: SocketAddr,
    tag: &'static str,
    expected_bearer: &'static str,
    issued_ticket: &'static str,
    accepted_ticket: &'static str,
    event_tx: mpsc::UnboundedSender<String>,
) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    use http::header::{
        AUTHORIZATION, CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, UPGRADE,
    };
    use hyper::body::Incoming;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    use tokio_tungstenite::tungstenite::protocol::Role;

    let listener = TcpListener::bind(addr).await.expect("bind ticket upstream");
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let (ws_close_tx, ws_close_rx) = watch::channel(false);

    let handle = tokio::spawn(async move {
        let mut conn_tasks = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => {
                    let _ = ws_close_tx.send(true);
                    break;
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let event_tx = event_tx.clone();
                    let mut conn_close_rx = ws_close_rx.clone();
                    let ws_close_rx = ws_close_rx.clone();
                    conn_tasks.spawn(async move {
                        let service = service_fn(move |req: Request<Incoming>| {
                            let event_tx = event_tx.clone();
                            let mut ws_close_rx = ws_close_rx.clone();
                            async move {
                                let is_ws = req
                                    .headers()
                                    .get(UPGRADE)
                                    .and_then(|v| v.to_str().ok())
                                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));

                                if is_ws {
                                    let uri = req.uri().to_string();
                                    let has_auth = req.headers().get(AUTHORIZATION).is_some();
                                    let ticket = ws_relay::ticket_store::extract_query_param(
                                        &uri, "wsTicket",
                                    );
                                    if ticket.as_deref() != Some(accepted_ticket) {
                                        let _ = event_tx.send(format!(
                                            "{tag}:ws_rejected:uri={uri}:has_auth={has_auth}"
                                        ));
                                        return Ok::<_, std::convert::Infallible>(
                                            Response::builder()
                                                .status(StatusCode::UNAUTHORIZED)
                                                .body(Full::new(Bytes::from_static(
                                                    b"expired ticket",
                                                )))
                                                .unwrap(),
                                        );
                                    }

                                    let _ = event_tx.send(format!(
                                        "{tag}:ws_accepted:uri={uri}:has_auth={has_auth}"
                                    ));
                                    let key = req
                                        .headers()
                                        .get(SEC_WEBSOCKET_KEY)
                                        .unwrap()
                                        .to_str()
                                        .unwrap()
                                        .to_string();
                                    let accept = derive_accept_key(key.as_bytes());
                                    let on_upgrade = hyper::upgrade::on(req);
                                    tokio::spawn(async move {
                                        if let Ok(upgraded) = on_upgrade.await {
                                            let mut ws = WebSocketStream::from_raw_socket(
                                                TokioIo::new(upgraded),
                                                Role::Server,
                                                None,
                                            )
                                            .await;
                                            loop {
                                                tokio::select! {
                                                    _ = ws_close_rx.changed() => {
                                                        if *ws_close_rx.borrow() {
                                                            let _ = ws.send(Message::Close(None)).await;
                                                            break;
                                                        }
                                                    }
                                                    item = ws.next() => {
                                                        match item {
                                                            Some(Ok(Message::Text(text))) => {
                                                                let _ = event_tx.send(format!("{tag}:msg:{text}"));
                                                                if ws.send(Message::Text(format!("{tag}:{text}").into())).await.is_err() {
                                                                    break;
                                                                }
                                                            }
                                                            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                                                            _ => {}
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    });
                                    return Ok::<_, std::convert::Infallible>(
                                        Response::builder()
                                            .status(StatusCode::SWITCHING_PROTOCOLS)
                                            .header(UPGRADE, "websocket")
                                            .header(CONNECTION, "Upgrade")
                                            .header(SEC_WEBSOCKET_ACCEPT, accept)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    );
                                }

                                if req.method() == Method::POST
                                    && req.uri().path() == "/api/auth/websocket-ticket/rpc"
                                {
                                    let auth = req
                                        .headers()
                                        .get(AUTHORIZATION)
                                        .and_then(|v| v.to_str().ok())
                                        .unwrap_or("");
                                    let host = req
                                        .headers()
                                        .get(HOST)
                                        .and_then(|v| v.to_str().ok())
                                        .unwrap_or("");
                                    if auth != expected_bearer {
                                        let _ = event_tx.send(format!("{tag}:mint_rejected"));
                                        return Ok::<_, std::convert::Infallible>(
                                            Response::builder()
                                                .status(StatusCode::UNAUTHORIZED)
                                                .body(Full::new(Bytes::from_static(
                                                    b"unauthorized",
                                                )))
                                                .unwrap(),
                                        );
                                    }
                                    let _ = event_tx.send(format!("{tag}:mint_ok:host={host}"));
                                    let payload = format!(r#"{{"ticket":"{issued_ticket}"}}"#);
                                    return Ok::<_, std::convert::Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, "application/json")
                                            .body(Full::new(Bytes::from(payload)))
                                            .unwrap(),
                                    );
                                }

                                Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap(),
                                )
                            }
                        });
                        let conn = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .with_upgrades();
                        tokio::pin!(conn);
                        tokio::select! {
                            _ = &mut conn => {}
                            _ = conn_close_rx.changed() => {
                                conn.as_mut().graceful_shutdown();
                                let _ = conn.await;
                            }
                        }
                    });
                }
            }
        }
        drop(listener);
        while conn_tasks.join_next().await.is_some() {}
    });

    (shutdown_tx, handle)
}

#[tokio::test]
async fn ws_ticket_remints_fresh_ticket_on_handover_and_cleans_up_on_disconnect() {
    use http::header::AUTHORIZATION;
    use std::sync::Arc;
    use ws_relay::serve_with_ticket_store;
    use ws_relay::ticket_store::WsTicketStore;

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserved.local_addr().unwrap();
    drop(reserved);

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let bearer_value = "Bearer desktop-secret-token-alpha";

    // Pod A mints and accepts `ticket-v1`.
    let (stop_a, handle_a) = start_ticket_auth_upstream(
        upstream_addr,
        "A",
        bearer_value,
        "ticket-v1",
        "ticket-v1",
        ev_tx.clone(),
    )
    .await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: Some(r#"{"_tag":"Ping"}"#.to_string()),
        app_pong_frame: Some(r#"{"_tag":"Pong"}"#.to_string()),
        ws_ticket_mint_path: vec!["/api/auth/websocket-ticket/rpc".to_string()],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 64,
        ws_ticket_pending_ttl_secs: 60,
        ws_ticket_max_response_bytes: 16_384,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let ticket_store = Arc::new(WsTicketStore::new(64, Duration::from_secs(60)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve_with_ticket_store(
        runtime_cfg,
        relay_listener,
        shutdown_rx,
        Some(Arc::clone(&ticket_store)),
    ));

    // 1. Desktop client mints initial wsTicket via HTTP POST with Authorization: Bearer.
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mint_req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/websocket-ticket/rpc")
        .header(HOST, "t3.hq0.dynacom.dev")
        .header(AUTHORIZATION, bearer_value)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mint_resp = sender.send_request(mint_req).await.unwrap();
    assert_eq!(mint_resp.status(), StatusCode::OK);
    let mint_body = mint_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(mint_body, Bytes::from_static(br#"{"ticket":"ticket-v1"}"#));
    assert_eq!(ticket_store.len(), 1);

    let ev_mint_a = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev_mint_a, "A:mint_ok:host=t3.hq0.dynacom.dev");

    // 2. Desktop client upgrades WebSocket using ONLY `?wsTicket=ticket-v1` (no Cookie or Auth).
    let mut ws_req = format!("ws://{relay_addr}/ws?wsTicket=ticket-v1&orchestrationProtocol=2")
        .into_client_request()
        .unwrap();
    ws_req
        .headers_mut()
        .insert(HOST, "t3.hq0.dynacom.dev".parse().unwrap());
    let (mut client_ws, _) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("initial WS upgrade with ticket-v1");

    let ev_ws_a = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ev_ws_a,
        "A:ws_accepted:uri=/ws?wsTicket=ticket-v1&orchestrationProtocol=2:has_auth=false"
    );

    client_ws
        .send(Message::Text("before".into()))
        .await
        .unwrap();
    let reply_a = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply_a, Message::Text("A:before".into()));
    let _ = ev_rx.recv().await; // A:msg:before

    // 3. Stop Pod A; during handover send an app ping and verify Pong keeps the client alive.
    let _ = stop_a.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    client_ws
        .send(Message::Text(r#"{"_tag":"Ping"}"#.into()))
        .await
        .unwrap();
    let hold_pong = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(hold_pong, Message::Text(r#"{"_tag":"Pong"}"#.into()));

    // 4. Start Pod B which REJECTS expired `ticket-v1` with 401 and only accepts freshly minted `ticket-v2`.
    let (stop_b, handle_b) = start_ticket_auth_upstream(
        upstream_addr,
        "B",
        bearer_value,
        "ticket-v2",
        "ticket-v2",
        ev_tx.clone(),
    )
    .await;

    // Send a frame that must flow to Pod B once ws-relay re-mints `ticket-v2` and reconnects.
    client_ws.send(Message::Text("after".into())).await.unwrap();
    let reply_b = tokio::time::timeout(Duration::from_secs(3), client_ws.next())
        .await
        .expect("client reply from Pod B timeout")
        .unwrap()
        .unwrap();
    assert_eq!(reply_b, Message::Text("B:after".into()));

    let ev_mint_b = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev_mint_b, "B:mint_ok:host=t3.hq0.dynacom.dev");

    let ev_ws_b = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ev_ws_b,
        "B:ws_accepted:uri=/ws?orchestrationProtocol=2&wsTicket=ticket-v2:has_auth=false"
    );

    let metrics_body = wait_for_metrics_contains(
        relay_addr,
        "ws_relay_seamless_handovers_total 1",
        Duration::from_secs(2),
    )
    .await;
    assert!(
        metrics_body.contains("ws_relay_ws_ticket_remints_total 1"),
        "expected 1 ticket re-mint in metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_ws_ticket_remint_failures_total 0"),
        "expected 0 ticket re-mint failures in metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_seamless_handovers_total 1"),
        "expected 1 seamless handover in metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_failed_handovers_total 0"),
        "expected 0 failed handovers in metrics:\n{metrics_body}"
    );
    assert!(
        !metrics_body.contains("ticket-v1")
            && !metrics_body.contains("ticket-v2")
            && !metrics_body.contains("desktop-secret-token-alpha"),
        "metrics must never leak tickets or bearer tokens:\n{metrics_body}"
    );

    // 5. Perform a second handover (Pod B -> Pod C) to prove the stored credential supports
    // multiple consecutive handovers over the same downstream WebSocket.
    let _ = stop_b.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_b).await;

    let (stop_c, handle_c) = start_ticket_auth_upstream(
        upstream_addr,
        "C",
        bearer_value,
        "ticket-v3",
        "ticket-v3",
        ev_tx.clone(),
    )
    .await;

    client_ws.send(Message::Text("third".into())).await.unwrap();
    let reply_c = tokio::time::timeout(Duration::from_secs(3), client_ws.next())
        .await
        .expect("client reply from Pod C timeout")
        .unwrap()
        .unwrap();
    assert_eq!(reply_c, Message::Text("C:third".into()));

    // Drain B:msg:after if still queued, then check C's mint and WS accept events.
    let mut c_events = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), ev_rx.recv()).await {
        if ev.starts_with("C:") {
            c_events.push(ev);
        }
    }
    assert!(
        c_events
            .iter()
            .any(|e| e == "C:mint_ok:host=t3.hq0.dynacom.dev"),
        "expected Pod C mint event, got: {c_events:?}"
    );
    assert!(
        c_events.iter().any(|e| {
            e == "C:ws_accepted:uri=/ws?orchestrationProtocol=2&wsTicket=ticket-v3:has_auth=false"
        }),
        "expected Pod C WS accept with ticket-v3, got: {c_events:?}"
    );

    // 6. Verify DPoP-bound mint requests are never cached in ticket_store.
    let dpop_stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut dpop_sender, dpop_conn) =
        hyper::client::conn::http1::handshake(TokioIo::new(dpop_stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = dpop_conn.await;
    });
    let dpop_req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/websocket-ticket/rpc")
        .header(HOST, "t3.hq0.dynacom.dev")
        .header(AUTHORIZATION, bearer_value)
        .header("dpop", "proof-jwt-bound")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let dpop_resp = dpop_sender.send_request(dpop_req).await.unwrap();
    assert_eq!(dpop_resp.status(), StatusCode::OK);
    let _ = dpop_resp.into_body().collect().await.unwrap();
    // Only the active WS session's original ticket entry remains (no second entry added).
    assert_eq!(ticket_store.len(), 1);

    // 7. Closing the downstream WebSocket must immediately evict the stored credential.
    let _ = client_ws.close(None).await;
    let cleaned = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if ticket_store.is_empty() {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or(false);
    assert!(
        cleaned,
        "ticket_store must evict session credential on WebSocket disconnect (len={})",
        ticket_store.len()
    );

    let _ = stop_c.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_c).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn ws_ticket_remint_401_fails_closed_promptly_and_evicts_credential() {
    use http::header::AUTHORIZATION;
    use std::sync::Arc;
    use ws_relay::serve_with_ticket_store;
    use ws_relay::ticket_store::WsTicketStore;

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserved.local_addr().unwrap();
    drop(reserved);

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (stop_a, handle_a) = start_ticket_auth_upstream(
        upstream_addr,
        "A",
        "Bearer revoked-later-token",
        "ticket-1",
        "ticket-1",
        ev_tx.clone(),
    )
    .await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 30_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 5_000,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec!["/api/auth/websocket-ticket/rpc".to_string()],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 64,
        ws_ticket_pending_ttl_secs: 60,
        ws_ticket_max_response_bytes: 16_384,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let ticket_store = Arc::new(WsTicketStore::new(64, Duration::from_secs(60)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve_with_ticket_store(
        runtime_cfg,
        relay_listener,
        shutdown_rx,
        Some(Arc::clone(&ticket_store)),
    ));

    // Mint initial ticket via relay.
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mint_req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/websocket-ticket/rpc")
        .header(HOST, relay_addr.to_string())
        .header(AUTHORIZATION, "Bearer revoked-later-token")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mint_resp = sender.send_request(mint_req).await.unwrap();
    assert_eq!(mint_resp.status(), StatusCode::OK);
    let _ = mint_resp.into_body().collect().await.unwrap();

    // Open WS with minted ticket.
    let (mut client_ws, _) =
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws?wsTicket=ticket-1"))
            .await
            .expect("initial WS connect");
    assert_eq!(ticket_store.len(), 1);

    // Stop Pod A and start Pod B expecting a different bearer token (so re-mint returns 401).
    let _ = stop_a.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_a).await;

    let (stop_b, handle_b) = start_ticket_auth_upstream(
        upstream_addr,
        "B",
        "Bearer different-active-token",
        "ticket-2",
        "ticket-2",
        ev_tx,
    )
    .await;

    // Downstream must close promptly (<< 30s reconnect_timeout) when re-mint gets 401.
    let frame = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("must fail closed promptly on 401 re-mint rejection");
    assert!(
        matches!(frame, Some(Ok(Message::Close(_))) | None),
        "expected close frame on failed re-mint, got: {frame:?}"
    );

    let cleaned = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if ticket_store.is_empty() {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or(false);
    assert!(
        cleaned,
        "credential must be evicted after failed re-mint closes session"
    );

    let (_, metrics_body) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics_body.contains("ws_relay_ws_ticket_remint_failures_total 1"),
        "expected 1 ticket re-mint failure in metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_failed_handovers_total 1"),
        "expected 1 failed handover in metrics:\n{metrics_body}"
    );

    // Verify Pod B rejected the mint POST and NEVER received a WS dial with the stale ticket.
    let mut b_events = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if ev.starts_with("B:") {
            b_events.push(ev);
        }
    }
    assert_eq!(
        b_events,
        vec!["B:mint_rejected".to_string()],
        "must fail closed on mint rejection without dialing WS with stale ticket"
    );

    let _ = stop_b.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_b).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn ws_ticket_with_dpop_query_param_remints_and_strips_stale_dpop_on_handover() {
    use http::header::AUTHORIZATION;
    use std::sync::Arc;
    use ws_relay::serve_with_ticket_store;
    use ws_relay::ticket_store::WsTicketStore;

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserved.local_addr().unwrap();
    drop(reserved);

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let bearer_value = "Bearer desktop-secret-token-dpop-case";

    // Pod A mints and accepts `ticket-v1`.
    let (stop_a, handle_a) = start_ticket_auth_upstream(
        upstream_addr,
        "A",
        bearer_value,
        "ticket-v1",
        "ticket-v1",
        ev_tx.clone(),
    )
    .await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cli = Config {
        listen: relay_addr,
        health_listen: None,
        upstream: format!("http://{upstream_addr}"),
        record_match: vec![],
        unrecord_match: vec![],
        record_key_field: None,
        max_recorded_frames: 16,
        max_recorded_bytes: 262_144,
        max_buffer_frames: 16,
        max_buffer_bytes: 65_536,
        max_total_buffer_bytes: 33_554_432,
        max_ws_message_bytes: 4_194_304,
        max_ws_frame_bytes: 4_194_304,
        max_inflight_requests: 1024,
        max_inflight_request_bytes: 262_144,
        max_http_retry_body_bytes: 1_048_576,
        max_total_http_retry_body_bytes: 8_388_608,
        max_connections: 2_048,
        http_header_read_timeout_ms: 15_000,
        http_max_buf_bytes: 32_768,
        http_body_read_timeout_ms: 15_000,
        shutdown_drain_timeout_ms: 10_000,
        reconnect_initial_ms: 25,
        reconnect_max_ms: 100,
        reconnect_timeout_ms: 5_000,
        ws_connect_timeout_ms: 5_000,
        reconnect_stable_ms: 50,
        handover_close_codes: vec![1001, 1006, 1012, 1013],
        http_retry_attempts: 3,
        http_retry_delay_ms: 20,
        health_path: "/healthz".to_string(),
        ready_path: "/readyz".to_string(),
        metrics_path: "/metrics".to_string(),
        upstream_ready_path: None,
        app_ping_match: None,
        app_pong_frame: None,
        ws_ticket_mint_path: vec!["/api/auth/websocket-ticket/rpc".to_string()],
        ws_ticket_query_param: "wsTicket".to_string(),
        ws_ticket_response_field: "ticket".to_string(),
        ws_ticket_cache_max_entries: 64,
        ws_ticket_pending_ttl_secs: 60,
        ws_ticket_max_response_bytes: 16_384,
        hold_cache_path: vec![],
        hold_cache_fallback_ms: 400,
        hold_cache_max_age_secs: 300,
        hold_cache_max_response_bytes: 65_536,
        hold_cache_max_options_entries: 256,
        handover_routes_url: None,
        handover_routes_poll_ms: 500,
        omit_forwarded_for: false,
        ws_ping_interval_ms: 30_000,
        ws_pong_timeout_ms: 10_000,
        ws_write_timeout_ms: 30_000,
        tcp_keepalive_secs: 30,
        tcp_keepalive_interval_secs: 10,
    };
    let runtime_cfg = RuntimeConfig::from_config(&cli).unwrap();
    let ticket_store = Arc::new(WsTicketStore::new(64, Duration::from_secs(60)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve_with_ticket_store(
        runtime_cfg,
        relay_listener,
        shutdown_rx,
        Some(Arc::clone(&ticket_store)),
    ));

    // 1. Client mints initial wsTicket with reusable Bearer credential (no DPoP header on mint).
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mint_req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/websocket-ticket/rpc")
        .header(HOST, "t3.hq.dynacom.dev")
        .header(AUTHORIZATION, bearer_value)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mint_resp = sender.send_request(mint_req).await.unwrap();
    assert_eq!(mint_resp.status(), StatusCode::OK);
    let _ = mint_resp.into_body().collect().await.unwrap();
    assert_eq!(ticket_store.len(), 1);
    let _ = ev_rx.recv().await; // A:mint_ok

    // 2. Client connects WebSocket carrying BOTH `wsTicket=ticket-v1` and `dpop=stale-proof`
    // (no Cookie/Authorization header on WS upgrade).
    let mut ws_req =
        format!("ws://{relay_addr}/ws?wsTicket=ticket-v1&dpop=stale-proof&orchestrationProtocol=2")
            .into_client_request()
            .unwrap();
    ws_req
        .headers_mut()
        .insert(HOST, "t3.hq.dynacom.dev".parse().unwrap());
    let (mut client_ws, _) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("initial WS connect with wsTicket + dpop");
    let _ = ev_rx.recv().await; // A:ws_accepted

    // Ticket lease must stay attached in store (not discarded).
    assert_eq!(ticket_store.len(), 1);

    // 3. Roll upstream from Pod A to Pod B (which rejects expired `ticket-v1` with 401 and only
    // accepts freshly minted `ticket-v2`).
    let _ = stop_a.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_a).await;

    let (stop_b, handle_b) = start_ticket_auth_upstream(
        upstream_addr,
        "B",
        bearer_value,
        "ticket-v2",
        "ticket-v2",
        ev_tx,
    )
    .await;

    client_ws
        .send(Message::Text("after-dpop-handover".into()))
        .await
        .unwrap();
    let reply_b = tokio::time::timeout(Duration::from_secs(3), client_ws.next())
        .await
        .expect("client reply from Pod B timeout")
        .unwrap()
        .unwrap();
    assert_eq!(reply_b, Message::Text("B:after-dpop-handover".into()));

    let ev_mint_b = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev_mint_b, "B:mint_ok:host=t3.hq.dynacom.dev");

    let ev_ws_b = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ev_ws_b, "B:ws_accepted:uri=/ws?orchestrationProtocol=2&wsTicket=ticket-v2:has_auth=false",
        "reconnect URI must carry freshly minted wsTicket and omit stale dpop"
    );

    let metrics_body = wait_for_metrics_contains(
        relay_addr,
        "ws_relay_seamless_handovers_total 1",
        Duration::from_secs(2),
    )
    .await;
    assert!(metrics_body.contains("ws_relay_ws_ticket_remints_total 1"));
    assert!(metrics_body.contains("ws_relay_seamless_handovers_total 1"));
    assert!(metrics_body.contains("ws_relay_failed_handovers_total 0"));

    let _ = client_ws.close(None).await;
    let _ = stop_b.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), handle_b).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn f02_oversized_ws_frame_and_fragmented_message_closed_with_1009() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::Frame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let (upstream_stop_tx, mut upstream_stop_rx) = watch::channel(false);
    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = upstream_stop_rx.changed() => {
                    if *upstream_stop_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else { return; };
                        while let Some(Ok(msg)) = ws.next().await {
                            match msg {
                                Message::Text(t) if t == "send-oversized-upstream" => {
                                    let _ = ws.send(Message::Text("U".repeat(1500).into())).await;
                                }
                                Message::Text(t) => {
                                    let _ = ws.send(Message::Text(format!("ok:{}", t.len()).into())).await;
                                }
                                Message::Close(_) => break,
                                _ => {}
                            }
                        }
                    });
                }
            }
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--max-ws-frame-bytes",
        "1024",
        "--max-ws-message-bytes",
        "2048",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    // 1. Single oversized client frame (> 1024 bytes) closes with 1009.
    let (mut client1, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    client1
        .send(Message::Text("a".repeat(512).into()))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), client1.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("ok:512".into())
    );
    let _ = client1.send(Message::Text("x".repeat(1500).into())).await;
    let close1 = tokio::time::timeout(Duration::from_secs(2), client1.next())
        .await
        .expect("close 1009 timeout on oversized single frame");
    assert!(
        matches!(
            close1,
            Some(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::Size,
                ..
            }))))
        ),
        "expected Close(1009) for oversized single frame, got: {close1:?}"
    );

    // 2. Fragmented client message (3 x 800 = 2400 bytes > 2048 message cap) closes with 1009.
    let (mut client2, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let _ = client2
        .send(Message::Frame(Frame::message(
            vec![b'a'; 800],
            OpCode::Data(Data::Text),
            false,
        )))
        .await;
    let _ = client2
        .send(Message::Frame(Frame::message(
            vec![b'b'; 800],
            OpCode::Data(Data::Continue),
            false,
        )))
        .await;
    let _ = client2
        .send(Message::Frame(Frame::message(
            vec![b'c'; 800],
            OpCode::Data(Data::Continue),
            true,
        )))
        .await;
    let close2 = tokio::time::timeout(Duration::from_secs(2), client2.next())
        .await
        .expect("close 1009 timeout on oversized fragmented message");
    assert!(
        matches!(
            close2,
            Some(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::Size,
                ..
            }))))
        ),
        "expected Close(1009) for oversized fragmented message, got: {close2:?}"
    );

    // 3. Oversized upstream frame closes downstream with 1009 without reconnecting.
    let (mut client3, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    client3
        .send(Message::Text("send-oversized-upstream".into()))
        .await
        .unwrap();
    let close3 = tokio::time::timeout(Duration::from_secs(2), client3.next())
        .await
        .expect("close 1009 timeout on oversized upstream frame");
    assert!(
        matches!(
            close3,
            Some(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::Size,
                ..
            }))))
        ),
        "expected Close(1009) for oversized upstream frame, got: {close3:?}"
    );

    let (_, metrics_body) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics_body.contains("ws_relay_upstream_reconnects_total 0"),
        "oversized upstream message must not trigger handover reconnects:\n{metrics_body}"
    );

    let _ = upstream_stop_tx.send(true);
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), upstream_task).await;
}

#[tokio::test]
async fn f03_deliberate_upstream_close_codes_forwarded_without_reconnect() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let upstream_task = tokio::spawn(async move {
        for (code, reason) in [
            (CloseCode::Library(4001), "kicked"),
            (CloseCode::Normal, "session ended"),
        ] {
            let (stream, _) = upstream_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws
                .send(Message::Close(Some(CloseFrame {
                    code,
                    reason: reason.into(),
                })))
                .await;
            let _ = ws.flush().await;
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--reconnect-initial-ms",
        "10",
        "--reconnect-timeout-ms",
        "2000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    for (expected_code, expected_reason) in [
        (CloseCode::Library(4001), "kicked"),
        (CloseCode::Normal, "session ended"),
    ] {
        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .expect("expected forwarded close frame");
        match frame {
            Some(Ok(Message::Close(Some(cf)))) => {
                assert_eq!(cf.code, expected_code);
                assert_eq!(cf.reason.as_str(), expected_reason);
            }
            other => {
                panic!("expected Close({expected_code:?}, {expected_reason:?}), got: {other:?}")
            }
        }
    }

    let (_, metrics_body) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics_body.contains("ws_relay_upstream_reconnects_total 0"),
        "deliberate close codes must not trigger reconnects:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("ws_relay_seamless_handovers_total 0"),
        "deliberate close codes must not count as seamless handovers:\n{metrics_body}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), upstream_task).await;
}

#[tokio::test]
async fn f03_rapid_1012_reconnect_storm_throttled_by_persistent_backoff() {
    use clap::Parser;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let accept_count = Arc::new(AtomicUsize::new(0));
    let accept_count_bg = Arc::clone(&accept_count);
    let (stop_tx, mut stop_rx) = watch::channel(false);

    // Upstream immediately sends Close(1012) on every accepted WebSocket to simulate a crash-looping pod.
    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    accept_count_bg.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        if let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await {
                            let _ = ws
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Restart,
                                    reason: "restarting".into(),
                                })))
                                .await;
                        }
                    });
                }
            }
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--reconnect-initial-ms",
        "40",
        "--reconnect-max-ms",
        "200",
        "--reconnect-stable-ms",
        "5000",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();

    // Let the storm run for 500ms: without persistent backoff this caused thousands of dials;
    // with 40 -> 80 -> 160 -> 200ms backoff, total dials (including initial + first immediate retry)
    // must remain tightly bounded (around 4-6, strictly <= 8).
    tokio::time::sleep(Duration::from_millis(500)).await;
    let total_accepts = accept_count.load(Ordering::Relaxed);
    assert!(
        (3..=8).contains(&total_accepts),
        "expected persistent backoff to throttle 1012 storm to 3..=8 accepts in 500ms, got {total_accepts}"
    );

    // Reconnect storm never stayed up for `reconnect_stable`, so seamless_handovers_total must remain 0.
    let (_, metrics_body) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics_body.contains("ws_relay_seamless_handovers_total 0"),
        "expected ws_relay_seamless_handovers_total 0 during reconnect storm:\n{metrics_body}"
    );

    let _ = client.close(None).await;
    let _ = stop_tx.send(true);
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), upstream_task).await;
}

#[tokio::test]
async fn f04_stalled_upstream_handover_honors_connect_and_reconnect_timeouts() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = reserve.local_addr().unwrap();
    drop(reserve);

    let (rx_a_tx, mut rx_a_rx) = mpsc::unbounded_channel();
    let upstream_a = MockWsUpstream::start(upstream_addr, "A", rx_a_tx).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--ws-connect-timeout-ms",
        "150",
        "--reconnect-initial-ms",
        "25",
        "--reconnect-max-ms",
        "50",
        "--reconnect-timeout-ms",
        "550",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    client.send(Message::Text("hello".into())).await.unwrap();
    assert_eq!(
        client.next().await.unwrap().unwrap(),
        Message::Text("A:hello".into())
    );
    let _ = rx_a_rx.recv().await;

    // Stop healthy upstream A and immediately start a blackholed listener that accepts TCP
    // connections but never answers the WebSocket handshake.
    upstream_a.stop().await;
    let stalled_listener = TcpListener::bind(upstream_addr).await.unwrap();
    let (stop_stall_tx, mut stop_stall_rx) = watch::channel(false);
    let stall_task = tokio::spawn(async move {
        let mut held_sockets = Vec::new();
        loop {
            tokio::select! {
                _ = stop_stall_rx.changed() => {
                    if *stop_stall_rx.borrow() {
                        break;
                    }
                }
                accepted = stalled_listener.accept() => {
                    if let Ok((sock, _)) = accepted {
                        held_sockets.push(sock);
                    } else {
                        break;
                    }
                }
            }
        }
    });

    let started = tokio::time::Instant::now();
    let close = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .expect("stalled upstream handover must time out instead of hanging forever");
    let elapsed = started.elapsed();

    assert!(
        matches!(
            close,
            Some(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::Error,
                ..
            }))))
        ),
        "expected Close(1011, reconnect timeout), got: {close:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(450) && elapsed < Duration::from_millis(1500),
        "expected handover timeout near 550ms, elapsed={elapsed:?}"
    );

    let (_, metrics_body) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics_body.contains("ws_relay_failed_handovers_total 1"),
        "expected failed_handovers_total 1:\n{metrics_body}"
    );
    let reconnects: u64 = metrics_body
        .lines()
        .find_map(|l| l.strip_prefix("ws_relay_upstream_reconnects_total "))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    assert!(
        reconnects >= 2,
        "expected per-attempt ws-connect-timeout-ms to abort stalled attempts and retry (>=2), got {reconnects}"
    );

    let _ = stop_stall_tx.send(true);
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), stall_task).await;
}

#[tokio::test]
async fn f04_sigterm_cancels_stalled_initial_upstream_connect_immediately() {
    use clap::Parser;

    let stalled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = stalled_listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = oneshot::channel::<()>();
    let (stop_stall_tx, mut stop_stall_rx) = watch::channel(false);

    let stall_task = tokio::spawn(async move {
        let mut accepted_tx = Some(accepted_tx);
        let mut held = Vec::new();
        loop {
            tokio::select! {
                _ = stop_stall_rx.changed() => {
                    if *stop_stall_rx.borrow() {
                        break;
                    }
                }
                accepted = stalled_listener.accept() => {
                    if let Ok((sock, _)) = accepted {
                        held.push(sock);
                        if let Some(tx) = accepted_tx.take() {
                            let _ = tx.send(());
                        }
                    } else {
                        break;
                    }
                }
            }
        }
    });

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--ws-connect-timeout-ms",
        "10000",
        "--reconnect-timeout-ms",
        "30000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let client_task = tokio::spawn(async move {
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")).await
    });

    // Wait until the relay has connected TCP to the stalled upstream and is stuck awaiting the handshake.
    tokio::time::timeout(Duration::from_secs(2), accepted_rx)
        .await
        .expect("relay should dial stalled upstream")
        .unwrap();

    // Signal SIGTERM/shutdown and verify both client upgrade and relay drain finish immediately.
    let started = tokio::time::Instant::now();
    shutdown_tx.send(true).unwrap();

    let client_res = tokio::time::timeout(Duration::from_secs(2), client_task)
        .await
        .expect("client connect must abort promptly on shutdown")
        .unwrap();
    assert!(
        client_res.is_err(),
        "stalled initial connect should fail on shutdown"
    );

    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay task must drain promptly on shutdown")
        .unwrap()
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "shutdown took too long: {:?}",
        started.elapsed()
    );

    let _ = stop_stall_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), stall_task).await;
}

#[tokio::test]
async fn default_ws_frame_limit_allows_unfragmented_1500kib_upstream_snapshot() {
    use clap::Parser;

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (client_res, backend_res) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")),
        async {
            let (stream, _) = upstream_listener.accept().await.unwrap();
            tokio_tungstenite::accept_async(stream).await
        }
    );
    let (mut client, _) = client_res.unwrap();
    let mut backend = backend_res.unwrap();

    let payload = "s".repeat(1_572_864); // 1.5 MiB unfragmented frame
    backend
        .send(Message::Text(payload.clone().into()))
        .await
        .unwrap();

    let received = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("timed out waiting for 1.5 MiB snapshot")
        .expect("client stream open")
        .expect("valid ws text frame");
    assert_eq!(received, Message::Text(payload.into()));

    let _ = client.close(None).await;
    let _ = backend.close(None).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn large_ws_messages_pass_bidirectionally_and_oversized_frames_rejected() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let max_ws_bytes = 1_572_864; // 1.5 MiB cap so 512 KiB and 1 MiB pass while 2 MiB is rejected.
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--max-ws-message-bytes",
        &max_ws_bytes.to_string(),
        "--max-ws-frame-bytes",
        &max_ws_bytes.to_string(),
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (client_res, backend_res) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")),
        async {
            let (stream, _) = upstream_listener.accept().await.unwrap();
            tokio_tungstenite::accept_async(stream).await
        }
    );
    let (mut client, _) = client_res.unwrap();
    let mut backend = backend_res.unwrap();

    // 512 KiB and 1 MiB messages pass cleanly in both directions without dropping or reconnecting.
    for (label, size) in [("512 KiB", 512 * 1024), ("1 MiB", 1024 * 1024)] {
        let up_payload = "u".repeat(size);
        backend
            .send(Message::Text(up_payload.clone().into()))
            .await
            .unwrap();
        let recv_client = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {label} upstream->client message"))
            .expect("client stream open")
            .expect("valid ws frame");
        assert_eq!(recv_client, Message::Text(up_payload.into()));

        let down_payload = vec![0xABu8; size];
        client
            .send(Message::Binary(down_payload.clone().into()))
            .await
            .unwrap();
        let recv_backend = tokio::time::timeout(Duration::from_secs(3), backend.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {label} client->upstream message"))
            .expect("backend stream open")
            .expect("valid ws frame");
        assert_eq!(recv_backend, Message::Binary(down_payload.into()));
    }

    let (_, metrics) = http_get(relay_addr, "/metrics").await;
    assert!(
        metrics.contains("ws_relay_upstream_reconnects_total 0"),
        "expected zero reconnects after bidirectional large frames, got:\n{metrics}"
    );
    assert!(
        metrics.contains("ws_relay_active_websockets 1"),
        "expected session to stay open after bidirectional large frames, got:\n{metrics}"
    );

    // Oversized frame (> max_ws_message_bytes) is rejected cleanly with 1009 (CloseCode::Size).
    let oversized = "x".repeat(max_ws_bytes + 64 * 1024);
    client.send(Message::Text(oversized.into())).await.unwrap();
    let close_msg = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("timed out waiting for 1009 close frame")
        .expect("client stream yielded close")
        .expect("valid close frame");
    match close_msg {
        Message::Close(Some(frame)) => assert_eq!(frame.code, CloseCode::Size),
        other => panic!("expected Close(1009) for oversized frame, got {other:?}"),
    }

    let _ = backend.close(None).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn shared_global_handover_buffer_budget_caps_concurrent_sessions_and_releases_on_flush() {
    use clap::Parser;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--max-buffer-frames",
        "64",
        "--max-buffer-bytes",
        "65536",
        "--max-total-buffer-bytes",
        "16384",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    // Phase 1: open 4 WebSocket sessions.
    let mut clients = Vec::new();
    let mut backends = Vec::new();
    for _ in 0..4 {
        let (c_res, b_res) = tokio::join!(
            tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")),
            async {
                let (stream, _) = upstream_listener.accept().await.unwrap();
                tokio_tungstenite::accept_async(stream).await
            }
        );
        clients.push(c_res.unwrap().0);
        backends.push(b_res.unwrap());
    }

    // Trigger upstream outage by closing all 4 backends with 1012 and dropping the listener.
    for mut backend in backends {
        let _ = backend
            .close(Some(CloseFrame {
                code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Restart,
                reason: "rolling restart".into(),
            }))
            .await;
    }
    drop(upstream_listener);
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Each of the 4 sessions sends 3 x 4096 B frames (48 KiB total > 16 KiB global budget).
    let frame_4k = "b".repeat(4096);
    for (idx, client) in clients.iter_mut().enumerate() {
        for seq in 0..3 {
            let mut payload = format!("{idx}:{seq}:");
            payload.push_str(&frame_4k[payload.len()..]);
            client.send(Message::Text(payload.into())).await.unwrap();
        }
    }

    // Wait for drops to be recorded on /metrics (at least 8 of 12 frames must be dropped).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let drops = loop {
        let (_, metrics) = http_get(relay_addr, "/metrics").await;
        let val = metrics
            .lines()
            .find_map(|line| {
                line.strip_prefix("ws_relay_buffered_drops_total ")
                    .and_then(|v| v.trim().parse::<u64>().ok())
            })
            .unwrap_or(0);
        if val >= 8 {
            break val;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected ws_relay_buffered_drops_total >= 8, got {val}\n{metrics}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(
        drops >= 8,
        "expected at least 8 drops under 16 KiB global budget, got {drops}"
    );

    // Phase 2: bring upstream back on the same address and count flushed frames.
    let rebind_listener = TcpListener::bind(upstream_addr).await.unwrap();
    let flushed_count = Arc::new(AtomicUsize::new(0));
    let mut backend_tasks = Vec::new();
    for _ in 0..4 {
        let (stream, _) = tokio::time::timeout(Duration::from_secs(3), rebind_listener.accept())
            .await
            .expect("timed out waiting for session reconnect")
            .unwrap();
        let flushed = Arc::clone(&flushed_count);
        backend_tasks.push(tokio::spawn(async move {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut client_idx: Option<usize> = None;
            while let Ok(Some(Ok(msg))) =
                tokio::time::timeout(Duration::from_millis(500), ws.next()).await
            {
                if let Message::Text(text) = msg {
                    if text.len() == 4096 {
                        flushed.fetch_add(1, Ordering::Relaxed);
                    } else if let Some(rest) = text.strip_prefix("ping-after-flush:") {
                        client_idx = rest.parse::<usize>().ok();
                        ws.send(Message::Text("pong-after-flush".into()))
                            .await
                            .unwrap();
                        break;
                    }
                }
            }
            (client_idx.expect("expected ping-after-flush:<idx>"), ws)
        }));
    }

    // Wait briefly for buffered frames to flush, then send a sentinel on each client.
    tokio::time::sleep(Duration::from_millis(100)).await;
    for (idx, client) in clients.iter_mut().enumerate() {
        client
            .send(Message::Text(format!("ping-after-flush:{idx}").into()))
            .await
            .unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .expect("timed out waiting for pong-after-flush")
            .expect("client open")
            .expect("valid frame");
        assert_eq!(reply, Message::Text("pong-after-flush".into()));
    }

    let mut reconnected_backends = Vec::new();
    for task in backend_tasks {
        reconnected_backends.push(task.await.unwrap());
    }
    let total_flushed = flushed_count.load(Ordering::Relaxed);
    assert!(
        total_flushed <= 4,
        "global 16 KiB cap must allow at most 4 x 4 KiB frames, flushed {total_flushed}"
    );
    assert!(
        total_flushed >= 1,
        "expected at least 1 buffered frame to flush, got {total_flushed}"
    );

    // Phase 3: trigger a second handover on session 0 to verify budget was released after flush.
    let b0_pos = reconnected_backends
        .iter()
        .position(|(idx, _)| *idx == 0)
        .expect("backend for client 0 must be present");
    let (_, mut b0) = reconnected_backends.remove(b0_pos);
    let _ = b0
        .close(Some(CloseFrame {
            code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Restart,
            reason: "second restart".into(),
        }))
        .await;
    drop(b0);
    drop(rebind_listener);
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Buffer 4 x 4 KiB frames (full 16 KiB global budget) on session 0; all 4 must fit if released.
    for seq in 0..4 {
        let mut payload = format!("round2:{seq}:");
        payload.push_str(&frame_4k[payload.len()..]);
        clients[0]
            .send(Message::Text(payload.into()))
            .await
            .unwrap();
    }

    let rebind_listener_2 = TcpListener::bind(upstream_addr).await.unwrap();
    let (stream, _) = tokio::time::timeout(Duration::from_secs(3), rebind_listener_2.accept())
        .await
        .expect("timed out waiting for round 2 reconnect")
        .unwrap();
    let mut b0_round2 = tokio_tungstenite::accept_async(stream).await.unwrap();
    let mut round2_received = 0usize;
    for _ in 0..4 {
        let msg = tokio::time::timeout(Duration::from_secs(3), b0_round2.next())
            .await
            .expect("timed out waiting for round 2 flushed frame")
            .expect("backend open")
            .expect("valid frame");
        if let Message::Text(text) = msg
            && text.starts_with("round2:")
            && text.len() == 4096
        {
            round2_received += 1;
        }
    }
    assert_eq!(
        round2_received, 4,
        "full 16 KiB budget should be available again after round 1 flush"
    );

    for mut client in clients {
        let _ = client.close(None).await;
    }
    for (_, mut backend) in reconnected_backends {
        let _ = backend.close(None).await;
    }
    let _ = b0_round2.close(None).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn metrics_count_initial_connect_failures_and_handover_client_disconnects() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let dead_upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_upstream_addr = dead_upstream_listener.local_addr().unwrap();
    drop(dead_upstream_listener);

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{dead_upstream_addr}"),
        "--reconnect-initial-ms",
        "50",
        "--reconnect-max-ms",
        "100",
        "--reconnect-timeout-ms",
        "5000",
        "--ws-connect-timeout-ms",
        "200",
    ]))
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let parse_counter = |text: &str, name: &str| -> Option<u64> {
        let prefix = format!("{name} ");
        text.lines()
            .find_map(|line| line.strip_prefix(&prefix)?.trim().parse::<u64>().ok())
    };

    // 1. Initial connect to a dead upstream returns 502 and increments initial_connect_failures_total.
    let err = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect_err("expected initial ws upgrade to fail");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        }
        other => panic!("expected HTTP 502 error, got: {other:?}"),
    }

    let (_, metrics_text) = http_get(relay_addr, "/metrics").await;
    assert_eq!(
        parse_counter(&metrics_text, "ws_relay_initial_connect_failures_total"),
        Some(1)
    );

    // 2. Connect to a live upstream, trigger handover, then disconnect client during the hold.
    let listener = TcpListener::bind(dead_upstream_addr).await.unwrap();
    let backend_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = ws
            .close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart".into(),
            }))
            .await;
        drop(ws);
        drop(listener);
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect("connect to live upstream via relay");
    backend_task.await.unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = client.close(None).await;
    drop(client);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let (_, text) = http_get(relay_addr, "/metrics").await;
        if parse_counter(&text, "ws_relay_handover_client_disconnects_total") == Some(1) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected ws_relay_handover_client_disconnects_total == 1, last metrics:\n{text}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn shutdown_during_initial_connect_does_not_increment_initial_connect_failures() {
    use clap::Parser;

    let dead_upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_upstream_addr = dead_upstream_listener.local_addr().unwrap();
    drop(dead_upstream_listener);

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{dead_upstream_addr}"),
        "--reconnect-initial-ms",
        "100",
        "--reconnect-max-ms",
        "200",
        "--reconnect-timeout-ms",
        "5000",
        "--ws-connect-timeout-ms",
        "500",
    ]))
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    // Trigger shutdown immediately after starting an initial WS upgrade that is retrying.
    let connect_task = tokio::spawn(async move {
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")).await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    let _ = shutdown_tx.send(true);

    let err = connect_task
        .await
        .unwrap()
        .expect_err("expected initial ws upgrade to fail during shutdown");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        other => panic!("expected HTTP 503 error during shutdown, got: {other:?}"),
    }

    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

#[tokio::test]
async fn handover_oversized_client_frame_does_not_count_as_client_disconnect() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{upstream_addr}"),
        "--max-ws-message-bytes",
        "64",
        "--max-ws-frame-bytes",
        "64",
        "--reconnect-initial-ms",
        "100",
        "--reconnect-max-ms",
        "200",
        "--reconnect-timeout-ms",
        "3000",
        "--ws-connect-timeout-ms",
        "200",
    ]))
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let backend_task = tokio::spawn(async move {
        let (stream, _) = upstream_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = ws
            .close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart".into(),
            }))
            .await;
        drop(ws);
        drop(upstream_listener);
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect("connect to live upstream via relay");
    backend_task.await.unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;
    // Send a frame larger than max_ws_message_bytes (64 bytes) while relay is holding handover.
    let _ = client.send(Message::Text("x".repeat(128).into())).await;

    // Wait for the relay to close the client with 1009 (Size).
    let close_msg = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .expect("expected close frame")
        .expect("stream item")
        .expect("ws message");
    match close_msg {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Size),
        other => panic!("expected Close(Size), got: {other:?}"),
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_, text) = http_get(relay_addr, "/metrics").await;
    assert!(
        text.contains("ws_relay_handover_client_disconnects_total 0"),
        "relay-initiated 1009 close should not count as client disconnect:\n{text}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}
