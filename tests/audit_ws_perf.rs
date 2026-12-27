use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use ws_relay::config::{Config, RuntimeConfig};
use ws_relay::serve;

async fn fetch_metrics(addr: std::net::SocketAddr) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf).into_owned()
}

/// F-08: Two-way concurrent burst of large WebSocket frames must not deadlock when both peers
/// fill their TCP send/receive buffers simultaneously.
#[tokio::test]
async fn f08_bidirectional_large_frame_burst_does_not_deadlock() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    const FRAME_COUNT: usize = 80;
    let payload = "A".repeat(64 * 1024);
    let expected_up = payload.clone();

    // Upstream blasts FRAME_COUNT x 64 KiB frames to client while simultaneously reading
    // FRAME_COUNT x 64 KiB frames from client.
    let up_task = tokio::spawn(async move {
        let (sock, _) = up_listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        let (mut sink, mut stream) = ws.split();
        let send_task = tokio::spawn(async move {
            for i in 0..FRAME_COUNT {
                sink.send(Message::Text(format!("up-{i}:{expected_up}").into()))
                    .await
                    .unwrap();
            }
            sink
        });
        let mut received = 0usize;
        while received < FRAME_COUNT {
            let msg = stream.next().await.unwrap().unwrap();
            if let Message::Text(t) = msg {
                assert!(t.starts_with(&format!("down-{received}:")));
                received += 1;
            }
        }
        let mut sink = send_task.await.unwrap();
        let _ = sink.close().await;
    });

    let (client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let (mut c_sink, mut c_stream) = client_ws.split();

    let client_send = tokio::spawn(async move {
        for i in 0..FRAME_COUNT {
            c_sink
                .send(Message::Text(format!("down-{i}:{payload}").into()))
                .await
                .unwrap();
        }
        c_sink
    });

    let mut down_received = 0usize;
    tokio::time::timeout(Duration::from_secs(10), async {
        while down_received < FRAME_COUNT {
            let msg = c_stream.next().await.unwrap().unwrap();
            if let Message::Text(t) = msg {
                assert!(t.starts_with(&format!("up-{down_received}:")));
                down_received += 1;
            }
        }
    })
    .await
    .expect("bidirectional burst deadlocked");

    let mut c_sink = client_send.await.unwrap();
    let _ = c_sink.close().await;
    tokio::time::timeout(Duration::from_secs(5), up_task)
        .await
        .unwrap()
        .unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), relay_task).await;
}

/// F-09 (part 1): A client frame larger than `--max-buffer-bytes` during handover must log a
/// warning, increment `ws_relay_buffered_drops_total`, and close downstream with `1009`.
#[tokio::test]
async fn f09_handover_frame_exceeding_max_buffer_bytes_closes_downstream_with_1009() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--max-buffer-bytes",
        "1024",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (client_res, backend_res) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")),
        async { tokio_tungstenite::accept_async(up_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client_res.unwrap();
    let mut backend = backend_res.unwrap();

    // Trigger handover and drop listener so relay stays in handover window.
    backend
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart".into(),
        })))
        .await
        .unwrap();
    drop(backend);
    drop(up_listener);
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Send a 2048-byte frame (> 1024 max_buffer_bytes).
    client
        .send(Message::Text("x".repeat(2048).into()))
        .await
        .unwrap();

    let close = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("timed out waiting for Close(1009)")
        .expect("stream open")
        .expect("valid close frame");
    match close {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Size),
        other => panic!("expected Close(1009), got {other:?}"),
    }

    let metrics = fetch_metrics(relay_addr).await;
    assert!(
        metrics.contains("ws_relay_buffered_drops_total 1\n"),
        "expected ws_relay_buffered_drops_total 1:\n{metrics}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// F-09 (part 2): Evicting a tracked RPC `Request` when the handover buffer overflows must
/// increment `ws_relay_buffered_drops_total` and close downstream with `1012`.
#[tokio::test]
async fn f09_handover_buffer_overflow_evicting_rpc_request_closes_downstream_with_1012() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--max-buffer-frames",
        "2",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (client_res, backend_res) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")),
        async { tokio_tungstenite::accept_async(up_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client_res.unwrap();
    let mut backend = backend_res.unwrap();

    backend
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart".into(),
        })))
        .await
        .unwrap();
    drop(backend);
    drop(up_listener);
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Buffer 2 RPC requests (fills max_buffer_frames=2), then a 3rd frame that evicts req-1.
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"req-1","tag":"cmd","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"req-2","tag":"cmd","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    client
        .send(Message::Text("overflow-frame".into()))
        .await
        .unwrap();

    let close = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("timed out waiting for Close(1012)")
        .expect("stream open")
        .expect("valid close frame");
    match close {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Restart),
        other => panic!("expected Close(1012), got {other:?}"),
    }

    let metrics = fetch_metrics(relay_addr).await;
    assert!(
        metrics.contains("ws_relay_buffered_drops_total 1\n"),
        "expected ws_relay_buffered_drops_total 1:\n{metrics}"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// F-12: An unrelated `Cookie` header on the WebSocket upgrade must NOT disable `wsTicket`
/// re-minting during handover.
#[tokio::test]
async fn f12_unrelated_cookie_header_does_not_disable_ws_ticket_reminting() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--ws-ticket-mint-path",
        "/api/auth/websocket-ticket/rpc",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let mint_counter = Arc::new(AtomicUsize::new(0));
    let ws_tickets_seen = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));

    let mint_counter_srv = Arc::clone(&mint_counter);
    let ws_tickets_srv = Arc::clone(&ws_tickets_seen);

    let up_task = tokio::spawn(async move {
        // Expect: 1) initial POST mint, 2) initial WS with ticket-1, 3) re-mint POST, 4) second WS with ticket-2.
        for step in 0..4 {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut peek_buf = vec![0u8; 4096];
            let n = sock.peek(&mut peek_buf).await.unwrap();
            let head = String::from_utf8_lossy(&peek_buf[..n]).into_owned();
            if head.starts_with("POST /api/auth/websocket-ticket/rpc") {
                let mut req_buf = vec![0u8; 4096];
                let _ = sock.read(&mut req_buf).await.unwrap();
                let idx = mint_counter_srv.fetch_add(1, Ordering::SeqCst) + 1;
                let body = format!(r#"{{"ticket":"ticket-{idx}"}}"#);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            } else {
                let first_line = head.lines().next().unwrap_or("").to_string();
                ws_tickets_srv.lock().await.push(first_line);
                let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
                if step == 1 {
                    ws.send(Message::Text("hello-1".into())).await.unwrap();
                    ws.send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Restart,
                        reason: "restart".into(),
                    })))
                    .await
                    .unwrap();
                } else {
                    ws.send(Message::Text("hello-2".into())).await.unwrap();
                    let _ = ws.next().await;
                }
            }
        }
    });

    // Step 1: Client mints wsTicket via relay.
    let mut http_sock = TcpStream::connect(relay_addr).await.unwrap();
    http_sock
        .write_all(
            format!(
                "POST /api/auth/websocket-ticket/rpc HTTP/1.1\r\nHost: {relay_addr}\r\nAuthorization: Bearer user-session\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut resp = Vec::new();
    http_sock.read_to_end(&mut resp).await.unwrap();
    let resp_str = String::from_utf8_lossy(&resp);
    assert!(
        resp_str.contains("ticket-1"),
        "expected ticket-1 in {resp_str}"
    );

    // Step 2: Client upgrades WS with ticket-1 AND an unrelated Cookie header.
    let mut req = format!("ws://{relay_addr}/ws?wsTicket=ticket-1")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("cookie", "theme=dark; sidebar=open".parse().unwrap());
    let (mut client, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("hello-1".into())
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("hello-2".into())
    );

    let _ = client.close(None).await;
    tokio::time::timeout(Duration::from_secs(3), up_task)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(mint_counter.load(Ordering::SeqCst), 2);
    let seen = ws_tickets_seen.lock().await;
    assert_eq!(seen.len(), 2);
    assert!(seen[0].contains("wsTicket=ticket-1"), "seen[0]={}", seen[0]);
    assert!(seen[1].contains("wsTicket=ticket-2"), "seen[1]={}", seen[1]);

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// F-13: Subscriptions sent during a handover gap must NOT jump ahead of earlier buffered
/// commands; the new upstream must receive pre-gap subscriptions first, then gap frames in
/// exact client order.
#[tokio::test]
async fn f13_gap_subscription_preserves_order_after_earlier_gap_command() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--record-match",
        "json:type=subscribe",
        "--record-key-field",
        "channel",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (client_res, backend1_res) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws")),
        async { tokio_tungstenite::accept_async(up_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client_res.unwrap();
    let mut backend1 = backend1_res.unwrap();

    // Pre-gap subscription.
    let pre_gap_sub = r#"{"type":"subscribe","channel":"pre-existing"}"#;
    client
        .send(Message::Text(pre_gap_sub.into()))
        .await
        .unwrap();
    assert_eq!(
        backend1.next().await.unwrap().unwrap(),
        Message::Text(pre_gap_sub.into())
    );

    // Trigger handover.
    backend1
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart".into(),
        })))
        .await
        .unwrap();
    drop(backend1);

    // Hold TCP accept for backend2 while client sends launchThread followed by subscribeThread.
    let (sock2, _) = tokio::time::timeout(Duration::from_secs(3), up_listener.accept())
        .await
        .unwrap()
        .unwrap();

    let launch_cmd = r#"{"type":"launchThread","threadId":"t-new"}"#;
    let gap_sub = r#"{"type":"subscribe","channel":"t-new"}"#;
    client.send(Message::Text(launch_cmd.into())).await.unwrap();
    client.send(Message::Text(gap_sub.into())).await.unwrap();
    client
        .send(Message::Ping(b"sync".to_vec().into()))
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Pong(_)
    ));

    let mut backend2 = tokio_tungstenite::accept_async(sock2).await.unwrap();
    let mut received = Vec::new();
    for _ in 0..3 {
        let msg = tokio::time::timeout(Duration::from_secs(3), backend2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        received.push(msg.into_text().unwrap().to_string());
    }
    assert_eq!(
        received,
        vec![
            pre_gap_sub.to_string(),
            launch_cmd.to_string(),
            gap_sub.to_string(),
        ],
        "new upstream must receive pre-gap sub, then launchThread, then gap subscribe in order"
    );

    let _ = client.close(None).await;
    let _ = backend2.close(None).await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// F-14: Initial WebSocket upgrade rejections (401, 403, 404) must forward the upstream HTTP
/// status code, safe headers (e.g. `WWW-Authenticate`), and body instead of returning `502`.
#[tokio::test]
async fn f14_initial_ws_upgrade_preserves_upstream_http_rejection_status_and_headers() {
    for (status_line, expected_status, extra_header, body) in [
        (
            "401 Unauthorized",
            401u16,
            "WWW-Authenticate: Bearer realm=\"t3\"\r\n",
            "expired ticket",
        ),
        ("403 Forbidden", 403u16, "", "forbidden"),
        ("404 Not Found", 404u16, "", "unknown endpoint"),
    ] {
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_addr = relay_listener.local_addr().unwrap();

        let cfg = RuntimeConfig::from_config(&Config::parse_from([
            "ws-relay",
            "--listen",
            &relay_addr.to_string(),
            "--upstream",
            &format!("http://{up_addr}"),
        ]))
        .unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

        let resp_bytes = format!(
            "HTTP/1.1 {status_line}\r\n{extra_header}Content-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let up_task = tokio::spawn(async move {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 4096];
            let _ = sock.read(&mut req_buf).await.unwrap();
            sock.write_all(resp_bytes.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        });

        let err = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
            .await
            .expect_err("expected HTTP rejection");
        match err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status().as_u16(), expected_status);
                if expected_status == 401 {
                    assert_eq!(
                        resp.headers()
                            .get("www-authenticate")
                            .and_then(|v| v.to_str().ok()),
                        Some("Bearer realm=\"t3\"")
                    );
                }
                let resp_body = resp.body().as_deref().unwrap_or_default();
                assert_eq!(std::str::from_utf8(resp_body).unwrap(), body);
            }
            other => panic!("expected tungstenite::Error::Http({expected_status}), got {other:?}"),
        }

        let _ = up_task.await;
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    }
}

/// F-18: Protocol Ping/Pong idle detection closes a silent, unresponsive downstream peer after
/// `ws_ping_interval + ws_pong_timeout`, while an active peer that answers Pings stays connected.
#[tokio::test]
async fn f18_protocol_ping_pong_closes_unresponsive_peer_and_keeps_active_peer() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--ws-ping-interval-ms",
        "100",
        "--ws-pong-timeout-ms",
        "150",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        // Accept two upstream connections: one for the unresponsive client, one for the active one.
        for _ in 0..2 {
            let (sock, _) = up_listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(t) = msg {
                        let _ = ws.send(Message::Text(t)).await;
                    }
                }
            });
        }
    });

    // 1) Unresponsive client: connects and never reads (so it never sends Pong).
    let (mut silent_client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(450)).await;
    // Drain the Ping and verify the relay closed the session with 1001 ("ping timeout").
    let mut saw_close = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_secs(1), silent_client.next()).await {
            Ok(Some(Ok(Message::Ping(_)))) => {}
            Ok(Some(Ok(Message::Close(Some(cf))))) => {
                assert_eq!(cf.code, CloseCode::Away);
                saw_close = true;
                break;
            }
            Ok(None) | Ok(Some(Err(_))) => {
                saw_close = true;
                break;
            }
            other => panic!("unexpected frame on silent client: {other:?}"),
        }
    }
    assert!(
        saw_close,
        "unresponsive client should be closed on pong timeout"
    );

    // 2) Active client: polls its socket (tokio-tungstenite auto-answers Ping with Pong) past
    //    multiple ping intervals and remains open.
    let (mut active_client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(450);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(Message::Ping(p)))) =
            tokio::time::timeout(Duration::from_millis(50), active_client.next()).await
        {
            active_client.send(Message::Pong(p)).await.unwrap();
        }
    }
    active_client
        .send(Message::Text("still-alive".into()))
        .await
        .unwrap();
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(2), active_client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if msg == Message::Text("still-alive".into()) {
            break;
        }
    }

    let _ = active_client.close(None).await;
    let _ = up_task.await;
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// F-33: Transient 4xx responses (`408`, `425`, `429`) during handover reconnect must be retried
/// instead of terminating the session.
#[tokio::test]
async fn f33_handover_reconnect_retries_transient_408_425_429() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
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

    let up_task = tokio::spawn(async move {
        // Connection 0: initial WS that triggers handover via 1012.
        let (sock0, _) = up_listener.accept().await.unwrap();
        let mut ws0 = tokio_tungstenite::accept_async(sock0).await.unwrap();
        ws0.send(Message::Text("before".into())).await.unwrap();
        ws0.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart".into(),
        })))
        .await
        .unwrap();
        drop(ws0);

        // Connections 1..=3: return 408, 425, 429 on WS handshake.
        for status_line in [
            "408 Request Timeout",
            "425 Too Early",
            "429 Too Many Requests",
        ] {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await.unwrap();
            let resp =
                format!("HTTP/1.1 {status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }

        // Connection 4: succeeds and delivers "after".
        let (sock4, _) = up_listener.accept().await.unwrap();
        let mut ws4 = tokio_tungstenite::accept_async(sock4).await.unwrap();
        ws4.send(Message::Text("after".into())).await.unwrap();
        let _ = ws4.next().await;
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("before".into())
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("after".into())
    );

    let _ = client.close(None).await;
    tokio::time::timeout(Duration::from_secs(3), up_task)
        .await
        .unwrap()
        .unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// H4: During handover, an RPC batch exceeding `--max-inflight-requests` must close downstream
/// with 1008 instead of converting the tracking error to `false` and silently dropping/continuing.
#[tokio::test]
async fn h4_handover_inflight_limit_exceeded_batch_closes_with_1008() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--max-inflight-requests",
        "1",
        "--reconnect-initial-ms",
        "150",
        "--reconnect-max-ms",
        "300",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        let (sock, _) = up_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart".into(),
        })))
        .await
        .unwrap();
        drop(ws);
        // Drop listener so relay stays in handover while client sends the oversized batch.
        drop(up_listener);
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    up_task.await.unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Send a 2-request batch while max-inflight-requests=1 during handover.
    let batch =
        r#"[{"_tag":"Request","id":"r1","tag":"op.a"},{"_tag":"Request","id":"r2","tag":"op.b"}]"#;
    client.send(Message::Text(batch.into())).await.unwrap();

    let close = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("expected 1008 close frame")
        .expect("stream item")
        .expect("ws message");
    match close {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Policy),
        other => panic!("expected Close(Policy / 1008), got: {other:?}"),
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// M3: Both downstream-initiated and upstream-initiated closes must flush a clean WebSocket close
/// acknowledgement so neither initiator observes `ResetWithoutClosingHandshake`.
#[tokio::test]
async fn m3_both_close_initiators_receive_clean_close_acknowledgement() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    // Part 1: Client initiates Close(Normal).
    let up_part1 = tokio::spawn(async move {
        let (sock, _) = up_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(msg, Message::Close(Some(ref cf)) if cf.code == CloseCode::Normal),
            "upstream should receive forwarded Close(Normal), got: {msg:?}"
        );
        let _ = ws.flush().await;
        up_listener
    });

    let (mut client1, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    client1
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "client bye".into(),
        })))
        .await
        .unwrap();
    let ack1 = tokio::time::timeout(Duration::from_secs(2), client1.next())
        .await
        .expect("client1 should receive close ack")
        .expect("stream item")
        .expect("client1 must not receive ResetWithoutClosingHandshake");
    assert!(
        matches!(ack1, Message::Close(_)),
        "expected Close ack for client1, got: {ack1:?}"
    );
    let up_listener = up_part1.await.unwrap();

    // Part 2: Upstream initiates deliberate Close(Normal).
    let up_part2 = tokio::spawn(async move {
        let (sock, _) = up_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "upstream bye".into(),
        })))
        .await
        .unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("upstream should receive close ack")
            .expect("stream item")
            .expect("upstream must not receive ResetWithoutClosingHandshake");
        assert!(
            matches!(ack, Message::Close(_)),
            "expected Close ack for upstream, got: {ack:?}"
        );
    });

    let (mut client2, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let forwarded = tokio::time::timeout(Duration::from_secs(2), client2.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(forwarded, Message::Close(Some(ref cf)) if cf.code == CloseCode::Normal),
        "client2 should receive forwarded Close(Normal), got: {forwarded:?}"
    );
    up_part2.await.unwrap();

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// M4: HTTP rejection bodies must survive split TCP reads, decode chunked transfer encoding cleanly,
/// and preserve `429 Too Many Requests` when repeated initial 429s hit the reconnect deadline.
#[tokio::test]
async fn m4_ws_rejection_split_body_chunked_body_and_repeated_429() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--reconnect-initial-ms",
        "30",
        "--reconnect-max-ms",
        "60",
        "--reconnect-timeout-ms",
        "150",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        // Request 1: Split TCP read (headers first, then body after 25ms).
        {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(
                b"HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: 18\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(25)).await;
            sock.write_all(b"split-body-payload").await.unwrap();
            let _ = sock.shutdown().await;
        }

        // Request 2: Chunked Transfer-Encoding body.
        {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(
                b"HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
            )
            .await
            .unwrap();
            let _ = sock.shutdown().await;
        }

        // Request 3+: Repeated 429 Too Many Requests until reconnect_timeout expires.
        while let Ok(Ok((mut sock, _))) =
            tokio::time::timeout(Duration::from_millis(500), up_listener.accept()).await
        {
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 5\r\nContent-Length: 12\r\nConnection: close\r\n\r\nrate limited",
                )
                .await;
            let _ = sock.shutdown().await;
        }
    });

    async fn ws_upgrade_raw(addr: std::net::SocketAddr) -> (u16, String) {
        let err = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .expect_err("expected HTTP rejection");
        match err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                let status = resp.status().as_u16();
                let body = resp
                    .into_body()
                    .map(|b| String::from_utf8_lossy(&b).into_owned())
                    .unwrap_or_default();
                (status, body)
            }
            other => panic!("expected Http rejection error, got: {other:?}"),
        }
    }

    let (status1, body1) = ws_upgrade_raw(relay_addr).await;
    assert_eq!(status1, 403);
    assert_eq!(body1, "split-body-payload");

    let (status2, body2) = ws_upgrade_raw(relay_addr).await;
    assert_eq!(status2, 403);
    assert_eq!(body2, "hello world");

    let (status3, body3) = ws_upgrade_raw(relay_addr).await;
    assert_eq!(
        status3, 429,
        "repeated initial 429 must be preserved instead of turning into 502"
    );
    assert_eq!(body3, "rate limited");

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 1a: Rapid `Interrupt` followed immediately by a same-ID replacement `Request` must keep
/// the replacement tracked so an upstream drop closes downstream with 1012 instead of reconnecting.
#[tokio::test]
async fn h1_rapid_interrupt_then_same_id_request_stays_tracked_and_closes_1012() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--record-match",
        "effect-stream:streamEvents",
        "--max-inflight-requests",
        "1",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "40",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        let (sock, _) = up_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        // Receive initial Request, then Interrupt, then same-ID replacement Request.
        for expected in ["req-same", "Interrupt", "req-same"] {
            let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .expect("upstream timed out waiting for client frame")
                .expect("upstream stream ended")
                .expect("upstream ws error");
            let txt = msg.into_text().unwrap();
            assert!(
                txt.contains(expected),
                "expected frame containing {expected}, got: {txt}"
            );
        }
        // Drop upstream without replying Exit to the replacement request.
        drop(ws);
        // Keep listener alive briefly to verify relay does NOT reconnect.
        let reconnected =
            tokio::time::timeout(Duration::from_millis(200), up_listener.accept()).await;
        assert!(
            reconnected.is_err(),
            "relay must close downstream with 1012 instead of reconnecting on orphaned replacement RPC"
        );
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let req = r#"{"_tag":"Request","id":"req-same","tag":"doWork","payload":{}}"#;
    let intr = r#"{"_tag":"Interrupt","requestId":"req-same"}"#;

    // Send Request, Interrupt, and same-ID replacement Request back-to-back without waiting.
    client.feed(Message::Text(req.into())).await.unwrap();
    client.feed(Message::Text(intr.into())).await.unwrap();
    client.feed(Message::Text(req.into())).await.unwrap();
    client.flush().await.unwrap();

    let close = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("client timed out waiting for 1012 close")
        .expect("client stream ended")
        .expect("client ws error");
    match close {
        Message::Close(Some(cf)) => assert_eq!(
            cf.code,
            CloseCode::Restart,
            "expected 1012 Restart close for orphaned same-ID replacement request, got: {cf:?}"
        ),
        other => panic!("expected Close(Restart / 1012), got: {other:?}"),
    }

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 1b: Rapid `Interrupt` followed immediately by a different-ID replacement `Request` at
/// `max-inflight-requests=1` must be accepted without triggering a false 1008 Policy close.
#[tokio::test]
async fn h1_rapid_interrupt_then_different_id_request_at_limit_does_not_false_1008() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--max-inflight-requests",
        "1",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    const PAIRS: usize = 8;
    let up_task = tokio::spawn(async move {
        let (sock, _) = up_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        // Expect initial req-0, then PAIRS x (Interrupt(req-{i}), Request(req-{i+1})).
        let total = 1 + PAIRS * 2;
        for _ in 0..total {
            let msg = tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .expect("upstream timed out waiting for pipelined RPC frame")
                .expect("upstream stream ended")
                .expect("upstream ws error");
            assert!(matches!(msg, Message::Text(_)));
        }
        let exit_frame = format!(r#"{{"_tag":"Exit","requestId":"req-{PAIRS}","exit":{{}}}}"#);
        ws.send(Message::Text(exit_frame.into())).await.unwrap();
        let _ = ws.close(None).await;
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();

    client
        .feed(Message::Text(
            r#"{"_tag":"Request","id":"req-0","tag":"op","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    for i in 0..PAIRS {
        let intr = format!(r#"{{"_tag":"Interrupt","requestId":"req-{i}"}}"#);
        let next_req = format!(
            r#"{{"_tag":"Request","id":"req-{}","tag":"op","payload":{{}}}}"#,
            i + 1
        );
        client.feed(Message::Text(intr.into())).await.unwrap();
        client.feed(Message::Text(next_req.into())).await.unwrap();
    }
    client.flush().await.unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("client timed out waiting for Exit")
        .expect("client stream ended")
        .expect("client ws error");
    match reply {
        Message::Text(txt) => assert!(
            txt.contains(&format!("req-{PAIRS}")),
            "expected Exit for req-{PAIRS}, got: {txt}"
        ),
        other => panic!("expected Exit text frame (not false 1008 close), got: {other:?}"),
    }

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 2 (H3): Batched `Interrupt` JSON arrays must cancel both pre-gap recorded and buffered
/// replacement subscriptions so cancelled subscriptions never return on subsequent handovers.
#[tokio::test]
async fn h3_batched_interrupt_cancels_replacement_subscription_across_two_handovers() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--record-match",
        "effect-stream:streamEvents",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
        "--reconnect-stable-ms",
        "0",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (gap1_tx, mut gap1_rx) = tokio::sync::mpsc::channel::<()>(1);
    let (resume_up2_tx, mut resume_up2_rx) = tokio::sync::mpsc::channel::<()>(1);

    let up_task = tokio::spawn(async move {
        // Upstream 1: receive sub-1, then close with 1012 to open handover gap 1.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let first = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(first.into_text().unwrap().contains("sub-1"));
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart-1".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(1), ws.next()).await;
            drop(ws);
        }
        gap1_tx.send(()).await.unwrap();
        // Wait until client has sent buffered replacement sub-2 + batched Interrupt + marker.
        resume_up2_rx.recv().await.unwrap();

        // Upstream 2: must NOT see sub-1 or sub-2; receives marker-1, then sub-3 + batched Interrupt(sub-3), then restarts.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let m1 = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert_eq!(
                m1.as_str(),
                "marker-1",
                "sub-1 and buffered replacement sub-2 must both be cancelled by batched Interrupt"
            );
            ws.send(Message::Text("up2-ready".into())).await.unwrap();

            // Receive sub-3 and batched Interrupt([sub-3]).
            let s3 = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert!(s3.contains("sub-3"));
            let intr3 = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert!(intr3.contains("Interrupt") && intr3.contains("sub-3"));

            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart-2".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(1), ws.next()).await;
            drop(ws);
        }

        // Upstream 3 (second handover): must receive ONLY marker-2 — none of sub-1, sub-2, or sub-3!
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let m2 = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert_eq!(
                m2.as_str(),
                "marker-2",
                "cancelled subscriptions must not return on the second handover"
            );
            ws.send(Message::Text("up3-ok".into())).await.unwrap();
            let _ = ws.close(None).await;
        }
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"sub-1","tag":"streamEvents","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    gap1_rx.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // During gap 1: send replacement sub-2, then a batched Interrupt cancelling BOTH sub-1 and sub-2.
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"sub-2","tag":"streamEvents","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    client
        .send(Message::Text(
            r#"[{"_tag":"Interrupt","requestId":"sub-1"},{"_tag":"Interrupt","requestId":"sub-2"}]"#
                .into(),
        ))
        .await
        .unwrap();
    client.send(Message::Text("marker-1".into())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    resume_up2_tx.send(()).await.unwrap();

    let ready = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ready.into_text().unwrap().as_str(), "up2-ready");

    // On upstream 2: subscribe to sub-3, then cancel it with a batched Interrupt before handover 2.
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"sub-3","tag":"streamEvents","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    client
        .send(Message::Text(
            r#"[{"_tag":"Interrupt","requestId":"sub-3"}]"#.into(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    client.send(Message::Text("marker-2".into())).await.unwrap();

    let up3_ok = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(up3_ok.into_text().unwrap().as_str(), "up3-ok");

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 3 (H4): New subscriptions arriving during a handover gap must NOT consume the
/// non-subscription in-flight RPC tracking budget or trigger a false 1008 close.
#[tokio::test]
async fn h4_gap_subscriptions_do_not_consume_non_subscription_rpc_budget() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--record-match",
        "effect-stream:streamEvents",
        "--max-inflight-requests",
        "1",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (gap_tx, mut gap_rx) = tokio::sync::mpsc::channel::<()>(1);
    let (resume_tx, mut resume_rx) = tokio::sync::mpsc::channel::<()>(1);

    let up_task = tokio::spawn(async move {
        // Upstream 1: trigger restart handover immediately.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(1), ws.next()).await;
            drop(ws);
        }
        gap_tx.send(()).await.unwrap();
        resume_rx.recv().await.unwrap();

        // Upstream 2: expect all 3 gap subscriptions + 1 non-subscription RPC request.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let mut received = Vec::new();
            for _ in 0..4 {
                let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .into_text()
                    .unwrap()
                    .to_string();
                received.push(msg);
            }
            assert!(received[0].contains("sub-gap-1"));
            assert!(received[1].contains("sub-gap-2"));
            assert!(received[2].contains("sub-gap-3"));
            assert!(received[3].contains("rpc-gap-1"));
            ws.send(Message::Text(
                r#"{"_tag":"Exit","requestId":"rpc-gap-1","exit":{}}"#.into(),
            ))
            .await
            .unwrap();
            let _ = ws.close(None).await;
        }
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    gap_rx.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Send 3 gap subscriptions + 1 non-subscription RPC while max-inflight-requests=1.
    for id in ["sub-gap-1", "sub-gap-2", "sub-gap-3"] {
        let sub =
            format!(r#"{{"_tag":"Request","id":"{id}","tag":"streamEvents","payload":{{}}}}"#);
        client.send(Message::Text(sub.into())).await.unwrap();
    }
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"rpc-gap-1","tag":"doWork","payload":{}}"#.into(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    resume_tx.send(()).await.unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("client timed out waiting for Exit after gap")
        .expect("client stream ended")
        .expect("client ws error");
    match reply {
        Message::Text(txt) => assert!(txt.contains("rpc-gap-1"), "unexpected frame: {txt}"),
        other => panic!("expected Exit frame (not false 1008 close), got: {other:?}"),
    }

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 4 (M3): When upstream initiates a restart/handover close (1012), the relay must flush
/// the automatic close acknowledgement before dropping the old upstream socket so the upstream
/// observes a clean Close ack instead of `ResetWithoutClosingHandshake`.
#[tokio::test]
async fn m3_upstream_restart_close_receives_clean_close_acknowledgement() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "50",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        // Upstream 1: send Close(Restart / 1012) and assert clean Close ack (no ResetWithoutClosingHandshake).
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "rolling restart".into(),
            })))
            .await
            .unwrap();
            let ack = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .expect("upstream 1 should receive close ack")
                .expect("upstream 1 stream item")
                .expect("upstream 1 must not receive ResetWithoutClosingHandshake");
            assert!(
                matches!(ack, Message::Close(_)),
                "expected Close ack on restart close, got: {ack:?}"
            );
        }

        // Upstream 2: confirm handover still succeeded seamlessly.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            ws.send(Message::Text("after-restart".into()))
                .await
                .unwrap();
            let _ = ws.close(None).await;
        }
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(msg.into_text().unwrap().as_str(), "after-restart");

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 5a (M4): Reading a rejection response body capped at 64 KiB must stop immediately once
/// 64 KiB is collected without waiting for a delayed tail beyond 64 KiB (which would time out -> 502).
#[tokio::test]
async fn m4_rejection_body_stops_at_64kib_without_waiting_for_delayed_tail() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--ws-connect-timeout-ms",
        "250",
        "--reconnect-timeout-ms",
        "500",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        let (mut sock, _) = up_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let _ = sock.read(&mut buf).await.unwrap();
        let headers = "HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: 131072\r\nConnection: close\r\n\r\n";
        sock.write_all(headers.as_bytes()).await.unwrap();
        let first_64k = vec![b'A'; 64 * 1024];
        sock.write_all(&first_64k).await.unwrap();
        sock.flush().await.unwrap();
        // Stall far longer than ws_connect_timeout without sending the remaining 64 KiB tail.
        tokio::time::sleep(Duration::from_millis(800)).await;
    });

    // Use raw HTTP client request so tungstenite's 4 KiB error-response read buffer does not
    // truncate the forwarded 64 KiB rejection body.
    let mut client = TcpStream::connect(relay_addr).await.unwrap();
    let upgrade_req = format!(
        "GET /ws HTTP/1.1\r\nHost: {relay_addr}\r\nUpgrade: websocket\r\nConnection: Upgrade, close\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    client.write_all(upgrade_req.as_bytes()).await.unwrap();

    let mut raw_resp = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut raw_resp))
        .await
        .expect("relay must return 403 immediately after 64 KiB without waiting for delayed tail")
        .unwrap();
    let header_end = raw_resp
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("valid HTTP response headers");
    let head = std::str::from_utf8(&raw_resp[..header_end]).unwrap();
    let body = &raw_resp[header_end + 4..];
    assert!(
        head.starts_with("HTTP/1.1 403 "),
        "must return upstream 403 immediately after 64 KiB instead of timing out to 502; got: {head}"
    );
    assert_eq!(body.len(), 64 * 1024);
    assert!(body.iter().all(|&b| b == b'A'));

    up_task.abort();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 5b (M4): If an earlier initial connect attempt received HTTP 429 and the final attempt
/// times out, the relay must preserve the 429 rejection instead of overwriting it with 502.
#[tokio::test]
async fn m4_earlier_429_preserved_when_final_connect_attempt_times_out() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--reconnect-initial-ms",
        "25",
        "--reconnect-max-ms",
        "40",
        "--ws-connect-timeout-ms",
        "120",
        "--reconnect-timeout-ms",
        "220",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        // Attempt 1: return HTTP 429 Too Many Requests.
        {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 9\r\nContent-Length: 12\r\nConnection: close\r\n\r\nrate limited",
            )
            .await
            .unwrap();
            let _ = sock.shutdown().await;
        }
        // Subsequent attempts: accept TCP and hang so the final attempt times out.
        let mut held = Vec::new();
        while let Ok(Ok((mut sock, _))) =
            tokio::time::timeout(Duration::from_millis(400), up_listener.accept()).await
        {
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await;
            held.push(sock);
        }
        drop(held);
    });

    let err = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect_err("expected 429 rejection");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(
                resp.status().as_u16(),
                429,
                "earlier 429 must be preserved even when the final attempt times out"
            );
            let body = resp
                .into_body()
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_default();
            assert_eq!(body, "rate limited");
        }
        other => panic!("expected Http(429) rejection, got: {other:?}"),
    }

    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// Finding 6: A replacement upstream that negotiates a mismatched, missing, or unexpected
/// `Sec-WebSocket-Protocol` on reconnect must be rejected and NEVER resumed for application traffic.
#[tokio::test]
async fn subprotocol_mismatch_on_reconnect_is_rejected_and_never_resumed() {
    use tokio_tungstenite::tungstenite::handshake::server::{Request as WsReq, Response as WsResp};

    async fn accept_with_proto(
        sock: TcpStream,
        proto: Option<&'static str>,
    ) -> tokio_tungstenite::WebSocketStream<TcpStream> {
        tokio_tungstenite::accept_hdr_async(sock, move |_req: &WsReq, mut resp: WsResp| {
            if let Some(p) = proto {
                resp.headers_mut()
                    .insert("sec-websocket-protocol", p.parse().unwrap());
            }
            Ok(resp)
        })
        .await
        .unwrap()
    }

    // Case A: Original negotiates "t3.v1"; replacement negotiates "t3.v2" (changed).
    // Case B: Original negotiates "t3.v1"; replacement omits subprotocol (missing).
    // Case C: Original negotiates none; replacement unexpectedly sets "t3.v1".
    let cases = [
        (
            "changed",
            Some("t3.v1, t3.v2"),
            Some("t3.v1"),
            Some("t3.v2"),
        ),
        ("missing", Some("t3.v1"), Some("t3.v1"), None),
        ("unexpected", None, None, Some("t3.v1")),
    ];

    for (label, client_offer, initial_proto, replacement_proto) in cases {
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_addr = relay_listener.local_addr().unwrap();

        let cfg = RuntimeConfig::from_config(&Config::parse_from([
            "ws-relay",
            "--listen",
            &relay_addr.to_string(),
            "--upstream",
            &format!("http://{up_addr}"),
            "--reconnect-initial-ms",
            "20",
            "--reconnect-max-ms",
            "40",
        ]))
        .unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

        let up_task = tokio::spawn(async move {
            // Upstream 1: negotiate `initial_proto`, trigger handover restart.
            {
                let (sock, _) = up_listener.accept().await.unwrap();
                let mut ws = accept_with_proto(sock, initial_proto).await;
                ws.send(Message::Text("hello-initial".into()))
                    .await
                    .unwrap();
                ws.send(Message::Close(Some(CloseFrame {
                    code: CloseCode::Restart,
                    reason: "restart".into(),
                })))
                .await
                .unwrap();
                let _ = tokio::time::timeout(Duration::from_secs(1), ws.next()).await;
                drop(ws);
            }
            // Upstream 2: negotiate mismatched `replacement_proto`. Relay must close it with
            // Protocol error and NEVER send any application text/binary frames to it.
            {
                let (sock, _) = up_listener.accept().await.unwrap();
                let mut ws = accept_with_proto(sock, replacement_proto).await;
                let next = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .expect("replacement upstream timed out waiting for close");
                match next {
                    Some(Ok(Message::Close(Some(cf)))) => {
                        assert_eq!(
                            cf.code,
                            CloseCode::Protocol,
                            "case {label}: expected Protocol (1002) close on mismatched upstream, got: {cf:?}"
                        );
                    }
                    Some(Ok(Message::Text(t))) => {
                        panic!(
                            "case {label}: mismatched upstream must NOT receive app traffic, got: {t}"
                        );
                    }
                    Some(Ok(Message::Binary(_))) => {
                        panic!(
                            "case {label}: mismatched upstream must NOT receive binary app traffic"
                        );
                    }
                    _ => {}
                }
            }
        });

        let mut req = format!("ws://{relay_addr}/ws")
            .into_client_request()
            .unwrap();
        if let Some(offer) = client_offer {
            req.headers_mut()
                .insert("sec-websocket-protocol", offer.parse().unwrap());
        }
        let (mut client, resp) = tokio_tungstenite::connect_async(req).await.unwrap();
        let negotiated = resp
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok());
        assert_eq!(negotiated, initial_proto, "case {label}");

        let initial_msg = tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(initial_msg.into_text().unwrap().as_str(), "hello-initial");

        // Send a client frame during/after handover; it must NOT be delivered to mismatched upstream 2.
        let _ = client.send(Message::Text("must-not-deliver".into())).await;

        let close = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .expect("client timed out waiting for close after subprotocol mismatch")
            .expect("client stream ended")
            .expect("client ws error");
        assert!(
            matches!(close, Message::Close(Some(ref cf)) if cf.code == CloseCode::Restart),
            "case {label}: expected Close(Restart) to downstream on subprotocol mismatch, got: {close:?}"
        );

        up_task.await.unwrap();
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    }
}

/// PR #17 v3 edge case 1 (HIGH): A rapid `Interrupt` cancelling an active subscription followed
/// immediately by a non-subscription `Request` reusing that same ID must still track the
/// replacement command in `in_flight_requests` and close downstream with `1012` on upstream drop.
#[tokio::test]
async fn v3_rapid_interrupt_then_reused_id_command_closes_with_1012_on_drop() {
    for (label, send_batched) in [("separate_frames", false), ("batched_frame", true)] {
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_addr = relay_listener.local_addr().unwrap();

        let cfg = RuntimeConfig::from_config(&Config::parse_from([
            "ws-relay",
            "--listen",
            &relay_addr.to_string(),
            "--upstream",
            &format!("http://{up_addr}"),
            "--record-match",
            "effect-stream:orchestration.subscribeThread",
            "--reconnect-initial-ms",
            "20",
            "--reconnect-max-ms",
            "40",
        ]))
        .unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

        let reconnect_attempts = Arc::new(AtomicUsize::new(0));
        let reconnect_attempts_up = Arc::clone(&reconnect_attempts);
        let up_task = tokio::spawn(async move {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();

            // 1. Receive initial subscription and acknowledge it with a Chunk so it is recorded.
            let sub = ws.next().await.unwrap().unwrap();
            assert!(sub.into_text().unwrap().contains("\"sub-reuse\""));
            ws.send(Message::Text(
                r#"{"_tag":"Chunk","requestId":"sub-reuse","values":[{"sequence":1}]}"#.into(),
            ))
            .await
            .unwrap();

            // 2. Receive Interrupt + replacement non-subscription Request reusing "sub-reuse".
            if send_batched {
                let batch = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let txt = batch.into_text().unwrap();
                assert!(txt.contains("\"Interrupt\"") && txt.contains("dispatchCommand"));
            } else {
                let f1 = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(f1.into_text().unwrap().contains("\"Interrupt\""));
                let f2 = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(f2.into_text().unwrap().contains("dispatchCommand"));
            }

            // 3. Drop upstream without sending Exit for the replacement command.
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_millis(500), ws.next()).await;
            drop(ws);

            // Ensure no second upstream connection is attempted.
            if tokio::time::timeout(Duration::from_millis(250), up_listener.accept())
                .await
                .is_ok()
            {
                reconnect_attempts_up.fetch_add(1, Ordering::SeqCst);
            }
        });

        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
            .await
            .unwrap();

        client
            .send(Message::Text(
                r#"{"_tag":"Request","id":"sub-reuse","tag":"orchestration.subscribeThread","payload":{"threadId":"t1"}}"#
                    .into(),
            ))
            .await
            .unwrap();

        // Wait for Chunk so subscription is confirmed and recorded.
        let chunk = tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(chunk.into_text().unwrap().contains("\"Chunk\""));

        // Rapidly send Interrupt + replacement non-subscription command reusing "sub-reuse".
        if send_batched {
            client
                .send(Message::Text(
                    r#"[{"_tag":"Interrupt","requestId":"sub-reuse"},{"_tag":"Request","id":"sub-reuse","tag":"orchestration.dispatchCommand","payload":{}}]"#
                        .into(),
                ))
                .await
                .unwrap();
        } else {
            client
                .send(Message::Text(
                    r#"{"_tag":"Interrupt","requestId":"sub-reuse"}"#.into(),
                ))
                .await
                .unwrap();
            client
                .send(Message::Text(
                    r#"{"_tag":"Request","id":"sub-reuse","tag":"orchestration.dispatchCommand","payload":{}}"#
                        .into(),
                ))
                .await
                .unwrap();
        }

        // Downstream must be closed with 1012 (Restart) due to orphaned command.
        let close = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .expect("client timed out waiting for 1012 close")
            .expect("client stream ended")
            .expect("client ws error");
        assert!(
            matches!(close, Message::Close(Some(ref cf)) if cf.code == CloseCode::Restart),
            "case {label}: expected Close(1012) for orphaned reused-id command, got: {close:?}"
        );

        up_task.await.unwrap();
        assert_eq!(
            reconnect_attempts.load(Ordering::SeqCst),
            0,
            "case {label}: relay must not reconnect when reused-id command is orphaned"
        );
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
    }
}

/// PR #17 v3 edge case 2 (HIGH — H3): An oversized (>256 KiB) mixed JSON batch containing an
/// `Interrupt` cancelling an active subscription must still unrecord that subscription so it
/// does NOT return on subsequent handovers.
#[tokio::test]
async fn v3_oversized_mixed_batch_cancels_recorded_subscription() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    // Default max_recorded_bytes is 256 KiB (262_144 bytes).
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--record-match",
        "effect-stream:orchestration.subscribeThread",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-max-ms",
        "40",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let up_task = tokio::spawn(async move {
        // Upstream 1: accept two subscriptions, then an oversized mixed batch interrupting sub-1,
        // send Exit for the large command, and trigger handover 1.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let s1 = ws.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(s1.contains("\"sub-1\""));
            let s2 = ws.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(s2.contains("\"sub-2\""));
            ws.send(Message::Text("subs-ok".into())).await.unwrap();

            let big = tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert!(big.len() > 262_144, "batch must exceed 256 KiB");
            assert!(big.contains("\"Interrupt\"") && big.contains("\"sub-1\""));

            ws.send(Message::Text(
                r#"{"_tag":"Exit","requestId":"big-cmd","exit":{"_tag":"Success","value":null}}"#
                    .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "handover-1".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_millis(500), ws.next()).await;
            drop(ws);
        }

        // Upstream 2 (handover 1): must replay ONLY sub-2, then trigger handover 2.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let replayed = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert!(
                replayed.contains("\"sub-2\""),
                "handover 1 must replay sub-2, got: {replayed}"
            );
            assert!(
                !replayed.contains("\"sub-1\""),
                "handover 1 must NOT replay cancelled sub-1, got: {replayed}"
            );
            // Send a sentinel so client knows handover 1 completed, then trigger handover 2.
            ws.send(Message::Text("handover-1-ok".into()))
                .await
                .unwrap();
            let ack = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert_eq!(ack.as_str(), "client-ready-for-h2");
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "handover-2".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_millis(500), ws.next()).await;
            drop(ws);
        }

        // Upstream 3 (handover 2): must STILL replay ONLY sub-2 (sub-1 must not return).
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let replayed = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert!(
                replayed.contains("\"sub-2\""),
                "handover 2 must replay sub-2, got: {replayed}"
            );
            assert!(
                !replayed.contains("\"sub-1\""),
                "handover 2 must NOT replay cancelled sub-1, got: {replayed}"
            );
            ws.send(Message::Text("handover-2-ok".into()))
                .await
                .unwrap();
            let _ = ws.close(None).await;
        }
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();

    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"sub-1","tag":"orchestration.subscribeThread","payload":{"threadId":"t1"}}"#
                .into(),
        ))
        .await
        .unwrap();
    client
        .send(Message::Text(
            r#"{"_tag":"Request","id":"sub-2","tag":"orchestration.subscribeThread","payload":{"threadId":"t2"}}"#
                .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        client
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap()
            .as_str(),
        "subs-ok"
    );

    // Build an oversized (>256 KiB) mixed batch interrupting sub-1 alongside a large command.
    let blob = "X".repeat(265_000);
    let oversized_batch = format!(
        r#"[{{"_tag":"Interrupt","requestId":"sub-1"}},{{"_tag":"Request","id":"big-cmd","tag":"orchestration.dispatchCommand","payload":{{"blob":"{blob}"}}}}]"#
    );
    assert!(oversized_batch.len() > 262_144);
    client
        .send(Message::Text(oversized_batch.into()))
        .await
        .unwrap();

    let exit_msg = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert!(exit_msg.contains("\"Exit\"") && exit_msg.contains("\"big-cmd\""));

    let h1 = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(h1.as_str(), "handover-1-ok");

    client
        .send(Message::Text("client-ready-for-h2".into()))
        .await
        .unwrap();

    let h2 = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(h2.as_str(), "handover-2-ok");

    let _ = client.close(None).await;
    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// PR #17 v3 edge case 3 (MEDIUM — H4): Two subscriptions batched in one JSON array `[sub1, sub2]`
/// during a handover gap with `--max-inflight-requests 1` must NOT trigger `1008` and must replay
/// cleanly to the new upstream.
#[tokio::test]
async fn v3_batched_gap_subscriptions_do_not_trigger_1008_with_max_inflight_1() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--record-match",
        "effect-stream:orchestration.subscribeThread",
        "--max-inflight-requests",
        "1",
        "--reconnect-initial-ms",
        "80",
        "--reconnect-max-ms",
        "120",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    let (gap_started_tx, gap_started_rx) = tokio::sync::oneshot::channel::<()>();
    let (allow_up2_tx, allow_up2_rx) = tokio::sync::oneshot::channel::<()>();

    let up_task = tokio::spawn(async move {
        // Upstream 1: greet then close with Restart to open a deterministic handover gap.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            ws.send(Message::Text("up1-ready".into())).await.unwrap();
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: "restart".into(),
            })))
            .await
            .unwrap();
            let _ = tokio::time::timeout(Duration::from_millis(500), ws.next()).await;
            drop(ws);
            let _ = gap_started_tx.send(());
        }

        // Wait until client has sent the batched subscriptions during the gap.
        allow_up2_rx.await.unwrap();

        // Upstream 2: must receive the batched `[sub1, sub2]` frame cleanly.
        {
            let (sock, _) = up_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let batch = tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            assert!(
                batch.contains("\"sub-a\"") && batch.contains("\"sub-b\""),
                "expected batched [sub-a, sub-b] replayed on upstream 2, got: {batch}"
            );
            ws.send(Message::Text("batch-replayed-ok".into()))
                .await
                .unwrap();
            let _ = ws.close(None).await;
        }
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    assert_eq!(
        client
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap()
            .as_str(),
        "up1-ready"
    );

    gap_started_rx.await.unwrap();
    // Send two subscriptions in one JSON array during the handover gap.
    client
        .send(Message::Text(
            r#"[{"_tag":"Request","id":"sub-a","tag":"orchestration.subscribeThread","payload":{"threadId":"t1"}},{"_tag":"Request","id":"sub-b","tag":"orchestration.subscribeThread","payload":{"threadId":"t2"}}]"#
                .into(),
        ))
        .await
        .unwrap();
    // Give the relay a moment to process the gap frame before upstream 2 accepts.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let _ = allow_up2_tx.send(());

    let msg = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("client timed out waiting for upstream 2 response")
        .expect("client stream ended")
        .expect("client ws error");
    assert_eq!(
        msg.into_text()
            .expect("expected text, not 1008 close")
            .as_str(),
        "batch-replayed-ok"
    );

    let _ = client.close(None).await;
    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}

/// PR #17 v3 edge case 4 (MEDIUM — M3): Under concurrent client traffic during consecutive
/// upstream-initiated handovers, every upstream must receive a clean WebSocket Close frame
/// acknowledgement and NEVER `ResetWithoutClosingHandshake`.
#[tokio::test]
async fn v3_concurrent_client_traffic_handovers_always_flush_close_ack() {
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &relay_addr.to_string(),
        "--upstream",
        &format!("http://{up_addr}"),
        "--reconnect-initial-ms",
        "10",
        "--reconnect-max-ms",
        "20",
    ]))
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve(cfg, relay_listener, shutdown_rx));

    const HANDOVERS: usize = 12;
    let (stop_blast_tx, stop_blast_rx) = watch::channel(false);

    let up_task = tokio::spawn(async move {
        for round in 0..HANDOVERS {
            let (sock, _) = tokio::time::timeout(Duration::from_secs(5), up_listener.accept())
                .await
                .unwrap_or_else(|_| panic!("round {round}: timed out waiting for relay connect"))
                .unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            // Let a few client frames arrive so UpstreamWriter is actively busy writing data.
            let _ = tokio::time::timeout(Duration::from_millis(50), ws.next()).await;

            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                reason: format!("restart-{round}").into(),
            })))
            .await
            .unwrap();

            // Drain any in-flight client frames until we receive the peer Close ack.
            let mut saw_clean_close = false;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while tokio::time::Instant::now() < deadline {
                match tokio::time::timeout_at(deadline, ws.next()).await {
                    Ok(Some(Ok(Message::Close(_)))) => {
                        saw_clean_close = true;
                        break;
                    }
                    Ok(Some(Ok(_))) => continue,
                    Ok(Some(Err(err))) => {
                        panic!(
                            "round {round}: upstream expected clean Close ack, got ws error: {err}"
                        );
                    }
                    Ok(None) => {
                        panic!("round {round}: upstream hit EOF without receiving Close ack");
                    }
                    Err(_) => break,
                }
            }
            assert!(
                saw_clean_close,
                "round {round}: timed out waiting for clean Close ack from relay"
            );
            drop(ws);
        }

        // Final upstream after all handovers confirms the relay session is still healthy.
        let (sock, _) = tokio::time::timeout(Duration::from_secs(5), up_listener.accept())
            .await
            .expect("timed out waiting for final upstream")
            .unwrap();
        let ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        let (mut up_sink, mut up_stream) = ws.split();
        up_sink
            .send(Message::Text("all-handovers-clean".into()))
            .await
            .unwrap();
        // Drain any buffered burst frames from replay_and_flush until the client closes.
        while let Ok(Some(Ok(msg))) =
            tokio::time::timeout(Duration::from_secs(3), up_stream.next()).await
        {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
        let _ = up_sink.close().await;
    });

    let (client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let (mut c_sink, mut c_stream) = client_ws.split();

    // Continuously blast non-RPC text frames from client while the 12 handovers occur.
    let blast_task = tokio::spawn(async move {
        let mut seq = 0u64;
        while !*stop_blast_rx.borrow() {
            if c_sink
                .send(Message::Text(format!("burst-{seq}").into()))
                .await
                .is_err()
            {
                break;
            }
            seq += 1;
            if seq.is_multiple_of(8) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        c_sink
    });

    let final_msg = tokio::time::timeout(Duration::from_secs(15), c_stream.next())
        .await
        .expect("timed out waiting for final message after 12 handovers")
        .expect("client stream ended prematurely")
        .expect("client ws error");
    assert_eq!(
        final_msg.into_text().unwrap().as_str(),
        "all-handovers-clean"
    );

    let _ = stop_blast_tx.send(true);
    let mut c_sink = blast_task.await.unwrap();
    let _ = c_sink.close().await;
    up_task.await.unwrap();
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), relay_task).await;
}
