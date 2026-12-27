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
