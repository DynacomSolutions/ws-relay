use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use http::header::{CONTENT_TYPE, HOST};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, oneshot, watch};

use ws_relay::config::{Config, RuntimeConfig};
use ws_relay::{serve, serve_with_health_listener};

async fn start_relay(
    upstream_addr: SocketAddr,
    extra_args: &[&str],
) -> (
    SocketAddr,
    watch::Sender<bool>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = listener.local_addr().unwrap();
    let upstream_url = format!("http://{upstream_addr}");
    let listen_str = relay_addr.to_string();

    let mut args = vec![
        "ws-relay",
        "--listen",
        &listen_str,
        "--upstream",
        &upstream_url,
    ];
    args.extend_from_slice(extra_args);

    let cfg = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(serve(cfg, listener, shutdown_rx));
    (relay_addr, shutdown_tx, task)
}

async fn send_raw_and_read_status(addr: SocketAddr, raw_req: &[u8]) -> (String, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.expect("connect relay");
    stream.write_all(raw_req).await.expect("write raw request");
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buf))
        .await
        .expect("timed out reading raw HTTP response");
    let text = String::from_utf8_lossy(&buf);
    let status_line = text.lines().next().unwrap_or_default().to_string();
    (status_line, buf)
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

#[tokio::test]
async fn slow_and_unfinished_http_headers_time_out_and_close() {
    let dummy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = dummy_listener.local_addr().unwrap();
    drop(dummy_listener);

    let (relay_addr, shutdown_tx, relay_task) = start_relay(
        upstream_addr,
        &[
            "--http-header-read-timeout-ms",
            "200",
            "--http-max-buf-bytes",
            "8192",
        ],
    )
    .await;

    // 1. Partial/unfinished HTTP headers must time out and close the socket.
    let mut partial = TcpStream::connect(relay_addr).await.unwrap();
    partial
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nX-Slow: ")
        .await
        .unwrap();
    let start = Instant::now();
    let mut buf = [0u8; 256];
    let read_res = tokio::time::timeout(Duration::from_secs(2), partial.read(&mut buf))
        .await
        .expect("partial header connection did not close within timeout");
    assert!(
        matches!(read_res, Ok(0) | Err(_)),
        "expected EOF or closed socket after header timeout, got {read_res:?}"
    );
    assert!(
        start.elapsed() >= Duration::from_millis(120),
        "closed too early before header timeout: {:?}",
        start.elapsed()
    );

    // 2. Silent connection that sends 0 bytes must also time out and close.
    let mut silent = TcpStream::connect(relay_addr).await.unwrap();
    let read_res = tokio::time::timeout(Duration::from_secs(2), silent.read(&mut buf))
        .await
        .expect("silent connection did not close within timeout");
    assert!(
        matches!(read_res, Ok(0) | Err(_)),
        "expected silent connection to close on header timeout, got {read_res:?}"
    );

    // 3. Oversized unfinished headers (> 8192 bytes) are rejected/closed immediately.
    let mut huge = TcpStream::connect(relay_addr).await.unwrap();
    let huge_header = format!(
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\nX-Big: {}",
        "a".repeat(16_384)
    );
    let _ = huge.write_all(huge_header.as_bytes()).await;
    let mut resp_buf = Vec::new();
    let read_res = tokio::time::timeout(Duration::from_secs(2), huge.read_to_end(&mut resp_buf))
        .await
        .expect("oversized header connection did not close promptly");
    if let Ok(n) = read_res
        && n > 0
    {
        let resp_text = String::from_utf8_lossy(&resp_buf);
        assert!(
            resp_text.starts_with("HTTP/1.1 431"),
            "expected 431 or immediate close for oversized headers, got: {resp_text}"
        );
    }

    // 4. Relay remains healthy for valid requests.
    let (status, body) = http_get(relay_addr, "/healthz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "ok\n");

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay shutdown timeout")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn connection_cap_enforces_limit_and_recovers_when_slots_free() {
    let dummy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = dummy_listener.local_addr().unwrap();
    drop(dummy_listener);

    let (relay_addr, shutdown_tx, relay_task) = start_relay(
        upstream_addr,
        &[
            "--max-connections",
            "3",
            "--http-header-read-timeout-ms",
            "5000",
        ],
    )
    .await;

    // Hold 3 active HTTP/1.1 keep-alive connections so all 3 permits are deterministically acquired.
    let mut held_senders = Vec::new();
    let mut held_conns = Vec::new();
    for _ in 0..3 {
        let stream = TcpStream::connect(relay_addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method(Method::GET)
            .uri("/healthz")
            .header(HOST, relay_addr.to_string())
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await.unwrap();
        held_senders.push(sender);
        held_conns.push(conn_task);
    }

    // While all 3 slots are occupied:
    // - `/healthz` must still succeed (200 OK) via the dedicated overflow probe pool.
    // - `/readyz` and regular paths must return 503 Service Unavailable and close promptly.
    for _ in 0..5 {
        let (status, body) = http_get(relay_addr, "/healthz").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "ok\n");

        let (ready_line, _) = send_raw_and_read_status(
            relay_addr,
            b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            ready_line.starts_with("HTTP/1.1 503"),
            "expected 503 on /readyz at connection cap, got: {ready_line}"
        );

        let (app_line, _) = send_raw_and_read_status(
            relay_addr,
            b"GET /api/test HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            app_line.starts_with("HTTP/1.1 503"),
            "expected 503 on regular path at connection cap, got: {app_line}"
        );
    }

    // Free one keep-alive connection and confirm a new client succeeds on `/readyz`.
    drop(held_senders.pop());
    if let Some(task) = held_conns.pop() {
        let _ = tokio::time::timeout(Duration::from_secs(1), task).await;
    }

    let mut recovered = false;
    for _ in 0..20 {
        if let Ok(stream) = TcpStream::connect(relay_addr).await
            && let Ok((mut sender, conn)) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
        {
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let req = Request::builder()
                .method(Method::GET)
                .uri("/readyz")
                .header(HOST, relay_addr.to_string())
                .body(Full::new(Bytes::new()))
                .unwrap();
            if let Ok(resp) = sender.send_request(req).await
                && resp.status() == StatusCode::OK
            {
                recovered = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(recovered, "relay did not recover /readyz after slot freed");

    drop(held_senders);
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay shutdown timeout")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn slow_retry_body_times_out_and_global_budget_bounds_concurrent_buffers() {
    // Mock upstream:
    // - `/slow`: notifies test when full body arrives, then waits for release gate before returning 200.
    // - `/echo`: immediately echoes the received body length as 200 OK.
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();

    let (slow_arrived_tx, slow_arrived_rx) = oneshot::channel::<usize>();
    let slow_arrived_tx = Arc::new(tokio::sync::Mutex::new(Some(slow_arrived_tx)));
    let slow_release = Arc::new(Notify::new());
    let (up_shutdown_tx, mut up_shutdown_rx) = watch::channel(false);

    let up_arrived = Arc::clone(&slow_arrived_tx);
    let up_release = Arc::clone(&slow_release);
    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = up_shutdown_rx.changed() => {
                    if *up_shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let arrived = Arc::clone(&up_arrived);
                    let release = Arc::clone(&up_release);
                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                            let arrived = Arc::clone(&arrived);
                            let release = Arc::clone(&release);
                            async move {
                                let path = req.uri().path().to_string();
                                let body_bytes = req
                                    .into_body()
                                    .collect()
                                    .await
                                    .map(|c| c.to_bytes())
                                    .unwrap_or_default();
                                if path == "/slow" {
                                    if let Some(tx) = arrived.lock().await.take() {
                                        let _ = tx.send(body_bytes.len());
                                    }
                                    release.notified().await;
                                }
                                Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from(format!(
                                            "len={}",
                                            body_bytes.len()
                                        ))))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            }
        }
    });

    let (relay_addr, shutdown_tx, relay_task) = start_relay(
        upstream_addr,
        &[
            "--http-body-read-timeout-ms",
            "250",
            "--max-http-retry-body-bytes",
            "65536",
            "--max-total-http-retry-body-bytes",
            "4096",
        ],
    )
    .await;

    // 1. Slow/unfinished retry body must time out with 408 and release its reserved budget.
    let mut slow_body_client = TcpStream::connect(relay_addr).await.unwrap();
    let partial_req = format!(
        "GET /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2048\r\n\r\n{}",
        "x".repeat(1024)
    );
    slow_body_client
        .write_all(partial_req.as_bytes())
        .await
        .unwrap();
    let mut raw_resp = Vec::new();
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        slow_body_client.read_to_end(&mut raw_resp),
    )
    .await
    .expect("slow body request did not time out");
    let resp_text = String::from_utf8_lossy(&raw_resp);
    assert!(
        resp_text.starts_with("HTTP/1.1 408"),
        "expected 408 Request Timeout for slow retry body, got: {resp_text}"
    );

    // 2. Confirm the 1024 bytes from the timed-out request were released (3500 + 1024 > 4096).
    let full_3500 = format!(
        "GET /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 3500\r\n\r\n{}",
        "a".repeat(3500)
    );
    let (status_line, buf) = send_raw_and_read_status(relay_addr, full_3500.as_bytes()).await;
    assert!(
        status_line.starts_with("HTTP/1.1 200"),
        "expected 200 after timed-out budget release, got: {status_line}"
    );
    assert!(
        String::from_utf8_lossy(&buf).ends_with("len=3500"),
        "unexpected body: {}",
        String::from_utf8_lossy(&buf)
    );

    // 3. Hold 3000 bytes in-flight in `/slow` (leaving 1096 bytes in the 4096-byte global budget).
    let inflight_handle = tokio::spawn(async move {
        let req_bytes = format!(
            "GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 3000\r\n\r\n{}",
            "b".repeat(3000)
        );
        send_raw_and_read_status(relay_addr, req_bytes.as_bytes()).await
    });
    let arrived_len = tokio::time::timeout(Duration::from_secs(2), slow_arrived_rx)
        .await
        .expect("slow request never reached upstream")
        .unwrap();
    assert_eq!(arrived_len, 3000);

    // 3a. Concurrent Content-Length request exceeding remaining global budget (2000 > 1096) gets 503.
    let over_budget_cl = format!(
        "GET /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 2000\r\n\r\n{}",
        "c".repeat(2000)
    );
    let (status_line, _) = send_raw_and_read_status(relay_addr, over_budget_cl.as_bytes()).await;
    assert!(
        status_line.starts_with("HTTP/1.1 503"),
        "expected 503 when global retry body budget exceeded (Content-Length), got: {status_line}"
    );

    // 3b. Concurrent chunked request exceeding remaining global budget gets 503 without leaking bytes.
    let chunk_payload = "d".repeat(2000);
    let over_budget_chunked = format!(
        "GET /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        chunk_payload.len(),
        chunk_payload
    );
    let (status_line, _) =
        send_raw_and_read_status(relay_addr, over_budget_chunked.as_bytes()).await;
    assert!(
        status_line.starts_with("HTTP/1.1 503"),
        "expected 503 when global retry body budget exceeded (chunked), got: {status_line}"
    );

    // 3c. Bodyless GET requests still succeed while retry-body budget is saturated.
    let (status, body) = http_get(relay_addr, "/echo").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "len=0");

    // 4. Release the in-flight request; once completed, global budget returns to full capacity.
    slow_release.notify_one();
    let (slow_status, slow_buf) = tokio::time::timeout(Duration::from_secs(2), inflight_handle)
        .await
        .expect("in-flight slow request did not finish")
        .unwrap();
    assert!(slow_status.starts_with("HTTP/1.1 200"));
    assert!(String::from_utf8_lossy(&slow_buf).ends_with("len=3000"));

    // Subsequent 3500-byte request now fits again.
    let (status_line, _) = send_raw_and_read_status(relay_addr, full_3500.as_bytes()).await;
    assert!(
        status_line.starts_with("HTTP/1.1 200"),
        "expected 200 after global budget freed, got: {status_line}"
    );

    let _ = shutdown_tx.send(true);
    let _ = up_shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = upstream_task.await;
}

#[tokio::test]
async fn sigterm_drain_drops_listener_and_aborts_active_sse_stream_at_deadline() {
    // Mock upstream serving an endless SSE stream on `/events`.
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let (up_shutdown_tx, mut up_shutdown_rx) = watch::channel(false);

    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = up_shutdown_rx.changed() => {
                    if *up_shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    tokio::spawn(async move {
                        let service = service_fn(move |_req: Request<hyper::body::Incoming>| async move {
                            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::convert::Infallible>>(4);
                            tokio::spawn(async move {
                                let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"data: hello\n\n")))).await;
                                // Keep the SSE stream open forever unless the client disconnects.
                                tx.closed().await;
                            });
                            let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                                rx.recv().await.map(|item| (item, rx))
                            });
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .body(StreamBody::new(stream))
                                    .unwrap(),
                            )
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            }
        }
    });

    let (relay_addr, shutdown_tx, relay_task) =
        start_relay(upstream_addr, &["--shutdown-drain-timeout-ms", "350"]).await;

    // Open an active SSE stream through the relay and verify the first event arrives.
    let sse_stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sse_sender, sse_conn) =
        hyper::client::conn::http1::handshake(TokioIo::new(sse_stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = sse_conn.await;
    });
    let sse_req = Request::builder()
        .method(Method::GET)
        .uri("/events")
        .header(HOST, relay_addr.to_string())
        .body(Full::new(Bytes::new()))
        .unwrap();
    let sse_resp = sse_sender.send_request(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_body = sse_resp.into_body();
    let first_frame = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
        .await
        .expect("SSE first frame timeout")
        .expect("SSE stream ended prematurely")
        .expect("SSE frame error");
    assert_eq!(
        first_frame.into_data().unwrap(),
        Bytes::from_static(b"data: hello\n\n")
    );

    // Signal SIGTERM drain while the SSE stream is open.
    let shutdown_started = Instant::now();
    let _ = shutdown_tx.send(true);

    // Listener must be dropped immediately so new TCP connections get ECONNREFUSED rather than
    // hanging in a dead kernel backlog.
    let mut refused = false;
    for _ in 0..20 {
        match TcpStream::connect(relay_addr).await {
            Err(err) if err.kind() == ErrorKind::ConnectionRefused => {
                refused = true;
                break;
            }
            Ok(_) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(_) => {
                refused = true;
                break;
            }
        }
    }
    assert!(
        refused,
        "listening socket stayed open after SIGTERM instead of refusing new connections"
    );
    assert!(
        shutdown_started.elapsed() < Duration::from_millis(250),
        "listener took too long to close: {:?}",
        shutdown_started.elapsed()
    );

    // Server must abort the endless SSE stream at the drain deadline (350ms) and exit cleanly.
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay hung past shutdown drain deadline with active SSE stream")
        .unwrap()
        .unwrap();
    let elapsed = shutdown_started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(280) && elapsed < Duration::from_secs(2),
        "unexpected drain duration with active SSE stream: {elapsed:?}"
    );

    // The SSE client must observe stream termination promptly after abort.
    let next_frame = tokio::time::timeout(Duration::from_secs(1), sse_body.frame())
        .await
        .expect("SSE client hung after relay drain abort");
    assert!(
        matches!(next_frame, None | Some(Err(_))),
        "expected SSE stream to terminate after drain abort, got {next_frame:?}"
    );

    let _ = up_shutdown_tx.send(true);
    let _ = upstream_task.await;
}

#[tokio::test]
async fn sigterm_drain_lets_inflight_http_request_complete_before_deadline() {
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let (arrived_tx, arrived_rx) = oneshot::channel::<()>();
    let arrived_tx = Arc::new(tokio::sync::Mutex::new(Some(arrived_tx)));
    let release = Arc::new(Notify::new());
    let (up_shutdown_tx, mut up_shutdown_rx) = watch::channel(false);

    let up_arrived = Arc::clone(&arrived_tx);
    let up_release = Arc::clone(&release);
    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = up_shutdown_rx.changed() => {
                    if *up_shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let arrived = Arc::clone(&up_arrived);
                    let release = Arc::clone(&up_release);
                    tokio::spawn(async move {
                        let service = service_fn(move |_req: Request<hyper::body::Incoming>| {
                            let arrived = Arc::clone(&arrived);
                            let release = Arc::clone(&release);
                            async move {
                                if let Some(tx) = arrived.lock().await.take() {
                                    let _ = tx.send(());
                                }
                                release.notified().await;
                                Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from_static(b"finished\n")))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            }
        }
    });

    let (relay_addr, shutdown_tx, relay_task) =
        start_relay(upstream_addr, &["--shutdown-drain-timeout-ms", "3000"]).await;

    let inflight = tokio::spawn(async move { http_get(relay_addr, "/work").await });
    tokio::time::timeout(Duration::from_secs(2), arrived_rx)
        .await
        .expect("in-flight request never arrived at upstream")
        .unwrap();

    // Trigger SIGTERM while `/work` is in flight, then let upstream reply 100ms later.
    let shutdown_started = Instant::now();
    let _ = shutdown_tx.send(true);
    tokio::time::sleep(Duration::from_millis(100)).await;
    release.notify_one();

    let (status, body) = tokio::time::timeout(Duration::from_secs(2), inflight)
        .await
        .expect("in-flight request did not finish during drain")
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "finished\n");

    // Relay must exit cleanly right after the in-flight request finishes, well before the 3000ms cap.
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay did not exit after in-flight request finished")
        .unwrap()
        .unwrap();
    assert!(
        shutdown_started.elapsed() < Duration::from_millis(1500),
        "relay waited for full drain deadline instead of exiting cleanly: {:?}",
        shutdown_started.elapsed()
    );

    let _ = up_shutdown_tx.send(true);
    let _ = upstream_task.await;
}

#[tokio::test]
async fn websocket_connections_hold_and_release_permits_while_healthz_stays_up() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{accept_async, connect_async};

    // Mock upstream WebSocket echo server.
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let (up_shutdown_tx, mut up_shutdown_rx) = watch::channel(false);

    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = up_shutdown_rx.changed() => {
                    if *up_shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    tokio::spawn(async move {
                        if let Ok(mut ws) = accept_async(stream).await {
                            while let Some(Ok(msg)) = ws.next().await {
                                if msg.is_close() {
                                    break;
                                }
                                let _ = ws.send(msg).await;
                            }
                        }
                    });
                }
            }
        }
    });

    let (relay_addr, shutdown_tx, relay_task) = start_relay(
        upstream_addr,
        &[
            "--max-connections",
            "2",
            "--http-header-read-timeout-ms",
            "300",
        ],
    )
    .await;

    let ws_url = format!("ws://{relay_addr}/ws");
    let (mut ws1, resp1) = connect_async(&ws_url).await.expect("first ws connect");
    assert_eq!(resp1.status(), StatusCode::SWITCHING_PROTOCOLS);
    let (mut ws2, resp2) = connect_async(&ws_url).await.expect("second ws connect");
    assert_eq!(resp2.status(), StatusCode::SWITCHING_PROTOCOLS);

    // Wait past http-header-read-timeout-ms to ensure upgraded WebSockets remain alive and keep
    // holding their connection permits.
    tokio::time::sleep(Duration::from_millis(450)).await;

    // At 100% WebSocket saturation:
    // - A 3rd WebSocket upgrade is rejected with 503.
    // - `/healthz` still returns 200 OK.
    // - `/readyz` returns 503 Service Unavailable.
    let third = connect_async(&ws_url).await;
    assert!(
        third.is_err(),
        "expected 3rd WebSocket connection to be rejected at max_connections=2"
    );

    let (health_status, health_body) = http_get(relay_addr, "/healthz").await;
    assert_eq!(health_status, StatusCode::OK);
    assert_eq!(health_body, "ok\n");

    let (ready_line, _) = send_raw_and_read_status(
        relay_addr,
        b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        ready_line.starts_with("HTTP/1.1 503"),
        "expected 503 on /readyz at WS saturation, got: {ready_line}"
    );

    // Close one WebSocket and verify its permit is released.
    let _ = ws1.close(None).await;
    drop(ws1);

    let mut ready_recovered = false;
    for _ in 0..20 {
        let (ready_line, _) = send_raw_and_read_status(
            relay_addr,
            b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        if ready_line.starts_with("HTTP/1.1 200") {
            ready_recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        ready_recovered,
        "/readyz did not recover after WebSocket permit was released"
    );

    let mut ws3_opt = None;
    for _ in 0..20 {
        if let Ok((ws, resp)) = connect_async(&ws_url).await {
            assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
            ws3_opt = Some(ws);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let mut ws3 = ws3_opt.expect("ws reconnect after permit release");

    let _ = ws2.close(None).await;
    let _ = ws3.close(None).await;
    drop(ws2);
    drop(ws3);

    let _ = shutdown_tx.send(true);
    let _ = up_shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = upstream_task.await;
}

#[test]
fn max_connections_above_semaphore_limit_is_rejected() {
    let base = ["ws-relay", "--upstream", "http://127.0.0.1:3773"];

    let too_large = (tokio::sync::Semaphore::MAX_PERMITS + 1).to_string();
    let err = RuntimeConfig::from_config(&Config::parse_from(
        base.into_iter().chain(["--max-connections", &too_large]),
    ))
    .expect_err("expected --max-connections above Semaphore::MAX_PERMITS to fail");
    assert!(
        err.contains("--max-connections"),
        "unexpected error message: {err}"
    );

    let max_usize = usize::MAX.to_string();
    assert!(
        RuntimeConfig::from_config(&Config::parse_from(
            base.into_iter().chain(["--max-connections", &max_usize]),
        ))
        .is_err()
    );

    let exact_max = tokio::sync::Semaphore::MAX_PERMITS.to_string();
    let ok = RuntimeConfig::from_config(&Config::parse_from(
        base.into_iter().chain(["--max-connections", &exact_max]),
    ))
    .expect("expected exact Semaphore::MAX_PERMITS to be accepted");
    assert_eq!(ok.max_connections, tokio::sync::Semaphore::MAX_PERMITS);
}

#[tokio::test]
async fn dedicated_health_listener_serves_healthz_when_main_and_overflow_are_saturated_by_silent_sockets()
 {
    let dummy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = dummy_listener.local_addr().unwrap();
    drop(dummy_listener);

    let main_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = main_listener.local_addr().unwrap();
    let health_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health_addr = health_listener.local_addr().unwrap();

    let listen_str = relay_addr.to_string();
    let health_str = health_addr.to_string();
    let upstream_url = format!("http://{upstream_addr}");
    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &listen_str,
        "--health-listen",
        &health_str,
        "--upstream",
        &upstream_url,
        "--max-connections",
        "3",
        "--http-header-read-timeout-ms",
        "5000",
    ]))
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let relay_task = tokio::spawn(serve_with_health_listener(
        cfg,
        main_listener,
        Some(health_listener),
        shutdown_rx,
    ));

    // Open 24 silent TCP sockets on the main listener to exhaust all 3 main permits AND all 8
    // overflow probe permits (plus extras that get dropped).
    let mut silent_sockets = Vec::new();
    for _ in 0..24 {
        if let Ok(sock) = TcpStream::connect(relay_addr).await {
            silent_sockets.push(sock);
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Dedicated health listener must continue serving 200 OK on `/healthz` even while main +
    // overflow are completely saturated by silent sockets.
    for _ in 0..10 {
        let (status, body) = http_get(health_addr, "/healthz").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "ok\n");
    }

    // `/readyz` on the dedicated health listener reports 503 while main capacity is saturated.
    let (ready_status, _) = http_get(health_addr, "/readyz").await;
    assert_eq!(ready_status, StatusCode::SERVICE_UNAVAILABLE);

    // Non-probe paths on the dedicated health listener return 404.
    let (other_status, _) = http_get(health_addr, "/metrics").await;
    assert_eq!(other_status, StatusCode::NOT_FOUND);

    // Drop silent sockets and verify `/readyz` on the dedicated health listener recovers to 200.
    drop(silent_sockets);
    let mut ready_recovered = false;
    for _ in 0..20 {
        let (status, body) = http_get(health_addr, "/readyz").await;
        if status == StatusCode::OK && body == "ready\n" {
            ready_recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        ready_recovered,
        "/readyz on dedicated health listener did not recover after silent sockets closed"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), relay_task)
        .await
        .expect("relay shutdown timeout")
        .unwrap()
        .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn real_sigterm_binary_rejects_new_conns_completes_http_closes_ws_1001_and_exits_zero() {
    use futures_util::{SinkExt, StreamExt};
    use http::header::{CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, UPGRADE};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    use tokio_tungstenite::tungstenite::protocol::Role;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use tokio_tungstenite::{WebSocketStream, connect_async};

    struct ChildGuard(Option<std::process::Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    // Mock upstream handling both `/ws` WebSocket echo and `/work` gated HTTP request.
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let (work_arrived_tx, work_arrived_rx) = oneshot::channel::<()>();
    let work_arrived_tx = Arc::new(tokio::sync::Mutex::new(Some(work_arrived_tx)));
    let work_release = Arc::new(Notify::new());
    let (up_shutdown_tx, mut up_shutdown_rx) = watch::channel(false);

    let up_arrived = Arc::clone(&work_arrived_tx);
    let up_release = Arc::clone(&work_release);
    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = up_shutdown_rx.changed() => {
                    if *up_shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let arrived = Arc::clone(&up_arrived);
                    let release = Arc::clone(&up_release);
                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                            let arrived = Arc::clone(&arrived);
                            let release = Arc::clone(&release);
                            async move {
                                if req.uri().path() == "/ws" {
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
                                            while let Some(Ok(msg)) = ws.next().await {
                                                if msg.is_close() {
                                                    break;
                                                }
                                                let _ = ws.send(msg).await;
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

                                if let Some(tx) = arrived.lock().await.take() {
                                    let _ = tx.send(());
                                }
                                release.notified().await;
                                Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from_static(b"completed\n")))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .with_upgrades()
                            .await;
                    });
                }
            }
        }
    });

    // Reserve free ephemeral ports for the spawned binary.
    let tmp_main = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = tmp_main.local_addr().unwrap();
    let tmp_health = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health_addr = tmp_health.local_addr().unwrap();
    drop(tmp_main);
    drop(tmp_health);

    let child = std::process::Command::new(env!("CARGO_BIN_EXE_ws-relay"))
        .args([
            "--listen",
            &relay_addr.to_string(),
            "--health-listen",
            &health_addr.to_string(),
            "--upstream",
            &format!("http://{upstream_addr}"),
            "--shutdown-drain-timeout-ms",
            "3000",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn ws-relay binary");
    let pid = child.id();
    let mut child_guard = ChildGuard(Some(child));

    // Wait for the binary to become healthy on its dedicated health port.
    let mut healthy = false;
    for _ in 0..50 {
        if let Ok(stream) = TcpStream::connect(health_addr).await {
            drop(stream);
            let (status, body) = http_get(health_addr, "/healthz").await;
            if status == StatusCode::OK && body == "ok\n" {
                healthy = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(healthy, "spawned ws-relay binary did not become healthy");

    // Establish an active WebSocket session through the binary.
    let (mut ws, resp) = connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .expect("connect ws through binary");
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    ws.send(Message::Text("hello".into())).await.unwrap();
    let echoed = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("ws echo timeout")
        .expect("ws closed early")
        .expect("ws frame error");
    assert_eq!(echoed, Message::Text("hello".into()));

    // Start an in-flight HTTP request and wait until upstream receives it.
    let inflight_http = tokio::spawn(async move { http_get(relay_addr, "/work").await });
    tokio::time::timeout(Duration::from_secs(2), work_arrived_rx)
        .await
        .expect("in-flight HTTP request did not reach upstream")
        .unwrap();

    // Send real OS SIGTERM to the ws-relay binary.
    let sigterm_started = Instant::now();
    let kill_status = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("invoke kill -TERM");
    assert!(kill_status.success(), "kill -TERM failed: {kill_status}");

    // 1. New connections to the main listener must be refused promptly.
    let mut refused = false;
    for _ in 0..30 {
        match TcpStream::connect(relay_addr).await {
            Err(err) if err.kind() == ErrorKind::ConnectionRefused => {
                refused = true;
                break;
            }
            Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            Err(_) => {
                refused = true;
                break;
            }
        }
    }
    assert!(refused, "new connections were not refused after SIGTERM");

    // 2. Open WebSocket must receive Close 1001 (Going Away).
    let close_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("timed out waiting for WS Close 1001 on SIGTERM")
        .expect("WS closed without Close frame")
        .expect("WS error waiting for Close frame");
    match close_msg {
        Message::Close(Some(frame)) => {
            assert_eq!(
                frame.code,
                CloseCode::Away,
                "expected CloseCode::Away (1001), got {:?}",
                frame.code
            );
        }
        other => panic!("expected Close(1001) frame on SIGTERM, got {other:?}"),
    }
    drop(ws);

    // 3. Release in-flight HTTP request and confirm it completes with 200 OK.
    work_release.notify_one();
    let (http_status, http_body) = tokio::time::timeout(Duration::from_secs(2), inflight_http)
        .await
        .expect("in-flight HTTP request did not finish during SIGTERM drain")
        .unwrap();
    assert_eq!(http_status, StatusCode::OK);
    assert_eq!(http_body, "completed\n");

    // 4. Process must exit cleanly with status 0 well within the 3000ms drain timeout.
    let mut child = child_guard.0.take().unwrap();
    let exit_status = tokio::task::spawn_blocking(move || {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(status) = child.try_wait().expect("try_wait child") {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("ws-relay binary did not exit within 3s after SIGTERM");
            }
            std::thread::sleep(Duration::from_millis(15));
        }
    })
    .await
    .unwrap();
    assert!(
        exit_status.success(),
        "expected ws-relay binary to exit 0 on SIGTERM, got {exit_status}"
    );
    assert!(
        sigterm_started.elapsed() < Duration::from_millis(2500),
        "ws-relay took too long to exit after SIGTERM: {:?}",
        sigterm_started.elapsed()
    );

    let _ = up_shutdown_tx.send(true);
    let _ = upstream_task.await;
}
