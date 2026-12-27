use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use http::header::{CONNECTION, CONTENT_TYPE, HOST, UPGRADE};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1 as client_http1;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use ws_relay::config::{Config, RuntimeConfig};
use ws_relay::serve;

/// Starts a mock backend that identifies itself (`label`) on both HTTP responses and WebSocket
/// text echo replies. Returns its bound address and a shutdown sender to simulate clean drain.
async fn start_mock_pod(label: &'static str) -> (std::net::SocketAddr, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = watch::channel(false);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                res = listener.accept() => {
                    let Ok((stream, _)) = res else { break };
                    let conn_stop = stop_rx.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |mut req: Request<Incoming>| {
                            let mut ws_stop = conn_stop.clone();
                            async move {
                                let is_ws = req
                                    .headers()
                                    .get(UPGRADE)
                                    .and_then(|v| v.to_str().ok())
                                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                                if is_ws {
                                    let key = req
                                        .headers()
                                        .get("sec-websocket-key")
                                        .and_then(|v| v.to_str().ok())
                                        .unwrap_or("")
                                        .to_string();
                                    let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
                                    let on_upgrade = hyper::upgrade::on(&mut req);
                                    tokio::spawn(async move {
                                        if let Ok(upgraded) = on_upgrade.await {
                                            let mut ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
                                                TokioIo::new(upgraded),
                                                tokio_tungstenite::tungstenite::protocol::Role::Server,
                                                None,
                                            ).await;
                                            let _ = ws.send(Message::Text(format!("hello:{label}").into())).await;
                                            loop {
                                                tokio::select! {
                                                    msg = ws.next() => {
                                                        match msg {
                                                            Some(Ok(Message::Text(txt))) => {
                                                                let _ = ws.send(Message::Text(format!("{label}:{txt}").into())).await;
                                                            }
                                                            Some(Ok(Message::Close(_))) | None => break,
                                                            _ => {}
                                                        }
                                                    }
                                                    _ = ws_stop.changed() => {
                                                        if *ws_stop.borrow() {
                                                            let _ = ws.send(Message::Close(Some(
                                                                tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                                                    code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Restart,
                                                                    reason: "draining".into(),
                                                                }
                                                            ))).await;
                                                            break;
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
                                            .header("sec-websocket-accept", accept)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    );
                                }
                                Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/plain")
                                    .body(Full::new(Bytes::from_static(label.as_bytes())))
                                    .unwrap())
                            }
                        });
                        let _ = server_http1::Builder::new()
                            .serve_connection(io, svc)
                            .with_upgrades()
                            .await;
                    });
                }
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    (addr, stop_tx)
}

async fn start_routes_server(payload: Arc<RwLock<String>>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let payload = Arc::clone(&payload);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |_req: Request<Incoming>| {
                    let body = payload.read().unwrap().clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = server_http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    addr
}

async fn http_get(
    addr: std::net::SocketAddr,
    path_and_query: &str,
    extra_header: Option<(&str, &str)>,
) -> (StatusCode, String) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method(Method::GET)
        .uri(path_and_query)
        .header(HOST, addr.to_string())
        .header(CONNECTION, "close");
    if let Some((k, v)) = extra_header {
        builder = builder.header(k, v);
    }
    let req = builder.body(Empty::<Bytes>::new()).unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn instant_cutover_to_pod_b_keeps_only_active_threads_pinned_to_pod_a_then_flips() {
    let (pod_a, stop_a) = start_mock_pod("pod-a").await;
    let (pod_b, _stop_b) = start_mock_pod("pod-b").await;

    let routes_body = Arc::new(RwLock::new(format!(
        r#"{{"activeTarget":"http://{pod_a}","pinnedThreads":{{}},"pods":[]}}"#
    )));
    let routes_addr = start_routes_server(Arc::clone(&routes_body)).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--upstream",
        &format!("http://{pod_a}"),
        "--handover-routes-url",
        &format!("http://{routes_addr}/handover-routes"),
        "--handover-routes-poll-ms",
        "100",
    ]))
    .unwrap();

    let relay_task = tokio::spawn(async move {
        let _ = serve(cfg, relay_listener, shutdown_rx).await;
    });

    // Phase 1: Pod A is sole active pod.
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(
        http_get(relay_addr, "/mcp", None).await,
        (StatusCode::OK, "pod-a".into())
    );

    // Phase 2: Pod B hits /ready 200 -> activeTarget flips to Pod B while thread-live-1 stays
    // pinned on draining Pod A.
    *routes_body.write().unwrap() = format!(
        r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{"thread-live-1":"http://{pod_a}"}},"pods":[]}}"#
    );
    tokio::time::sleep(Duration::from_millis(250)).await;

    // New MCP requests, idle threads, and new WS connections cut over immediately to Pod B.
    assert_eq!(
        http_get(relay_addr, "/mcp", None).await,
        (StatusCode::OK, "pod-b".into())
    );
    assert_eq!(
        http_get(relay_addr, "/api/threads/thread-idle/status", None).await,
        (StatusCode::OK, "pod-b".into())
    );

    // Pinned active thread stays on Pod A via path, query, or header.
    assert_eq!(
        http_get(relay_addr, "/api/threads/thread-live-1/status", None).await,
        (StatusCode::OK, "pod-a".into())
    );
    assert_eq!(
        http_get(relay_addr, "/events?threadId=thread-live-1", None).await,
        (StatusCode::OK, "pod-a".into())
    );
    assert_eq!(
        http_get(
            relay_addr,
            "/rpc",
            Some(("x-t3-thread-id", "thread-live-1"))
        )
        .await,
        (StatusCode::OK, "pod-a".into())
    );

    // New general WS connects directly to Pod B; pinned thread WS connects to Pod A.
    let (mut ws_new, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();
    let first_new = ws_new.next().await.unwrap().unwrap();
    assert_eq!(first_new.into_text().unwrap(), "hello:pod-b");

    let (mut ws_pinned, _) =
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws?threadId=thread-live-1"))
            .await
            .unwrap();
    let first_pinned = ws_pinned.next().await.unwrap().unwrap();
    assert_eq!(first_pinned.into_text().unwrap(), "hello:pod-a");

    // Phase 3: thread-live-1 finishes its turn on Pod A -> removed from pinnedThreads and Pod A
    // drains cleanly. Subsequent HTTP and seamless WS handover reconnect flip straight to Pod B!
    *routes_body.write().unwrap() =
        format!(r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{}},"pods":[]}}"#);
    tokio::time::sleep(Duration::from_millis(250)).await;

    assert_eq!(
        http_get(relay_addr, "/api/threads/thread-live-1/status", None).await,
        (StatusCode::OK, "pod-b".into())
    );

    // Pod A sends Restart close (1012) and shuts down; ws-relay seamlessly reconnects the
    // downstream client to Pod B without dropping the client's WebSocket!
    let _ = stop_a.send(true);
    let flipped = tokio::time::timeout(Duration::from_secs(5), ws_pinned.next())
        .await
        .expect("timed out waiting for Pod B greeting after handover")
        .unwrap()
        .unwrap();
    assert_eq!(flipped.into_text().unwrap(), "hello:pod-b");

    let _ = shutdown_tx.send(true);
    let _ = relay_task.await;
}

/// H1: After warming pooled HTTP and hold-cache keep-alive connections to Pod A and cutting over
/// to Pod B (while Pod A stays alive), subsequent HTTP and hold-cache requests must hit Pod B
/// and never reuse Pod A's pooled keep-alive socket.
#[tokio::test]
async fn h1_http_keepalive_pool_isolated_by_target_across_cutover() {
    let (pod_a, _stop_a) = start_mock_pod("pod-a").await;
    let (pod_b, _stop_b) = start_mock_pod("pod-b").await;

    let routes_body = Arc::new(RwLock::new(format!(
        r#"{{"activeTarget":"http://{pod_a}","pinnedThreads":{{}},"pods":[]}}"#
    )));
    let routes_addr = start_routes_server(Arc::clone(&routes_body)).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--upstream",
        &format!("http://{pod_a}"),
        "--handover-routes-url",
        &format!("http://{routes_addr}/handover-routes"),
        "--handover-routes-poll-ms",
        "100",
        "--hold-cache-path",
        "/.well-known/t3/environment",
    ]))
    .unwrap();

    let relay_task = tokio::spawn(async move {
        let _ = serve(cfg, relay_listener, shutdown_rx).await;
    });

    tokio::time::sleep(Duration::from_millis(180)).await;

    // Warm both regular idempotent HTTP and hold-cache keep-alive connections to Pod A.
    for _ in 0..3 {
        assert_eq!(
            http_get(relay_addr, "/mcp", None).await,
            (StatusCode::OK, "pod-a".into())
        );
        assert_eq!(
            http_get(relay_addr, "/.well-known/t3/environment", None).await,
            (StatusCode::OK, "pod-a".into())
        );
    }

    // Cut over activeTarget to Pod B while Pod A remains healthy and idle sockets to Pod A sit
    // in the keep-alive pool.
    *routes_body.write().unwrap() =
        format!(r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{}},"pods":[]}}"#);
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Every subsequent idempotent HTTP and hold-cache request must go to Pod B, never reusing
    // Pod A's pooled socket.
    for _ in 0..5 {
        assert_eq!(
            http_get(relay_addr, "/mcp", None).await,
            (StatusCode::OK, "pod-b".into())
        );
        assert_eq!(
            http_get(relay_addr, "/.well-known/t3/environment", None).await,
            (StatusCode::OK, "pod-b".into())
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = relay_task.await;
}

/// H2: In-flight HTTP and initial WebSocket connect retries must re-resolve the target from
/// handover routes on every retry attempt so requests caught mid-cutover against a dead/refusing
/// Pod A immediately fail over to healthy Pod B.
#[tokio::test]
async fn h2_http_and_ws_retries_reresolve_target_when_routes_switch() {
    // Bind and immediately drop a listener to get a guaranteed-refusing Pod A address.
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_pod_a = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let (pod_b, _stop_b) = start_mock_pod("pod-b").await;

    let routes_body = Arc::new(RwLock::new(format!(
        r#"{{"activeTarget":"http://{dead_pod_a}","pinnedThreads":{{}},"pods":[]}}"#
    )));
    let routes_addr = start_routes_server(Arc::clone(&routes_body)).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--upstream",
        &format!("http://{dead_pod_a}"),
        "--handover-routes-url",
        &format!("http://{routes_addr}/handover-routes"),
        "--handover-routes-poll-ms",
        "100",
        "--reconnect-initial-ms",
        "50",
        "--reconnect-max-ms",
        "100",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();

    let relay_task = tokio::spawn(async move {
        let _ = serve(cfg, relay_listener, shutdown_rx).await;
    });

    tokio::time::sleep(Duration::from_millis(150)).await;

    // Start an HTTP GET and a WS connect while activeTarget points at dead Pod A.
    let http_fut = tokio::spawn(async move { http_get(relay_addr, "/mcp", None).await });
    let ws_fut = tokio::spawn(async move {
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws"))
            .await
            .unwrap();
        ws.next().await.unwrap().unwrap().into_text().unwrap()
    });

    // Let both requests attempt dead Pod A at least once, then flip routes to healthy Pod B.
    tokio::time::sleep(Duration::from_millis(160)).await;
    *routes_body.write().unwrap() =
        format!(r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{}},"pods":[]}}"#);

    let http_res = tokio::time::timeout(Duration::from_secs(3), http_fut)
        .await
        .expect("HTTP retry timed out instead of failing over to Pod B")
        .unwrap();
    assert_eq!(http_res, (StatusCode::OK, "pod-b".into()));

    let ws_res = tokio::time::timeout(Duration::from_secs(3), ws_fut)
        .await
        .expect("WS initial connect retry timed out instead of failing over to Pod B")
        .unwrap();
    assert_eq!(ws_res, "hello:pod-b");

    let _ = shutdown_tx.send(true);
    let _ = relay_task.await;
}

/// Starts a mock pod that mints pod-scoped WebSocket tickets on `POST /api/auth/websocket-ticket/rpc`
/// and rejects WebSocket upgrades whose `wsTicket` query param does not start with `ticket-{label}-`.
/// Sending on the returned `restart_tx` sends a Restart close frame (1012) to active WS clients
/// without stopping the listener (simulating a reconnect while still pinned or draining).
async fn start_ticket_mock_pod(
    label: &'static str,
) -> (
    std::net::SocketAddr,
    tokio::sync::broadcast::Sender<()>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (restart_tx, _) = tokio::sync::broadcast::channel::<()>(8);
    let restart_tx_clone = restart_tx.clone();
    let mint_counter = Arc::new(AtomicUsize::new(0));
    let mint_counter_clone = Arc::clone(&mint_counter);

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let restart_rx = restart_tx_clone.subscribe();
            let counter = Arc::clone(&mint_counter_clone);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |mut req: Request<Incoming>| {
                    let mut ws_restart = restart_rx.resubscribe();
                    let counter = Arc::clone(&counter);
                    async move {
                        let is_ws = req
                            .headers()
                            .get(UPGRADE)
                            .and_then(|v| v.to_str().ok())
                            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                        if is_ws {
                            let expected_prefix = format!("ticket-{label}-");
                            let has_valid_ticket = req.uri().query().is_some_and(|q| {
                                q.split('&').any(|pair| {
                                    pair.split_once('=').is_some_and(|(k, v)| {
                                        k == "wsTicket" && v.starts_with(&expected_prefix)
                                    })
                                })
                            });
                            if !has_valid_ticket {
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::UNAUTHORIZED)
                                        .body(Full::new(Bytes::from_static(b"invalid ticket")))
                                        .unwrap(),
                                );
                            }
                            let key = req
                                .headers()
                                .get("sec-websocket-key")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_string();
                            let accept =
                                tokio_tungstenite::tungstenite::handshake::derive_accept_key(
                                    key.as_bytes(),
                                );
                            let on_upgrade = hyper::upgrade::on(&mut req);
                            tokio::spawn(async move {
                                if let Ok(upgraded) = on_upgrade.await {
                                    let mut ws =
                                        tokio_tungstenite::WebSocketStream::from_raw_socket(
                                            TokioIo::new(upgraded),
                                            tokio_tungstenite::tungstenite::protocol::Role::Server,
                                            None,
                                        )
                                        .await;
                                    let _ = ws
                                        .send(Message::Text(format!("hello:{label}").into()))
                                        .await;
                                    loop {
                                        tokio::select! {
                                            msg = ws.next() => {
                                                match msg {
                                                    Some(Ok(Message::Close(_))) | None => break,
                                                    _ => {}
                                                }
                                            }
                                            _ = ws_restart.recv() => {
                                                let _ = ws.send(Message::Close(Some(
                                                    tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                                        code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Restart,
                                                        reason: "restart".into(),
                                                    }
                                                ))).await;
                                                break;
                                            }
                                        }
                                    }
                                }
                            });
                            return Ok(Response::builder()
                                .status(StatusCode::SWITCHING_PROTOCOLS)
                                .header(UPGRADE, "websocket")
                                .header(CONNECTION, "Upgrade")
                                .header("sec-websocket-accept", accept)
                                .body(Full::new(Bytes::new()))
                                .unwrap());
                        }

                        if req.method() == Method::POST
                            && req.uri().path() == "/api/auth/websocket-ticket/rpc"
                        {
                            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                            let body = format!(r#"{{"ticket":"ticket-{label}-{n}"}}"#);
                            return Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap());
                        }

                        Ok(Response::builder()
                            .status(StatusCode::OK)
                            .body(Full::new(Bytes::from_static(label.as_bytes())))
                            .unwrap())
                    }
                });
                let _ = server_http1::Builder::new()
                    .serve_connection(io, svc)
                    .with_upgrades()
                    .await;
            });
        }
    });

    (addr, restart_tx, mint_counter)
}

/// M1: Pinned WebSocket ticket mint and re-mint must target the same resolved pod (Pod A while
/// pinned, then Pod B on handover reconnect after unpinning).
#[tokio::test]
async fn m1_pinned_ws_ticket_mint_and_remint_match_resolved_target() {
    use std::sync::atomic::Ordering;

    let (pod_a, restart_a, mints_a) = start_ticket_mock_pod("pod-a").await;
    let (pod_b, _restart_b, mints_b) = start_ticket_mock_pod("pod-b").await;

    let routes_body = Arc::new(RwLock::new(format!(
        r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{"thread-live-1":"http://{pod_a}"}},"pods":[]}}"#
    )));
    let routes_addr = start_routes_server(Arc::clone(&routes_body)).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--upstream",
        &format!("http://{pod_a}"),
        "--handover-routes-url",
        &format!("http://{routes_addr}/handover-routes"),
        "--handover-routes-poll-ms",
        "100",
        "--ws-ticket-mint-path",
        "/api/auth/websocket-ticket/rpc",
        "--reconnect-initial-ms",
        "50",
    ]))
    .unwrap();

    let relay_task = tokio::spawn(async move {
        let _ = serve(cfg, relay_listener, shutdown_rx).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 1. Initial HTTP ticket mint for pinned thread-live-1 must route to Pod A.
    let stream = TcpStream::connect(relay_addr).await.unwrap();
    let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mint_req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/websocket-ticket/rpc?threadId=thread-live-1")
        .header(HOST, relay_addr.to_string())
        .header("authorization", "Bearer session-token")
        .header(CONNECTION, "close")
        .body(Full::new(Bytes::from_static(b"{}")))
        .unwrap();
    let mint_resp = sender.send_request(mint_req).await.unwrap();
    assert_eq!(mint_resp.status(), StatusCode::OK);
    let mint_body = mint_resp.into_body().collect().await.unwrap().to_bytes();
    let mint_json: serde_json::Value = serde_json::from_slice(&mint_body).unwrap();
    let initial_ticket = mint_json["ticket"].as_str().unwrap().to_string();
    assert!(
        initial_ticket.starts_with("ticket-pod-a-"),
        "expected initial ticket for pinned thread to be minted on pod-a, got {initial_ticket}"
    );
    assert_eq!(mints_a.load(Ordering::SeqCst), 1);
    assert_eq!(mints_b.load(Ordering::SeqCst), 0);

    // 2. Connect pinned WS using the Pod A ticket.
    let (mut ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://{relay_addr}/ws?threadId=thread-live-1&wsTicket={initial_ticket}"
    ))
    .await
    .unwrap();
    let first = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(first, "hello:pod-a");

    // 3. Trigger a Pod A restart while thread-live-1 is STILL pinned to Pod A: ws-relay must
    // re-mint against Pod A and reconnect to Pod A (Pod A would 401 a Pod B ticket!).
    let _ = restart_a.send(());
    let second = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .expect("timed out waiting for pinned Pod A reconnect")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(second, "hello:pod-a");
    assert_eq!(mints_a.load(Ordering::SeqCst), 2);
    assert_eq!(mints_b.load(Ordering::SeqCst), 0);

    // 4. Unpin thread-live-1 so handover flips to Pod B, then restart Pod A: ws-relay must
    // re-mint against Pod B and seamlessly reconnect to Pod B!
    *routes_body.write().unwrap() =
        format!(r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{}},"pods":[]}}"#);
    tokio::time::sleep(Duration::from_millis(220)).await;
    let _ = restart_a.send(());

    let third = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .expect("timed out waiting for handover reconnect to Pod B")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(third, "hello:pod-b");
    assert_eq!(mints_b.load(Ordering::SeqCst), 1);

    let _ = shutdown_tx.send(true);
    let _ = relay_task.await;
}

/// M2: Percent-encoded thread IDs (such as `mcp%3Aabc-123`) in query params and `/threads/<id>`
/// path segments must match their `mcp:abc-123` pin in `pinnedThreads`.
#[tokio::test]
async fn m2_percent_encoded_thread_ids_match_pinned_pod() {
    let (pod_a, _stop_a) = start_mock_pod("pod-a").await;
    let (pod_b, _stop_b) = start_mock_pod("pod-b").await;

    let routes_body = Arc::new(RwLock::new(format!(
        r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{"mcp:abc-123":"http://{pod_a}"}},"pods":[]}}"#
    )));
    let routes_addr = start_routes_server(Arc::clone(&routes_body)).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--upstream",
        &format!("http://{pod_a}"),
        "--handover-routes-url",
        &format!("http://{routes_addr}/handover-routes"),
        "--handover-routes-poll-ms",
        "100",
    ]))
    .unwrap();

    let relay_task = tokio::spawn(async move {
        let _ = serve(cfg, relay_listener, shutdown_rx).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // Percent-encoded query param routes to Pod A.
    assert_eq!(
        http_get(relay_addr, "/events?threadId=mcp%3Aabc-123", None).await,
        (StatusCode::OK, "pod-a".into())
    );
    // Percent-encoded path segment routes to Pod A.
    assert_eq!(
        http_get(relay_addr, "/api/threads/mcp%3Aabc-123/status", None).await,
        (StatusCode::OK, "pod-a".into())
    );
    // Percent-encoded WS query param routes to Pod A.
    let (mut ws_pinned, _) =
        tokio_tungstenite::connect_async(format!("ws://{relay_addr}/ws?threadId=mcp%3Aabc-123"))
            .await
            .unwrap();
    assert_eq!(
        ws_pinned
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
        "hello:pod-a"
    );
    // Unpinned thread still routes to Pod B.
    assert_eq!(
        http_get(relay_addr, "/api/threads/mcp%3Aother/status", None).await,
        (StatusCode::OK, "pod-b".into())
    );

    let _ = shutdown_tx.send(true);
    let _ = relay_task.await;
}

/// H2 (blackhole): When Pod A silently drops TCP SYNs (blackholed node/pod IP), a single HTTP
/// connect attempt must time out quickly rather than consuming the entire `--reconnect-timeout-ms`
/// window, re-resolve handover routes, and fail over to healthy Pod B.
#[tokio::test]
async fn h2_http_retries_failover_from_blackholed_pod_a_to_pod_b() {
    use socket2::{Domain, Protocol, Socket, Type};

    // Create a local listener with backlog=1 and never call accept(); saturate its accept queue
    // so subsequent TCP connects silently hang (kernel drops SYNs on overflow).
    let blackhole_sock = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    blackhole_sock
        .bind(&std::net::SocketAddr::from(([127, 0, 0, 1], 0)).into())
        .unwrap();
    blackhole_sock.listen(1).unwrap();
    let blackhole_addr = blackhole_sock
        .local_addr()
        .unwrap()
        .as_socket()
        .expect("ipv4 socket addr");

    let mut queue_fillers = Vec::new();
    let mut blackhole_confirmed = false;
    for _ in 0..16 {
        match tokio::time::timeout(
            Duration::from_millis(80),
            TcpStream::connect(blackhole_addr),
        )
        .await
        {
            Ok(Ok(stream)) => queue_fillers.push(stream),
            Ok(Err(err)) => panic!("unexpected connect error while saturating blackhole: {err}"),
            Err(_) => {
                blackhole_confirmed = true;
                break;
            }
        }
    }
    assert!(
        blackhole_confirmed,
        "failed to saturate listen(1) accept queue for blackhole simulation"
    );

    let (pod_b, _stop_b) = start_mock_pod("pod-b").await;

    let routes_body = Arc::new(RwLock::new(format!(
        r#"{{"activeTarget":"http://{blackhole_addr}","pinnedThreads":{{}},"pods":[]}}"#
    )));
    let routes_addr = start_routes_server(Arc::clone(&routes_body)).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--upstream",
        &format!("http://{blackhole_addr}"),
        "--handover-routes-url",
        &format!("http://{routes_addr}/handover-routes"),
        "--handover-routes-poll-ms",
        "100",
        "--reconnect-initial-ms",
        "50",
        "--reconnect-max-ms",
        "100",
        "--reconnect-timeout-ms",
        "8000",
    ]))
    .unwrap();

    let relay_task = tokio::spawn(async move {
        let _ = serve(cfg, relay_listener, shutdown_rx).await;
    });

    tokio::time::sleep(Duration::from_millis(150)).await;

    // Fire both an idempotent GET and a non-idempotent POST while activeTarget points at the
    // blackholed Pod A.
    let get_fut = tokio::spawn(async move { http_get(relay_addr, "/mcp", None).await });
    let post_fut = tokio::spawn(async move {
        let stream = TcpStream::connect(relay_addr).await.unwrap();
        let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method(Method::POST)
            .uri("/mcp")
            .header(HOST, relay_addr.to_string())
            .header(CONNECTION, "close")
            .body(Full::new(Bytes::from_static(b"{}")))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&body).to_string())
    });

    // Wait briefly so both requests are actively stuck dialing blackholed Pod A, then flip routes.
    tokio::time::sleep(Duration::from_millis(180)).await;
    *routes_body.write().unwrap() =
        format!(r#"{{"activeTarget":"http://{pod_b}","pinnedThreads":{{}},"pods":[]}}"#);

    let get_res = tokio::time::timeout(Duration::from_secs(3), get_fut)
        .await
        .expect("GET hung on blackholed Pod A instead of failing over to Pod B")
        .unwrap();
    assert_eq!(get_res, (StatusCode::OK, "pod-b".into()));

    let post_res = tokio::time::timeout(Duration::from_secs(3), post_fut)
        .await
        .expect("POST hung on blackholed Pod A instead of failing over to Pod B")
        .unwrap();
    assert_eq!(post_res, (StatusCode::OK, "pod-b".into()));

    drop(queue_fillers);
    drop(blackhole_sock);
    let _ = shutdown_tx.send(true);
    let _ = relay_task.await;
}
