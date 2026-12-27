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
