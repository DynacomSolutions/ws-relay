use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_async, connect_async};
use ws_relay::config::{Config, RuntimeConfig};
use ws_relay::serve;

async fn spawn_upstream_ws<F, Fut>(handler: F) -> SocketAddr
where
    F: Fn(tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let ws = accept_async(stream).await.unwrap();
            handler(ws).await;
        }
    });
    addr
}

async fn start_relay(args: &[&str]) -> (SocketAddr, watch::Sender<bool>) {
    let cfg = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = serve(cfg, listener, rx).await;
    });
    (addr, tx)
}

async fn get_metrics_text(addr: SocketAddr) -> String {
    use http::{Method, Request, header::HOST};
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpStream;

    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::GET)
        .uri("/metrics")
        .header(HOST, addr.to_string())
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8_lossy(&body).to_string()
}

fn asst_chunk(turn_id: &str, created_at: &str) -> Message {
    Message::Text(
        json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 10,
                "event": {
                    "turnId": turn_id,
                    "item": {
                        "type": "assistant_message",
                        "createdAt": created_at,
                        "text": "assistant reply"
                    }
                }
            }]
        })
        .to_string()
        .into(),
    )
}

fn user_chunk(turn_id: &str, created_at: &str) -> Message {
    Message::Text(
        json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 11,
                "event": {
                    "turnId": turn_id,
                    "item": {
                        "type": "user_message",
                        "createdAt": created_at,
                        "text": "user steer"
                    }
                }
            }]
        })
        .to_string()
        .into(),
    )
}

fn parse_msg(msg: Message) -> Value {
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn default_off_preserves_strict_fifo_pass_through() {
    let upstream = spawn_upstream_ws(|mut ws| async move {
        ws.send(asst_chunk("turn-1", "2026-12-26T10:00:00.000Z"))
            .await
            .unwrap();
        ws.send(user_chunk("turn-1", "2026-12-26T10:00:00.000Z"))
            .await
            .unwrap();
        let _ = ws.close(None).await;
    })
    .await;

    let up_url = format!("http://{upstream}");
    let (relay_addr, shutdown) = start_relay(&["ws-relay", "--upstream", &up_url]).await;

    let (mut client, _) = connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();

    let first = parse_msg(client.next().await.unwrap().unwrap());
    let second = parse_msg(client.next().await.unwrap().unwrap());

    assert_eq!(
        first["values"][0]["event"]["item"]["type"],
        "assistant_message"
    );
    assert_eq!(
        first["values"][0]["event"]["item"]["createdAt"],
        "2026-12-26T10:00:00.000Z"
    );
    assert_eq!(second["values"][0]["event"]["item"]["type"], "user_message");

    let _ = shutdown.send(true);
}

#[tokio::test]
async fn opt_in_normalizer_reorders_steer_turn_and_adjusts_timestamp() {
    let upstream = spawn_upstream_ws(|mut ws| async move {
        ws.send(asst_chunk("turn-steer", "2026-12-26T10:00:00.000Z"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        ws.send(user_chunk("turn-steer", "2026-12-26T10:00:00.000Z"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = ws.close(None).await;
    })
    .await;

    let up_url = format!("http://{upstream}");
    let (relay_addr, shutdown) = start_relay(&[
        "ws-relay",
        "--upstream",
        &up_url,
        "--normalize-turn-order",
        "--turn-order-hold-ms",
        "200",
    ])
    .await;

    let (mut client, _) = connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();

    let first = parse_msg(client.next().await.unwrap().unwrap());
    let second = parse_msg(client.next().await.unwrap().unwrap());

    assert_eq!(first["values"][0]["event"]["item"]["type"], "user_message");
    assert_eq!(
        first["values"][0]["event"]["item"]["createdAt"],
        "2026-12-26T10:00:00.000Z"
    );
    assert_eq!(
        second["values"][0]["event"]["item"]["type"],
        "assistant_message"
    );
    assert_eq!(
        second["values"][0]["event"]["item"]["createdAt"],
        "2026-12-26T10:00:00.001Z"
    );

    let metrics = get_metrics_text(relay_addr).await;
    assert!(
        metrics.contains("ws_relay_turn_order_reordered_total 1"),
        "missing reordered metric in:\n{metrics}"
    );
    assert!(
        metrics.contains("ws_relay_turn_order_timestamps_adjusted_total 1"),
        "missing timestamps_adjusted metric in:\n{metrics}"
    );

    let _ = shutdown.send(true);
}

#[tokio::test]
async fn opt_in_normalizer_flushes_on_timeout_when_user_message_never_arrives() {
    let upstream = spawn_upstream_ws(|mut ws| async move {
        ws.send(asst_chunk("turn-orphan", "2026-12-26T10:00:00.000Z"))
            .await
            .unwrap();
        // Keep upstream open past hold timeout so the timeout branch fires.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = ws.close(None).await;
    })
    .await;

    let up_url = format!("http://{upstream}");
    let (relay_addr, shutdown) = start_relay(&[
        "ws-relay",
        "--upstream",
        &up_url,
        "--normalize-turn-order",
        "--turn-order-hold-ms",
        "40",
    ])
    .await;

    let (mut client, _) = connect_async(format!("ws://{relay_addr}/ws"))
        .await
        .unwrap();

    let msg = tokio::time::timeout(Duration::from_millis(500), client.next())
        .await
        .expect("timed out waiting for flushed assistant message")
        .unwrap()
        .unwrap();
    let parsed = parse_msg(msg);
    assert_eq!(
        parsed["values"][0]["event"]["item"]["type"],
        "assistant_message"
    );

    let metrics = get_metrics_text(relay_addr).await;
    assert!(
        metrics.contains("ws_relay_turn_order_timeout_flushes_total 1"),
        "missing timeout_flushes metric in:\n{metrics}"
    );

    let _ = shutdown.send(true);
}
