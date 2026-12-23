use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::{net::TcpListener, sync::watch};
use tokio_tungstenite::tungstenite::Message;
use ws_relay::{
    config::{Config, RuntimeConfig},
    serve,
};

#[tokio::test]
async fn interrupted_and_completed_streams_never_replay() {
    use clap::Parser;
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
        "--record-match",
        "effect-stream:orchestration.subscribeShell",
        "--record-match",
        "effect-stream:orchestration.subscribeThread",
        "--record-match",
        "effect-stream:orchestration.subscribeCommandOutput",
        "--record-match",
        "effect-stream:subscribeServerLifecycle",
        "--record-match",
        "effect-stream:subscribeServerConfig",
        "--record-match",
        "effect-stream:subscribeResourceTelemetry",
        "--reconnect-initial-ms",
        "25",
        "--reconnect-max-ms",
        "500",
        "--reconnect-timeout-ms",
        "120000",
    ];
    let config = RuntimeConfig::from_config(&Config::parse_from(args)).unwrap();
    let (done, rx) = watch::channel(false);
    let task = tokio::spawn(serve(config, front, rx));
    let listener = TcpListener::bind(back_addr).await.unwrap();
    let (client, backend) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws?orchestrationProtocol=2")),
        async { tokio_tungstenite::accept_async(listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client.unwrap();
    let mut backend = backend.unwrap();
    let req = |id: &str, tag: &str| serde_json::json!({"_tag":"Request","id":id,"tag":tag,"payload":{},"headers":[]});
    let interrupt = |id: &str| serde_json::json!({"_tag":"Interrupt","requestId":id});
    let text = |v: serde_json::Value| Message::Text(v.to_string().into());
    let wait = Duration::from_secs(4);
    let active = [
        req("1", "orchestration.subscribeShell"),
        req("2", "orchestration.subscribeThread"),
        req("3", "orchestration.subscribeCommandOutput"),
        req("4", "subscribeServerLifecycle"),
        req("5", "subscribeServerConfig"),
        req("6", "subscribeResourceTelemetry"),
    ];
    for frame in active.iter().cloned().chain([
        req("7", "orchestration.subscribeThread"),
        req("8", "orchestration.subscribeShell"),
        req("9", "orchestration.dispatchCommand"),
        req("10", "orchestration.launchThread"),
        req("11", "orchestration.subscribePromptSuggestion"),
        interrupt("7"),
        interrupt("missing"),
        serde_json::json!({"_tag":"Interrupt","id":"2"}),
        serde_json::json!({"_tag":"Interrupt","requestId":null}),
        serde_json::json!({"_tag":"Ack","tag":"orchestration.subscribeThread","id":"12"}),
    ]) {
        client.send(text(frame.clone())).await.unwrap();
        assert_eq!(backend.next().await.unwrap().unwrap(), text(frame));
    }
    for done_id in ["8", "9", "10", "11"] {
        let exit = text(
            serde_json::json!({"_tag":"Exit","requestId":done_id,"exit":{"_tag":"Success","value":null}}),
        );
        backend.send(exit.clone()).await.unwrap();
        assert_eq!(client.next().await.unwrap().unwrap(), exit);
    }
    for n in 0..4 {
        backend.close(None).await.unwrap();
        let marker = req(&format!("marker-{n}"), "orchestration.dispatchCommand");
        let (socket, _) = tokio::time::timeout(wait, listener.accept())
            .await
            .unwrap()
            .unwrap();
        // The relay is waiting on a fresh upstream handshake. Send one command and
        // interrupt another subscription before the handshake can complete.
        if n == 0 {
            client.send(text(interrupt("2"))).await.unwrap();
        }
        client.send(text(marker.clone())).await.unwrap();
        client
            .send(Message::Ping(Bytes::from_static(b"sync")))
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(wait, client.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Pong(_)
        ));
        backend = tokio_tungstenite::accept_async(socket).await.unwrap();
        let mut replayed = Vec::new();
        loop {
            let item = tokio::time::timeout(wait, backend.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if item == text(marker.clone()) {
                break;
            }
            let frame: serde_json::Value = serde_json::from_str(item.to_text().unwrap()).unwrap();
            replayed.push(frame);
        }
        let labels: Vec<_> = replayed
            .iter()
            .map(|f| (&f["id"], &f["tag"], &f["_tag"]))
            .collect();
        println!("handover={} replayed={:?}", n + 1, labels);
        let expected = active
            .iter()
            .filter(|f| f["id"] != "2")
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(replayed, expected);
        let marker_exit = text(
            serde_json::json!({"_tag":"Exit","requestId":format!("marker-{n}"),"exit":{"_tag":"Success","value":null}}),
        );
        backend.send(marker_exit.clone()).await.unwrap();
        assert_eq!(
            tokio::time::timeout(wait, client.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            marker_exit
        );
    }
    client.close(None).await.unwrap();
    done.send(true).unwrap();
    tokio::time::timeout(wait, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[test]
fn effect_stream_rejects_conflicting_matchers_and_keys() {
    use clap::Parser;
    for bad in [
        ["--record-match", "json:tag=anything"],
        ["--record-key-field", "requestId"],
        ["--unrecord-match", "json:type=unsubscribe"],
        ["--unrecord-match", "effect-stream:subscribeShell"],
        ["--record-match", "effect-stream:"],
    ] {
        let args = [
            "ws-relay",
            "--upstream",
            "http://127.0.0.1",
            "--record-match",
            "effect-stream:subscribeStatus",
        ];
        assert!(
            RuntimeConfig::from_config(&Config::parse_from(args.into_iter().chain(bad))).is_err()
        );
    }
}

#[test]
fn thread_replay_starts_after_the_last_delivered_event_for_that_id() {
    use ws_relay::recorder::{FrameMatcher, FrameRecorder};
    let mut recorder = FrameRecorder::new(
        vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
        vec![],
        None,
        8,
        4096,
    );
    let frame = |v: serde_json::Value| Message::Text(v.to_string().into());
    for id in ["first", "other"] {
        recorder.observe(&frame(serde_json::json!({
            "_tag":"Request","id":id,"tag":"orchestration.subscribeThread",
            "payload":{"threadId":id, "requestCompletionMarker":true}, "headers":[]
        })));
    }
    let chunk = |id: &str, values: serde_json::Value| {
        serde_json::json!({
            "_tag":"Chunk", "requestId":id, "values":values
        })
    };
    recorder.observe_upstream(&frame(chunk(
        "first",
        serde_json::json!([
            {"kind":"snapshot","snapshotSequence":41}, {"kind":"event","sequence":42}
        ]),
    )));
    recorder.observe_upstream(&frame(serde_json::json!([
        chunk(
            "first",
            serde_json::json!([{"kind":"event","sequence":48,"event":{"sequence":500}}])
        ),
        chunk(
            "other",
            serde_json::json!([{"kind":"snapshot","snapshotSequence":3}])
        ),
        chunk("first", serde_json::json!([{"kind":"event","sequence":45}]))
    ])));
    let replay = recorder.replay_frames();
    assert_eq!(
        recorder.total_recorded_bytes(),
        replay.iter().map(Message::len).sum::<usize>()
    );
    for (item, id, cursor) in [(&replay[0], "first", 48), (&replay[1], "other", 3)] {
        let value: serde_json::Value = serde_json::from_str(item.to_text().unwrap()).unwrap();
        assert_eq!(value["payload"]["afterSequence"], cursor);
        assert_eq!(value["payload"]["threadId"], id);
        assert_eq!(value["payload"]["requestCompletionMarker"], true);
    }
    recorder.observe_upstream(&frame(
        serde_json::json!([{"_tag":"Exit","requestId":"other"}]),
    ));
    assert_eq!(recorder.replay_frames(), vec![replay[0].clone()]);
}

async fn get_metrics_text(addr: std::net::SocketAddr) -> String {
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

#[tokio::test]
async fn orphaned_inflight_rpc_request_closes_client_with_1012_and_increments_metric() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--record-match",
        "effect-stream:orchestration.subscribeThread",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-stable-ms",
        "50",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (done, rx) = watch::channel(false);
    let task = tokio::spawn(serve(cfg, front, rx));

    let (client, backend) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
        async { tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client.unwrap();
    let mut backend = backend.unwrap();

    let req = |id: &str, tag: &str| {
        Message::Text(
            serde_json::json!({"_tag":"Request","id":id,"tag":tag,"payload":{},"headers":[]})
                .to_string()
                .into(),
        )
    };

    // Active subscription (replayable), completed cmd-1, interrupted cmd-2, and two orphaned cmds.
    for msg in [
        req("sub-1", "orchestration.subscribeThread"),
        req("cmd-1", "orchestration.dispatchCommand"),
        req("cmd-2", "orchestration.launchThread"),
        req("cmd-3", "orchestration.dispatchCommand"),
        req("cmd-4", "orchestration.dispatchCommand"),
    ] {
        client.send(msg.clone()).await.unwrap();
        assert_eq!(backend.next().await.unwrap().unwrap(), msg);
    }

    // Complete cmd-1 via Exit, cancel cmd-2 via Interrupt. Leave cmd-3 and cmd-4 in flight.
    let exit_cmd1 = Message::Text(
        serde_json::json!({"_tag":"Exit","requestId":"cmd-1","exit":{"_tag":"Success","value":null}})
            .to_string()
            .into(),
    );
    backend.send(exit_cmd1.clone()).await.unwrap();
    assert_eq!(client.next().await.unwrap().unwrap(), exit_cmd1);

    let interrupt_cmd2 = Message::Text(
        serde_json::json!({"_tag":"Interrupt","requestId":"cmd-2"})
            .to_string()
            .into(),
    );
    client.send(interrupt_cmd2.clone()).await.unwrap();
    assert_eq!(backend.next().await.unwrap().unwrap(), interrupt_cmd2);

    // Upstream restarts (1012) while cmd-3 and cmd-4 are still in flight.
    backend
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "pod restarting".into(),
        })))
        .await
        .unwrap();

    let close = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .expect("client must receive 1012 close instead of hanging");
    assert!(
        matches!(
            close,
            Some(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::Restart,
                ..
            }))))
        ),
        "expected Close(1012) when in-flight requests are orphaned, got: {close:?}"
    );

    let metrics = get_metrics_text(front_addr).await;
    assert!(
        metrics.contains("ws_relay_orphaned_requests_total 2"),
        "expected ws_relay_orphaned_requests_total 2:\n{metrics}"
    );
    assert!(
        metrics.contains("ws_relay_seamless_handovers_total 0"),
        "orphaned handover must not count as seamless:\n{metrics}"
    );

    done.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn gap_buffered_rpc_request_is_not_orphaned_and_hands_over_seamlessly() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--record-match",
        "effect-stream:orchestration.subscribeThread",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-stable-ms",
        "50",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (done, rx) = watch::channel(false);
    let task = tokio::spawn(serve(cfg, front, rx));

    let (client, backend) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
        async { tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client.unwrap();
    let mut backend = backend.unwrap();

    let sub = Message::Text(
        serde_json::json!({"_tag":"Request","id":"sub-1","tag":"orchestration.subscribeThread","payload":{},"headers":[]})
            .to_string()
            .into(),
    );
    let cmd_during_gap = Message::Text(
        serde_json::json!({"_tag":"Request","id":"cmd-gap","tag":"orchestration.dispatchCommand","payload":{},"headers":[]})
            .to_string()
            .into(),
    );
    client.send(sub.clone()).await.unwrap();
    assert_eq!(backend.next().await.unwrap().unwrap(), sub);

    // Close upstream with 1012 while no non-subscription RPC is in flight.
    backend
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "rolling restart".into(),
        })))
        .await
        .unwrap();

    // Accept TCP for new upstream, hold handshake briefly while client sends cmd-gap.
    let (sock2, _) = tokio::time::timeout(Duration::from_secs(2), back_listener.accept())
        .await
        .unwrap()
        .unwrap();
    client.send(cmd_during_gap.clone()).await.unwrap();
    client
        .send(Message::Ping(Bytes::from_static(b"sync")))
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
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), backend2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        sub
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), backend2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        cmd_during_gap
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let metrics = loop {
        let m = get_metrics_text(front_addr).await;
        if m.contains("ws_relay_seamless_handovers_total 1")
            || tokio::time::Instant::now() >= deadline
        {
            break m;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    };
    assert!(
        metrics.contains("ws_relay_orphaned_requests_total 0"),
        "expected ws_relay_orphaned_requests_total 0:\n{metrics}"
    );
    assert!(
        metrics.contains("ws_relay_seamless_handovers_total 1"),
        "expected ws_relay_seamless_handovers_total 1:\n{metrics}"
    );

    let _ = client.close(None).await;
    done.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn stalled_replay_timeout_marks_rpc_request_orphaned_and_closes_client_with_1012() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--max-buffer-bytes",
        "33554432",
        "--ws-connect-timeout-ms",
        "400",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (done, rx) = watch::channel(false);
    let task = tokio::spawn(serve(cfg, front, rx));

    let (client, backend) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
        async { tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client.unwrap();
    let mut backend = backend.unwrap();

    // Trigger handover via 1012.
    backend
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "rolling restart".into(),
        })))
        .await
        .unwrap();

    // Accept TCP for the second upstream, hold handshake while client buffers enough RPC Request
    // payload to fill the kernel TCP send buffer so replay_and_flush stalls and hits timeout_at.
    let (sock2, _) = tokio::time::timeout(Duration::from_secs(2), back_listener.accept())
        .await
        .unwrap()
        .unwrap();
    let pad = "p".repeat(900_000);
    for i in 0..16 {
        client
            .send(Message::Text(
                format!(r#"{{"_tag":"Request","id":"r{i}","tag":"cmd","payload":"{pad}"}}"#).into(),
            ))
            .await
            .unwrap();
    }
    client
        .send(Message::Ping(Bytes::from_static(b"sync")))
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

    // Complete handshake on sock2, then deliberately never read so replay_and_flush stalls until
    // ws_connect_timeout_ms cancels it mid-send.
    let _stalled_backend2 = tokio_tungstenite::accept_async(sock2).await.unwrap();

    // Client MUST receive Close(1012) because the in-progress RPC request was tracked before send.
    let close_msg = tokio::time::timeout(Duration::from_secs(3), client.next())
        .await
        .expect("client should receive Close(1012) on stalled replay timeout")
        .expect("client stream open")
        .expect("valid close frame");
    match close_msg {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Restart),
        other => panic!("expected Close(1012) on stalled replay timeout, got {other:?}"),
    }

    let metrics = get_metrics_text(front_addr).await;
    assert!(
        !metrics.contains("ws_relay_orphaned_requests_total 0\n"),
        "expected ws_relay_orphaned_requests_total >= 1 after stalled replay timeout:\n{metrics}"
    );

    done.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn replay_timeout_preserves_buffered_non_rpc_frame_for_next_reconnect() {
    use clap::Parser;
    use serde_json::Value;
    use std::collections::BTreeSet;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--max-buffer-bytes",
        "33554432",
        "--ws-connect-timeout-ms",
        "400",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (done, rx) = watch::channel(false);
    let task = tokio::spawn(serve(cfg, front, rx));

    let (client, backend) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
        async { tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client.unwrap();
    let mut backend = backend.unwrap();

    // Trigger handover via 1012.
    backend
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "rolling restart".into(),
        })))
        .await
        .unwrap();

    // Accept TCP for the second upstream, hold handshake while client buffers enough non-RPC
    // frames to fill the kernel TCP send buffer so replay_and_flush stalls and hits timeout_at.
    let (sock2, _) = tokio::time::timeout(Duration::from_secs(2), back_listener.accept())
        .await
        .unwrap()
        .unwrap();
    let total_frames = 16usize;
    let pad = "p".repeat(900_000);
    for i in 0..total_frames {
        client
            .send(Message::Text(
                format!(r#"{{"type":"event","seq":{i},"pad":"{pad}"}}"#).into(),
            ))
            .await
            .unwrap();
    }
    client
        .send(Message::Ping(Bytes::from_static(b"sync")))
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

    // Complete handshake on sock2, then deliberately never read so replay_and_flush stalls until
    // ws_connect_timeout_ms cancels it mid-send.
    let mut stalled_backend2 = tokio_tungstenite::accept_async(sock2).await.unwrap();

    // After timeout_at cancels sock2, the relay must reconnect to sock3 and deliver the stalled
    // non-RPC frame (plus all remaining buffered frames) without dropping any frame.
    let (sock3, _) = tokio::time::timeout(Duration::from_secs(3), back_listener.accept())
        .await
        .expect("relay should reconnect after stalled non-RPC replay timeout")
        .unwrap();
    let mut backend3 = tokio_tungstenite::accept_async(sock3).await.unwrap();

    // Drain any complete frames that made it into sock2's kernel buffer before cancellation.
    let mut delivered = BTreeSet::new();
    let mut on_backend2 = 0usize;
    while let Ok(Some(Ok(Message::Text(text)))) =
        tokio::time::timeout(Duration::from_millis(200), stalled_backend2.next()).await
    {
        if let Ok(val) = serde_json::from_str::<Value>(&text)
            && let Some(seq) = val.get("seq").and_then(Value::as_u64)
        {
            delivered.insert(seq as usize);
            on_backend2 += 1;
        }
    }
    assert!(
        on_backend2 < total_frames,
        "expected sock2 to stall before receiving all {total_frames} frames, got {on_backend2}"
    );

    // Send a sentinel frame from client after reconnect so we know when backend3 has received
    // everything that was buffered.
    client
        .send(Message::Text(r#"{"type":"sentinel"}"#.into()))
        .await
        .unwrap();

    let mut on_backend3 = 0usize;
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(3), backend3.next())
            .await
            .expect("backend3 should receive remaining buffered frames and sentinel")
            .expect("backend3 stream open")
            .expect("valid ws frame");
        if let Message::Text(text) = msg {
            let val: Value = serde_json::from_str(&text).unwrap();
            if val.get("type").and_then(Value::as_str) == Some("sentinel") {
                break;
            }
            if let Some(seq) = val.get("seq").and_then(Value::as_u64) {
                delivered.insert(seq as usize);
                on_backend3 += 1;
            }
        }
    }

    assert!(
        on_backend3 > 0,
        "expected backend3 to receive at least the stalled frame"
    );
    let expected: BTreeSet<usize> = (0..total_frames).collect();
    assert_eq!(
        delivered, expected,
        "stalled non-RPC frame was lost across replay timeout (backend2={on_backend2}, backend3={on_backend3})"
    );

    done.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn in_flight_request_count_and_byte_caps_close_client_with_1008() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    // 1. Count cap: max 2 in-flight requests.
    {
        let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let front_addr = front.local_addr().unwrap();
        let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let back_addr = back_listener.local_addr().unwrap();

        let cfg = RuntimeConfig::from_config(&Config::parse_from([
            "ws-relay",
            "--listen",
            &front_addr.to_string(),
            "--upstream",
            &format!("http://{back_addr}"),
            "--max-inflight-requests",
            "2",
            "--max-inflight-request-bytes",
            "4096",
        ]))
        .unwrap();
        let (done, rx) = watch::channel(false);
        let task = tokio::spawn(serve(cfg, front, rx));

        let (client, backend) = tokio::join!(
            tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
            async {
                tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await
            }
        );
        let (mut client, _) = client.unwrap();
        let mut backend = backend.unwrap();

        let r1 = Message::Text(r#"{"_tag":"Request","id":"c1","tag":"cmd"}"#.into());
        let r2 = Message::Text(r#"{"_tag":"Request","id":"c2","tag":"cmd"}"#.into());
        let r3 = Message::Text(r#"{"_tag":"Request","id":"c3","tag":"cmd"}"#.into());

        client.send(r1.clone()).await.unwrap();
        assert_eq!(backend.next().await.unwrap().unwrap(), r1);
        client.send(r2.clone()).await.unwrap();
        assert_eq!(backend.next().await.unwrap().unwrap(), r2);

        // 3rd unanswered request exceeds count limit of 2 -> relay closes client with 1008.
        client.send(r3).await.unwrap();
        let close_msg = tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .expect("client should receive Close(1008)")
            .expect("client stream open")
            .expect("valid close frame");
        match close_msg {
            Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Policy),
            other => panic!("expected Close(1008) on count limit overflow, got {other:?}"),
        }

        // Upstream should receive Close (not r3), and active_websockets should return to 0.
        let up_next = tokio::time::timeout(Duration::from_secs(2), backend.next())
            .await
            .expect("upstream should observe close");
        assert!(
            matches!(up_next, None | Some(Ok(Message::Close(_))) | Some(Err(_))),
            "upstream must not receive excess request r3, got {up_next:?}"
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let metrics = loop {
            let m = get_metrics_text(front_addr).await;
            if m.contains("ws_relay_active_websockets 0") || tokio::time::Instant::now() >= deadline
            {
                break m;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        };
        assert!(
            metrics.contains("ws_relay_active_websockets 0"),
            "session state should be dropped after 1008 close:\n{metrics}"
        );

        done.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    // 2. Byte cap: max 16 bytes of in-flight request IDs.
    {
        let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let front_addr = front.local_addr().unwrap();
        let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let back_addr = back_listener.local_addr().unwrap();

        let cfg = RuntimeConfig::from_config(&Config::parse_from([
            "ws-relay",
            "--listen",
            &front_addr.to_string(),
            "--upstream",
            &format!("http://{back_addr}"),
            "--max-inflight-requests",
            "100",
            "--max-inflight-request-bytes",
            "16",
        ]))
        .unwrap();
        let (done, rx) = watch::channel(false);
        let task = tokio::spawn(serve(cfg, front, rx));

        let (client, backend) = tokio::join!(
            tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
            async {
                tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await
            }
        );
        let (mut client, _) = client.unwrap();
        let mut backend = backend.unwrap();

        let b1 = Message::Text(r#"{"_tag":"Request","id":"0123456789","tag":"cmd"}"#.into()); // 10 bytes
        let b2 = Message::Text(r#"{"_tag":"Request","id":"abcdefghij","tag":"cmd"}"#.into()); // +10 = 20 > 16

        client.send(b1.clone()).await.unwrap();
        assert_eq!(backend.next().await.unwrap().unwrap(), b1);

        client.send(b2).await.unwrap();
        let close_msg = tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .expect("client should receive Close(1008)")
            .expect("client stream open")
            .expect("valid close frame");
        match close_msg {
            Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Policy),
            other => panic!("expected Close(1008) on byte limit overflow, got {other:?}"),
        }

        let up_next = tokio::time::timeout(Duration::from_secs(2), backend.next())
            .await
            .expect("upstream should observe close");
        assert!(
            matches!(up_next, None | Some(Ok(Message::Close(_))) | Some(Err(_))),
            "upstream must not receive excess request b2, got {up_next:?}"
        );

        done.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn gap_buffered_request_and_interrupt_does_not_trigger_false_1012_on_next_handover() {
    use clap::Parser;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let back_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let back_addr = back_listener.local_addr().unwrap();

    let cfg = RuntimeConfig::from_config(&Config::parse_from([
        "ws-relay",
        "--listen",
        &front_addr.to_string(),
        "--upstream",
        &format!("http://{back_addr}"),
        "--record-match",
        "effect-stream:orchestration.subscribeThread",
        "--reconnect-initial-ms",
        "20",
        "--reconnect-stable-ms",
        "50",
        "--reconnect-timeout-ms",
        "5000",
    ]))
    .unwrap();
    let (done, rx) = watch::channel(false);
    let task = tokio::spawn(serve(cfg, front, rx));

    let (client, backend) = tokio::join!(
        tokio_tungstenite::connect_async(format!("ws://{front_addr}/ws")),
        async { tokio_tungstenite::accept_async(back_listener.accept().await.unwrap().0).await }
    );
    let (mut client, _) = client.unwrap();
    let mut backend1 = backend.unwrap();

    // First handover via 1012.
    backend1
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart 1".into(),
        })))
        .await
        .unwrap();

    let (sock2, _) = tokio::time::timeout(Duration::from_secs(2), back_listener.accept())
        .await
        .unwrap()
        .unwrap();

    // Buffer both Request and its Interrupt during the disconnect gap.
    let req = Message::Text(r#"{"_tag":"Request","id":"gap-cancel","tag":"cmd"}"#.into());
    let intr = Message::Text(r#"{"_tag":"Interrupt","requestId":"gap-cancel"}"#.into());
    client.send(req.clone()).await.unwrap();
    client.send(intr.clone()).await.unwrap();
    client
        .send(Message::Ping(Bytes::from_static(b"sync")))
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
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), backend2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        req
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), backend2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        intr
    );

    // Second handover via 1012: because Interrupt was processed during flush, "gap-cancel" must
    // NOT be considered orphaned and downstream must stay open seamlessly.
    backend2
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "restart 2".into(),
        })))
        .await
        .unwrap();

    let (sock3, _) = tokio::time::timeout(Duration::from_secs(2), back_listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut backend3 = tokio_tungstenite::accept_async(sock3).await.unwrap();

    let after = Message::Text(r#"{"_tag":"Request","id":"after-ok","tag":"cmd"}"#.into());
    client.send(after.clone()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), backend3.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        after
    );

    let metrics = get_metrics_text(front_addr).await;
    assert!(
        metrics.contains("ws_relay_orphaned_requests_total 0"),
        "expected no false orphaned request on second handover:\n{metrics}"
    );

    let _ = client.close(None).await;
    done.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
