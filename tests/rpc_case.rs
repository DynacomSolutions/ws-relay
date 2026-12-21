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
    let exit = text(
        serde_json::json!({"_tag":"Exit","requestId":"8","exit":{"_tag":"Success","value":null}}),
    );
    backend.send(exit.clone()).await.unwrap();
    assert_eq!(client.next().await.unwrap().unwrap(), exit);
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
