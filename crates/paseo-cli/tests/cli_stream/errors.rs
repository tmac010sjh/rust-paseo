use super::*;

fn entry(peer: &Peer, id: &str, status: &str) -> Value {
    json!({"agent":{"id":id,"cwd":peer.home.path(),"provider":"pi","status":status,
        "createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}})
}

#[tokio::test]
async fn batch_stop_reports_only_acknowledged_targets_on_peer_loss() {
    timeout(Duration::from_secs(10),async {
        let peer = Peer::new().await;
        let child = peer.cli(&["stop","--cwd","."]).spawn().unwrap();
        let pid = child.id().unwrap();
        let mut ws = peer.hello().await;
        send(&mut ws,"status",json!({"status":"server_info"})).await;
        let mut other = entry(&peer,"elsewhere","running");
        other["agent"]["cwd"] = json!(peer.home.path().join("other"));
        let first = reply(&mut ws,"fetch_agents_request","fetch_agents_response",json!({
            "entries":[entry(&peer,"done","idle"),other,entry(&peer,"first","running")],
            "pageInfo":{"hasMore":true,"nextCursor":"more"}
        })).await;
        assert_eq!(first["filter"]["includeBackground"],true);
        let page = reply(&mut ws,"fetch_agents_request","fetch_agents_response",json!({
            "entries":[entry(&peer,"second","running")],"pageInfo":{"hasMore":false}
        })).await;
        assert_eq!(page["page"]["cursor"],"more");
        let ack = reply(&mut ws,"cancel_agent_request","cancel_agent_response",json!({"accepted":true})).await;
        assert_eq!(ack["agentId"],"first");
        let frame = receive(&mut ws).await;
        assert_eq!(frame["message"]["type"],"cancel_agent_request");
        assert_eq!(frame["message"]["agentId"],"second");
        ws.close(None).await.unwrap();
        let out = wait(child).await;
        assert_eq!(out.status.code(),Some(1));
        assert!(out.stdout.is_empty());
        let doc:Value=serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(doc["error"]["code"],"DAEMON_CONNECTION_LOST");
        let details = doc["error"]["details"].as_str().unwrap();
        assert!(details.starts_with(&format!("phase=cancel_agent; currentAgent=second; confirmedStopped=[\"first\"]; requestPrefix=cli-{pid}-;")));
    }).await.expect("stop stalled");
}

#[tokio::test]
async fn unknown_or_ambiguous_prefix_never_cancels_an_agent() {
    for (error, ids) in [
        ("AGENT_NOT_FOUND", vec!["abc"]),
        ("AMBIGUOUS_AGENT_ID", vec!["id-a", "id-b"]),
    ] {
        let peer = Peer::new().await;
        let child = peer.cli(&["stop", "id"]).spawn().unwrap();
        let mut ws = timeout(Duration::from_secs(5), peer.hello()).await.unwrap();
        send(&mut ws, "status", json!({"status":"server_info"})).await;
        let fetch = reply(
            &mut ws,
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":null}),
        )
        .await;
        assert_eq!(fetch["agentId"], "id");
        let entries: Vec<_> = ids.iter().map(|id| entry(&peer, id, "running")).collect();
        let lookup = reply(
            &mut ws,
            "fetch_agents_request",
            "fetch_agents_response",
            json!({"entries":entries}),
        )
        .await;
        assert_eq!(lookup["filter"]["includeArchived"], true);
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        let doc: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(doc["error"]["code"], error);
        assert!(
            doc["error"]["details"]
                .as_str()
                .unwrap()
                .contains("phase=resolve_agents; currentAgent=id; confirmedStopped=[]")
        );
        assert!(!matches!(ws.next().await, Some(Ok(Message::Text(_)))));
    }
}

#[tokio::test]
async fn subscription_buffer_overflow_fails_without_a_partial_snapshot() {
    timeout(Duration::from_secs(10), async {
        let peer = Peer::new().await;
        let child = peer.cli(&["logs", "a", "--follow"]).spawn().unwrap();
        let mut ws = peer.hello().await;
        send(&mut ws, "status", json!({"status":"server_info"})).await;
        let fetch = reply(
            &mut ws,
            "fetch_agent_request",
            "fetch_agent_response",
            entry(&peer, "a", "running"),
        )
        .await;
        assert_eq!(fetch["agentId"], "a");
        let sub = receive(&mut ws).await;
        assert_eq!(
            sub["message"]["type"],
            "agent.timeline.set_subscription.request"
        );
        send(&mut ws, "status", json!({"status":"other"})).await;
        for seq in 1..=1025 {
            let kind = if seq == 1 {
                "agent.timeline.replacement"
            } else {
                "agent_stream"
            };
            send(
                &mut ws,
                kind,
                json!({"agentId":"a","seq":seq,"event":{"type":"timeline"}}),
            )
            .await;
        }
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        let error: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(error["error"]["code"], "TIMELINE_GAP");
        assert!(
            error["error"]["message"]
                .as_str()
                .unwrap()
                .contains("buffer exceeded")
        );
    })
    .await
    .expect("unbounded subscription buffer");
}

#[tokio::test]
async fn follow_keeps_delivering_after_the_diagnostic_reader_disconnects() {
    let peer = Peer::new().await;
    let (child, mut ws) = subscribe(&peer, false, true, None).await;
    let item = json!({"type":"assistant_message","text":"still following"});
    send(
        &mut ws,
        "agent_stream",
        json!({"agentId":"test-id","epoch":"e","seq":1,
        "event":{"type":"timeline","item":item}}),
    )
    .await;
    send(
        &mut ws,
        "agent.timeline.error",
        json!({"agentId":"test-id"}),
    )
    .await;
    let out = wait(child).await;
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(), item);
}
