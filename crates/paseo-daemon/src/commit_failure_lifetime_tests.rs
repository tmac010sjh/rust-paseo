//! A failed append must not strand the active generation or its pre-armed waiters.
use super::*;
use futures_util::poll;
use std::fs;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_outage_during_output_fails_once_and_releases_the_running_generation() {
    timeout(Duration::from_secs(30), exercise())
        .await
        .expect("commit failure stranded a worker or waiter");
}

async fn exercise() {
    let mut case = Replay::open().await;
    let d = case.f.dispatcher.clone();
    let id = case.f.agent.clone();
    let peer = case.f.home.path().join("claude-peer");
    let source = fs::read_to_string(&peer).unwrap();
    let gate = "                    wait_gate(text)";
    assert!(source.contains(gate));
    let release = r#"                    wait_gate(text)
                    if text == 'audit:disk':
                        emit({'type':'stream_event','session_id':native,'event':{'type':'content_block_delta',
                              'index':0,'delta':{'type':'text_delta','text':'not-committed'}}})"#;
    fs::write(&peer, source.replacen(gate, release, 1)).unwrap();
    let ack = case.send("owner", "audit:disk", "interrupt").await.unwrap();
    assert_eq!(ack["payload"]["accepted"], true);
    let mut gate = case.gate("audit:disk").await;
    let turn = case.event("turn_started").await;
    let frame = case.live.recv().await.unwrap();
    let head = &frame["payload"];
    assert_eq!(head["event"]["item"]["text"], "audit:disk");
    assert_eq!(head["seq"], 2);
    let running = d.manager().get(&id).await.unwrap();
    let wait = |rid: &str| json!({"type":"wait_for_finish_request","requestId":rid,"agentId":id});
    let mut waiter = Box::pin(tokio::task::unconstrained(d.dispatch(wait("before"))));
    assert!(poll!(&mut waiter).is_pending());
    let timeline = d.timeline_for_test();
    // A second subscribe goes through the same writer and fences waiter installation.
    let mut witness = timeline.subscribe(&id, None).await.unwrap();
    assert!(poll!(&mut waiter).is_pending());
    let path = case
        .f
        .home
        .path()
        .join("timelines")
        .join(format!("{id}.jsonl"));
    let saved = path.with_extension("saved");
    let prefix = fs::read(&path).unwrap();
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    gate.write_all(b"G").await.unwrap();
    while case.f.runs.inner.active.read(&id, |r| r.is_some()).await {
        tokio::task::yield_now().await;
    }
    let settled = d.manager().get(&id).await.unwrap();
    assert_eq!(
        settled.phase,
        AgentPhase::Idle,
        "driver exited without settling its generation"
    );
    assert_eq!(settled.revision, running.revision + 1);
    let terminal = case
        .live
        .recv()
        .now_or_never()
        .expect("missing live failure")
        .unwrap();
    assert_eq!(witness.recv().await.unwrap(), terminal);
    let event = &terminal["payload"]["event"];
    let summary = "[PROVIDER_EVENT_COMMIT_FAILED] Provider event could not be committed";
    assert_eq!(event["type"], "turn_failed");
    assert_eq!(event["turnId"], turn);
    assert_eq!(event["code"], "PROVIDER_EVENT_COMMIT_FAILED");
    assert_eq!(event["error"], summary);
    assert!(terminal["payload"].get("seq").is_none());
    assert!(!terminal.to_string().contains("not-committed"));
    case.terminals.push((turn, "turn_failed".into()));
    case.settled(1).await;
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), prefix);
    for (rid, answer) in [
        ("before", waiter.await),
        ("after", d.dispatch(wait("after")).await),
    ] {
        assert_eq!(answer["type"], "wait_for_finish_response");
        assert_eq!(answer["payload"]["requestId"], rid);
        assert_eq!(answer["payload"]["error"], summary);
        assert_eq!(answer["payload"]["status"], "error");
        assert_eq!(answer["payload"]["final"]["lastError"], summary);
        assert_eq!(answer["payload"]["lastMessage"], "audit:disk");
    }
    case.cancel().await;
    assert_eq!(d.manager().get(&id).await.unwrap(), settled);
    assert!(witness.recv().now_or_never().is_none());
    let retry = case.send("retry", "ok", "interrupt").await.unwrap();
    assert_eq!(retry["payload"]["accepted"], true);
    let next = case.event("turn_started").await;
    assert_eq!(case.event("turn_completed").await, next);
    case.settled(2).await;
    let rows = d.storage().timelines.tail(&id, 8).await.unwrap().rows;
    assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 2, 3, 4]);
    assert_eq!(rows[2].entry.item["clientMessageId"], "retry");
    assert_eq!(rows[3].entry.item["text"], "ok");
    d.shutdown().await;
}
