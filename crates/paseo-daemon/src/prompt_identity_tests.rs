//! Single-writer native prompt confirmation (§51), isolated offline peers only.
use super::*;
use crate::{dispatch::SessionDispatcher, provider_runs::ProviderLaunchConfig};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tokio::time::timeout;

const AGENT: &str = "00000000-0000-4000-8000-000000000790";
const SOURCE: &str = "00000000-0000-4000-8000-000000000100";
fn user(turn: &str, client: &str) -> Value {
    json!({"type":"timeline","provider":"claude","turnId":turn,"item":{"type":"user_message","messageId":client,"clientMessageId":client,"text":"offline"}})
}
fn request(client: &str) -> Value {
    json!({"agentId":AGENT,"messageId":client,"text":"offline"})
}
async fn create(dispatcher: &SessionDispatcher, cwd: &Path) {
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"claude","cwd":cwd}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
}
fn public(entries: Vec<Value>) -> Vec<Value> {
    entries
        .into_iter()
        .map(|entry| {
            let entry: paseo_protocol::AgentTimelineEntry = serde_json::from_value(entry).unwrap();
            serde_json::to_value(entry).unwrap()
        })
        .collect()
}
fn identities(snapshot: &paseo_storage::TimelineSnapshot) -> Vec<Value> {
    let mut rows = vec![];
    snapshot
        .scan(|row| {
            if row.entry.item["type"] == "user_message" {
                rows.push(serde_json::to_value(row).unwrap());
            }
            Ok(())
        })
        .unwrap();
    rows
}
async fn idle(dispatcher: &SessionDispatcher) {
    timeout(Duration::from_secs(4), async {
        while dispatcher.storage().agents.get(AGENT).unwrap().last_status == "running" {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        dispatcher.storage().agents.get(AGENT).unwrap().last_status,
        "idle"
    );
}

#[tokio::test]
async fn writer_confirmation_is_fenced_idempotent_and_does_not_emit_or_mutate_receipts() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    create(&dispatcher, home.path()).await;
    let timeline = dispatcher.timeline_for_test();
    let token = timeline
        .begin_run(AGENT, user("turn", "client"), "fingerprint".into())
        .await
        .unwrap();
    let old = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let path = home.path().join(format!("timelines/{AGENT}.jsonl"));
    let source = fs::read(&path).unwrap();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    assert!(
        timeline
            .confirm_prompt(AGENT, token, "wrong-turn", "native")
            .await
            .is_err()
    );
    assert!(
        timeline
            .confirm_prompt(AGENT, token, "turn", "native")
            .await
            .unwrap()
    );
    assert!(
        timeline
            .confirm_prompt(AGENT, token, "turn", "native")
            .await
            .unwrap()
    );
    assert!(
        timeline
            .confirm_prompt(AGENT, token, "turn", "conflict")
            .await
            .is_err()
    );
    let new = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(old.head, new.head);
    assert_eq!(
        public(
            old.view
                .select("tail", None, 0, false, old.head, 1024 * 1024)
                .unwrap()
                .entries
        ),
        public(
            new.view
                .select("tail", None, 0, false, new.head, 1024 * 1024)
                .unwrap()
                .entries
        )
    );
    assert!(
        identities(&old.manifest)[0]
            .get("providerMessageId")
            .is_none()
    );
    assert_eq!(identities(&new.manifest)[0]["providerMessageId"], "native");
    assert_eq!(fs::read(path).unwrap(), source);
    assert!(
        timeline
            .receipt(AGENT, "client", "fingerprint")
            .await
            .unwrap()
    );
    assert!(
        timeout(Duration::from_millis(20), live.recv())
            .await
            .is_err()
    );
    // Cancel invalidates even a previously valid confirmation token.
    timeline.cancel_run(AGENT).await.unwrap();
    assert_eq!(
        timeline
            .confirm_prompt(AGENT, token, "turn", "native")
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    let next = timeline
        .begin_run(AGENT, user("next", "next"), "next".into())
        .await
        .unwrap();
    assert_eq!(
        timeline
            .confirm_prompt(AGENT, token, "turn", "native")
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert!(
        timeline
            .confirm_prompt(AGENT, next, "next", "native-next")
            .await
            .unwrap()
    );
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn accepted_confirmation_survives_a_lost_response_and_combined_receipts_share_a_native_batch()
{
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    create(&dispatcher, home.path()).await;
    let timeline = dispatcher.timeline_for_test();
    let token = timeline
        .begin_run(AGENT, user("one", "one"), "one".into())
        .await
        .unwrap();
    let (tx, rx) = oneshot::channel();
    timeline
        .cell(AGENT)
        .await
        .unwrap()
        .send(Command::ConfirmPrompt(
            token,
            "one".into(),
            "native-one".into(),
            tx,
        ))
        .await
        .unwrap();
    drop(rx);
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(
        identities(&snapshot.manifest)[0]["providerMessageId"],
        "native-one"
    );
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_completed","provider":"claude","turnId":"one"}),
        )
        .await
        .unwrap();
    let token = timeline
        .begin_batch(
            AGENT,
            vec![
                (user("batch", "a"), "a".into()),
                (user("batch", "b"), "b".into()),
            ],
        )
        .await
        .unwrap();
    let (tx, rx) = oneshot::channel();
    timeline
        .cell(AGENT)
        .await
        .unwrap()
        .send(Command::ConfirmPrompt(
            token,
            "batch".into(),
            "native-batch".into(),
            tx,
        ))
        .await
        .unwrap();
    drop(rx);
    assert!(
        timeline
            .confirm_prompt(AGENT, token, "batch", "native-batch")
            .await
            .unwrap()
    );
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    for row in &identities(&snapshot.manifest)[1..] {
        assert_eq!(row["providerMessageId"], "native-batch");
        assert_eq!(row["providerPromptBatchStartSeq"], 2);
    }
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_wire_uuid_is_durable_and_recovery_uses_it_before_admitting_the_next_receipt() {
    let home = tempfile::tempdir().unwrap();
    let binary = home.path().join("claude-peer");
    fs::write(
        &binary,
        include_str!("../../paseo-providers/tests/fixtures/history_claude.py"),
    )
    .unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let config = ProviderLaunchConfig {
        claude: binary,
        max_processes: 1,
        startup_timeout: Duration::from_secs(3),
        shutdown_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
        .await
        .unwrap();
    create(&dispatcher, home.path()).await;
    for client in ["a", "b"] {
        dispatcher
            .provider_runs()
            .send(&request(client))
            .await
            .unwrap();
        idle(&dispatcher).await;
    }
    let wire_path = home.path().join("provider-home/wire.jsonl");
    let wire: Vec<Value> = fs::read_to_string(&wire_path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|row: &Value| row["type"] == "user")
        .collect();
    assert_eq!(wire.len(), 2);
    let timeline = dispatcher.timeline_for_test();
    let before = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let rows = identities(&before.manifest);
    assert_eq!(rows.len(), 2);
    for index in 0..2 {
        assert_eq!(rows[index]["providerMessageId"], wire[index]["uuid"]);
        assert_ne!(rows[index]["item"]["messageId"], wire[index]["uuid"]);
        assert_eq!(
            rows[index]["item"]["messageId"],
            rows[index]["item"]["clientMessageId"]
        );
    }
    // Normal duplicate sends remain receipt replays and never launch a process.
    dispatcher
        .provider_runs()
        .send(&request("a"))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(&wire_path)
            .unwrap()
            .lines()
            .filter(|line| serde_json::from_str::<Value>(line).unwrap()["type"] == "user")
            .count(),
        2
    );
    timeline
        .request(AGENT, |tx| {
            Command::Rewind(
                retirement::RewindCommand::Begin {
                    intent_id: "pending".into(),
                    message_id: "b".into(),
                },
                tx,
            )
        })
        .await
        .unwrap();
    dispatcher.shutdown().await;
    let encoded: String = home
        .path()
        .to_str()
        .unwrap()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let transcript = home
        .path()
        .join("provider-home/.claude/projects")
        .join(encoded)
        .join(format!("{SOURCE}.jsonl"));
    let raw = fs::read_to_string(&transcript).unwrap();
    assert_eq!(raw.lines().count(), 2);
    fs::write(&transcript, format!("{}\n", raw.lines().next().unwrap())).unwrap();
    let restarted = SessionDispatcher::open_with_providers(home.path(), config)
        .await
        .unwrap();
    restarted.provider_runs().send(&request("c")).await.unwrap();
    idle(&restarted).await;
    let control = restarted.storage().timelines.control(AGENT).await.unwrap();
    assert!(control.rewind.is_none());
    assert_eq!(control.retirements.len(), 1);
    assert_eq!(
        control.retirements[0].retire_from_seq,
        rows[1]["seq"].as_u64().unwrap()
    );
    let manifest = restarted.storage().timelines.snapshot(AGENT).await.unwrap();
    let rows = identities(&manifest);
    assert_eq!(rows.len(), 3, "retired receipt remains in source");
    assert!(rows.iter().all(|row| row["providerMessageId"].is_string()));
    assert!(
        identities(&before.manifest)
            .iter()
            .all(|row| row["providerMessageId"].is_string())
    );
    let page = manifest
        .replay("claude".into())
        .unwrap()
        .select("tail", None, 0, false, manifest.head, 1024 * 1024)
        .unwrap();
    let clients: Vec<_> = page
        .entries
        .iter()
        .filter(|row| row["item"]["type"] == "user_message")
        .map(|row| row["item"]["clientMessageId"].clone())
        .collect();
    assert_eq!(clients, vec![json!("a"), json!("c")]);
    assert_ne!(
        restarted.initial_state()["payload"]["features"]["timelineRewindOperations"],
        true
    );
    assert!(
        !restarted.initial_state()["payload"]["features"]
            .as_object()
            .unwrap()
            .iter()
            .any(|(name, value)| name == "timelineRewindOperations" && value == true)
    );
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_prompt_confirmation_joins_the_process_and_keeps_the_receipt_non_redeliverable() {
    let home = tempfile::tempdir().unwrap();
    let binary = home.path().join("claude-peer");
    let peer = include_str!("../../paseo-providers/tests/fixtures/history_claude.py").replace(
        "    elif frame['type'] == 'user':",
        &format!("    elif frame['type'] == 'user':\n        fault = home.parent / 'timelines/{AGENT}.prompts.json'\n        if not (home / 'fault-once').exists():\n            fault.mkdir()\n            (home / 'fault-once').touch()")
    );
    fs::write(&binary, peer).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let config = ProviderLaunchConfig {
        claude: binary,
        max_processes: 1,
        startup_timeout: Duration::from_secs(3),
        shutdown_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
        .await
        .unwrap();
    create(&dispatcher, home.path()).await;
    let identity = home.path().join(format!("timelines/{AGENT}.prompts.json"));
    assert!(
        dispatcher
            .provider_runs()
            .send(&request("failed-identity"))
            .await
            .is_err()
    );
    let pid: i32 = fs::read_to_string(home.path().join("provider-home/pid"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        -1,
        "failed confirmation must join its process"
    );
    fs::remove_dir(identity).unwrap();
    // Corrupt metadata deliberately blocks projection/lifecycle until repaired.
    dispatcher
        .timeline_for_test()
        .cancel_run(AGENT)
        .await
        .unwrap();
    let before = fs::read(home.path().join("provider-home/wire.jsonl")).unwrap();
    let replay = dispatcher
        .provider_runs()
        .send(&request("failed-identity"))
        .await
        .unwrap();
    assert!(matches!(
        replay,
        crate::provider_runs::SendOutcome::Replayed
    ));
    assert_eq!(
        fs::read(home.path().join("provider-home/wire.jsonl")).unwrap(),
        before
    );
    let snapshot = dispatcher
        .storage()
        .timelines
        .snapshot(AGENT)
        .await
        .unwrap();
    assert_eq!(identities(&snapshot).len(), 1);
    assert!(identities(&snapshot)[0].get("providerMessageId").is_none());
    // The failed process returned its single slot; another distinct request may run.
    dispatcher
        .provider_runs()
        .send(&request("next"))
        .await
        .unwrap();
    idle(&dispatcher).await;
    let snapshot = dispatcher
        .storage()
        .timelines
        .snapshot(AGENT)
        .await
        .unwrap();
    assert_eq!(identities(&snapshot).len(), 2);
    assert!(identities(&snapshot)[1]["providerMessageId"].is_string());
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_native_batch_confirms_each_receipt_once_and_recovers_as_a_whole_after_restart() {
    use crate::durable_queue::QueuedTurn;
    for retired in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("claude-peer");
        fs::write(
            &binary,
            include_str!("../../paseo-providers/tests/fixtures/history_claude.py"),
        )
        .unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let config = ProviderLaunchConfig {
            claude: binary,
            max_processes: 1,
            startup_timeout: Duration::from_secs(3),
            shutdown_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
            .await
            .unwrap();
        create(&dispatcher, home.path()).await;
        let runs = dispatcher.provider_runs();
        runs.send(&request("prefix")).await.unwrap();
        idle(&dispatcher).await;
        for id in ["a", "b", "c"] {
            let mut fingerprint = request(id);
            fingerprint.as_object_mut().unwrap().remove("messageId");
            fingerprint["activeTurnBehavior"] = json!("interrupt");
            runs.queue()
                .enqueue(
                    AGENT,
                    QueuedTurn {
                        id: id.into(),
                        seq: 0,
                        enqueued_at: "offline".into(),
                        text: "offline".into(),
                        message_id: Some(id.into()),
                        images: vec![],
                        fingerprint: paseo_storage::request_fingerprint(&fingerprint),
                        sender: json!({"kind":"user"}),
                        // The prefix's automatic drain can run after idle(). Keep
                        // this whole batch held until explicit promotion.
                        held: true,
                        dispatching: false,
                        urgent: false,
                        provider_switch: None,
                        session_mode: None,
                    },
                )
                .await
                .unwrap();
        }
        // Use the same per-agent lock as the automatic drain while releasing
        // and claiming the batch.
        let promoted = dispatcher
            .dispatch(json!({
                "type":"agent.queue.promote.request", "requestId":"promote",
                "agentId":AGENT, "messageId":"c", "activeTurnBehavior":"interrupt"
            }))
            .await;
        assert_eq!(promoted["payload"]["promoted"], true, "{promoted}");
        assert_eq!(promoted["payload"]["dispatchedIds"], json!(["a", "b", "c"]));
        idle(&dispatcher).await;
        assert!(runs.queue().list(AGENT).await.unwrap().is_empty());
        let wire_path = home.path().join("provider-home/wire.jsonl");
        let wire: Vec<Value> = fs::read_to_string(&wire_path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|row: &Value| row["type"] == "user")
            .collect();
        assert_eq!(
            wire.len(),
            2,
            "three receipts travel as one real native prompt"
        );
        let timeline = dispatcher.timeline_for_test();
        let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
        let rows = identities(&snapshot.manifest);
        assert_eq!(rows.len(), 4);
        let batch_start = rows[1]["seq"].as_u64().unwrap();
        for row in &rows[1..] {
            assert_eq!(row["providerMessageId"], wire[1]["uuid"]);
            assert_eq!(row["providerPromptBatchStartSeq"], batch_start);
        }
        let before_retry = fs::read(&wire_path).unwrap();
        for id in ["a", "b", "c"] {
            assert!(matches!(
                runs.send(&request(id)).await.unwrap(),
                crate::provider_runs::SendOutcome::Replayed
            ));
        }
        assert_eq!(fs::read(&wire_path).unwrap(), before_retry);
        timeline
            .request(AGENT, |tx| {
                Command::Rewind(
                    retirement::RewindCommand::Begin {
                        intent_id: "pending-batch".into(),
                        message_id: "c".into(),
                    },
                    tx,
                )
            })
            .await
            .unwrap();
        dispatcher.shutdown().await;
        let encoded: String = home
            .path()
            .to_str()
            .unwrap()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        let transcript = home
            .path()
            .join("provider-home/.claude/projects")
            .join(encoded)
            .join(format!("{SOURCE}.jsonl"));
        let raw = fs::read_to_string(&transcript).unwrap();
        assert_eq!(raw.lines().count(), 2);
        if retired {
            fs::write(&transcript, format!("{}\n", raw.lines().next().unwrap())).unwrap();
        }
        let restarted = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        restarted
            .provider_runs()
            .send(&request("after-recovery"))
            .await
            .unwrap();
        idle(&restarted).await;
        let control = restarted.storage().timelines.control(AGENT).await.unwrap();
        assert!(control.rewind.is_none());
        assert_eq!(control.retirements.len(), usize::from(retired));
        if retired {
            assert_eq!(control.retirements[0].retire_from_seq, batch_start);
        }
        let current = restarted.storage().timelines.snapshot(AGENT).await.unwrap();
        let page = current.replay("claude".into()).unwrap().rows().unwrap();
        let clients: Vec<_> = page
            .iter()
            .filter(|r| r["item"]["type"] == "user_message")
            .map(|r| r["item"]["clientMessageId"].as_str().unwrap())
            .collect();
        assert_eq!(
            clients,
            if retired {
                vec!["prefix", "after-recovery"]
            } else {
                vec!["prefix", "a", "b", "c", "after-recovery"]
            }
        );
        assert_eq!(
            identities(&snapshot.manifest),
            rows,
            "old frozen snapshot retains all confirmed receipts"
        );
        restarted.shutdown().await;
    }
}
