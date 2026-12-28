//! Switch writer and startup recovery without model/network use.
use super::{switches::SwitchCommand, *};
use crate::dispatch::SessionDispatcher;
use paseo_storage::{AgentRecord, ProviderSwitchInput, ProviderSwitchPhase};
use std::{path::Path, time::Duration};
use tokio::time::timeout;

const AGENT: &str = "00000000-0000-4000-8000-000000000911";

fn input(cwd: &Path) -> ProviderSwitchInput {
    serde_json::from_value(json!({"messageId":"switch-message","fromProvider":"pi",
        "fromPersistence":{"provider":"pi","id":"old-session"},"fromModel":"old-model",
        "toProvider":"codex","toConfig":{"provider":"codex","cwd":cwd,"model":"new-model","modeId":"bypassPermissions","thinkingOptionId":"high"},
        "targetPersistence":{"provider":"codex","id":"target-session"},
        "context":{"includedItems":1,"truncated":false,"charCount":100,"budgetChars":18000}})).unwrap()
}
fn marker_event() -> Value {
    json!({"type":"timeline","provider":"codex","item":{"type":"provider_switch",
        "fromProvider":"pi","toProvider":"codex","fromModel":"old-model","toModel":"new-model",
        "fromSessionId":"old-session","toSessionId":"target-session",
        "context":{"includedItems":1,"truncated":false,"charCount":100,"budgetChars":18000}}})
}
fn marker() -> TimelineEntry {
    TimelineEntry {
        timestamp: now(),
        item: marker_event()["item"].clone(),
        extra: BTreeMap::from([("provider".into(), json!("codex"))]),
    }
}
async fn seed() -> (tempfile::TempDir, tempfile::TempDir, Storage) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    storage
        .agents
        .upsert(AgentRecord {
            id: AGENT.into(),
            provider: "pi".into(),
            cwd: cwd.path().to_string_lossy().into_owned(),
            created_at: now(),
            updated_at: now(),
            workspace_id: None,
            archived_at: None,
            last_status: "idle".into(),
            labels: BTreeMap::from([("keep".into(), "label".into())]),
            metadata: BTreeMap::from([("keep".into(), json!(true))]),
            extra: BTreeMap::from([
                ("title".into(), json!("retained title")),
                ("model".into(), json!("old-model")),
                ("modeId".into(), json!("default")),
                ("thinkingOptionId".into(), json!("low")),
                (
                    "providerResume".into(),
                    json!({"provider":"pi","id":"old-session"}),
                ),
                ("controls".into(), json!({"old":true})),
                ("runtimeInfo".into(), json!({"old":true})),
                ("sessionMetrics".into(), json!({"old":true})),
            ]),
        })
        .await
        .unwrap();
    storage.timelines.append(AGENT,TimelineEntry {timestamp:now(),
        item:json!({"type":"user_message","text":"source prompt","clientMessageId":"source-message"}),
        extra:BTreeMap::from([("provider".into(),json!("pi"))])}).await.unwrap();
    (home, cwd, storage)
}
async fn writer(home: &Path) -> (Arc<SessionDispatcher>, DurableTimeline) {
    let dispatcher = SessionDispatcher::open(home).await.unwrap();
    let timeline = DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    );
    (dispatcher, timeline)
}
async fn switch(timeline: &DurableTimeline, command: SwitchCommand) -> Result<Value> {
    timeline
        .request(AGENT, |tx| Command::ProviderSwitch(command, tx))
        .await
}

#[tokio::test]
async fn switch_writer_commits_marker_before_fanout_blocks_new_run_and_retries_idempotently() {
    let (home, cwd, _) = seed().await;
    let (dispatcher, timeline) = writer(home.path()).await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let intent = switch(&timeline, SwitchCommand::Begin(Box::new(input(cwd.path()))))
        .await
        .unwrap();
    assert_eq!(
        timeline
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap()
            .head,
        1
    );
    let user = json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"blocked","clientMessageId":"blocked"}});
    assert_eq!(
        timeline
            .begin_run(AGENT, user, "blocked".into())
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    switch(&timeline, SwitchCommand::Complete("wrong-id".into()))
        .await
        .unwrap();
    assert!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_some()
    );
    let commit = || SwitchCommand::Commit {
        intent_id: intent["id"].as_str().unwrap().into(),
        event: marker_event(),
        target_persistence: None,
    };
    let wire = switch(&timeline, commit()).await.unwrap();
    assert_eq!(wire["payload"]["seq"], 2);
    assert_eq!(*live.recv().await.unwrap(), wire);
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 1)
            .await
            .unwrap()
            .rows[0]
            .seq,
        2
    );
    let control = timeline.storage.timelines.control(AGENT).await.unwrap();
    assert_eq!(control.active_segment_start_seq, 2);
    assert_eq!(
        control.provider_switch.unwrap().phase,
        ProviderSwitchPhase::MarkerCommitted
    );
    switch(
        &timeline,
        SwitchCommand::Abandon(intent["id"].as_str().unwrap().into()),
    )
    .await
    .unwrap();
    assert_eq!(switch(&timeline, commit()).await.unwrap(), wire);
    assert!(
        timeout(Duration::from_millis(30), live.recv())
            .await
            .is_err()
    );
    timeline.reconcile_provider_switch(AGENT).await.unwrap();
    assert_eq!(
        dispatcher.manager().get(AGENT).await.unwrap().provider,
        "codex"
    );
    let record = dispatcher.storage().agents.get(AGENT).unwrap();
    assert_eq!(record.provider, "codex");
    assert_eq!(
        record.extra["providerResume"],
        json!({"provider":"codex","native_id":"target-session","cwd":cwd.path()})
    );
    assert!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 10)
            .await
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(record.last_status, "closed");
    let fresh = timeline.begin_run(AGENT,json!({"type":"timeline","provider":"codex","item":{"type":"user_message","text":"fresh","clientMessageId":"fresh"}}),"fresh".into()).await.unwrap();
    timeline
        .finish_run(
            AGENT,
            fresh,
            json!({"type":"turn_completed","provider":"codex"}),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_commit_response_does_not_cancel_the_owned_transaction() {
    let (home, cwd, _) = seed().await;
    let (_, timeline) = writer(home.path()).await;
    let intent = switch(&timeline, SwitchCommand::Begin(Box::new(input(cwd.path()))))
        .await
        .unwrap();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let cell = timeline.cell(AGENT).await.unwrap();
    let (tx, rx) = oneshot::channel();
    cell.try_send(Command::ProviderSwitch(
        SwitchCommand::Commit {
            intent_id: intent["id"].as_str().unwrap().into(),
            event: marker_event(),
            target_persistence: None,
        },
        tx,
    ))
    .unwrap();
    drop(rx);
    assert_eq!(
        timeout(Duration::from_secs(5), live.recv())
            .await
            .unwrap()
            .unwrap()["payload"]["seq"],
        2
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .unwrap()
            .phase,
        ProviderSwitchPhase::MarkerCommitted
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 1)
            .await
            .unwrap()
            .rows[0]
            .entry
            .item["type"],
        "provider_switch"
    );
}

#[tokio::test]
async fn preparing_restart_only_abandons_intent_and_preserves_source_config_and_history() {
    let (home, cwd, storage) = seed().await;
    let record = storage.agents.get(AGENT).unwrap();
    let source = std::fs::read(home.path().join(format!("timelines/{AGENT}.jsonl"))).unwrap();
    storage
        .timelines
        .begin_provider_switch(AGENT, "preparing", input(cwd.path()))
        .await
        .unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(*dispatcher.storage().agents.get(AGENT).unwrap(), *record);
    assert_eq!(
        dispatcher.manager().get(AGENT).await.unwrap().provider,
        "pi"
    );
    assert!(
        dispatcher
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(
        std::fs::read(home.path().join(format!("timelines/{AGENT}.jsonl"))).unwrap(),
        source
    );
}

#[tokio::test]
async fn committed_restart_repairs_config_previous_sessions_and_partial_marker_without_replaying_prompt()
 {
    let (home, cwd, storage) = seed().await;
    let path = home.path().join(format!("timelines/{AGENT}.jsonl"));
    let before = std::fs::read(&path).unwrap();
    storage
        .timelines
        .begin_provider_switch(AGENT, "committed", input(cwd.path()))
        .await
        .unwrap();
    storage
        .timelines
        .commit_provider_switch(AGENT, "committed", marker(), None)
        .await
        .unwrap();
    let mut partial = before;
    partial.extend_from_slice(b"{\"seq\":2,");
    std::fs::write(&path, partial).unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let record = dispatcher.storage().agents.get(AGENT).unwrap();
    assert_eq!(record.provider, "codex");
    assert_eq!(record.extra["model"], "new-model");
    assert_eq!(record.extra["thinkingOptionId"], "high");
    assert_eq!(record.extra["modeId"], "bypassPermissions");
    assert_eq!(
        record.extra["previousSessions"],
        json!([{"provider":"pi","id":"old-session"}])
    );
    assert_eq!(
        record.extra["providerResume"],
        json!({"provider":"codex","native_id":"target-session","cwd":cwd.path()})
    );
    assert_eq!(record.extra["title"], "retained title");
    assert_eq!(record.labels["keep"], "label");
    assert_eq!(record.metadata["keep"], true);
    for key in ["controls", "runtimeInfo", "sessionMetrics"] {
        assert!(!record.extra.contains_key(key));
    }
    assert_eq!(record.last_status, "closed");
    assert_eq!(
        dispatcher.manager().get(AGENT).await.unwrap().provider,
        "codex"
    );
    let control = dispatcher.storage().timelines.control(AGENT).await.unwrap();
    assert!(control.provider_switch.is_none());
    assert_eq!(control.active_segment_start_seq, 2);
    let after = std::fs::read(&path).unwrap();
    for _ in 0..2 {
        let restarted = SessionDispatcher::open(home.path()).await.unwrap();
        assert_eq!(
            restarted.storage().agents.get(AGENT).unwrap().extra["previousSessions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            restarted
                .storage()
                .timelines
                .tail(AGENT, 10)
                .await
                .unwrap()
                .rows
                .len(),
            2
        );
        assert_eq!(std::fs::read(&path).unwrap(), after);
    }
}

#[tokio::test]
async fn failed_registry_repair_keeps_committed_intent_and_restart_retries_without_duplicates() {
    let (home, cwd, storage) = seed().await;
    storage
        .timelines
        .begin_provider_switch(AGENT, "repair-failure", input(cwd.path()))
        .await
        .unwrap();
    storage
        .timelines
        .commit_provider_switch(AGENT, "repair-failure", marker(), None)
        .await
        .unwrap();
    let record_path = home
        .path()
        .join("agents")
        .join(AgentRecord::project_directory(
            &cwd.path().to_string_lossy(),
        ))
        .join(format!("{AGENT}.json"));
    // Keep the existing index loaded while replacing the persistence target by
    // a directory. This injects registry commit failure at the writer boundary.
    let (dispatcher, timeline) = {
        let manager = Arc::new(AgentManager::default());
        manager
            .create(crate::manager::NewAgent {
                id: AGENT.into(),
                provider: "pi".into(),
                cwd: cwd.path().to_string_lossy().into_owned(),
                workspace_id: None,
                title: None,
            })
            .await
            .unwrap();
        (
            storage.clone(),
            DurableTimeline::new(storage.clone(), manager),
        )
    };
    let original = std::fs::read(&record_path).unwrap();
    std::fs::remove_file(&record_path).unwrap();
    std::fs::create_dir(&record_path).unwrap();
    assert!(timeline.reconcile_provider_switch(AGENT).await.is_err());
    assert_eq!(dispatcher.agents.get(AGENT).unwrap().provider, "pi");
    assert_eq!(
        dispatcher
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .unwrap()
            .phase,
        ProviderSwitchPhase::MarkerCommitted
    );
    std::fs::remove_dir(&record_path).unwrap();
    std::fs::write(&record_path, original).unwrap();
    let restarted = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        restarted.storage().agents.get(AGENT).unwrap().provider,
        "codex"
    );
    assert!(
        restarted
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(
        restarted
            .storage()
            .timelines
            .tail(AGENT, 10)
            .await
            .unwrap()
            .rows
            .len(),
        2
    );
}

#[tokio::test]
async fn native_target_resume_roundtrips_and_null_target_clears_source_identity_and_settings() {
    for (target, config, expected) in [
        (
            Some(json!({"provider":"codex","native_id":"prepared-native","cwd":"$cwd"})),
            json!({"provider":"codex","cwd":"$cwd"}),
            Some("prepared-native"),
        ),
        (None, json!({"provider":"claude","cwd":"$cwd"}), None),
    ] {
        let (home, cwd, storage) = seed().await;
        storage
            .agents
            .update(AGENT, |record| {
                record
                    .extra
                    .insert("importedHandleId".into(), json!("stale-source-import"));
                record.extra.insert(
                    "previousSessions".into(),
                    json!([{"provider":"pi","native_id":"old-session","cwd":record.cwd}]),
                );
                Ok(())
            })
            .await
            .unwrap();
        let mut intent = input(cwd.path());
        intent.to_config = config;
        intent.to_config["cwd"] = json!(cwd.path());
        intent.to_provider = intent.to_config["provider"].as_str().unwrap().into();
        intent.target_persistence = target.map(|mut value| {
            value["cwd"] = json!(cwd.path());
            value
        });
        storage
            .timelines
            .begin_provider_switch(AGENT, "native-or-null", intent.clone())
            .await
            .unwrap();
        let mut marker = marker();
        marker.item["toProvider"] = json!(intent.to_provider);
        marker
            .extra
            .insert("provider".into(), json!(intent.to_provider));
        storage
            .timelines
            .commit_provider_switch(AGENT, "native-or-null", marker, None)
            .await
            .unwrap();
        let restarted = SessionDispatcher::open(home.path()).await.unwrap();
        let record = restarted.storage().agents.get(AGENT).unwrap();
        assert_eq!(
            record.extra["previousSessions"].as_array().unwrap().len(),
            1
        );
        assert!(!record.extra.contains_key("importedHandleId"));
        for key in ["model", "modeId", "thinkingOptionId"] {
            assert!(!record.extra.contains_key(key));
        }
        if let Some(id) = expected {
            let resume: paseo_providers::ResumeHandle =
                serde_json::from_value(record.extra["providerResume"].clone()).unwrap();
            assert_eq!(resume.native_id, id);
            assert_eq!(resume.cwd, cwd.path());
        } else {
            assert!(!record.extra.contains_key("providerResume"));
        }
    }
}

#[tokio::test]
async fn invalid_target_persistence_refuses_startup_and_keeps_committed_repair_intent() {
    let (home, cwd, storage) = seed().await;
    let mut intent = input(cwd.path());
    intent.target_persistence =
        Some(json!({"provider":"codex","native_id":"wrong-cwd","cwd":"/not-the-agent"}));
    storage
        .timelines
        .begin_provider_switch(AGENT, "wrong-cwd", intent)
        .await
        .unwrap();
    storage
        .timelines
        .commit_provider_switch(AGENT, "wrong-cwd", marker(), None)
        .await
        .unwrap();
    assert!(SessionDispatcher::open(home.path()).await.is_err());
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(reopened.agents.get(AGENT).unwrap().provider, "pi");
    assert_eq!(
        reopened
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .unwrap()
            .phase,
        ProviderSwitchPhase::MarkerCommitted
    );
}

#[tokio::test]
async fn running_source_rejects_switch_before_creating_intent_or_changing_persistence() {
    let (home, cwd, _) = seed().await;
    let (dispatcher, timeline) = writer(home.path()).await;
    let token = dispatcher.manager().begin_run(AGENT).await.unwrap();
    assert!(
        switch(&timeline, SwitchCommand::Begin(Box::new(input(cwd.path()))))
            .await
            .is_err()
    );
    assert!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(timeline.storage.agents.get(AGENT).unwrap().provider, "pi");
    dispatcher
        .manager()
        .validate_run(AGENT, token)
        .await
        .unwrap();
}

async fn committed_pi_target(
    home: &Path,
    cwd: &Path,
    storage: &Storage,
) -> (Value, std::path::PathBuf) {
    storage
        .agents
        .update(AGENT, |record| {
            record.provider = "claude".into();
            record.extra.insert(
                "providerResume".into(),
                json!({"provider":"claude","native_id":"source-claude","cwd":record.cwd}),
            );
            Ok(())
        })
        .await
        .unwrap();
    let file = home
        .join("provider-sessions")
        .join(format!("{AGENT}-{}.jsonl", Uuid::new_v4()));
    tokio::fs::create_dir_all(file.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(
        &file,
        format!(
            "{}\n",
            json!({"type":"session","version":3,"id":"pi-target-session","cwd":cwd})
        ),
    )
    .await
    .unwrap();
    let handle = json!({"provider":"pi","sessionId":"pi-target-session","nativeHandle":file,"metadata":{"cwd":cwd}});
    let mut target = input(cwd);
    target.from_provider = "claude".into();
    target.from_persistence = Some(json!({"provider":"claude","sessionId":"source-claude"}));
    target.to_provider = "pi".into();
    target.to_config = json!({"provider":"pi","cwd":cwd});
    target.target_persistence = Some(handle.clone());
    storage
        .timelines
        .begin_provider_switch(AGENT, "pi-committed", target)
        .await
        .unwrap();
    let mut row = marker();
    row.item["fromProvider"] = json!("claude");
    row.item["toProvider"] = json!("pi");
    row.item["fromSessionId"] = json!("source-claude");
    row.item["toSessionId"] = json!("pi-target-session");
    row.extra.insert("provider".into(), json!("pi"));
    storage
        .timelines
        .commit_provider_switch(AGENT, "pi-committed", row, None)
        .await
        .unwrap();
    (handle, file)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_committed_restart_preserves_target_file_snapshot_and_next_turn_identity() {
    use std::os::unix::fs::PermissionsExt;
    let (home, cwd, storage) = seed().await;
    let (_, file) = committed_pi_target(home.path(), cwd.path(), &storage).await;
    let old = crate::pi_sessions::default_file(home.path(), AGENT);
    tokio::fs::write(&old, b"untouched old Pi segment\n")
        .await
        .unwrap();
    let peer = home.path().join("pi-peer");
    tokio::fs::write(&peer, include_str!("../tests/fixtures/provider_peer.py"))
        .await
        .unwrap();
    tokio::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let config = crate::provider_runs::ProviderLaunchConfig {
        pi: peer,
        env: [(
            "DAEMON_PEER_LOG".into(),
            home.path()
                .join("peer.jsonl")
                .to_string_lossy()
                .into_owned(),
        )]
        .into(),
        shutdown_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    for round in 0..2 {
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
            .await
            .unwrap();
        let record = dispatcher.storage().agents.get(AGENT).unwrap();
        assert_eq!(record.provider, "pi");
        assert_eq!(
            record.extra["providerResume"],
            json!({"provider":"pi","native_id":"pi-target-session","nativeHandle":file,"cwd":cwd.path()})
        );
        let fetched = dispatcher
            .dispatch(json!({"type":"fetch_agent_request","requestId":"fetch","agentId":AGENT}))
            .await;
        assert_eq!(
            fetched["payload"]["agent"]["persistence"]["sessionId"], "pi-target-session",
            "{fetched}"
        );
        assert_eq!(
            fetched["payload"]["agent"]["persistence"]["nativeHandle"],
            json!(file)
        );
        let result = dispatcher.dispatch(json!({"type":"send_agent_message_request","requestId":"send","agentId":AGENT,"messageId":format!("target-turn-{round}"),"text":"target next turn"})).await;
        assert_eq!(result["payload"]["accepted"], true, "{result}");
        timeout(Duration::from_secs(5), async {
            while dispatcher.manager().get(AGENT).await.unwrap().phase != AgentPhase::Idle {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            dispatcher.storage().agents.get(AGENT).unwrap().extra["providerResume"]["nativeHandle"],
            json!(file)
        );
        dispatcher.shutdown().await;
    }
    assert_eq!(
        tokio::fs::read(old).await.unwrap(),
        b"untouched old Pi segment\n"
    );
    let rows = storage.timelines.tail(AGENT, 30).await.unwrap().rows;
    assert_eq!(
        rows.iter()
            .filter(|row| row.entry.item["type"] == "provider_switch")
            .count(),
        1
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.entry.item["type"] == "user_message")
            .count(),
        3
    );
    assert!(
        storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
}

#[tokio::test]
async fn pi_recovery_rejects_missing_foreign_empty_or_mismatched_files_without_clearing_intent() {
    for fault in [
        "missing",
        "empty",
        "identity",
        "cwd",
        "symlink",
        "directory",
        "fifo",
        "foreign",
        "relative",
        "other-agent",
        "legacy-source-file",
    ] {
        let (home, cwd, storage) = seed().await;
        let (mut handle, file) = committed_pi_target(home.path(), cwd.path(), &storage).await;
        match fault {
            "missing" => tokio::fs::remove_file(&file).await.unwrap(),
            "empty" => tokio::fs::write(&file, b"").await.unwrap(),
            "identity" | "cwd" => {
                let row = json!({"type":"session","id":if fault == "identity" {"wrong"} else {"pi-target-session"},"cwd":if fault == "cwd" {"/other-cwd"} else {cwd.path().to_str().unwrap()}});
                tokio::fs::write(&file, format!("{row}\n")).await.unwrap();
            }
            "symlink" => {
                tokio::fs::remove_file(&file).await.unwrap();
                std::os::unix::fs::symlink(home.path().join("agents/agents.json"), &file).unwrap();
            }
            "directory" => {
                tokio::fs::remove_file(&file).await.unwrap();
                tokio::fs::create_dir(&file).await.unwrap();
            }
            "fifo" => {
                tokio::fs::remove_file(&file).await.unwrap();
                let path = std::ffi::CString::new(file.to_str().unwrap()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
            }
            _ => {
                handle["nativeHandle"] = match fault {
                    "foreign" => json!(cwd.path().join(file.file_name().unwrap())),
                    "relative" => json!("provider-sessions/relative.jsonl"),
                    "legacy-source-file" => {
                        let source = crate::pi_sessions::default_file(home.path(), AGENT);
                        tokio::fs::copy(&file, &source).await.unwrap();
                        json!(source)
                    }
                    _ => json!(home.path().join("provider-sessions/other-agent.jsonl")),
                };
                // Simulate a persisted corrupted/foreign handle while retaining
                // a structurally valid redo so startup must reject the file.
                let control_path = home.path().join(format!("timelines/{AGENT}.control.json"));
                let mut control: Value =
                    serde_json::from_slice(&tokio::fs::read(&control_path).await.unwrap()).unwrap();
                control["providerSwitch"]["targetPersistence"] = handle;
                tokio::fs::write(control_path, serde_json::to_vec(&control).unwrap())
                    .await
                    .unwrap();
            }
        }
        let error = timeout(Duration::from_secs(5), SessionDispatcher::open(home.path()))
            .await
            .unwrap()
            .err()
            .expect(fault);
        assert_eq!(error.message, "Invalid Pi session persistence", "{fault}");
        let reopened = Storage::open(home.path()).await.unwrap();
        assert_eq!(
            reopened.agents.get(AGENT).unwrap().provider,
            "claude",
            "{fault}"
        );
        assert_eq!(
            reopened
                .timelines
                .control(AGENT)
                .await
                .unwrap()
                .provider_switch
                .unwrap()
                .phase,
            ProviderSwitchPhase::MarkerCommitted
        );
    }
}

#[path = "switch_writer_boundary_tests.rs"]
mod switch_writer_boundary_tests;
#[path = "switch_replay_tests.rs"]
mod switch_replay_tests;

#[path = "switch_retirement_tests.rs"]
mod switch_retirement_tests;
