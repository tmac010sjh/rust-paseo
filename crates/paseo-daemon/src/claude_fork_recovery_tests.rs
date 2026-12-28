//! Compat PRD §56: actual prepared files, writer ownership and startup repair.
//! No network/model; every native path lives in an isolated temporary home.
use super::{retirement::RewindCommand, *};
use crate::{dispatch::SessionDispatcher, provider_runs::ProviderLaunchConfig};
use paseo_providers::{
    claude_transcript::{ClaudeTranscriptStore, PreparedClaudeTranscript, TranscriptLimits},
    contract::ConversationRewindCut,
};
use paseo_storage::{
    AgentRecord, TimelineClaudeRewindInput, TimelineClaudeSession, TimelineRewindCut,
};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
    time::Duration,
};
use tokio::time::timeout;

const AGENT: &str = "00000000-0000-4000-8000-000000000840";
const SOURCE: &str = "00000000-0000-4000-8000-000000000100";
fn uuid(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}
fn session(id: &str, cwd: &str) -> TimelineClaudeSession {
    TimelineClaudeSession {
        provider: "claude".into(),
        native_id: id.into(),
        cwd: cwd.into(),
    }
}
fn cut(cut: ConversationRewindCut) -> TimelineRewindCut {
    match cut {
        ConversationRewindCut::AtTarget {} => TimelineRewindCut::AtTarget {},
        ConversationRewindCut::After {
            retained_message_id,
        } => TimelineRewindCut::After {
            retained_message_id,
        },
    }
}
struct Fixture {
    home: tempfile::TempDir,
    dispatcher: Arc<SessionDispatcher>,
    directory: PathBuf,
    config: ProviderLaunchConfig,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("claude-peer");
        let peer = include_str!("../../paseo-providers/tests/fixtures/history_claude.py").replace(
            "args = sys.argv[1:]",
            "args = sys.argv[1:]\n(home / 'argv.json').write_text(json.dumps(args))",
        );
        fs::write(&binary, peer).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let config = ProviderLaunchConfig {
            claude: binary,
            max_processes: 1,
            startup_timeout: Duration::from_secs(3),
            shutdown_timeout: Duration::from_millis(100),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
            .await
            .unwrap();
        let response=dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"claude","cwd":home.path()}})).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        dispatcher
            .storage()
            .agents
            .update(AGENT, |record| {
                record.extra.insert(
                    "providerResume".into(),
                    serde_json::to_value(session(SOURCE, &record.cwd))?,
                );
                record
                    .extra
                    .insert("importedHandleId".into(), json!(SOURCE));
                record
                    .extra
                    .insert("runtimeInfo".into(), json!({"old":true}));
                record.labels.insert("keep".into(), "label".into());
                Ok(())
            })
            .await
            .unwrap();
        let encoded: String = home
            .path()
            .to_str()
            .unwrap()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        let directory = home
            .path()
            .join("provider-home/.claude/projects")
            .join(encoded);
        fs::create_dir_all(&directory).unwrap();
        let rows=(1..=6).map(|n| {
            let kind=if n%2==1 {"user"}else{"assistant"};
            json!({"type":kind,"uuid":uuid(n),"sessionId":SOURCE,"parentUuid":if n==1 {None}else{Some(uuid(n-1))},"message":{"role":kind,"content":"offline"}})
        }).map(|row|format!("{row}\n")).collect::<String>();
        fs::write(directory.join(format!("{SOURCE}.jsonl")), rows).unwrap();
        for (client, native) in [("a", 1), ("b", 3), ("c", 5)] {
            dispatcher.timeline_for_test().publish(AGENT,json!({"type":"timeline","provider":"claude","providerMessageId":uuid(native),"item":{"type":"user_message","messageId":client,"text":"offline"}})).await.unwrap();
        }
        Self {
            home,
            dispatcher,
            directory,
            config,
        }
    }
    fn timeline(&self) -> Arc<DurableTimeline> {
        self.dispatcher.timeline_for_test()
    }
    fn file(&self, id: &str) -> PathBuf {
        self.directory.join(format!("{id}.jsonl"))
    }
    fn raw(&self) -> Vec<u8> {
        fs::read(self.home.path().join(format!("timelines/{AGENT}.jsonl"))).unwrap()
    }
    fn record_file(&self) -> PathBuf {
        self.home
            .path()
            .join("agents")
            .join(AgentRecord::project_directory(
                self.home.path().to_str().unwrap(),
            ))
            .join(format!("{AGENT}.json"))
    }
    async fn prepare(
        &self,
        source: &str,
        target: &str,
    ) -> (PreparedClaudeTranscript, TimelineRewindCut) {
        let transcript = ClaudeTranscriptStore::open(
            self.directory.clone(),
            self.home.path().into(),
            TranscriptLimits::default(),
        )
        .await
        .unwrap();
        let (prepared, result) = transcript
            .read(source.into())
            .await
            .unwrap()
            .rewind(target.into())
            .await
            .unwrap();
        (prepared, cut(result))
    }
    async fn command(
        &self,
        target: &str,
        prepared: PreparedClaudeTranscript,
        cut: TimelineRewindCut,
    ) -> RewindCommand {
        let timeline = self.timeline();
        timeline
            .request(AGENT, |tx| {
                Command::Rewind(
                    RewindCommand::Begin {
                        intent_id: "fork".into(),
                        message_id: target.into(),
                    },
                    tx,
                )
            })
            .await
            .unwrap();
        let snapshot = timeline.storage.timelines.snapshot(AGENT).await.unwrap();
        RewindCommand::CommitClaude {
            intent_id: "fork".into(),
            expected_head: snapshot.head,
            expected_generation: snapshot.control.generation,
            prepared,
            cut,
        }
    }
    async fn commit(
        &self,
        target: &str,
        prepared: PreparedClaudeTranscript,
        cut: TimelineRewindCut,
    ) -> Result<Value> {
        let operation = self.command(target, prepared, cut).await;
        self.timeline()
            .request(AGENT, |tx| Command::Rewind(operation, tx))
            .await
    }
    async fn send(&self, message: &str) {
        self.dispatcher
            .provider_runs()
            .send(&json!({"agentId":AGENT,"messageId":message,"text":"offline"}))
            .await
            .unwrap();
        timeout(Duration::from_secs(3), async {
            while self
                .dispatcher
                .storage()
                .agents
                .get(AGENT)
                .unwrap()
                .last_status
                == "running"
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            self.dispatcher
                .storage()
                .agents
                .get(AGENT)
                .unwrap()
                .last_status,
            "idle"
        );
    }
    async fn raw_commit(&self, target: &str) -> String {
        let native_target = uuid(if target == "a" { 1 } else { 5 });
        let (prepared, cut) = self.prepare(SOURCE, &native_target).await;
        let target_id = prepared.persistence().native_id.clone();
        let operation = self.command(target, prepared, cut).await;
        let RewindCommand::CommitClaude {
            intent_id,
            expected_head,
            expected_generation,
            prepared,
            cut,
        } = operation
        else {
            unreachable!()
        };
        let input = TimelineClaudeRewindInput {
            source: session(SOURCE, self.home.path().to_str().unwrap()),
            target: session(&target_id, self.home.path().to_str().unwrap()),
            fresh: prepared.is_fresh(),
            cut,
            prompt_id_map: prepared.prompt_rebind().prompt_id_map().clone(),
            replay_prompt_ids: prepared.prompt_rebind().replay_prompt_ids().to_vec(),
        };
        self.dispatcher
            .storage()
            .timelines
            .commit_claude_rewind(AGENT, &intent_id, expected_head, expected_generation, input)
            .await
            .unwrap();
        prepared.commit();
        target_id
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_writer_commits_record_and_identity_before_one_retirement_and_new_prompt() {
    for fresh in [false, true] {
        let f = Fixture::new().await;
        let raw = f.raw();
        let source = fs::read(f.file(SOURCE)).unwrap();
        let old = f
            .timeline()
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap();
        let (prepared, cut) = f.prepare(SOURCE, &uuid(if fresh { 1 } else { 5 })).await;
        let target = prepared.persistence().native_id.clone();
        let replay = prepared.prompt_rebind().replay_prompt_ids().to_vec();
        let result = f
            .commit(if fresh { "a" } else { "c" }, prepared, cut)
            .await
            .unwrap();
        assert_eq!(result["seq"], 4);
        assert_eq!(result["retireFromSeq"], if fresh { 1 } else { 3 });
        assert_eq!(f.raw(), raw);
        assert_eq!(fs::read(f.file(SOURCE)).unwrap(), source);
        assert_eq!(old.view.size(), 3);
        assert_eq!(old.manifest.replay("claude".into()).unwrap().size(), 3);
        let record = f.dispatcher.storage().agents.get(AGENT).unwrap();
        assert_eq!(record.extra["providerResume"]["native_id"], target);
        assert_eq!(
            record.extra.get("providerFreshSessionId"),
            fresh.then(|| json!(target)).as_ref()
        );
        assert!(!record.extra.contains_key("importedHandleId"));
        assert!(!record.extra.contains_key("runtimeInfo"));
        assert_eq!(record.labels["keep"], "label");
        assert_eq!(f.file(&target).exists(), !fresh);
        let before = f
            .dispatcher
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap();
        assert!(before.claude_rewind_redo.is_none() && before.rewind.is_none());
        f.timeline().reconcile_claude_rewind(AGENT).await.unwrap();
        assert_eq!(
            f.dispatcher
                .storage()
                .timelines
                .control(AGENT)
                .await
                .unwrap(),
            before
        );
        f.send("next").await;
        let argv: Vec<String> = serde_json::from_slice(
            &fs::read(f.home.path().join("provider-home/argv.json")).unwrap(),
        )
        .unwrap();
        assert!(
            argv.windows(2)
                .any(|pair| pair == [if fresh { "--session-id" } else { "--resume" }, &target])
        );
        let history = ClaudeTranscriptStore::open(
            f.directory.clone(),
            f.home.path().into(),
            TranscriptLimits::default(),
        )
        .await
        .unwrap()
        .read(target.clone())
        .await
        .unwrap();
        assert!(history.provider_prompt_ids().starts_with(&replay));
        let next = history.provider_prompt_ids().last().unwrap().clone();
        let rows = f
            .timeline()
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap()
            .view
            .rows()
            .unwrap();
        assert!(
            rows.iter()
                .any(|row| row["item"]["messageId"] == "next" && row["providerMessageId"] == next)
        );
        // A fresh launch with a now-existing native file must resume even if the
        // init persistence arrived before its first file and left the flag set.
        f.send("after-file").await;
        assert!(
            !f.dispatcher
                .storage()
                .agents
                .get(AGENT)
                .unwrap()
                .extra
                .contains_key("providerFreshSessionId")
        );
        let argv: Vec<String> = serde_json::from_slice(
            &fs::read(f.home.path().join("provider-home/argv.json")).unwrap(),
        )
        .unwrap();
        assert!(argv.windows(2).any(|pair| pair == ["--resume", &target]));
        f.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_startup_repair_is_idempotent_and_starts_no_native_process() {
    for fresh in [false, true] {
        let f = Fixture::new().await;
        let target = f.raw_commit(if fresh { "a" } else { "c" }).await;
        let raw = f.raw();
        let source = fs::read(f.file(SOURCE)).unwrap();
        f.dispatcher.shutdown().await;
        for _ in 0..2 {
            let restarted = SessionDispatcher::open_with_providers(f.home.path(), f.config.clone())
                .await
                .unwrap();
            assert_eq!(
                restarted.storage().agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
                target
            );
            let control = restarted.storage().timelines.control(AGENT).await.unwrap();
            assert_eq!(control.retirements.len(), 1);
            assert!(control.claude_rewind_redo.is_none());
            assert_eq!(f.raw(), raw);
            assert_eq!(fs::read(f.file(SOURCE)).unwrap(), source);
            assert!(!f.home.path().join("provider-home/pid").exists());
            assert_eq!(
                restarted.manager().get(AGENT).await.unwrap().provider,
                "claude"
            );
            restarted.shutdown().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_failed_record_write_retains_redo_and_file_until_forward_repair() {
    let f = Fixture::new().await;
    let (prepared, cut) = f.prepare(SOURCE, &uuid(5)).await;
    let target = prepared.persistence().native_id.clone();
    let path = f.record_file();
    let original = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(f.commit("c", prepared, cut).await.is_err());
    assert!(f.file(&target).exists());
    assert_eq!(
        f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
        SOURCE
    );
    let pending = f
        .dispatcher
        .storage()
        .timelines
        .control(AGENT)
        .await
        .unwrap();
    assert_eq!(
        pending
            .claude_rewind_redo
            .as_ref()
            .unwrap()
            .target
            .native_id,
        target
    );
    assert!(pending.retirements.is_empty());
    fs::remove_dir(&path).unwrap();
    fs::write(&path, original).unwrap();
    f.timeline().reconcile_claude_rewind(AGENT).await.unwrap();
    let control = f
        .dispatcher
        .storage()
        .timelines
        .control(AGENT)
        .await
        .unwrap();
    assert_eq!(control.retirements.len(), 1);
    assert!(control.claude_rewind_redo.is_none());
    f.timeline().reconcile_claude_rewind(AGENT).await.unwrap();
    assert_eq!(
        f.dispatcher
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap(),
        control
    );
    f.send("repaired").await;
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_recovery_rejects_unrelated_record_and_preserves_pending_transaction() {
    for scenario in ["provider", "cwd", "uuid", "fresh", "target-fresh"] {
        let f = Fixture::new().await;
        let target = f.raw_commit("c").await;
        let target_id = target.clone();
        f.dispatcher
            .storage()
            .agents
            .update(AGENT, move |record| {
                match scenario {
                    "provider" => record.provider = "codex".into(),
                    "cwd" => record.cwd.push_str("/different"),
                    "uuid" => {
                        record.extra.get_mut("providerResume").unwrap()["native_id"] =
                            json!(uuid(999))
                    }
                    "fresh" => {
                        record
                            .extra
                            .insert("providerFreshSessionId".into(), json!(SOURCE));
                    }
                    _ => {
                        record.extra.insert(
                            "providerResume".into(),
                            serde_json::to_value(session(&target_id, &record.cwd))?,
                        );
                        record
                            .extra
                            .insert("providerFreshSessionId".into(), json!(target_id));
                    }
                }
                Ok(())
            })
            .await
            .unwrap();
        let before = f
            .dispatcher
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap();
        f.dispatcher.shutdown().await;
        assert!(
            SessionDispatcher::open_with_providers(f.home.path(), f.config.clone())
                .await
                .is_err(),
            "{scenario}"
        );
        assert_eq!(
            f.dispatcher
                .storage()
                .timelines
                .control(AGENT)
                .await
                .unwrap(),
            before
        );
        assert!(f.file(&target).exists());
        assert!(!f.home.path().join("provider-home/pid").exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_dropped_response_keeps_admitted_file_and_rejected_source_cleans_it() {
    let f = Fixture::new().await;
    let (prepared, cut) = f.prepare(SOURCE, &uuid(5)).await;
    let target = prepared.persistence().native_id.clone();
    let command = f.command("c", prepared, cut).await;
    let (tx, rx) = oneshot::channel();
    drop(rx);
    f.timeline()
        .cell(AGENT)
        .await
        .unwrap()
        .send(Command::Rewind(command, tx))
        .await
        .unwrap();
    let snapshot = f
        .timeline()
        .request(AGENT, Command::Snapshot)
        .await
        .unwrap();
    assert_eq!(snapshot.head, 4);
    assert!(f.file(&target).exists());
    let (prepared, cut) = f.prepare(SOURCE, &uuid(3)).await;
    let rejected = prepared.persistence().native_id.clone();
    let result = f.commit("b", prepared, cut).await;
    assert!(result.is_err());
    assert!(!f.file(&rejected).exists());
    assert_eq!(
        f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
        target
    );
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fresh_restart_rejects_unreadable_native_target_without_a_new_receipt() {
    for scenario in [
        "symlink",
        "fifo",
        "directory",
        "oversize",
        "empty",
        "malformed",
        "metadata",
        "sidechain",
        "foreign-session",
        "missing-body",
    ] {
        let f = Fixture::new().await;
        let (prepared, cut) = f.prepare(SOURCE, &uuid(1)).await;
        let target = prepared.persistence().native_id.clone();
        f.commit("a", prepared, cut).await.unwrap();
        let file = f.file(&target);
        match scenario {
            "symlink" => symlink(f.file(SOURCE), &file).unwrap(),
            "directory" => fs::create_dir(&file).unwrap(),
            "fifo" => {
                let name = std::ffi::CString::new(file.to_str().unwrap()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            }
            "oversize" => fs::write(&file, vec![b'x'; 16 * 1024 * 1024 + 1]).unwrap(),
            "empty" => fs::write(&file, "").unwrap(),
            "malformed" => fs::write(&file, "{partial\nnull\n{\"untyped\":true}\n").unwrap(),
            "metadata" => fs::write(
                &file,
                format!(
                    "{}\n",
                    json!({"type":"custom-title","sessionId":target,"customTitle":"offline"})
                ),
            )
            .unwrap(),
            _ => {
                let mut row = json!({"type":"user","uuid":uuid(200),"sessionId":target,"parentUuid":null,"message":{"role":"user","content":"offline"}});
                match scenario {
                    "sidechain" => row["isSidechain"] = json!(true),
                    "foreign-session" => row["sessionId"] = json!(SOURCE),
                    _ => {
                        row.as_object_mut().unwrap().remove("message");
                    }
                }
                fs::write(&file, format!("{row}\n")).unwrap();
            }
        }
        let before = f
            .timeline()
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap();
        // Fresh validation precedes admission: rejection cannot create a new
        // receipt or submit a native prompt, and must preserve the fresh marker.
        assert!(
            f.dispatcher
                .provider_runs()
                .send(&json!({"agentId":AGENT,"messageId":"blocked","text":"offline"}))
                .await
                .is_err()
        );
        assert_eq!(
            f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerFreshSessionId"],
            target
        );
        let after = f
            .timeline()
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap();
        assert_eq!(after.head, before.head, "{scenario}");
        assert_eq!(
            after.view.rows().unwrap(),
            before.view.rows().unwrap(),
            "{scenario}"
        );
        assert!(!f.home.path().join("provider-home/pid").exists());
        f.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fresh_materialized_before_restart_resumes_exact_identity_and_rejects_wrong_init() {
    for wrong_identity in [false, true] {
        let mut f = Fixture::new().await;
        let (prepared, cut) = f.prepare(SOURCE, &uuid(1)).await;
        let target = prepared.persistence().native_id.clone();
        f.commit("a", prepared, cut).await.unwrap();
        let row = json!({"type":"user","uuid":uuid(200),"sessionId":target,"parentUuid":null,"message":{"role":"user","content":"offline"}});
        fs::write(f.file(&target), format!("{row}\n")).unwrap();
        f.dispatcher.shutdown().await;
        if wrong_identity {
            let peer = fs::read_to_string(&f.config.claude)
                .unwrap()
                .replace(
                    "        emit({'type': 'control_response'",
                    &format!(
                        "        emit({{'type': 'system', 'subtype': 'init', 'session_id': '{}'}})\n        emit({{'type': 'control_response'",
                        uuid(999)
                    ),
                );
            fs::write(&f.config.claude, peer).unwrap();
        }
        f.dispatcher = SessionDispatcher::open_with_providers(f.home.path(), f.config.clone())
            .await
            .unwrap();
        let before = f
            .timeline()
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap();
        assert_eq!(
            f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerFreshSessionId"],
            target
        );
        if wrong_identity {
            assert!(
                f.dispatcher
                    .provider_runs()
                    .send(&json!({"agentId":AGENT,"messageId":"rejected","text":"offline"}))
                    .await
                    .is_err()
            );
            let after = f
                .timeline()
                .request(AGENT, Command::Snapshot)
                .await
                .unwrap();
            assert_eq!(after.head, before.head);
            assert_eq!(
                f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerFreshSessionId"],
                target
            );
            let pid: i32 = fs::read_to_string(f.home.path().join("provider-home/pid"))
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(
                unsafe { libc::kill(pid, 0) },
                -1,
                "wrong native identity must be reaped"
            );
            let wire = fs::read_to_string(f.home.path().join("provider-home/wire.jsonl")).unwrap();
            assert!(
                !wire
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .any(|frame| frame["type"] == "user")
            );
        } else {
            f.send("restart").await;
            assert!(
                !f.dispatcher
                    .storage()
                    .agents
                    .get(AGENT)
                    .unwrap()
                    .extra
                    .contains_key("providerFreshSessionId")
            );
        }
        let argv: Vec<String> = serde_json::from_slice(
            &fs::read(f.home.path().join("provider-home/argv.json")).unwrap(),
        )
        .unwrap();
        assert!(argv.windows(2).any(|pair| pair == ["--resume", &target]));
        assert!(!argv.iter().any(|arg| arg == "--session-id"));
        f.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_second_writer_commit_after_restart_uses_current_prompt_mapping() {
    let mut f = Fixture::new().await;
    let raw = f.raw();
    let original = fs::read(f.file(SOURCE)).unwrap();
    let old = f
        .timeline()
        .request(AGENT, Command::Snapshot)
        .await
        .unwrap();
    let (prepared, cut) = f.prepare(SOURCE, &uuid(5)).await;
    let first = prepared.persistence().native_id.clone();
    f.commit("c", prepared, cut).await.unwrap();
    let first_bytes = fs::read(f.file(&first)).unwrap();
    f.dispatcher.shutdown().await;
    f.dispatcher = SessionDispatcher::open_with_providers(f.home.path(), f.config.clone())
        .await
        .unwrap();
    let store = ClaudeTranscriptStore::open(
        f.directory.clone(),
        f.home.path().into(),
        TranscriptLimits::default(),
    )
    .await
    .unwrap();
    let history = store.read(first.clone()).await.unwrap();
    let second_prompt = history.provider_prompt_ids()[1].clone();
    assert_ne!(second_prompt, uuid(3));
    let (prepared, cut) = f.prepare(&first, &second_prompt).await;
    let second = prepared.persistence().native_id.clone();
    let replay = prepared.prompt_rebind().replay_prompt_ids().to_vec();
    assert_ne!(second, first);
    let committed = f.commit("b", prepared, cut).await.unwrap();
    assert_eq!(committed, json!({"seq":5,"retireFromSeq":2}));
    assert_eq!(
        f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
        second
    );
    let control = f
        .dispatcher
        .storage()
        .timelines
        .control(AGENT)
        .await
        .unwrap();
    assert_eq!(control.retirements.len(), 2);
    assert!(control.rewind.is_none() && control.claude_rewind_redo.is_none());
    assert_eq!(old.view.size(), 3);
    assert_eq!(old.manifest.replay("claude".into()).unwrap().size(), 3);
    assert_eq!(f.raw(), raw);
    assert_eq!(fs::read(f.file(SOURCE)).unwrap(), original);
    assert_eq!(fs::read(f.file(&first)).unwrap(), first_bytes);
    f.send("after-second").await;
    let current = store.read(second.clone()).await.unwrap();
    assert!(current.provider_prompt_ids().starts_with(&replay));
    assert_eq!(current.provider_prompt_ids().len(), replay.len() + 1);
    assert_eq!(fs::read(f.file(&first)).unwrap(), first_bytes);
    let rows = f
        .timeline()
        .request(AGENT, Command::Snapshot)
        .await
        .unwrap()
        .view
        .rows()
        .unwrap();
    assert!(
        rows.iter()
            .any(|row| row["item"]["messageId"] == "after-second"
                && row["providerMessageId"] == *current.provider_prompt_ids().last().unwrap())
    );
    f.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_fork_busy_or_archived_source_rejects_before_file_ownership_or_retirement() {
    for archived in [false, true] {
        let f = Fixture::new().await;
        let (prepared, cut) = f.prepare(SOURCE, &uuid(5)).await;
        let rejected = prepared.persistence().native_id.clone();
        if archived {
            f.dispatcher
                .storage()
                .agents
                .update(AGENT, |record| {
                    record.archived_at = Some(now());
                    Ok(())
                })
                .await
                .unwrap();
        } else {
            f.timeline().begin_run(AGENT, json!({"type":"timeline","provider":"claude","turnId":"active","item":{"type":"user_message","messageId":"active","text":"offline"}}), "fingerprint".into()).await.unwrap();
        }
        assert!(f.commit("c", prepared, cut).await.is_err());
        assert!(!f.file(&rejected).exists());
        let control = f
            .dispatcher
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap();
        assert!(control.retirements.is_empty() && control.claude_rewind_redo.is_none());
        assert_eq!(
            f.dispatcher.storage().agents.get(AGENT).unwrap().extra["providerResume"]["native_id"],
            SOURCE
        );
        f.dispatcher.shutdown().await;
    }
}

#[path = "fork_commit_boundary_tests.rs"]
mod fork_commit_boundary_tests;
