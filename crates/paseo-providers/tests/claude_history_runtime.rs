//! Claude file effects run through the same bounded native actor as Codex (§50).
#[path = "support/mod.rs"]
mod support;
use paseo_providers::{SessionHandle, contract::*};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::symlink, path::PathBuf, time::Duration};
use support::*;
use tokio::time::timeout;

const SOURCE: &str = "00000000-0000-4000-8000-000000000100";
fn peer(scenario: &str) -> Peer {
    let mut peer = Peer::new(ProviderKind::Claude, scenario);
    fs::write(
        &peer.spec.binary,
        include_str!("fixtures/history_claude.py"),
    )
    .unwrap();
    peer.spec.resume = Some(ResumeHandle {
        provider: ProviderKind::Claude,
        native_id: SOURCE.into(),
        cwd: peer.spec.cwd.clone(),
    });
    peer.spec.request_timeout = Duration::from_secs(3);
    peer
}
fn file(peer: &Peer) -> PathBuf {
    let project: String = fs::canonicalize(&peer.spec.cwd)
        .unwrap()
        .to_str()
        .unwrap()
        .encode_utf16()
        .map(|unit| {
            if unit <= 127 && (unit as u8).is_ascii_alphanumeric() {
                unit as u8 as char
            } else {
                '-'
            }
        })
        .collect();
    let root = peer
        .spec
        .env
        .get("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| peer.file(".claude"));
    root.join("projects")
        .join(project)
        .join(format!("{SOURCE}.jsonl"))
}
fn history(peer: &Peer, entries: &[Value]) {
    let file = file(peer);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    let bytes = entries
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    fs::write(file, bytes).unwrap();
}
fn user(id: &str) -> Value {
    json!({"type":"user","uuid":id,"sessionId":SOURCE,"message":{"role":"user","content":"offline"}})
}
fn gone(peer: &Peer) {
    let pid: i32 = fs::read_to_string(peer.file("pid"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
}
async fn send(session: &mut SessionHandle, turn: &str) -> String {
    session
        .send(Command::Send {
            turn_id: turn.into(),
            text: "offline".into(),
        })
        .await
        .unwrap();
    assert!(matches!(
        next(session).await,
        ProviderEvent::TurnFinished {
            outcome: TurnOutcome::Completed,
            ..
        }
    ));
    let id = session.submitted_prompt_id(turn).expect("submitted UUID");
    assert_eq!(uuid::Uuid::parse_str(&id).unwrap().to_string(), id);
    assert!(session.submitted_prompt_id("another-turn").is_none());
    id
}

#[tokio::test]
async fn runtime_reads_all_140_published_replay_vectors_without_touching_the_process_or_source() {
    let mut peer = peer("normal");
    peer.spec.env.insert(
        "CLAUDE_CONFIG_DIR".into(),
        peer.file("explicit-config").to_string_lossy().into(),
    );
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-history-oracle.json"
    ))
    .unwrap();
    let mut session = peer.spawn().await;
    let original = ready(&mut session).await;
    for case in fixture["cases"].as_array().unwrap() {
        history(&peer, case["input"]["entries"].as_array().unwrap());
        let source = fs::read(file(&peer)).unwrap();
        let result = session.read_prompt_history().await.unwrap();
        assert_eq!(
            json!(result.replay_prompt_ids),
            case["ids"],
            "{}",
            case["input"]["name"]
        );
        assert!(
            result.prompts.is_empty(),
            "Claude must not invent a Codex turn index"
        );
        assert_eq!(fs::read(file(&peer)).unwrap(), source);
        assert_eq!(session.latest_persistence(), Some(original.clone()));
    }
    let wire = fs::read_to_string(peer.file("wire.jsonl")).unwrap();
    assert_eq!(
        wire.lines().count(),
        1,
        "only initialize, no prompt or fork"
    );
    // The submitted identity must be exactly the UUID persisted by the peer.
    history(&peer, &[]);
    let a = send(&mut session, "a").await;
    let b = send(&mut session, "b").await;
    assert_ne!(a, b);
    assert_eq!(
        session
            .read_prompt_history()
            .await
            .unwrap()
            .replay_prompt_ids,
        [a, b]
    );
    session.close().await.unwrap();
    gone(&peer);
    let mut resumed = peer.spawn().await;
    ready(&mut resumed).await;
    assert_eq!(
        resumed
            .read_prompt_history()
            .await
            .unwrap()
            .replay_prompt_ids
            .len(),
        2
    );
    resumed.close().await.unwrap();
}

#[tokio::test]
async fn late_invalid_or_overbudget_rows_never_supply_partial_recovery_evidence() {
    for bad in [
        json!({"type":"user","uuid":"bad-parent","parentUuid":42,"sessionId":SOURCE}),
        json!({"type":"user","uuid":"fold","sessionId":SOURCE,"fold":{"command":{"source_uuid":"a"}}}),
        json!({"type":"user","uuid":"oversize","sessionId":SOURCE,"message":{"content":"x".repeat(1024*1024)}}),
    ] {
        let peer = peer("normal");
        history(&peer, &[user("a"), bad.clone()]);
        let source = fs::read(file(&peer)).unwrap();
        let mut session = peer.spawn().await;
        let original = ready(&mut session).await;
        assert_eq!(
            session.read_prompt_history().await,
            Err(PromptHistoryFailure::Unavailable),
            "{}",
            bad["uuid"]
        );
        assert_eq!(fs::read(file(&peer)).unwrap(), source);
        assert_eq!(session.latest_persistence(), Some(original));
        history(&peer, &[user("fixed")]);
        assert_eq!(
            session
                .read_prompt_history()
                .await
                .unwrap()
                .replay_prompt_ids,
            ["fixed"]
        );
        send(&mut session, "next").await;
        session.close().await.unwrap();
        gone(&peer);
    }
}

#[tokio::test]
async fn trusted_root_direct_file_and_canonical_cwd_are_required() {
    for scenario in [
        "missing",
        "symlink",
        "fifo",
        "no-home",
        "relative-config",
        "other-project",
        "bad-id",
    ] {
        let mut peer = peer("normal");
        history(&peer, &[user("a")]);
        let file = file(&peer);
        match scenario {
            "missing" => fs::remove_file(&file).unwrap(),
            "symlink" => {
                let outside = peer.file("elsewhere.jsonl");
                fs::rename(&file, &outside).unwrap();
                symlink(outside, &file).unwrap();
            }
            "fifo" => {
                fs::remove_file(&file).unwrap();
                let name = std::ffi::CString::new(file.as_os_str().as_encoded_bytes()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            }
            "no-home" => {
                peer.spec.env.remove("HOME");
                let peer_code = include_str!("fixtures/history_claude.py").replace(
                    "home = pathlib.Path(os.environ['HOME'])",
                    "home = pathlib.Path(__file__).parent",
                );
                fs::write(&peer.spec.binary, peer_code).unwrap();
            }
            "relative-config" => {
                peer.spec
                    .env
                    .insert("CLAUDE_CONFIG_DIR".into(), "relative-config".into());
            }
            "other-project" => {
                let outside = file
                    .parent()
                    .unwrap()
                    .parent()
                    .unwrap()
                    .join("other-project");
                fs::create_dir(&outside).unwrap();
                fs::rename(&file, outside.join(file.file_name().unwrap())).unwrap();
            }
            "bad-id" => peer.spec.resume.as_mut().unwrap().native_id = "../../elsewhere".into(),
            _ => unreachable!(),
        }
        // Even a missing runtime root must not fall back to the host's HOME.
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        assert_eq!(
            timeout(Duration::from_secs(2), session.read_prompt_history())
                .await
                .unwrap(),
            Err(PromptHistoryFailure::Unavailable),
            "{scenario}"
        );
        session.close().await.unwrap();
        gone(&peer);
    }
    let mut peer = peer("normal");
    let original_cwd = peer.spec.cwd.clone();
    let alias = peer.file("cwd-alias");
    symlink(&original_cwd, &alias).unwrap();
    peer.spec.cwd = alias.clone();
    peer.spec.resume.as_mut().unwrap().cwd = alias;
    history(&peer, &[user("canonical")]);
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    assert_eq!(
        session
            .read_prompt_history()
            .await
            .unwrap()
            .replay_prompt_ids,
        ["canonical"]
    );
    session.close().await.unwrap();
}

#[tokio::test]
async fn native_history_finishes_with_full_event_fifo_and_rejects_an_active_turn() {
    let mut peer = peer("active_turn");
    history(&peer, &[user("a")]);
    peer.spec.queue_capacity = 1;
    let mut session = peer.spawn().await;
    timeout(Duration::from_secs(3), async {
        while session.latest_persistence().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        session
            .read_prompt_history()
            .await
            .unwrap()
            .replay_prompt_ids,
        ["a"]
    );
    ready(&mut session).await;
    session
        .send(Command::Send {
            turn_id: "active".into(),
            text: "offline".into(),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(3), session.wait_turn_started("active"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.read_prompt_history().await,
        Err(PromptHistoryFailure::Busy)
    );
    assert_eq!(
        session.rewind_conversation("a").await,
        Err(RewindFailure::NotApplied)
    );
    session.close().await.unwrap();
    gone(&peer);
}

#[test]
fn cancelled_and_expired_file_effects_reclaim_the_native_process() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        for cancel in [false, true] {
            let mut peer = peer("normal");
            history(&peer, &[user("a")]);
            peer.spec.request_timeout = Duration::from_millis(150);
            let mut session = peer.spawn().await;
            ready(&mut session).await;
            let (release, wait) = std::sync::mpsc::channel();
            let (entered, started) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || { entered.send(()).unwrap(); wait.recv_timeout(Duration::from_secs(3)).unwrap(); });
            started.await.unwrap();
            if cancel {
                // Poll the actual native request while its file effect waits for
                // the pool; dropping this future exercises the actor cancel arm.
                assert!(timeout(Duration::from_millis(40), session.read_prompt_history()).await.is_err());
                tokio::time::sleep(Duration::from_millis(20)).await;
            } else {
                assert_eq!(session.read_prompt_history().await, Err(PromptHistoryFailure::Unavailable));
            }
            let report = timeout(Duration::from_secs(2), session.close()).await.unwrap().unwrap();
            assert!(report.error.as_ref().is_some_and(|e| e.contains("native prompt history") || e.contains("cancelled")));
            release.send(()).unwrap();
            blocker.await.unwrap();
            gone(&peer);
            assert_eq!(session.read_prompt_history().await, Err(PromptHistoryFailure::Unavailable));
        }
    });
}
