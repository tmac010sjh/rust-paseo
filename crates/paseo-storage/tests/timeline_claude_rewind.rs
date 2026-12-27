//! Compat PRD §55: real storage transactions in isolated homes, no providers.
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

use paseo_storage::{
    TimelineClaudeRewindInput, TimelineClaudeSession, TimelineEntry, TimelineRewindCut,
    TimelineSnapshot, TimelineStore,
};
use serde_json::{Value, json};

const AGENT: &str = "offline-fork";
fn session(n: u64) -> TimelineClaudeSession {
    TimelineClaudeSession {
        provider: "claude".into(),
        native_id: format!("00000000-0000-4000-8000-{n:012}"),
        cwd: "/offline".into(),
    }
}
fn entry(id: &str, turn: Option<&str>, native: Option<&str>) -> TimelineEntry {
    let mut value = json!({"timestamp":"offline", "provider":"claude", "item":{"type":"user_message","messageId":id,"text":"offline"}});
    if let Some(turn) = turn {
        value["turnId"] = json!(turn);
        value["item"]["clientMessageId"] = json!(id);
    }
    if let Some(native) = native {
        value["providerMessageId"] = json!(native);
    }
    serde_json::from_value(value).unwrap()
}
fn rows(snapshot: &TimelineSnapshot) -> Vec<Value> {
    let mut rows = Vec::new();
    snapshot
        .scan(|row| {
            rows.push(serde_json::to_value(row).unwrap());
            Ok(())
        })
        .unwrap();
    rows
}
fn input(
    source: u64,
    target: u64,
    mappings: &[(&str, &str)],
    cut: TimelineRewindCut,
) -> TimelineClaudeRewindInput {
    TimelineClaudeRewindInput {
        source: session(source),
        target: session(target),
        fresh: mappings.is_empty(),
        cut,
        prompt_id_map: mappings
            .iter()
            .map(|(from, to)| (from.to_string(), to.to_string()))
            .collect(),
        replay_prompt_ids: mappings.iter().map(|(_, to)| to.to_string()).collect(),
    }
}
fn identity_file(home: &Path, snapshot: &TimelineSnapshot) -> std::path::PathBuf {
    let reference = snapshot.control.prompt_identity.as_ref().unwrap();
    home.join(format!(
        "{AGENT}.prompts.{}.{}.json",
        reference.generation, reference.sha256
    ))
}
async fn seed(store: &TimelineStore) {
    store
        .append(AGENT, entry("imported", None, None))
        .await
        .unwrap();
    for id in ["batch-a", "batch-b"] {
        store
            .append(AGENT, entry(id, Some("batch"), None))
            .await
            .unwrap();
    }
    store
        .append(AGENT, entry("target", Some("last"), Some("native-last")))
        .await
        .unwrap();
    store
        .confirm_submitted_prompt(AGENT, "batch", "native-batch", 4)
        .await
        .unwrap();
}

#[tokio::test]
async fn immutable_fork_versions_preserve_receipts_batches_imports_and_support_a_second_fork() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    seed(&store).await;
    let original = store.snapshot(AGENT).await.unwrap();
    let original_rows = rows(&original);
    let source = fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
    let old_bindings = fs::read(home.path().join(format!("{AGENT}.prompts.json"))).unwrap();
    store.begin_rewind(AGENT, "first", "target").await.unwrap();
    let generation = store.control(AGENT).await.unwrap().generation;
    let request = input(
        100,
        200,
        &[("imported", "fork-a"), ("native-batch", "fork-b")],
        TimelineRewindCut::After {
            retained_message_id: Some("native-batch".into()),
        },
    );
    let redo = store
        .commit_claude_rewind(AGENT, "first", 4, generation, request.clone())
        .await
        .unwrap();
    assert_eq!(redo.retire_from_seq, 4);
    assert_eq!(redo.generation, generation + 1);
    assert_eq!(
        store
            .commit_claude_rewind(AGENT, "first", 4, generation, request)
            .await
            .unwrap(),
        redo
    );
    assert_eq!(
        store.control(AGENT).await.unwrap().generation,
        redo.generation
    );
    let forked = store.snapshot(AGENT).await.unwrap();
    let fork_rows = rows(&forked);
    assert_eq!(
        fork_rows
            .iter()
            .map(|row| row["providerMessageId"].clone())
            .collect::<Vec<_>>(),
        json!(["fork-a", "fork-b", "fork-b", "native-last"])
            .as_array()
            .unwrap()
            .clone()
    );
    assert!(
        store
            .append(AGENT, entry("blocked", None, None))
            .await
            .is_err()
    );
    assert!(store.abandon_rewind(AGENT, "first").await.is_err());
    assert!(
        store
            .record_rewind_cut(AGENT, "first", TimelineRewindCut::AtTarget {})
            .await
            .is_err()
    );
    assert_eq!(
        store.rewind_retire_from_seq(AGENT, "first").await.unwrap(),
        Some(4)
    );
    for name in [
        identity_file(home.path(), &forked),
        home.path().join(format!("{AGENT}.control.json")),
    ] {
        assert_eq!(
            fs::metadata(name).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let event = store
        .complete_rewind(AGENT, "first")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.seq, 5);
    assert_eq!(event.retire_from_seq, 4);
    let completed = store.snapshot(AGENT).await.unwrap();
    assert!(completed.control.claude_rewind_redo.is_none());
    assert_eq!(
        completed.control.prompt_identity,
        forked.control.prompt_identity
    );
    assert_eq!(rows(&original), original_rows);
    assert_eq!(rows(&forked), fork_rows);
    assert_eq!(
        fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
        source
    );
    // Old mutable metadata is no longer authoritative after migration.
    fs::write(
        home.path().join(format!("{AGENT}.prompts.json")),
        "broken legacy metadata",
    )
    .unwrap();
    store
        .append(AGENT, entry("new", Some("new-turn"), None))
        .await
        .unwrap();
    store
        .confirm_submitted_prompt(AGENT, "new-turn", "native-new", 6)
        .await
        .unwrap();
    let confirmed = store.snapshot(AGENT).await.unwrap();
    assert_eq!(rows(&confirmed)[0]["providerMessageId"], "fork-a");
    assert_eq!(rows(&confirmed)[4]["providerMessageId"], "native-new");
    assert!(
        confirmed
            .control
            .prompt_identity
            .as_ref()
            .unwrap()
            .generation
            > redo.generation
    );
    let stable_bytes = fs::read(identity_file(home.path(), &forked)).unwrap();
    store.begin_rewind(AGENT, "second", "new").await.unwrap();
    let generation = store.control(AGENT).await.unwrap().generation;
    let second = input(
        200,
        300,
        &[("fork-a", "twice-a"), ("fork-b", "twice-b")],
        TimelineRewindCut::AtTarget {},
    );
    store
        .commit_claude_rewind(AGENT, "second", 6, generation, second)
        .await
        .unwrap();
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        reopened
            .complete_rewind(AGENT, "second")
            .await
            .unwrap()
            .unwrap()
            .seq,
        7
    );
    let final_snapshot = reopened.snapshot(AGENT).await.unwrap();
    let view = final_snapshot.replay("claude".into()).unwrap();
    let page = view.rows().unwrap();
    assert_eq!(page.len(), 3);
    assert_eq!(rows(&final_snapshot)[0]["providerMessageId"], "twice-a");
    assert_eq!(rows(&final_snapshot)[1]["providerMessageId"], "twice-b");
    assert_eq!(rows(&final_snapshot)[2]["providerMessageId"], "twice-b");
    assert_eq!(rows(&confirmed)[0]["providerMessageId"], "fork-a");
    assert_eq!(
        fs::read(identity_file(home.path(), &forked)).unwrap(),
        stable_bytes
    );
    assert_ne!(
        old_bindings,
        fs::read(home.path().join(format!("{AGENT}.prompts.json"))).unwrap()
    );
    reopened
        .begin_rewind(AGENT, "third", "batch-b")
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(
            reopened
                .judge_rewind(AGENT, "third", vec!["twice-a".into(), "twice-b".into()])
                .await
                .unwrap()
        )
        .unwrap(),
        json!({"kind":"unchanged"})
    );
}

#[tokio::test]
async fn fresh_commit_keeps_an_empty_mapping_and_source_identity_without_rewriting_history() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    seed(&store).await;
    let source = fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
    store
        .begin_rewind(AGENT, "fresh", "imported")
        .await
        .unwrap();
    let generation = store.control(AGENT).await.unwrap().generation;
    let redo = store
        .commit_claude_rewind(
            AGENT,
            "fresh",
            4,
            generation,
            input(
                100,
                200,
                &[],
                TimelineRewindCut::After {
                    retained_message_id: None,
                },
            ),
        )
        .await
        .unwrap();
    assert!(redo.fresh);
    assert_eq!(redo.retire_from_seq, 1);
    store.complete_rewind(AGENT, "fresh").await.unwrap();
    assert!(
        store
            .snapshot(AGENT)
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .rows()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
        source
    );
}

#[tokio::test]
async fn invalid_prepared_evidence_never_changes_control_or_source() {
    for case in [
        "missing",
        "extra",
        "order",
        "duplicate",
        "wrong-source",
        "same-session",
        "provider",
        "cwd",
        "path",
        "fresh",
        "stale-generation",
        "stale-head",
        "boundary",
        "unconfirmed",
        "unknown-cut",
        "oversized",
        "identity-bytes",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        seed(&store).await;
        if case == "unconfirmed" {
            store
                .append(AGENT, entry("unconfirmed", Some("unknown"), None))
                .await
                .unwrap();
            store.append(AGENT, entry("end", None, None)).await.unwrap();
        }
        let head = store.snapshot(AGENT).await.unwrap().head;
        store
            .begin_rewind(
                AGENT,
                "test",
                if case == "unconfirmed" {
                    "end"
                } else {
                    "target"
                },
            )
            .await
            .unwrap();
        let mut generation = store.control(AGENT).await.unwrap().generation;
        let mut expected_head = head;
        let mut request = input(
            100,
            200,
            &[("imported", "fork-a"), ("native-batch", "fork-b")],
            TimelineRewindCut::AtTarget {},
        );
        match case {
            "missing" => {
                request.prompt_id_map.remove("imported");
            }
            "extra" => {
                request
                    .prompt_id_map
                    .insert("foreign".into(), "extra".into());
            }
            "order" => request.replay_prompt_ids.reverse(),
            "duplicate" => {
                request
                    .prompt_id_map
                    .insert("native-batch".into(), "fork-a".into());
            }
            "wrong-source" => request.source.native_id = "not-uuid".into(),
            "same-session" => request.target = request.source.clone(),
            "provider" => request.target.provider = "codex".into(),
            "cwd" => request.target.cwd = "/other".into(),
            "path" => request.target.native_id = "../../foreign".into(),
            "fresh" => request.fresh = true,
            "stale-generation" => generation += 1,
            "stale-head" => expected_head -= 1,
            "boundary" => {
                request.cut = TimelineRewindCut::After {
                    retained_message_id: Some("native-last".into()),
                }
            }
            "unknown-cut" => {
                request.cut = TimelineRewindCut::After {
                    retained_message_id: Some("unknown".into()),
                }
            }
            "oversized" => {
                request.prompt_id_map = (0..8193)
                    .map(|i| (format!("source-{i}"), format!("target-{i}")))
                    .collect();
            }
            "identity-bytes" => {
                request.prompt_id_map = (0..4000)
                    .map(|i| {
                        (
                            format!("{i:04}{}", "s".repeat(996)),
                            format!("{i:04}{}", "t".repeat(996)),
                        )
                    })
                    .collect();
            }
            "unconfirmed" => {
                request
                    .prompt_id_map
                    .insert("native-last".into(), "fork-last".into());
                request
                    .prompt_id_map
                    .insert("unconfirmed".into(), "fork-unknown".into());
                request
                    .replay_prompt_ids
                    .extend(["fork-last".into(), "fork-unknown".into()]);
            }
            _ => unreachable!(),
        }
        let before = fs::read(home.path().join(format!("{AGENT}.control.json"))).unwrap();
        let source = fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
        assert!(
            store
                .commit_claude_rewind(AGENT, "test", expected_head, generation, request)
                .await
                .is_err(),
            "{case}"
        );
        assert_eq!(
            fs::read(home.path().join(format!("{AGENT}.control.json"))).unwrap(),
            before,
            "{case}"
        );
        assert_eq!(
            fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
            source,
            "{case}"
        );
    }
}

#[tokio::test]
async fn referenced_generations_reject_missing_symlink_fifo_corrupt_bytes_and_keep_old_snapshots() {
    for case in [
        "missing",
        "symlink",
        "fifo",
        "digest",
        "oversized",
        "reference",
        "generation",
        "redo",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        seed(&store).await;
        store.begin_rewind(AGENT, "test", "target").await.unwrap();
        let generation = store.control(AGENT).await.unwrap().generation;
        store
            .commit_claude_rewind(
                AGENT,
                "test",
                4,
                generation,
                input(
                    100,
                    200,
                    &[("imported", "fork-a"), ("native-batch", "fork-b")],
                    TimelineRewindCut::AtTarget {},
                ),
            )
            .await
            .unwrap();
        let pinned = store.snapshot(AGENT).await.unwrap();
        let original = rows(&pinned);
        let file = identity_file(home.path(), &pinned);
        let control_file = home.path().join(format!("{AGENT}.control.json"));
        match case {
            "missing" => fs::remove_file(&file).unwrap(),
            "symlink" => {
                let elsewhere = home.path().join("elsewhere");
                fs::rename(&file, &elsewhere).unwrap();
                symlink(elsewhere, &file).unwrap();
            }
            "fifo" => {
                fs::remove_file(&file).unwrap();
                assert!(
                    std::process::Command::new("mkfifo")
                        .arg(&file)
                        .status()
                        .unwrap()
                        .success()
                );
            }
            "digest" => fs::write(&file, "{}").unwrap(),
            "oversized" => {
                fs::OpenOptions::new()
                    .write(true)
                    .open(&file)
                    .unwrap()
                    .set_len(4 * 1024 * 1024 + 1)
                    .unwrap();
            }
            _ => {
                let mut control: Value =
                    serde_json::from_slice(&fs::read(&control_file).unwrap()).unwrap();
                match case {
                    "reference" => control["promptIdentity"]["sha256"] = json!("../escape"),
                    "generation" => control["generation"] = json!(generation),
                    "redo" => control["claudeRewindRedo"]["generation"] = json!(generation),
                    _ => unreachable!(),
                }
                fs::write(&control_file, serde_json::to_vec(&control).unwrap()).unwrap();
            }
        }
        assert!(store.snapshot(AGENT).await.is_err(), "{case}");
        assert_eq!(rows(&pinned), original, "{case}");
    }
}

#[tokio::test]
async fn independent_store_commit_race_has_one_winner_and_rejects_stale_source_after_completion() {
    let home = tempfile::tempdir().unwrap();
    let left = TimelineStore::new(home.path());
    let right = TimelineStore::new(home.path());
    seed(&left).await;
    left.begin_rewind(AGENT, "test", "target").await.unwrap();
    let generation = left.control(AGENT).await.unwrap().generation;
    let request = input(
        100,
        200,
        &[("imported", "fork-a"), ("native-batch", "fork-b")],
        TimelineRewindCut::AtTarget {},
    );
    let mut competing = request.clone();
    competing.target = session(300);
    let (a, b) = tokio::join!(
        left.commit_claude_rewind(AGENT, "test", 4, generation, request.clone()),
        right.commit_claude_rewind(AGENT, "test", 4, generation, competing)
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    left.complete_rewind(AGENT, "test").await.unwrap();
    left.append(AGENT, entry("next", None, None)).await.unwrap();
    left.begin_rewind(AGENT, "second", "next").await.unwrap();
    let generation = left.control(AGENT).await.unwrap().generation;
    let mut stale = request;
    stale.prompt_id_map = BTreeMap::from([
        ("fork-a".into(), "twice-a".into()),
        ("fork-b".into(), "twice-b".into()),
    ]);
    stale.replay_prompt_ids = vec!["twice-a".into(), "twice-b".into()];
    assert!(
        left.commit_claude_rewind(AGENT, "second", 6, generation, stale)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn nonadjacent_imported_replay_ids_keep_the_actual_order_without_inventing_a_batch() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    for id in ["a", "b", "a", "target"] {
        store.append(AGENT, entry(id, None, None)).await.unwrap();
    }
    store.begin_rewind(AGENT, "test", "target").await.unwrap();
    let generation = store.control(AGENT).await.unwrap().generation;
    let mut request = input(
        100,
        200,
        &[("a", "fork-a"), ("b", "fork-b")],
        TimelineRewindCut::AtTarget {},
    );
    request.replay_prompt_ids.push("fork-a".into());
    store
        .commit_claude_rewind(AGENT, "test", 4, generation, request)
        .await
        .unwrap();
    store.complete_rewind(AGENT, "test").await.unwrap();
    let snapshot = store.snapshot(AGENT).await.unwrap();
    assert_eq!(
        rows(&snapshot)
            .iter()
            .take(3)
            .map(|row| row["providerMessageId"].clone())
            .collect::<Vec<_>>(),
        json!(["fork-a", "fork-b", "fork-a"])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[tokio::test]
async fn a_generation_digest_cannot_be_swapped_to_malformed_identity_metadata_or_a_partial_batch() {
    use sha2::{Digest, Sha256};
    for case in [
        "generation",
        "session",
        "redo",
        "orphan",
        "fingerprint",
        "original",
        "partial-batch",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        seed(&store).await;
        store.begin_rewind(AGENT, "test", "target").await.unwrap();
        let generation = store.control(AGENT).await.unwrap().generation;
        store
            .commit_claude_rewind(
                AGENT,
                "test",
                4,
                generation,
                input(
                    100,
                    200,
                    &[("imported", "fork-a"), ("native-batch", "fork-b")],
                    TimelineRewindCut::AtTarget {},
                ),
            )
            .await
            .unwrap();
        let pinned = store.snapshot(AGENT).await.unwrap();
        let mut identities: Value =
            serde_json::from_slice(&fs::read(identity_file(home.path(), &pinned)).unwrap())
                .unwrap();
        match case {
            "generation" => identities["generation"] = json!(0),
            "session" => identities["session"]["native_id"] = json!(session(300).native_id),
            "redo" => identities["rewindCommit"]["fresh"] = json!(true),
            "orphan" => {
                identities["overlays"]["99"] = identities["overlays"]["1"].clone();
            }
            "fingerprint" => {
                identities["overlays"]["1"]["sourceFingerprint"] = json!("0".repeat(64))
            }
            "original" => identities["overlays"]["1"]["originalMessageId"] = json!("foreign"),
            "partial-batch" => {
                identities["overlays"].as_object_mut().unwrap().remove("3");
            }
            _ => unreachable!(),
        }
        let bytes = serde_json::to_vec(&identities).unwrap();
        let sha256: String = Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let new_file = home
            .path()
            .join(format!("{AGENT}.prompts.{}.{sha256}.json", generation + 1));
        fs::write(new_file, &bytes).unwrap();
        let control_file = home.path().join(format!("{AGENT}.control.json"));
        let mut control: Value = serde_json::from_slice(&fs::read(&control_file).unwrap()).unwrap();
        control["promptIdentity"]["sha256"] = json!(sha256);
        fs::write(control_file, serde_json::to_vec(&control).unwrap()).unwrap();
        if let Ok(snapshot) = store.snapshot(AGENT).await {
            assert!(snapshot.replay("claude".into()).is_err(), "{case}");
        }
        assert!(pinned.replay("claude".into()).is_ok(), "{case}");
    }
}

#[path = "timeline_claude_rewind/confirmation.rs"]
mod confirmation;
