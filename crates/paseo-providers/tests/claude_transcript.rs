//! Published Node session planning + actual SDK file fork differential tests.
use paseo_providers::{claude_transcript::*, contract::ConversationRewindCut};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

const SOURCE: &str = "00000000-0000-4000-8000-000000000100";
fn id(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}
fn row(n: usize, kind: &str, parent: Option<usize>) -> Value {
    json!({"type":kind,"uuid":id(n),"parentUuid":parent.map(id),"sessionId":SOURCE,"timestamp":"2026-01-01T00:00:00.000Z","isSidechain":false,"message":{"role":kind,"content":"offline"}})
}
fn write_source(dir: &Path, entries: &[Value]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for entry in entries {
        bytes.extend(serde_json::to_vec(entry).unwrap());
        bytes.push(b'\n');
    }
    std::fs::write(dir.join(format!("{SOURCE}.jsonl")), &bytes).unwrap();
    bytes
}
async fn store(dir: &Path) -> ClaudeTranscriptStore {
    ClaudeTranscriptStore::open(dir.to_owned(), dir.to_owned(), TranscriptLimits::default())
        .await
        .unwrap()
}
fn fork_entries(dir: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(dir.join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}
fn normalized(entries: &[Value], session: &str) -> Value {
    let originals: HashMap<_, _> = entries
        .iter()
        .filter_map(|e| {
            Some((
                e["uuid"].as_str()?,
                e["forkedFrom"]["messageUuid"].as_str()?,
            ))
        })
        .collect();
    fn visit(
        value: &Value,
        entries: &[Value],
        session: &str,
        originals: &HashMap<&str, &str>,
    ) -> Value {
        match value {
            Value::Array(array) => json!(
                array
                    .iter()
                    .map(|v| visit(v, entries, session, originals))
                    .collect::<Vec<_>>()
            ),
            Value::Object(object) => Value::Object(
                object
                    .iter()
                    .map(|(k, v)| (k.clone(), visit(v, entries, session, originals)))
                    .collect(),
            ),
            Value::String(s) if s == session => json!("@fork-session"),
            Value::String(s) if originals.contains_key(s.as_str()) => {
                json!(format!("@message:{}", originals[s.as_str()]))
            }
            Value::String(s)
                if entries
                    .iter()
                    .any(|e| e.get("forkedFrom").is_none() && e["uuid"] == *s) =>
            {
                json!("@metadata-uuid")
            }
            Value::String(s)
                if s.len() > 10
                    && s.as_bytes()[4] == b'-'
                    && s.as_bytes()[10] == b'T'
                    && s != "2026-01-01T00:00:00.000Z" =>
            {
                json!("@fork-time")
            }
            _ => value.clone(),
        }
    }
    visit(&json!(entries), entries, session, &originals)
}

#[test]
fn released_claude_target_planning_matches_all_session_cases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-rewind-oracle.json"
    ))
    .unwrap();
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let input = &case["input"];
        let anchors = input["anchors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| ClaudeAnchor {
                user_message_id: a["userMessageId"].as_str().unwrap().into(),
                assistant_message_id: a["assistantMessageId"].as_str().map(str::to_owned),
            })
            .collect::<Vec<_>>();
        let result = plan_rewind(
            &anchors,
            input["target"].as_str().unwrap(),
            input["attachmentParent"].as_str(),
        );
        if input.get("failure").is_some() || input.get("forkSession").is_some() {
            // These fixture cases exercise query/SDK rebind seams, not this pure
            // planner; validate the planner against the actual SDK fork call.
            if let Some(call) = case["calls"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["method"] == "fork")
            {
                assert!(
                    matches!(result,Ok(ClaudeRewindPlan::Fork{ref message_id,..}) if *message_id==call["upToMessageId"])
                );
            }
            continue;
        }
        match result {
            Ok(ClaudeRewindPlan::Fresh) => assert_eq!(
                case["result"]["cut"],
                json!({"kind":"after","retainedMessageId":null})
            ),
            Ok(ClaudeRewindPlan::Fork { message_id, cut }) => {
                assert_eq!(
                    serde_json::to_value(cut).unwrap(),
                    case["result"]["cut"],
                    "{input}"
                );
                let call = case["calls"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|c| c["method"] == "fork")
                    .unwrap();
                assert_eq!(message_id, call["upToMessageId"], "{input}");
            }
            Err(_) => assert!(case["result"].get("error").is_some(), "{case}"),
        }
        checked += 1;
    }
    assert_eq!(checked, 22);
}

#[tokio::test]
async fn real_claude_sdk_fork_files_match_including_remapping_and_source_immutability() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-fork-oracle.json"
    ))
    .unwrap();
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let temp = tempfile::tempdir().unwrap();
        let input = &case["input"];
        let mut bytes = input["raw"].as_str().unwrap_or("").as_bytes().to_vec();
        for entry in input["entries"].as_array().unwrap() {
            bytes.extend(serde_json::to_vec(entry).unwrap());
            bytes.push(b'\n');
        }
        let source = temp.path().join(format!("{SOURCE}.jsonl"));
        std::fs::write(&source, &bytes).unwrap();
        let transcript = store(temp.path()).await.read(SOURCE.into()).await.unwrap();
        let result = transcript
            .fork(input["target"].as_str().map(str::to_owned))
            .await;
        if case["output"]["kind"] == "error" {
            assert!(result.is_err(), "{}", input["name"]);
        } else {
            let prepared = result.unwrap();
            let handle = prepared.persistence().clone();
            assert_ne!(handle.native_id, SOURCE);
            assert_eq!(handle.cwd, temp.path());
            let actual = fork_entries(temp.path(), &handle.native_id);
            assert_eq!(
                normalized(&actual, &handle.native_id),
                case["output"]["normalizedEntries"],
                "{}",
                input["name"]
            );
            let replay = store(temp.path())
                .await
                .read(handle.native_id.clone())
                .await
                .unwrap();
            assert_eq!(prepared.prompt_rebind().source_session_id(), SOURCE);
            assert_eq!(
                prepared.prompt_rebind().replay_prompt_ids(),
                replay.provider_prompt_ids(),
                "{}",
                input["name"]
            );
            let originals: HashMap<_, _> = actual
                .iter()
                .filter_map(|row| {
                    Some((
                        row["uuid"].as_str()?,
                        row["forkedFrom"]["messageUuid"].as_str()?,
                    ))
                })
                .collect();
            let ids: Vec<_> = replay
                .provider_prompt_ids()
                .iter()
                .map(|id| {
                    originals
                        .get(id.as_str())
                        .map_or_else(|| id.clone(), |original| format!("@message:{original}"))
                })
                .collect();
            assert_eq!(
                json!(ids),
                case["output"]["providerPromptIds"],
                "{}",
                input["name"]
            );
            let permissions =
                std::fs::metadata(temp.path().join(format!("{}.jsonl", handle.native_id)))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
            assert_eq!(permissions, 0o600);
            drop(prepared);
            assert!(
                !temp
                    .path()
                    .join(format!("{}.jsonl", handle.native_id))
                    .exists()
            );
        }
        assert_eq!(std::fs::read(source).unwrap(), bytes);
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
        checked += 1;
    }
    assert_eq!(checked, 154);
}

#[tokio::test]
async fn actual_transcript_rewind_skips_unanswered_turns_and_fresh_session_is_private() {
    let temp = tempfile::tempdir().unwrap();
    let bytes = write_source(
        temp.path(),
        &[
            row(1, "user", None),
            row(2, "assistant", Some(1)),
            row(3, "user", Some(2)),
            row(4, "user", Some(3)),
            row(5, "assistant", Some(4)),
        ],
    );
    let store = store(temp.path()).await;
    let transcript = store.read(SOURCE.into()).await.unwrap();
    let (fork, cut) = transcript.rewind(id(4)).await.unwrap();
    assert_eq!(
        cut,
        ConversationRewindCut::After {
            retained_message_id: Some(id(1))
        }
    );
    let fork_id = fork.persistence().native_id.clone();
    assert_eq!(fork_entries(temp.path(), &fork_id).len(), 3);
    let committed = fork.commit();
    assert_eq!(committed.native_id, fork_id);
    assert!(temp.path().join(format!("{fork_id}.jsonl")).exists());
    let (fresh, cut) = store
        .read(SOURCE.into())
        .await
        .unwrap()
        .rewind(id(1))
        .await
        .unwrap();
    assert_eq!(
        cut,
        ConversationRewindCut::After {
            retained_message_id: None
        }
    );
    assert!(fresh.is_fresh());
    assert!(
        !temp
            .path()
            .join(format!("{}.jsonl", fresh.persistence().native_id))
            .exists()
    );
    drop(fresh);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        bytes
    );
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 2);
    // A native runtime may initialize a fresh identity before the owner commits.
    // Dropping the identity must not unlink a file this preparer never created.
    let (fresh, _) = store
        .read(SOURCE.into())
        .await
        .unwrap()
        .rewind(id(1))
        .await
        .unwrap();
    let native_file = temp
        .path()
        .join(format!("{}.jsonl", fresh.persistence().native_id));
    std::fs::write(&native_file, "native owned\n").unwrap();
    drop(fresh);
    assert_eq!(
        std::fs::read_to_string(native_file).unwrap(),
        "native owned\n"
    );
}

#[tokio::test]
async fn binding_a_prepared_session_keeps_identity_and_ownership_explicit() {
    use paseo_providers::contract::{ProviderKind, ResumeHandle, SessionSpec};
    let temp = tempfile::tempdir().unwrap();
    write_source(
        temp.path(),
        &[
            row(1, "user", None),
            row(2, "assistant", Some(1)),
            row(3, "user", Some(2)),
        ],
    );
    let store = store(temp.path()).await;
    for target in [id(1), id(3)] {
        let (prepared, _) = store
            .read(SOURCE.into())
            .await
            .unwrap()
            .rewind(target)
            .await
            .unwrap();
        let mut spec = SessionSpec::new(ProviderKind::Claude, "offline", temp.path());
        prepared.bind(&mut spec).unwrap();
        spec.validate().unwrap();
        assert_eq!(spec.resume.is_some(), !prepared.is_fresh());
        assert_eq!(spec.fresh_session_id.is_some(), prepared.is_fresh());
        assert_eq!(
            spec.resume
                .as_ref()
                .map(|h| h.native_id.as_str())
                .or(spec.fresh_session_id.as_deref()),
            Some(prepared.persistence().native_id.as_str())
        );
        assert_eq!(
            prepared.bind(&mut spec),
            Err(TranscriptError::Invalid),
            "no rebinding an occupied launch spec"
        );
        for provider in [ProviderKind::Codex, ProviderKind::Antigravity] {
            let mut bad = SessionSpec::new(provider, "offline", temp.path());
            assert_eq!(prepared.bind(&mut bad), Err(TranscriptError::Invalid));
            assert!(bad.resume.is_none());
            assert!(bad.fresh_session_id.is_none());
        }
        let mut foreign =
            SessionSpec::new(ProviderKind::Claude, "offline", temp.path().join("other"));
        assert_eq!(prepared.bind(&mut foreign), Err(TranscriptError::Invalid));
        let mut occupied = SessionSpec::new(ProviderKind::Claude, "offline", temp.path());
        occupied.resume = Some(ResumeHandle {
            provider: ProviderKind::Claude,
            native_id: SOURCE.into(),
            cwd: temp.path().into(),
        });
        assert_eq!(prepared.bind(&mut occupied), Err(TranscriptError::Invalid));
        let file = temp
            .path()
            .join(format!("{}.jsonl", prepared.persistence().native_id));
        assert_eq!(file.exists(), !prepared.is_fresh());
        drop(prepared);
        assert!(!file.exists(), "bind must not implicitly commit the fork");
    }
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn atis_latch_forks_inherit_the_last_valid_source_value() {
    for (values, expected) in [
        (
            json!(["synthetic-valid", "new-value"]),
            json!(["new-value"]),
        ),
        (json!(["valid", ""]), json!([""])),
        (json!(["contains space"]), json!([])),
        (json!(["valid", "contains space"]), json!(["valid"])),
        (json!(["valid", 42]), json!(["valid"])),
        (json!(["!~"]), json!(["!~"])),
        (json!(["é"]), json!([])),
        (
            json!(["valid", "\u{0000}", "\t", "\n", "\u{007f}"]),
            json!(["valid"]),
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let mut entries = vec![row(1, "user", None), row(2, "assistant", Some(1))];
        entries.extend(
            values
                .as_array()
                .unwrap()
                .iter()
                .map(|atis| json!({"type":"atis-latch","sessionId":SOURCE,"atis":atis})),
        );
        entries.extend([
            json!({"type":"atis-latch","sessionId":id(99),"atis":"foreign"}),
            json!({"type":"atis-latch","atis":"missing-session"}),
        ]);
        let bytes = write_source(temp.path(), &entries);
        let fork = store(temp.path())
            .await
            .read(SOURCE.into())
            .await
            .unwrap()
            .fork(Some(id(2)))
            .await
            .unwrap();
        let output = fork_entries(temp.path(), &fork.persistence().native_id);
        let latches: Vec<_> = output
            .iter()
            .filter(|e| e["type"] == "atis-latch")
            .collect();
        assert_eq!(
            json!(latches.iter().map(|e| &e["atis"]).collect::<Vec<_>>()),
            expected
        );
        assert!(latches.iter().all(|e| **e
            == json!({
                "type":"atis-latch","sessionId":fork.persistence().native_id,"atis":e["atis"]
            })));
        assert_eq!(output.len(), 3 + latches.len());
        assert_eq!(output.last().unwrap()["type"], "custom-title");
        if !latches.is_empty() {
            assert_eq!(output[output.len() - 2]["type"], "atis-latch");
        }
        drop(fork);
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
        assert_eq!(
            std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
            bytes
        );
    }
}

#[tokio::test]
async fn compact_boundary_forks_match_sdk_tail_selection_and_uuid_remapping() {
    for micro in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let mut boundary = row(3, "system", None);
        boundary["subtype"] = json!("compact_boundary");
        boundary["logicalParentUuid"] = json!(id(2));
        boundary["compactMetadata"] = json!({
            "preservedMessages":{"anchorUuid":id(3),"uuids":[id(1),id(2)],"allUuids":[id(1),id(2)]},
            "postTokens":42,"runningTurnSends":[id(1)]
        });
        if micro {
            boundary["compactMetadata"]["durationMs"] = json!(0);
        }
        let bytes = write_source(
            temp.path(),
            &[row(1, "user", None), row(2, "assistant", Some(1)), boundary],
        );
        let store = store(temp.path()).await;
        let fork = store
            .read(SOURCE.into())
            .await
            .unwrap()
            .fork(Some(id(3)))
            .await
            .unwrap();
        let output = fork_entries(temp.path(), &fork.persistence().native_id);
        let rows: Vec<_> = output
            .iter()
            .filter(|e| e.get("forkedFrom").is_some())
            .collect();
        let originals: Vec<_> = rows
            .iter()
            .map(|e| e["forkedFrom"]["messageUuid"].clone())
            .collect();
        assert_eq!(
            originals,
            if micro {
                vec![json!(id(1)), json!(id(2)), json!(id(3))]
            } else {
                vec![json!(id(1)), json!(id(2))]
            }
        );
        assert_eq!(rows[0]["parentUuid"], Value::Null);
        assert_eq!(rows[1]["parentUuid"], rows[0]["uuid"]);
        if micro {
            let boundary = rows[2];
            assert_eq!(boundary["parentUuid"], Value::Null);
            assert_eq!(boundary["logicalParentUuid"], rows[1]["uuid"]);
            let metadata = &boundary["compactMetadata"];
            assert_eq!(metadata["durationMs"], 0);
            assert_eq!(metadata["postTokens"], 42);
            assert!(metadata.get("runningTurnSends").is_none());
            assert_eq!(
                metadata["preservedMessages"]["anchorUuid"],
                boundary["uuid"]
            );
            for field in ["uuids", "allUuids"] {
                assert_eq!(
                    metadata["preservedMessages"][field],
                    json!([rows[0]["uuid"], rows[1]["uuid"]])
                );
            }
        }
        store
            .read(fork.persistence().native_id.clone())
            .await
            .unwrap();
        drop(fork);
        assert_eq!(
            std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
            bytes
        );
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn compaction_graph_work_is_bounded_without_creating_a_partial_fork() {
    let temp = tempfile::tempdir().unwrap();
    let mut entries = vec![row(1, "user", None), row(2, "assistant", Some(1))];
    for n in 3..2103 {
        let mut boundary = row(n, "system", None);
        boundary["subtype"] = json!("compact_boundary");
        boundary["compactMetadata"] =
            json!({"preservedMessages":{"anchorUuid":id(n),"uuids":[id(1),id(2)]}});
        entries.push(boundary);
    }
    entries.push(row(2103, "user", Some(2)));
    let bytes = write_source(temp.path(), &entries);
    let result = store(temp.path())
        .await
        .read(SOURCE.into())
        .await
        .unwrap()
        .fork(Some(id(2103)))
        .await;
    assert_eq!(result.unwrap_err(), TranscriptError::Budget);
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        bytes
    );
}

#[tokio::test]
async fn transcript_budget_failures_symlinks_and_unsupported_records_never_create_a_fork() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join(format!("{SOURCE}.jsonl"));
    let bytes = write_source(
        temp.path(),
        &[row(1, "user", None), row(2, "assistant", Some(1))],
    );
    for limits in [
        TranscriptLimits {
            file_bytes: bytes.len() - 1,
            ..TranscriptLimits::default()
        },
        TranscriptLimits {
            line_bytes: 16,
            ..TranscriptLimits::default()
        },
        TranscriptLimits {
            entries: 1,
            ..TranscriptLimits::default()
        },
    ] {
        let store = ClaudeTranscriptStore::open(temp.path().into(), temp.path().into(), limits)
            .await
            .unwrap();
        assert_eq!(
            store.read(SOURCE.into()).await.unwrap_err(),
            TranscriptError::Budget
        );
    }
    let store = store(temp.path()).await;
    for kind in [
        "tools-used",
        "content-replacement",
        "data-flow-records",
        "derived-from",
    ] {
        let mut metadata = json!({"type":kind,"sessionId":SOURCE,"v":1});
        let field = match kind {
            "tools-used" => "tools",
            "content-replacement" => "replacements",
            "data-flow-records" => "records",
            _ => "sessions",
        };
        metadata[field] = json!(vec![json!({}); TranscriptLimits::default().entries + 1]);
        write_source(temp.path(), &[row(1, "user", None), metadata]);
        assert_eq!(
            store.read(SOURCE.into()).await.unwrap_err(),
            TranscriptError::Budget
        );
    }
    // Metadata rows themselves are bounded even when they carry no arrays.
    write_source(
        temp.path(),
        &vec![json!({"type":"history-suppression"}); TranscriptLimits::default().entries + 1],
    );
    assert_eq!(
        store.read(SOURCE.into()).await.unwrap_err(),
        TranscriptError::Budget
    );
    for (field, value) in [
        ("compactMetadata", json!({"preservedMessages":{}})),
        ("fold", json!({"command":{"source_uuid":id(1)}})),
    ] {
        let mut bad = row(1, "system", None);
        bad[field] = value;
        write_source(temp.path(), &[bad]);
        assert_eq!(
            store.read(SOURCE.into()).await.unwrap_err(),
            TranscriptError::Unsupported
        );
    }
    let mut bad = row(1, "user", None);
    bad["sessionId"] = json!("foreign");
    write_source(temp.path(), &[bad]);
    assert_eq!(
        store.read(SOURCE.into()).await.unwrap_err(),
        TranscriptError::Invalid
    );
    std::fs::remove_file(&source).unwrap();
    let outside = temp.path().join("outside");
    std::fs::write(&outside, &bytes).unwrap();
    symlink(&outside, &source).unwrap();
    assert_eq!(
        store.read(SOURCE.into()).await.unwrap_err(),
        TranscriptError::Invalid
    );
    std::fs::remove_file(&source).unwrap();
    std::fs::create_dir(&source).unwrap();
    assert_eq!(
        store.read(SOURCE.into()).await.unwrap_err(),
        TranscriptError::Invalid
    );
    std::fs::remove_dir(&source).unwrap();
    use std::os::unix::ffi::OsStrExt;
    let cpath = std::ffi::CString::new(source.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) }, 0);
    assert_eq!(
        store.read(SOURCE.into()).await.unwrap_err(),
        TranscriptError::Invalid
    );
    assert_eq!(
        store.read("../../outside".into()).await.unwrap_err(),
        TranscriptError::Invalid
    );
}

#[tokio::test]
async fn pinned_directory_and_output_budget_preserve_source_and_cleanup_on_failure() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("project");
    std::fs::create_dir(&dir).unwrap();
    let bytes = write_source(&dir, &[row(1, "user", None), row(2, "assistant", Some(1))]);
    let store = store(&dir).await;
    let moved = temp.path().join("moved");
    std::fs::rename(&dir, &moved).unwrap();
    let elsewhere = temp.path().join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    symlink(&elsewhere, &dir).unwrap();
    let fork = store
        .read(SOURCE.into())
        .await
        .unwrap()
        .fork(Some(id(2)))
        .await
        .unwrap();
    let fork_id = fork.persistence().native_id.clone();
    assert!(moved.join(format!("{fork_id}.jsonl")).exists());
    assert_eq!(std::fs::read_dir(&elsewhere).unwrap().count(), 0);
    drop(fork);
    let bounded = ClaudeTranscriptStore::open(
        moved.clone(),
        moved.clone(),
        TranscriptLimits {
            file_bytes: bytes.len(),
            ..TranscriptLimits::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        bounded
            .read(SOURCE.into())
            .await
            .unwrap()
            .fork(Some(id(2)))
            .await
            .unwrap_err(),
        TranscriptError::Budget
    );
    assert_eq!(std::fs::read_dir(&moved).unwrap().count(), 1);
    assert_eq!(
        std::fs::read(moved.join(format!("{SOURCE}.jsonl"))).unwrap(),
        bytes
    );
}

#[tokio::test]
async fn released_sdk_replays_rust_forks_without_a_query_or_model() {
    let temp = tempfile::tempdir().unwrap();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-fork-oracle.json"
    ))
    .unwrap();
    let mut prepared = Vec::new();
    let mut jobs = Vec::new();
    for (index, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
        if case["output"]["kind"] != "forked" {
            continue;
        }
        let dir = temp.path().join(index.to_string());
        std::fs::create_dir(&dir).unwrap();
        write_source(&dir, case["input"]["entries"].as_array().unwrap());
        let fork = store(&dir)
            .await
            .read(SOURCE.into())
            .await
            .unwrap()
            .fork(case["input"]["target"].as_str().map(str::to_owned))
            .await
            .unwrap();
        jobs.push(json!({"name":case["input"]["name"],"sessionId":fork.persistence().native_id,"path":dir.join(format!("{}.jsonl",fork.persistence().native_id))}));
        prepared.push(fork);
    }
    let manifest = temp.path().join("jobs.json");
    std::fs::write(&manifest, serde_json::to_vec(&jobs).unwrap()).unwrap();
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = tokio::process::Command::new("node")
        .arg(root.join("scripts/rp-3h-claude-fork-reader.mjs"))
        .arg(manifest)
        .current_dir(&root)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["passed"], true);
    assert_eq!(result["cases"].as_array().unwrap().len(), 150);
    drop(prepared);
}

#[tokio::test]
async fn metadata_aggregate_and_output_limits_never_leave_a_partial_fork() {
    let temp = tempfile::tempdir().unwrap();
    let entries = [
        row(1, "user", None),
        row(2, "assistant", Some(1)),
        json!({"type":"tools-used","sessionId":SOURCE,"tools":["Read","Bash","Read"]}),
        json!({"type":"data-flow-records","sessionId":SOURCE,"v":1,"records":[{"response_id":"msg_one","listed":["msg_two"]}]}),
    ];
    let bytes = write_source(temp.path(), &entries);
    let limited = ClaudeTranscriptStore::open(
        temp.path().into(),
        temp.path().into(),
        TranscriptLimits {
            entries: 4,
            ..TranscriptLimits::default()
        },
    )
    .await
    .unwrap();
    // Each individual array fits, but the aggregate including listed does not.
    assert_eq!(
        limited.read(SOURCE.into()).await.unwrap_err(),
        TranscriptError::Budget
    );
    let entries = [
        row(1, "user", None),
        row(2, "assistant", Some(1)),
        json!({"type":"data-flow-incomplete","sessionId":SOURCE,"v":1}),
    ];
    write_source(temp.path(), &entries);
    let limited = ClaudeTranscriptStore::open(
        temp.path().into(),
        temp.path().into(),
        TranscriptLimits {
            entries: 3,
            ..TranscriptLimits::default()
        },
    )
    .await
    .unwrap();
    let transcript = limited.read(SOURCE.into()).await.unwrap();
    assert_eq!(transcript.provider_prompt_ids(), &[id(1)]);
    assert_eq!(
        transcript.fork(Some(id(2))).await.unwrap_err(),
        TranscriptError::Budget
    );
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    // Accumulated replacements can exceed one output line, even though each
    // source line was valid. Enforce output bounds and unlink the private file.
    let entries = [
        row(1, "user", None),
        row(2, "assistant", Some(1)),
        json!({"type":"content-replacement","sessionId":SOURCE,"replacements":[{"text":"x".repeat(250)}]}),
        json!({"type":"content-replacement","sessionId":SOURCE,"replacements":[{"text":"y".repeat(250)}]}),
    ];
    let replacement_bytes = write_source(temp.path(), &entries);
    let limited = ClaudeTranscriptStore::open(
        temp.path().into(),
        temp.path().into(),
        TranscriptLimits {
            line_bytes: 500,
            ..TranscriptLimits::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        limited
            .read(SOURCE.into())
            .await
            .unwrap()
            .fork(Some(id(2)))
            .await
            .unwrap_err(),
        TranscriptError::Budget
    );
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        replacement_bytes
    );
    assert_ne!(bytes, replacement_bytes);
}

#[tokio::test]
async fn native_numeric_version_and_indexes_use_js_number_semantics() {
    let temp = tempfile::tempdir().unwrap();
    write_source(
        temp.path(),
        &[row(1, "user", None), row(2, "assistant", Some(1))],
    );
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(temp.path().join(format!("{SOURCE}.jsonl")))
        .unwrap();
    writeln!(file, "{{\"type\":\"data-flow-records\",\"sessionId\":\"{SOURCE}\",\"v\":1.0,\"records\":[{{\"event_id\":\"native\",\"inner_call_index\":1.0}}]}}").unwrap();
    writeln!(
        file,
        "{{\"type\":\"derived-from\",\"sessionId\":\"{SOURCE}\",\"v\":1.0,\"sessions\":[]}}"
    )
    .unwrap();
    let fork = store(temp.path())
        .await
        .read(SOURCE.into())
        .await
        .unwrap()
        .fork(Some(id(2)))
        .await
        .unwrap();
    let entries = fork_entries(temp.path(), &fork.persistence().native_id);
    assert!(!entries.iter().any(|e| e["type"] == "data-flow-incomplete"));
    let flow = entries
        .iter()
        .find(|e| e["type"] == "data-flow-records")
        .unwrap();
    assert_eq!(
        flow["records"],
        json!([{"event_id":"native","inner_call_index":1}])
    );
}

#[test]
fn cancellation_of_a_blocking_fork_drops_the_prepared_private_file() {
    // One blocking slot lets this deterministically cancel an in-flight fork
    // while its work is queued, then verify the detached result's RAII cleanup.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let temp = tempfile::tempdir().unwrap();
    write_source(
        temp.path(),
        &[row(1, "user", None), row(2, "assistant", Some(1))],
    );
    rt.block_on(async {
        let transcript = store(temp.path()).await.read(SOURCE.into()).await.unwrap();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            released.recv().unwrap();
        });
        waiting.await.unwrap();
        let fork = tokio::spawn(transcript.fork(Some(id(2))));
        tokio::task::yield_now().await;
        fork.abort();
        assert!(fork.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        blocker.await.unwrap();
        // A sentinel on the same single slot waits until the orphaned fork result
        // has been dropped; no timing sleeps or filesystem polling are needed.
        tokio::task::spawn_blocking(|| {}).await.unwrap();
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    });
}

#[tokio::test]
async fn anchors_exclude_synthetic_tool_and_sidechain_rows_and_steer_uses_its_parent() {
    let temp = tempfile::tempdir().unwrap();
    let mut synthetic = row(3, "user", Some(2));
    synthetic["isMeta"] = json!(true);
    let mut tool = row(4, "user", Some(3));
    tool["message"]["content"] =
        json!([{"type":"tool_result","tool_use_id":"tool","content":"offline"}]);
    let mut side = row(5, "assistant", Some(4));
    side["isSidechain"] = json!(true);
    let attachment = json!({"type":"attachment","uuid":id(6),"parentUuid":id(2),"sessionId":SOURCE,"attachment":{"type":"queued_command","source_uuid":id(7),"prompt":"offline"}});
    let bytes = write_source(
        temp.path(),
        &[
            row(1, "user", None),
            row(2, "assistant", Some(1)),
            synthetic,
            tool,
            side,
            attachment,
            row(8, "assistant", Some(6)),
        ],
    );
    let transcript = store(temp.path()).await.read(SOURCE.into()).await.unwrap();
    assert_eq!(
        transcript.anchors(),
        vec![ClaudeAnchor {
            user_message_id: id(1),
            assistant_message_id: Some(id(8))
        }]
    );
    assert_eq!(
        transcript.plan(&id(7)).unwrap(),
        ClaudeRewindPlan::Fork {
            message_id: id(2),
            cut: ConversationRewindCut::AtTarget {}
        }
    );
    let (fork, cut) = transcript.rewind(id(7)).await.unwrap();
    assert_eq!(cut, ConversationRewindCut::AtTarget {});
    assert_eq!(
        fork_entries(temp.path(), &fork.persistence().native_id).len(),
        3
    );
    drop(fork);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        bytes
    );
}

#[tokio::test]
async fn prepared_prompt_rebind_matches_two_actual_sdk_forks_for_all_160_files() {
    let source_fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-fork-oracle.json"
    ))
    .unwrap();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-rebind-oracle.json"
    ))
    .unwrap();
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let temp = tempfile::tempdir().unwrap();
        let input = if let Some(index) = case["fixtureIndex"].as_u64() {
            &source_fixture["cases"][index as usize]["input"]
        } else {
            &case["input"]
        };
        let mut bytes = input["raw"].as_str().unwrap_or("").as_bytes().to_vec();
        for entry in input["entries"].as_array().unwrap() {
            bytes.extend(serde_json::to_vec(entry).unwrap());
            bytes.push(b'\n');
        }
        std::fs::write(temp.path().join(format!("{SOURCE}.jsonl")), &bytes).unwrap();
        let original = bytes.clone();
        let store = store(temp.path()).await;
        let mut session = SOURCE.to_owned();
        let mut labels: HashMap<String, String> = HashMap::new();
        for (i, expected) in case["stages"].as_array().unwrap().iter().enumerate() {
            let stage = i + 1;
            let target = (i == 0)
                .then(|| input["target"].as_str().map(str::to_owned))
                .flatten();
            let prepared = store
                .read(session.clone())
                .await
                .unwrap()
                .fork(target)
                .await
                .unwrap();
            assert_eq!(prepared.prompt_rebind().source_session_id(), session);
            let next_session = prepared.persistence().native_id.clone();
            let entries = fork_entries(temp.path(), &next_session);
            let prior_labels = labels.clone();
            for row in &entries {
                if let Some(original) = row["forkedFrom"]["messageUuid"].as_str() {
                    assert_eq!(row["forkedFrom"]["sessionId"], session);
                    labels.insert(
                        row["uuid"].as_str().unwrap().into(),
                        format!(
                            "fork{stage}:{}",
                            prior_labels.get(original).map_or(original, String::as_str)
                        ),
                    );
                }
            }
            let replay: Vec<_> = prepared
                .prompt_rebind()
                .replay_prompt_ids()
                .iter()
                .map(|id| labels.get(id).unwrap_or(id).clone())
                .collect();
            let mut mapping: Vec<_> = prepared
                .prompt_rebind()
                .prompt_id_map()
                .iter()
                .map(|(source, target)| {
                    (
                        prior_labels.get(source).unwrap_or(source).clone(),
                        labels.get(target).unwrap_or(target).clone(),
                    )
                })
                .collect();
            mapping.sort();
            assert_eq!(
                json!(replay),
                expected["replayPromptIds"],
                "{} stage {stage}",
                case["name"]
            );
            assert_eq!(
                json!(mapping),
                expected["promptIdMap"],
                "{} stage {stage}",
                case["name"]
            );
            assert_eq!(
                store
                    .read(next_session.clone())
                    .await
                    .unwrap()
                    .provider_prompt_ids(),
                prepared.prompt_rebind().replay_prompt_ids(),
                "{} stage {stage}",
                case["name"]
            );
            assert_eq!(
                std::fs::read(temp.path().join(format!("{session}.jsonl"))).unwrap(),
                bytes
            );
            bytes = std::fs::read(temp.path().join(format!("{next_session}.jsonl"))).unwrap();
            if i == 0 {
                prepared.commit();
            } else {
                drop(prepared);
                assert!(!temp.path().join(format!("{next_session}.jsonl")).exists());
            }
            session = next_session;
        }
        assert_eq!(
            std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
            original
        );
        checked += 1;
    }
    assert_eq!(checked, 160);
}

#[tokio::test]
async fn fresh_rewind_retains_only_source_identity_and_no_prompt_mapping_or_file() {
    let temp = tempfile::tempdir().unwrap();
    let original = write_source(
        temp.path(),
        &[row(1, "user", None), row(2, "assistant", Some(1))],
    );
    let store = store(temp.path()).await;
    let (prepared, cut) = store
        .read(SOURCE.into())
        .await
        .unwrap()
        .rewind(id(1))
        .await
        .unwrap();
    assert_eq!(
        cut,
        ConversationRewindCut::After {
            retained_message_id: None
        }
    );
    assert!(prepared.is_fresh());
    assert_eq!(prepared.prompt_rebind().source_session_id(), SOURCE);
    assert!(prepared.prompt_rebind().replay_prompt_ids().is_empty());
    assert!(prepared.prompt_rebind().prompt_id_map().is_empty());
    assert!(
        !temp
            .path()
            .join(format!("{}.jsonl", prepared.persistence().native_id))
            .exists()
    );
    drop(prepared);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        original
    );
}

#[tokio::test]
async fn ambiguous_retained_prompt_mapping_is_rejected_before_file_creation() {
    let temp = tempfile::tempdir().unwrap();
    // The attachment refers to an external prompt ID that is also a remapped
    // user in the same file. One source identity would have two target IDs.
    let bytes = write_source(
        temp.path(),
        &[
            row(1, "user", None),
            json!({"type":"attachment", "uuid":id(2), "sessionId":SOURCE,
            "parentUuid":id(1), "attachment":{"type":"queued_command",
                "commandMode":"prompt", "source_uuid":format!(" {} ",id(1)), "prompt":"offline"}}),
            row(3, "assistant", Some(2)),
        ],
    );
    let result = store(temp.path())
        .await
        .read(SOURCE.into())
        .await
        .unwrap()
        .fork(None)
        .await;
    assert!(matches!(result, Err(TranscriptError::Unsupported)));
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        bytes
    );
}

#[tokio::test]
async fn retained_prompt_identity_bytes_have_an_independent_budget_before_creating_a_fork() {
    let temp = tempfile::tempdir().unwrap();
    let entries: Vec<_> = (0..4000)
        .map(|n| {
            let mut entry = row(n, "user", None);
            entry["uuid"] = json!(format!("{n:04}{}", "a".repeat(1020)));
            entry
        })
        .collect();
    let source = write_source(temp.path(), &entries);
    let transcript = store(temp.path()).await.read(SOURCE.into()).await.unwrap();
    assert_eq!(transcript.provider_prompt_ids().len(), 4000);
    assert!(matches!(
        transcript.fork(None).await,
        Err(TranscriptError::Budget)
    ));
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(
        std::fs::read(temp.path().join(format!("{SOURCE}.jsonl"))).unwrap(),
        source
    );
}
