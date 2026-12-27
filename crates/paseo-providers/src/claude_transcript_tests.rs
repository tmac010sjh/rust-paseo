use super::*;
use TranscriptError::{Budget, Invalid, Unsupported};
use std::{fs, path::Path};

async fn open(path: &Path, limits: TranscriptLimits) -> ClaudeTranscriptStore {
    ClaudeTranscriptStore::open(path.to_owned(), path.to_owned(), limits)
        .await
        .unwrap()
}
fn user(session: &str, uuid: &str) -> Value {
    json!({"type":"user","sessionId":session,"uuid":uuid,"message":{"role":"user","content":"hello"}})
}
fn write(path: &Path, rows: &[Value]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut bytes, row).unwrap();
        bytes.push(b'\n');
    }
    fs::write(path, &bytes).unwrap();
    bytes
}

#[tokio::test]
async fn exact_file_and_record_limits_apply_to_read_and_prepare() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let id = Uuid::new_v4().to_string();
    let path = d.join(format!("{id}.jsonl"));
    let limits = TranscriptLimits::default();
    for field in 0..6 {
        let mut l = limits;
        let n = match field % 3 {
            0 => &mut l.file_bytes,
            1 => &mut l.line_bytes,
            _ => &mut l.entries,
        };
        *n = if field < 3 { 0 } else { *n + 1 };
        assert!(matches!(
            ClaudeTranscriptStore::open(d.into(), d.into(), l).await,
            Err(Budget)
        ));
    }
    for (directory, cwd) in [(Path::new("relative"), d), (d, Path::new("relative"))] {
        assert!(matches!(
            ClaudeTranscriptStore::open(directory.into(), cwd.into(), limits).await,
            Err(Invalid)
        ));
        assert_eq!(
            claude_transcript_exists(directory.into(), cwd.into(), id.clone()).await,
            Err(Invalid)
        );
    }
    let row = user(&id, "u");
    let rows = [row.clone(), row];
    let bytes = write(&path, &rows);
    let exact = TranscriptLimits {
        file_bytes: bytes.len(),
        line_bytes: bytes.len() / 2,
        entries: 2,
    };
    assert_eq!(
        open(d, exact).await.read_sync(&id).unwrap().anchors().len(),
        1
    );
    for small in [
        TranscriptLimits {
            file_bytes: exact.file_bytes - 1,
            ..exact
        },
        TranscriptLimits {
            line_bytes: exact.line_bytes - 1,
            ..exact
        },
        TranscriptLimits {
            entries: 1,
            ..exact
        },
    ] {
        let store = open(d, small).await;
        assert!(matches!(store.read_sync(&id), Err(Budget)));
        let fork = Uuid::new_v4().to_string();
        let target = d.join(format!("{fork}.jsonl"));
        assert!(matches!(
            PreparedClaudeTranscript::create_with_id(
                store,
                fork,
                &rows,
                ClaudePromptRebind::new(id.clone())
            ),
            Err(Budget)
        ));
        assert!(!target.exists());
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    let store = open(d, limits).await;
    assert!(matches!(
        store.read_sync(&id).unwrap().fork(None).await,
        Err(Unsupported)
    ));
    fs::write(&path, "[".repeat(256)).unwrap();
    assert!(matches!(store.read_sync(&id), Err(Budget)));
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(matches!(store.read_sync(&id), Err(Invalid)));
}

#[tokio::test]
async fn resumable_file_requires_matching_identity_parent_role_and_content() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), TranscriptLimits::default()).await;
    let id = Uuid::new_v4().to_string();
    let path = dir.path().join(format!("{id}.jsonl"));
    let row = user(&id, "u");
    assert!(!store.has_transcript(id.clone()).await.unwrap());
    for (field, value) in [
        ("sessionId", json!("foreign")),
        ("isSidechain", json!(true)),
        ("parentToolUseID", json!("child")),
        ("parent_tool_use_id", json!("child")),
        ("message", json!({"role":"assistant","content":"text"})),
        ("message", json!({"role":"user","content":false})),
        ("uuid", json!("")),
        ("parentUuid", json!(false)),
        ("logicalParentUuid", json!("x".repeat(1025))),
    ] {
        let mut bad = row.clone();
        bad[field] = value;
        let before = write(&path, &[bad]);
        assert_eq!(
            store.has_transcript(id.clone()).await,
            Err(Invalid),
            "{field}"
        );
        assert_eq!(fs::read(&path).unwrap(), before);
    }
    for field in ["fold", "compactMetadata"] {
        let mut bad = row.clone();
        bad[field] = json!({});
        write(&path, &[bad]);
        assert!(matches!(store.read_sync(&id), Err(Unsupported)));
    }
    let mut array = row;
    array["message"]["content"] = json!([{"type":"text","text":"ok"}]);
    write(&path, &[array]);
    assert!(store.has_transcript(id).await.unwrap());
}

#[tokio::test]
async fn prepared_fork_is_exclusive_and_only_commit_keeps_rebound_file() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let store = open(d, TranscriptLimits::default()).await;
    let id = Uuid::new_v4().to_string();
    let path = d.join(format!("{id}.jsonl"));
    let mut rows = vec![user(&id, "u")];
    for (i, key) in [
        "isSidechain",
        "parent_tool_use_id",
        "isSynthetic",
        "isMeta",
        "noCommandRan",
        "toolUseResult",
    ]
    .into_iter()
    .enumerate()
    {
        let mut synthetic = user(&id, &format!("skip{i}"));
        synthetic[key] = if key == "parent_tool_use_id" {
            json!("child")
        } else {
            json!(true)
        };
        rows.push(synthetic);
    }
    rows.push(json!({"type":"assistant","uuid":"a","sessionId":id,"parentUuid":"u","message":{"role":"assistant","content":"done"}}));
    write(&path, &rows);
    assert_eq!(
        store.read_sync(&id).unwrap().anchors(),
        [ClaudeAnchor {
            user_message_id: "u".into(),
            assistant_message_id: Some("a".into())
        }]
    );
    let original = write(&path, &[rows[0].clone(), rows.last().unwrap().clone()]);
    for commit in [false, true] {
        let prepared = store.read_sync(&id).unwrap().fork(None).await.unwrap();
        let dest = prepared.persistence().native_id.clone();
        let target = d.join(format!("{dest}.jsonl"));
        let before = fs::read(&target).unwrap();
        assert!(matches!(
            PreparedClaudeTranscript::create_with_id(
                store.clone(),
                dest.clone(),
                &[],
                ClaudePromptRebind::new(id.clone())
            ),
            Err(Invalid)
        ));
        assert_eq!(fs::read(&target).unwrap(), before);
        let s = SessionSpec::new(ProviderKind::Claude, "offline", d);
        for field in 0..5 {
            let mut bad = s.clone();
            match field {
                0 => bad.provider = ProviderKind::Codex,
                1 => bad.cwd = d.join("other"),
                2 => bad.resume = Some(prepared.persistence().clone()),
                3 => bad.fresh_session_id = Some(id.clone()),
                _ => bad.queue_capacity = 0,
            }
            assert!(prepared.bind(&mut bad).is_err());
        }
        let mut bound = s;
        prepared.bind(&mut bound).unwrap();
        assert_eq!(bound.resume.as_ref(), Some(prepared.persistence()));
        let fork = store.read_sync(&dest).unwrap();
        assert_eq!(
            fork.provider_prompt_ids(),
            prepared.prompt_rebind().replay_prompt_ids()
        );
        assert_eq!(fork.entries[1]["parentUuid"], fork.entries[0]["uuid"]);
        assert_ne!(fork.entries[0]["uuid"], "u");
        if commit {
            assert_eq!(prepared.commit().native_id, dest);
            assert_eq!(fs::read(&target).unwrap(), before);
        } else {
            drop(prepared);
            assert!(!target.exists());
        }
        assert_eq!(fs::read(&path).unwrap(), original);
    }
}

#[test]
fn prompt_map_rejects_conflicting_or_noninjective_replays() {
    let mut map = ClaudePromptRebind::new("source".into());
    let a = user("source", "a");
    let x = user("dest", "x");
    map.observe(&a, &x).unwrap();
    map.observe(&a, &x).unwrap();
    assert_eq!(map.replay_prompt_ids(), ["x"]);
    assert_eq!(map.validate(&[]), Err(Unsupported));
    assert_eq!(map.observe(&a, &user("dest", "y")), Err(Unsupported));
    assert_eq!(map.observe(&a, &Value::Null), Err(Unsupported));
    map.observe(&user("source", "b"), &x).unwrap();
    assert_eq!(map.validate(&[x]), Err(Unsupported));
    let mut map = ClaudePromptRebind::new("source".into());
    for n in 0..TranscriptLimits::default().entries {
        let id = n.to_string();
        map.observe(&user("source", &id), &user("dest", &id))
            .unwrap();
    }
    assert_eq!(map.observe(&a, &a), Err(Budget));
    let mut map = ClaudePromptRebind::new("source".into());
    let huge = user("source", &"a".repeat(2 * 1024 * 1024 + 1));
    assert_eq!(map.observe(&huge, &huge), Err(Budget));
}

#[tokio::test]
async fn targeted_fork_preserves_referenced_prefix_and_drops_stale_branches() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), TranscriptLimits::default()).await;
    let id = Uuid::new_v4().to_string();
    let path = dir.path().join(format!("{id}.jsonl"));
    let mut first = user(&id, "first");
    first["toolUseResult"] = json!(false);
    first["message"]["content"] = json!([{"type":"image"},{"type":"text","text":"kept"}]);
    let rows = [
        first,
        json!({"type":"system","subtype":"compact_boundary","uuid":"cut",
            "compactMetadata":{"preservedMessages":{"uuids":["first"],"anchorUuid":"missing"}}}),
        json!({"type":"user","uuid":"stale","parentUuid":"first","message":{"role":"user","content":"skip"}}),
        json!({"type":"assistant","uuid":"answer","parentUuid":"stale","message":{"role":"assistant","content":[]}}),
        json!({"type":"progress","uuid":"tail","parentUuid":"first"}),
    ];
    let original = write(&path, &rows);
    let transcript = store.read_sync(&id).unwrap();
    assert_eq!(transcript.provider_prompt_ids(), ["first", "stale"]);
    let fork = transcript.fork(Some("tail".into())).await.unwrap();
    let fork_id = &fork.persistence().native_id;
    let reopened = store.read_sync(fork_id).unwrap();
    assert_eq!(reopened.title.as_deref(), Some("kept (fork)"));
    let sources: Vec<_> = reopened
        .entries
        .iter()
        .map(|row| row["forkedFrom"]["messageUuid"].as_str().unwrap())
        .collect();
    assert_eq!(sources, ["first", "cut"]);
    assert_eq!(
        reopened.entries[1]["compactMetadata"]["preservedMessages"]["uuids"][0],
        reopened.entries[0]["uuid"]
    );
    assert_eq!(
        reopened.provider_prompt_ids(),
        fork.prompt_rebind().replay_prompt_ids()
    );
    assert_eq!(fork.prompt_rebind().prompt_id_map().len(), 1);
    assert_eq!(
        fork.prompt_rebind().prompt_id_map()["first"],
        reopened.provider_prompt_ids()[0]
    );
    drop(fork);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    assert_eq!(fs::read(path).unwrap(), original);
}

#[tokio::test]
async fn cyclic_progress_parents_refuse_a_fork_before_creating_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), TranscriptLimits::default()).await;
    let id = Uuid::new_v4().to_string();
    let path = dir.path().join(format!("{id}.jsonl"));
    let original = write(
        &path,
        &[
            json!({"type":"assistant","uuid":"orphan"}),
            json!({"type":"progress","uuid":"p","parentUuid":"q"}),
            json!({"type":"progress","uuid":"q","parentUuid":"p"}),
            json!({"type":"user","uuid":"u","parentUuid":"q","message":{"role":"user","content":"text"}}),
            json!({"type":"attachment","uuid":"note","parentUuid":"u","attachment":{"type":"file","source_uuid":"other"}}),
        ],
    );
    let transcript = store.read_sync(&id).unwrap();
    assert_eq!(
        transcript.anchors(),
        [ClaudeAnchor {
            user_message_id: "u".into(),
            assistant_message_id: None
        }]
    );
    assert_eq!(transcript.plan("other"), Err(TranscriptError::Target));
    assert!(matches!(transcript.fork(None).await, Err(Unsupported)));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    assert_eq!(fs::read(path).unwrap(), original);
}
