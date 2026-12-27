use paseo_storage::{TimelineEntry, TimelineSnapshot, TimelineStore};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};

const AGENT: &str = "offline-prompt";
fn entry(turn: &str, client: &str) -> TimelineEntry {
    serde_json::from_value(json!({"timestamp":"2026-01-01T00:00:00Z", "provider":"claude", "turnId":turn,
        "messageFingerprint":client, "item":{"type":"user_message","messageId":client,"clientMessageId":client,"text":"offline"}})).unwrap()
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
fn rows(snapshot: &TimelineSnapshot) -> Vec<Value> {
    let mut rows = vec![];
    snapshot
        .scan(|row| {
            rows.push(serde_json::to_value(row).unwrap());
            Ok(())
        })
        .unwrap();
    rows
}

#[tokio::test]
async fn released_timeline_enrichment_matches_metadata_and_public_identity() {
    let oracle: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/prompt-identity-oracle.json"
    ))
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    for item in oracle["entries"].as_array().unwrap() {
        store
            .append(AGENT, serde_json::from_value(item.clone()).unwrap())
            .await
            .unwrap();
    }
    let original = store.snapshot(AGENT).await.unwrap();
    let page = original
        .replay("claude".into())
        .unwrap()
        .select("tail", None, 0, false, 2, 1024 * 1024)
        .unwrap()
        .entries;
    for step in oracle["steps"].as_array().unwrap() {
        assert_eq!(
            store
                .confirm_submitted_prompt(
                    AGENT,
                    step["turnId"].as_str().unwrap(),
                    step["providerMessageId"].as_str().unwrap(),
                    2
                )
                .await
                .unwrap(),
            step["confirmed"]
        );
        let snapshot = store.snapshot(AGENT).await.unwrap();
        assert_eq!(snapshot.head, step["head"]);
        let actual: Vec<_> = rows(&snapshot).iter().map(|row| {
            let mut prompt=json!({"seq":row["seq"],"messageId":row["item"]["messageId"],"clientMessageId":row["item"]["clientMessageId"]});
            if let Some(id)=row.get("providerMessageId") {prompt["providerMessageId"]=id.clone();}
            prompt
        }).collect();
        assert_eq!(actual, *step["prompts"].as_array().unwrap());
        assert_eq!(
            public(
                snapshot
                    .replay("claude".into())
                    .unwrap()
                    .select("tail", None, 0, false, 2, 1024 * 1024)
                    .unwrap()
                    .entries
            ),
            public(page.clone())
        );
    }
}

#[tokio::test]
async fn confirmation_pins_identity_without_rewriting_receipt_or_consuming_a_sequence() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append(AGENT, entry("turn-a", "a")).await.unwrap();
    store.append(AGENT, entry("turn-b", "b")).await.unwrap();
    let source = fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
    let old = store.snapshot(AGENT).await.unwrap();
    let old_rows = rows(&old);
    let public_before = old
        .replay("claude".into())
        .unwrap()
        .select("tail", None, 0, false, old.head, 1024 * 1024)
        .unwrap()
        .entries;
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "turn-a", "native-a", 2)
            .await
            .unwrap()
    );
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "turn-b", "native-b", 2)
            .await
            .unwrap()
    );
    let pinned = store.snapshot(AGENT).await.unwrap();
    let new = rows(&pinned);
    assert_eq!(rows(&old), old_rows);
    assert_eq!(old.head, pinned.head);
    for (index, id) in ["native-a", "native-b"].iter().enumerate() {
        assert_eq!(new[index]["providerMessageId"], *id);
        let mut stripped = new[index].clone();
        stripped
            .as_object_mut()
            .unwrap()
            .remove("providerMessageId");
        assert_eq!(stripped, old_rows[index]);
    }
    assert_eq!(
        public(
            pinned
                .replay("claude".into())
                .unwrap()
                .select("tail", None, 0, false, 2, 1024 * 1024)
                .unwrap()
                .entries
        ),
        public(public_before)
    );
    assert_eq!(
        fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
        source
    );
    let path = home.path().join(format!("{AGENT}.prompts.json"));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let before = fs::read(&path).unwrap();
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "turn-b", "native-a", 2)
            .await
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "turn-a", "native-a", 2)
            .await
            .unwrap()
    );
    for (turn, id, head) in [
        ("turn-a", "wrong", 2),
        ("wrong", "native-a", 2),
        ("turn-a", "native-a", 1),
        ("turn-a", "", 2),
        ("turn-a", "bad\nid", 2),
    ] {
        assert!(
            store
                .confirm_submitted_prompt(AGENT, turn, id, head)
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), before);
    }
    let reopened = TimelineStore::new(home.path());
    reopened.begin_rewind(AGENT, "rewind", "b").await.unwrap();
    let verdict = reopened
        .judge_rewind(AGENT, "rewind", vec!["native-a".into()])
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(verdict).unwrap(),
        json!({"kind":"applied","cut":{"kind":"after","retainedMessageId":"native-a"}})
    );
    assert!(
        reopened
            .confirm_submitted_prompt(AGENT, "turn-a", "native-a", 2)
            .await
            .is_err()
    );
    // A later broken metadata file cannot alter already pinned readers.
    fs::write(path, "invalid").unwrap();
    assert_eq!(rows(&pinned), new);
    assert_eq!(rows(&old), old_rows);
    assert!(reopened.snapshot(AGENT).await.is_err());
}

#[tokio::test]
async fn combined_receipts_share_one_proven_native_batch_without_rewriting_source() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append(AGENT, entry("batch", "a")).await.unwrap();
    store.append(AGENT, entry("batch", "b")).await.unwrap();
    let before = store.snapshot(AGENT).await.unwrap();
    let source = fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
    for _ in 0..2 {
        assert!(
            store
                .confirm_submitted_prompt(AGENT, "batch", "native-batch", 2)
                .await
                .unwrap()
        );
    }
    assert!(home.path().join(format!("{AGENT}.prompts.json")).exists());
    assert!(
        rows(&before)
            .iter()
            .all(|row| row.get("providerMessageId").is_none())
    );
    let after = store.snapshot(AGENT).await.unwrap();
    for row in rows(&after) {
        assert_eq!(row["providerMessageId"], "native-batch");
        assert_eq!(row["providerPromptBatchStartSeq"], 1);
    }
    assert_eq!(
        fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
        source
    );
    assert_eq!(
        public(before.replay("claude".into()).unwrap().rows().unwrap()),
        public(after.replay("claude".into()).unwrap().rows().unwrap())
    );
}

#[tokio::test]
async fn two_store_instances_merge_confirmations_under_the_shared_transaction_lock() {
    let home = tempfile::tempdir().unwrap();
    let left = TimelineStore::new(home.path());
    let right = TimelineStore::new(home.path());
    left.append(AGENT, entry("a", "a")).await.unwrap();
    left.append(AGENT, entry("b", "b")).await.unwrap();
    let (a, b) = tokio::join!(
        left.confirm_submitted_prompt(AGENT, "a", "native-a", 2),
        right.confirm_submitted_prompt(AGENT, "b", "native-b", 2)
    );
    assert!(a.unwrap() && b.unwrap());
    let snapshot = left.snapshot(AGENT).await.unwrap();
    assert_eq!(
        rows(&snapshot)
            .iter()
            .map(|row| row["providerMessageId"].clone())
            .collect::<Vec<_>>(),
        vec![json!("native-a"), json!("native-b")]
    );
}

#[tokio::test]
async fn invalid_or_orphaned_sidecars_never_provide_partial_replay_evidence() {
    for case in [
        "json",
        "orphan",
        "turn",
        "hash",
        "hash-type",
        "assistant",
        "zero",
        "empty",
        "count",
        "bytes",
        "symlink",
        "fifo",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        store.append(AGENT, entry("a", "a")).await.unwrap();
        let source_path = home.path().join(format!("{AGENT}.jsonl"));
        let source = fs::read(&source_path).unwrap();
        let path = home.path().join(format!("{AGENT}.prompts.json"));
        let row: Value = serde_json::from_slice(&source).unwrap();
        let fingerprint = paseo_storage::request_fingerprint(&row);
        let binding =
            json!({"turnId":"a","sourceFingerprint":fingerprint,"providerMessageId":"native-a"});
        let value = match case {
            "orphan" => json!({"2":binding}),
            "turn" => {
                json!({"1":{"turnId":"b","sourceFingerprint":fingerprint,"providerMessageId":"native-a"}})
            }
            "hash" => {
                json!({"1":{"turnId":"a","sourceFingerprint":"0".repeat(64),"providerMessageId":"native-a"}})
            }
            "hash-type" => {
                json!({"1":{"turnId":"a","sourceFingerprint":42,"providerMessageId":"native-a"}})
            }
            "zero" => json!({"0":binding}),
            "empty" => {
                json!({"1":{"turnId":"a","sourceFingerprint":fingerprint,"providerMessageId":""}})
            }
            "count" => Value::Object(
                (1..=8193)
                    .map(|i| (i.to_string(), binding.clone()))
                    .collect(),
            ),
            _ => json!({"1":binding}),
        };
        fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        match case {
            "json" => fs::write(&path, "invalid").unwrap(),
            "bytes" => fs::write(&path, vec![b' '; 4 * 1024 * 1024 + 1]).unwrap(),
            "assistant" => {
                let mut row: Value = serde_json::from_slice(&source).unwrap();
                row["item"] = json!({"type":"assistant_message","text":"offline"});
                fs::write(&source_path, format!("{row}\n")).unwrap();
            }
            "symlink" => {
                fs::rename(&path, home.path().join("other")).unwrap();
                symlink(home.path().join("other"), &path).unwrap();
            }
            "fifo" => {
                use std::os::unix::ffi::OsStrExt;
                fs::remove_file(&path).unwrap();
                let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            }
            _ => {}
        }
        if let Ok(snapshot) = store.snapshot(AGENT).await {
            assert!(snapshot.replay("claude".into()).is_err(), "{case}");
        }
        assert!(
            store
                .confirm_submitted_prompt(AGENT, "a", "native-a", 1)
                .await
                .is_err(),
            "{case}"
        );
        if case != "assistant" {
            assert_eq!(fs::read(source_path).unwrap(), source, "{case}");
        }
    }
}

#[tokio::test]
async fn failed_replacement_preserves_receipt_and_allows_a_same_identity_retry() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append(AGENT, entry("a", "a")).await.unwrap();
    let path = home.path().join(format!("{AGENT}.prompts.json"));
    // Missing metadata is valid, but an incompatible destination prevents rename.
    fs::create_dir(&path).unwrap();
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "a", "native-a", 1)
            .await
            .is_err()
    );
    fs::remove_dir(&path).unwrap();
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "a", "native-a", 1)
            .await
            .unwrap()
    );
}

#[path = "timeline_prompts/writer.rs"]
mod writer;

#[path = "timeline_prompts/budget.rs"]
mod budget;
