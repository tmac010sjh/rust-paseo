//! A rejected prompt binding must leave the source usable for subsequent recovery.
use super::*;

fn entry(turn: &str, id: u64, text: &str) -> TimelineEntry {
    let receipt = format!("receipt-{id}");
    serde_json::from_value(json!({"timestamp":"2026-01-01T00:00:00Z", "provider":"claude", "turnId":turn,
        "messageFingerprint":receipt, "item":{"type":"user_message","messageId":receipt,"clientMessageId":receipt,"text":text}})).unwrap()
}

#[tokio::test]
async fn oversize_batches_do_not_leave_partial_identity_files() {
    for (count, width) in [(8193, 1), (3, 1_500_000)] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        let path = home.path().join("a.jsonl");
        let mut bytes = vec![];
        let text = "x".repeat(width);
        for seq in 1..=count {
            let row = TimelineRow {
                seq,
                entry: entry("batch", seq, &text),
            };
            serde_json::to_writer(&mut bytes, &row).unwrap();
            bytes.push(b'\n');
        }
        // Exceed exactly one of the independent count and wire byte budgets.
        assert_eq!(bytes.len() > 4 * 1024 * 1024, count == 3);
        fs::write(&path, &bytes).unwrap();
        invalid(
            store
                .confirm_submitted_prompt("a", "batch", "native", count)
                .await,
            "prompt batch exceeds budget",
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert!(!path.with_extension("prompts.json").exists());
        assert!(!path.with_extension("control.json").exists());
        assert_eq!(
            TimelineStore::new(home.path())
                .tail("a", 1)
                .await
                .unwrap()
                .rows
                .last()
                .unwrap()
                .seq,
            count
        );
    }
}

#[tokio::test]
async fn provider_switch_fences_pending_and_pre_switch_confirmations() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let path = home.path().join("a.jsonl");
    store.append("a", entry("old", 1, "first")).await.unwrap();
    let input = serde_json::from_value(switch()).unwrap();
    store
        .begin_provider_switch("a", "intent", input)
        .await
        .unwrap();
    let before = fs::read(&path).unwrap();
    let control = path.with_extension("control.json");
    let pending = fs::read(&control).unwrap();
    invalid(
        store
            .confirm_submitted_prompt("a", "old", "native", 1)
            .await,
        "prompt identity version changed",
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert_eq!(fs::read(&control).unwrap(), pending);
    let marker = serde_json::from_value(json!({
        "timestamp":"2026-01-01T00:00:01Z", "provider":"codex",
        "item":{
            "type":"provider_switch", "fromProvider":"claude", "toProvider":"codex",
            "fromModel":null, "toModel":null, "fromSessionId":null, "toSessionId":null,
            "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}
        }
    }))
    .unwrap();
    let row = store
        .commit_provider_switch("a", "intent", marker, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.seq, 2);
    store.complete_provider_switch("a", "intent").await.unwrap();
    let settled = fs::read(&control).unwrap();
    let after = fs::read(&path).unwrap();
    invalid(
        store
            .confirm_submitted_prompt("a", "old", "native", 2)
            .await,
        "submitted prompt is not active",
    );
    for (turn, id) in [
        ("old".into(), "x".repeat(1025)),
        ("t".repeat(1025), "x".into()),
    ] {
        invalid(
            store.confirm_submitted_prompt("a", &turn, &id, 2).await,
            "invalid submitted prompt identity",
        );
    }
    assert_eq!(fs::read(&path).unwrap(), after);
    assert_eq!(fs::read(&control).unwrap(), settled);
    assert!(!path.with_extension("prompts.json").exists());
    let mut current = entry("new", 3, "second");
    current.extra.insert("provider".into(), json!("codex"));
    store.append("a", current).await.unwrap();
    for _ in 0..2 {
        let reopened = TimelineStore::new(home.path());
        assert!(
            reopened
                .confirm_submitted_prompt("a", "new", "native", 3)
                .await
                .unwrap()
        );
        let mut bound = vec![];
        reopened
            .snapshot("a")
            .await
            .unwrap()
            .scan(|row| {
                if let Some(id) = row.entry.extra.get("providerMessageId") {
                    bound.push((row.seq, id.clone()));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(bound, [(3, json!("native"))]);
    }
}

#[tokio::test]
async fn escaped_native_id_cannot_publish_an_oversized_binding_file() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("a.jsonl");
    let store = TimelineStore::new(home.path());
    let mut bytes = Vec::new();
    // The escaped native ID alone consumes the entire sidecar budget once
    // per-receipt bindings have been serialized. The source batch is small.
    let native = "\"".repeat(1024);
    let count = 2048;
    assert_eq!(native.len(), 1024);
    assert_eq!(
        (serde_json::to_vec(&native).unwrap().len() - 2) * count as usize,
        4 * 1024 * 1024
    );
    for seq in 1..=count {
        let row = TimelineRow {
            seq,
            entry: entry("batch", seq, "x"),
        };
        serde_json::to_writer(&mut bytes, &row).unwrap();
        bytes.push(b'\n');
    }
    assert!(bytes.len() < 4 * 1024 * 1024);
    fs::write(&path, &bytes).unwrap();
    invalid(
        store
            .confirm_submitted_prompt("a", "batch", &native, count)
            .await,
        "prompt identities exceed byte budget",
    );
    let sidecar = path.with_extension("prompts.json");
    assert!(!sidecar.exists());
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert!(
        store
            .confirm_submitted_prompt("a", "batch", "short", count)
            .await
            .unwrap()
    );
    let published = fs::read(&sidecar).unwrap();
    let reopened = TimelineStore::new(home.path());
    let mut last = 0;
    reopened
        .snapshot("a")
        .await
        .unwrap()
        .scan(|row| {
            assert_eq!(row.seq, last + 1);
            assert_eq!(row.entry.extra["providerMessageId"], "short");
            assert_eq!(row.entry.extra["providerPromptBatchStartSeq"], 1);
            last = row.seq;
            Ok(())
        })
        .unwrap();
    assert_eq!(last, count);
    assert!(
        reopened
            .confirm_submitted_prompt("a", "batch", "short", count)
            .await
            .unwrap()
    );
    assert_eq!(fs::read(&sidecar).unwrap(), published);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}
