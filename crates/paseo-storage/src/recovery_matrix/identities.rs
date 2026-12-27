use super::*;
use crate::{timeline_identities as ids, timeline_prompts as prompts};
use sha2::{Digest, Sha256};

fn user() -> TimelineRow {
    serde_json::from_value(json!({"seq":1,"timestamp":"t","turnId":"t","provider":"claude","item":{"type":"user_message","messageId":"m","text":"hello"}})).unwrap()
}

#[test]
fn immutable_prompt_generation_is_verified_before_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let raw = user();
    let mut identities = ids::Identities::default();
    invalid(
        ids::prepare(&path, 1, &mut identities),
        "missing prompt identity session",
    );
    identities.session = Some(session('a'));
    let overlay = ids::Overlay {
        original_message_id: "m".into(),
        provider_message_id: "new".into(),
        source_fingerprint: request_fingerprint(&json!(raw)),
    };
    for (n, k, v) in [
        (0, "originalMessageId", json!("m")),
        (1 << 53, "originalMessageId", json!("m")),
        (1, "originalMessageId", json!("")),
        (1, "providerMessageId", json!("x".repeat(1025))),
        (1, "sourceFingerprint", json!("")),
        (1, "sourceFingerprint", json!("g".repeat(64))),
    ] {
        let mut bad = json!(overlay);
        bad[k] = v;
        identities.overlays =
            std::collections::BTreeMap::from([(n, serde_json::from_value(bad).unwrap())]);
        invalid(
            ids::prepare(&path, 1, &mut identities),
            "invalid prompt identity overlays",
        );
    }
    identities.overlays = (1..=8193).map(|i| (i, overlay.clone())).collect();
    invalid(
        ids::prepare(&path, 1, &mut identities),
        "invalid prompt identity overlays",
    );
    identities.overlays = (1..=4000)
        .map(|i| {
            (
                i,
                ids::Overlay {
                    provider_message_id: "x".repeat(1024),
                    ..overlay.clone()
                },
            )
        })
        .collect();
    invalid(
        ids::prepare(&path, 1, &mut identities),
        "prompt identity generation exceeds budget",
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    identities.overlays = std::collections::BTreeMap::from([(1, overlay)]);
    let reference = ids::prepare(&path, 1, &mut identities).unwrap();
    let file = path.with_extension(format!("prompts.1.{}.json", reference.sha256));
    let bytes = fs::read(&file).unwrap();
    let control = TimelineControl {
        generation: 1,
        prompt_identity: Some(reference.clone()),
        ..Default::default()
    };
    let loaded = ids::load(&path, &control).unwrap();
    assert_eq!(ids::prepare(&path, 1, &mut identities).unwrap(), reference);
    let mut row = raw.clone();
    assert!(ids::apply(&loaded, &raw, &mut row).unwrap());
    assert_eq!(row.entry.extra["providerMessageId"], "new");
    for (key, value) in [
        ("type", "assistant_message"),
        ("clientMessageId", "local"),
        ("messageId", "other"),
        ("text", "different"),
    ] {
        let mut bad = raw.clone();
        bad.entry.item[key] = json!(value);
        let mut candidate = bad.clone();
        invalid(
            ids::apply(&loaded, &bad, &mut candidate),
            "prompt overlay source mismatch",
        );
        assert_eq!(candidate, bad);
    }
    fs::write(&file, b"broken").unwrap();
    invalid(
        ids::prepare(&path, 1, &mut identities),
        "prompt identity generation already exists",
    );
    assert_eq!(fs::read(&file).unwrap(), b"broken");
    invalid(
        ids::load(&path, &control),
        "prompt identity generation digest mismatch",
    );
    fs::File::create(&file).unwrap().set_len(4194305).unwrap();
    invalid(
        ids::load(&path, &control),
        "invalid prompt identity generation file",
    );
    fs::write(&file, &bytes).unwrap();
    assert_eq!(ids::load(&path, &control).unwrap().generation, 1);
}

#[test]
fn prompt_batch_requires_distinct_contiguous_receipts_and_native_identity() {
    let row = user();
    let binding = json!({"turnId":"t","providerMessageId":"new","sourceFingerprint":request_fingerprint(&json!(row))});
    for (n, key, v) in [
        (0, "turnId", json!("t")),
        (1 << 53, "turnId", json!("t")),
        (1, "turnId", json!("\n")),
        (1, "providerMessageId", json!("")),
        (1, "sourceFingerprint", json!("x")),
        (1, "sourceFingerprint", json!("z".repeat(64))),
    ] {
        let mut bad = binding.clone();
        bad[key] = v;
        invalid(
            prompts::validate_bindings(&std::collections::BTreeMap::from([(
                n,
                serde_json::from_value(bad).unwrap(),
            )])),
            "invalid prompt identities",
        );
    }
    for (path, value) in [
        ("/item/type", json!("assistant_message")),
        ("/turnId", json!("other")),
        ("/providerMessageId", json!("other")),
    ] {
        let mut bad = json!(row);
        if path == "/providerMessageId" {
            bad["providerMessageId"] = Value::Null;
        }
        let bad = replaced(&bad, path, value);
        let mut candidate: TimelineRow = serde_json::from_value(bad.clone()).unwrap();
        let mut current = binding.clone();
        current["sourceFingerprint"] = json!(request_fingerprint(&bad));
        let bindings =
            std::collections::BTreeMap::from([(1, serde_json::from_value(current).unwrap())]);
        invalid(
            prompts::apply(&bindings, &mut candidate),
            "prompt identity source mismatch",
        );
        assert_eq!(json!(candidate), bad);
    }
    let mut first = json!(row);
    first["providerPromptBatchStartSeq"] = json!(1);
    first["providerMessageId"] = json!("native");
    first["item"]["clientMessageId"] = json!("c");
    let first: TimelineRow = serde_json::from_value(first).unwrap();
    let mut second = json!(first);
    second["seq"] = json!(2);
    second["item"]["clientMessageId"] = json!("d");
    second["item"]["messageId"] = json!("n");
    for (path, value) in [
        ("/item/messageId", json!("")),
        ("/item/clientMessageId", json!("")),
        ("/provider", json!("")),
        ("/providerPromptBatchStartSeq", json!(3)),
        ("/seq", json!(3)),
        ("/providerMessageId", json!("foreign")),
        ("/provider", json!("pi")),
        ("/item/clientMessageId", json!("c")),
        ("/item/messageId", json!("m")),
    ] {
        let mut validator = prompts::BatchValidator::default();
        validator.observe(&first).unwrap();
        let bad = serde_json::from_value(replaced(&second, path, value)).unwrap();
        invalid(validator.observe(&bad), "invalid source prompt batch");
    }
    let mut validator = prompts::BatchValidator::default();
    validator.observe(&first).unwrap();
    validator
        .observe(&serde_json::from_value(second).unwrap())
        .unwrap();
    let mut bindings = prompts::Bindings::new();
    for seq in 1..=4 {
        let mut b = binding.clone();
        b["batchStartSeq"] = json!(if seq <= 2 { 1 } else { 3 });
        if seq > 2 {
            b["providerMessageId"] = json!("second");
        }
        bindings.insert(seq, serde_json::from_value(b).unwrap());
    }
    prompts::validate_bindings(&bindings).unwrap();
    invalid(
        prompts::BatchValidator::new(&bindings),
        "multiple prompt batches in one turn",
    );
    bindings.remove(&1);
    invalid(
        prompts::validate_bindings(&bindings),
        "invalid prompt batch start",
    );
}

#[tokio::test]
async fn child_bundle_checks_content_even_with_matching_digest() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.jsonl");
    let store = TimelineStore::new(dir.path());
    let event = json!({"type":"upsert","id":"child","timestamp":"2026-01-01T00:00:00.000Z"});
    let reason = "invalid provider child history";
    for (provider, k, v) in [
        ("claude", "type", json!("unknown")),
        ("claude", "id", json!("x".repeat(1025))),
        ("", "id", json!("child")),
        ("claude", "timestamp", json!("bad\0")),
    ] {
        let mut bad = event.clone();
        bad[k] = v;
        invalid(store.apply_child("a", provider, bad).await, reason);
    }
    assert!(!path.with_extension("control.json").exists());
    store.apply_child("a", "claude", event).await.unwrap();
    let control = store.control("a").await.unwrap();
    let children = store.children_snapshot("a").await.unwrap();
    assert!(children.projection("absent").unwrap().is_none());
    let base = json!(*children);
    let mut cases = Vec::new();
    for (key, value) in [
        ("/generation", json!(0)),
        ("/parentAgentId", json!("foreign")),
        ("/children/0/id", json!("")),
        ("/children/0/epoch", json!("")),
        ("/children/0/retired", json!(true)),
        ("/children/0/descriptor/id", json!("different")),
        ("/children/0/descriptor/parentAgentId", json!("different")),
        ("/retiredBy", json!({"1":["child"]})),
    ] {
        cases.push(replaced(&base, key, value));
    }
    cases.push(replaced(
        &base,
        "/children",
        json!(vec![base["children"][0].clone(); 2]),
    ));
    cases.push(replaced(
        &base,
        "/children",
        json!(vec![base["children"][0].clone(); 1025]),
    ));
    cases.push(replaced(
        &base,
        "/children/0/rows",
        json!(vec![user(); 8193]),
    ));
    for map in [
        json!({"0":["child"]}),
        json!({"9007199254740992":["child"]}),
        json!({"2":[]}),
        json!({"2":["child","child"]}),
        json!({"2":["child"]}),
    ] {
        let mut bad = base.clone();
        bad["children"][0]["retired"] = json!(true);
        bad["retiredBy"] = map;
        cases.push(bad);
    }
    for bad in cases {
        let bytes = serde_json::to_vec(&bad).unwrap();
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let file = path.with_extension(format!("children.1.{hash}.json"));
        fs::write(&file, &bytes).unwrap();
        let altered = TimelineControl {
            children: Some(TimelineChildrenRef {
                generation: 1,
                sha256: hash,
            }),
            ..control.clone()
        };
        invalid(timeline_children::load(&path, &altered, "a"), reason);
        assert_eq!(fs::read(file).unwrap(), bytes);
    }
    let mut future = control.clone();
    future.generation = 0;
    invalid(timeline_children::load(&path, &future, "a"), reason);
    let mut original = (*children).clone();
    assert_eq!(
        timeline_children::prepare(&path, 1, "a", &mut original).unwrap(),
        control.children.clone().unwrap()
    );
    let file = path.with_extension(format!(
        "children.1.{}.json",
        control.children.unwrap().sha256
    ));
    fs::write(&file, b"edited").unwrap();
    invalid(
        timeline_children::prepare(&path, 1, "a", &mut original),
        reason,
    );
    assert_eq!(fs::read(&file).unwrap(), b"edited");
    assert_eq!(json!(*children), base);
}

#[tokio::test]
async fn child_input_and_published_bundle_have_independent_byte_limits() {
    const LIMIT: usize = 16 * 1024 * 1024;
    let batch = |field: &str, bytes: usize| {
        let mut events = vec![(
            "claude".to_owned(),
            json!({
                "type":"upsert", "id":"child", "timestamp":"2026-01-01T00:00:00.000Z"
            }),
        )];
        events[0].1[field] = json!("");
        let overhead = serde_json::to_vec(&events).unwrap().len();
        events[0].1[field] = Value::String("x".repeat(bytes - overhead));
        assert_eq!(serde_json::to_vec(&events).unwrap().len(), bytes);
        events
    };
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    let control = dir.path().join("a.control.json");
    let bundles = || {
        fs::read_dir(dir.path())
            .unwrap()
            .filter(|file| {
                file.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("a.children.")
            })
            .count()
    };

    // Projection drops unknown metadata. The title
    // persists alongside the generated descriptor, epoch and generation.
    for (field, bytes) in [("metadata", LIMIT + 1), ("title", LIMIT)] {
        invalid(
            store.apply_child_history("a", batch(field, bytes)).await,
            "invalid provider child history",
        );
        assert!(!control.exists());
        assert_eq!(bundles(), 0);
        assert!(
            TimelineStore::new(dir.path())
                .children_snapshot("a")
                .await
                .unwrap()
                .list()
                .is_empty()
        );
    }
    let updates = store
        .apply_child_history("a", batch("metadata", LIMIT))
        .await
        .unwrap();
    assert_eq!(updates.len(), 1);
    let committed = fs::read(&control).unwrap();
    let reopened = TimelineStore::new(dir.path());
    let children = reopened.children_snapshot("a").await.unwrap();
    let child = children.get("child").unwrap();
    assert_eq!(child, updates[0]["subagent"]);
    assert!(child.get("metadata").is_none());
    assert!(
        reopened
            .apply_child_history(
                "a",
                vec![(
                    "claude".into(),
                    json!({
                        "id":"child","type":"upsert","title":"late"
                    })
                )]
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(fs::read(control).unwrap(), committed);
    assert_eq!(bundles(), 1);
}
