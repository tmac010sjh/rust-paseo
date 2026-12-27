//! Exercise the real decoders with one broken invariant at a time.
use super::*;
use serde_json::{Value, json};
use std::fs;

mod home;
mod identities;
mod labels;
mod prompt_admission;
mod registry;
mod rewind_commit;
mod trimmed_switch;

fn invalid<T>(result: Result<T>, reason: &str) {
    match result {
        Err(StorageError::Invalid(actual)) => assert_eq!(actual, reason),
        Err(other) => panic!("expected {reason}, got {other}"),
        Ok(_) => panic!("accepted {reason}"),
    }
}

fn replaced(base: &Value, path: &str, value: Value) -> Value {
    let mut row = base.clone();
    *row.pointer_mut(path)
        .unwrap_or_else(|| panic!("missing field {path}")) = value;
    row
}

fn switch() -> Value {
    json!({"messageId":"m","fromProvider":"claude","toProvider":"codex","toConfig":{"provider":"codex","cwd":"/offline"},"context":{}})
}

#[tokio::test]
async fn switch_rejections_cannot_allocate_a_marker_or_change_generation() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    let control = dir.path().join("a.control.json");
    let hot = dir.path().join("a.jsonl");
    let marker: TimelineEntry = serde_json::from_value(json!({
        "timestamp":"t", "provider":"codex",
        "item":{"type":"provider_switch","fromProvider":"claude","toProvider":"codex"}
    }))
    .unwrap();
    assert!(
        store
            .commit_provider_switch("a", "i", marker.clone(), None)
            .await
            .unwrap()
            .is_none()
    );
    for (field, v) in [
        ("/messageId", json!("")),
        ("/fromProvider", json!("")),
        ("/toProvider", json!("")),
        ("/toProvider", json!("claude")),
        ("/toConfig", json!(false)),
        ("/toConfig/provider", json!("pi")),
        ("/toConfig/cwd", json!("")),
    ] {
        let input = serde_json::from_value(replaced(&switch(), field, v)).unwrap();
        invalid(
            store.begin_provider_switch("a", "i", input).await,
            "invalid provider switch intent",
        );
    }
    let input: ProviderSwitchInput = serde_json::from_value(switch()).unwrap();
    invalid(
        store.begin_provider_switch("a", "", input.clone()).await,
        "invalid provider switch intent",
    );
    assert!(!control.exists() && !hot.exists());
    store.begin_provider_switch("a", "i", input).await.unwrap();
    let preparing = fs::read(&control).unwrap();
    let raw = serde_json::to_value(&marker).unwrap();
    for field in [
        "/item/type",
        "/item/fromProvider",
        "/item/toProvider",
        "/provider",
    ] {
        let bad = serde_json::from_value(replaced(&raw, field, json!("pi"))).unwrap();
        invalid(
            store.commit_provider_switch("a", "i", bad, None).await,
            "provider switch marker does not match intent",
        );
    }
    invalid(
        store
            .commit_provider_switch(
                "a",
                "i",
                marker.clone(),
                Some(Some(json!({"provider":"pi"}))),
            )
            .await,
        "invalid provider switch persistence",
    );
    invalid(
        store
            .commit_provider_switch(
                "a",
                "i",
                marker.clone(),
                Some(Some(json!({"provider":"codex","id":"a".repeat(262144)}))),
            )
            .await,
        "timeline control exceeds byte limit",
    );
    assert_eq!(fs::read(&control).unwrap(), preparing);
    assert_eq!(fs::metadata(&hot).unwrap().len(), 0);
    let row = store
        .commit_provider_switch("a", "i", marker.clone(), None)
        .await
        .unwrap()
        .unwrap();
    let committed = fs::read(&control).unwrap();
    let bytes = fs::read(&hot).unwrap();
    let valid: Value = serde_json::from_slice(&committed).unwrap();
    for (path, value) in [
        ("/providerSwitch/markerSeq", json!(0)),
        ("/providerSwitch/markerSeq", json!(2)),
        ("/markerRedo", Value::Null),
        ("/markerRedo/row/seq", json!(2)),
        ("/markerRedo/row/item/type", json!("other")),
        ("/providerSwitch/phase", json!("preparing")),
    ] {
        reject_control(
            dir.path(),
            replaced(&valid, path, value),
            "inconsistent timeline switch control",
        )
        .await;
    }
    reject_control(
        dir.path(),
        replaced(&valid, "/markerRedo/generation", json!(0)),
        "timeline marker redo generation mismatch",
    )
    .await;
    reject_control(
        dir.path(),
        replaced(&valid, "/providerSwitch", Value::Null),
        "orphaned timeline marker redo",
    )
    .await;
    let mut bad = valid.clone();
    bad["markerRedo"]["trimToken"] = json!("foreign");
    reject_control(
        dir.path(),
        bad,
        "timeline marker redo has a different hot base",
    )
    .await;
    reject_control(
        dir.path(),
        replaced(&valid, "/markerRedo/offset", json!(u64::MAX)),
        "invalid marker offset",
    )
    .await;
    let mut both = valid.clone();
    both["rewind"] = json!({"id":"r","messageId":"m","targetSeq":2});
    reject_control(dir.path(), both, "overlapping timeline operations").await;
    fs::write(&control, &committed).unwrap();
    let other = String::from_utf8(bytes.clone())
        .unwrap()
        .replace("codex", "other");
    fs::write(&hot, other.as_bytes()).unwrap();
    invalid(
        store.control("a").await,
        "timeline marker conflicts with history",
    );
    assert_eq!(fs::read(&hot).unwrap(), other.as_bytes());
    fs::write(&hot, &bytes[..bytes.len() / 2]).unwrap();
    let reopened = TimelineStore::new(dir.path());
    for _ in 0..2 {
        assert_eq!(
            reopened
                .commit_provider_switch("a", "i", marker.clone(), None)
                .await
                .unwrap(),
            Some(row.clone())
        );
        assert_eq!(fs::read(&hot).unwrap(), bytes);
        assert_eq!(fs::read(&control).unwrap(), committed);
    }
}

async fn reject_control(dir: &Path, doc: Value, reason: &str) {
    let bytes = serde_json::to_vec(&doc).unwrap();
    let path = dir.join("a.control.json");
    let hot = dir.join("a.jsonl");
    let before = fs::read(&hot).unwrap();
    fs::write(&path, &bytes).unwrap();
    invalid(TimelineStore::new(dir).control("a").await, reason);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(fs::read(&hot).unwrap(), before);
}

#[tokio::test]
async fn inconsistent_retirements_and_rewind_boundaries_never_replay() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("a.jsonl"), []).unwrap();
    let empty = serde_json::to_value(TimelineControl::default()).unwrap();
    let mut bad = empty.clone();
    bad["retirements"] = json!([
        {"seq":3,"retireFromSeq":1,"appliedAfterSeq":2,"intentId":"first"},
        {"seq":5,"retireFromSeq":3,"appliedAfterSeq":4,"intentId":"last"}
    ]);
    for (k, v) in [
        ("seq", json!(3)),
        ("seq", json!(1_u64 << 53)),
        ("retireFromSeq", json!(0)),
        ("retireFromSeq", json!(5)),
        ("appliedAfterSeq", json!(5)),
        ("appliedAfterSeq", json!(1)),
        ("intentId", json!("")),
    ] {
        reject_control(
            root,
            replaced(&bad, &format!("/retirements/1/{k}"), v),
            "invalid retirement manifest",
        )
        .await;
    }
    reject_control(
        root,
        replaced(&empty, "/activeSegmentStartSeq", json!(1_u64 << 53)),
        "invalid timeline segment boundary",
    )
    .await;
    let mut intent = empty.clone();
    intent["activeSegmentStartSeq"] = json!(2);
    intent["rewind"] = json!({"id":"r","messageId":"m","targetSeq":3});
    for (k, v) in [
        ("id", json!("")),
        ("messageId", json!("")),
        ("targetSeq", json!(0)),
        ("targetSeq", json!(1_u64 << 53)),
        ("targetSeq", json!(2)),
    ] {
        reject_control(
            root,
            replaced(&intent, &format!("/rewind/{k}"), v),
            "invalid timeline rewind intent",
        )
        .await;
    }
    for (key, invalid, future) in [
        (
            "children",
            "invalid provider child history",
            "child bundle generation exceeds control",
        ),
        (
            "promptIdentity",
            "invalid prompt identity reference",
            "future prompt identity generation",
        ),
    ] {
        for (generation, hash, reason) in [
            (0, "a".repeat(64), invalid),
            (1, "a".repeat(63), invalid),
            (1, "z".repeat(64), invalid),
            (1, "a".repeat(64), future),
        ] {
            let mut doc = empty.clone();
            doc[key] = json!({"generation":generation,"sha256":hash});
            reject_control(root, doc, reason).await;
        }
    }
    let mut large = empty;
    large["extra"] = json!("x".repeat(262144));
    reject_control(root, large, "timeline control exceeds byte limit").await;
}

fn session(id: char) -> TimelineClaudeSession {
    TimelineClaudeSession {
        provider: "claude".into(),
        cwd: "/offline".into(),
        native_id: format!("{id}0000000-0000-0000-0000-000000000000"),
    }
}
#[tokio::test]
async fn claude_redo_requires_matching_cut_session_source_and_generation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("a.jsonl"), []).unwrap();
    let control = json!({"generation":3,"activeSegmentStartSeq":1,
    "rewind":{"id":"r","messageId":"m","cut":{"kind":"at_target"},"targetSeq":3},
    "promptIdentity":{"generation":3,"sha256":"a".repeat(64)},
    "claudeRewindRedo":{"generation":3,"intentId":"r","requestSha256":"a".repeat(64),
    "source":session('a'),"target":session('b'),"fresh":false,"sourceHead":4,"retireFromSeq":2,"cut":{"kind":"at_target"}}});
    let valid: TimelineControl = serde_json::from_value(control.clone()).unwrap();
    timeline_claude_rewind::validate_control(&valid).unwrap();
    for (field, v) in [
        ("/rewind", Value::Null),
        ("/rewind/id", json!("other")),
        ("/rewind/cut", Value::Null),
        ("/rewind/targetSeq", json!(5)),
        ("/claudeRewindRedo/sourceHead", json!(1_u64 << 53)),
        ("/claudeRewindRedo/retireFromSeq", json!(1)),
        ("/claudeRewindRedo/retireFromSeq", json!(4)),
        ("/promptIdentity", Value::Null),
        ("/promptIdentity/generation", json!(2)),
        ("/generation", json!(4)),
        ("/claudeRewindRedo/requestSha256", json!("")),
        ("/claudeRewindRedo/requestSha256", json!("x".repeat(64))),
        ("/claudeRewindRedo/source/provider", json!("pi")),
        ("/claudeRewindRedo/target/native_id", json!("")),
        ("/claudeRewindRedo/target/native_id", json!("f".repeat(36))),
        (
            "/claudeRewindRedo/target/native_id",
            json!(session('A').native_id),
        ),
        ("/claudeRewindRedo/target", json!(session('a'))),
        ("/claudeRewindRedo/target/cwd", json!("")),
        ("/claudeRewindRedo/target/cwd", json!("/other")),
        ("/claudeRewindRedo/target/cwd", json!("d".repeat(16385))),
        ("/claudeRewindRedo/target/cwd", json!("\n")),
    ] {
        reject_control(
            root,
            replaced(&control, field, v),
            "invalid Claude rewind redo",
        )
        .await;
    }
    let store = TimelineStore::new(root);
    let input = json!({"source":session('a'),"target":session('b'),"fresh":false,"cut":{"kind":"at_target"},"promptIdMap":{},"replayPromptIds":[]});
    for (key, value) in [
        ("promptIdMap", json!({"":"b"})),
        ("promptIdMap", json!({"a":"\r"})),
        (
            "promptIdMap",
            json!(
                (0..8193)
                    .map(|i| (i.to_string(), "b"))
                    .collect::<std::collections::BTreeMap<_, _>>()
            ),
        ),
        ("replayPromptIds", json!(vec!["a"; 8193])),
        ("replayPromptIds", json!(vec!["a".repeat(1024); 4097])),
        ("replayPromptIds", json!([""])),
    ] {
        let mut bad = input.clone();
        bad[key] = value;
        invalid(
            store
                .commit_claude_rewind("a", "r", 4, 3, serde_json::from_value(bad).unwrap())
                .await,
            "invalid prepared Claude rewind",
        );
    }
}
