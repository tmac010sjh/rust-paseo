use paseo_storage::{TimelineRewindCut, TimelineStore};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};

const PARENT: &str = "offline-parent";
const TIMESTAMP: &str = "2026-01-01T00:00:00.000Z";
fn upsert(id: &str) -> Value {
    json!({"type":"upsert","id":id,"timestamp":TIMESTAMP,"toolCallId":"retired"})
}
fn without_epoch(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.remove("epoch");
    }
    value
}
fn generation_file(
    home: &std::path::Path,
    control: &paseo_storage::TimelineControl,
) -> std::path::PathBuf {
    let reference = control.children.as_ref().unwrap();
    home.join(format!(
        "{PARENT}.children.{}.{}.json",
        reference.generation, reference.sha256
    ))
}

#[tokio::test]
async fn released_node_17_child_descriptor_history_and_retirement_scenarios() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/child-retirement-oracle.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 17);
    for case in cases {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        for row in case["seed"].as_array().unwrap() {
            store
                .append(PARENT, serde_json::from_value(row.clone()).unwrap())
                .await
                .unwrap();
        }
        store
            .apply_child("other-parent", "claude", upsert("root"))
            .await
            .unwrap();
        for op in case["operations"].as_array().unwrap() {
            let result = if op["kind"] == "apply" {
                store
                    .apply_child(
                        PARENT,
                        op["provider"].as_str().unwrap(),
                        op["event"].clone(),
                    )
                    .await
                    .unwrap()
                    .map(without_epoch)
                    .unwrap_or(Value::Null)
            } else {
                let events = op["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| {
                        (
                            e["provider"].as_str().unwrap().to_owned(),
                            e["event"].clone(),
                        )
                    })
                    .collect();
                json!(
                    store
                        .apply_child_history(PARENT, events)
                        .await
                        .unwrap()
                        .into_iter()
                        .map(without_epoch)
                        .collect::<Vec<_>>()
                )
            };
            assert_eq!(result, op["result"], "{} {op}", case["name"]);
        }
        let old = store.snapshot(PARENT).await.unwrap();
        let before = store.children_snapshot(PARENT).await.unwrap();
        assert_eq!(json!(before.list()), case["before"], "{}", case["name"]);
        let original = fs::read(home.path().join(format!("{PARENT}.jsonl"))).unwrap();
        for history in case["histories"].as_array().unwrap() {
            let id = history["id"].as_str().unwrap();
            assert_eq!(
                json!(before.projected_rows(id).unwrap().unwrap()),
                history["rows"],
                "{} {id}",
                case["name"]
            );
        }
        store.begin_rewind(PARENT, "rewind", "u2").await.unwrap();
        store
            .record_rewind_cut(PARENT, "rewind", TimelineRewindCut::AtTarget {})
            .await
            .unwrap();
        let fact = store
            .complete_rewind(PARENT, "rewind")
            .await
            .unwrap()
            .unwrap();
        assert!(
            store
                .complete_rewind(PARENT, "rewind")
                .await
                .unwrap()
                .is_none()
        );
        let reopened = TimelineStore::new(home.path());
        let after = reopened.children_snapshot(PARENT).await.unwrap();
        assert_eq!(
            json!(after.retired_at(fact.seq)),
            case["retired"],
            "{}",
            case["name"]
        );
        assert_eq!(json!(after.list()), case["after"], "{}", case["name"]);
        for id in case["retired"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap())
        {
            assert!(after.is_retired(id), "{} {id}", case["name"]);
            let control = reopened.control(PARENT).await.unwrap();
            let bundle = fs::read(generation_file(home.path(), &control)).unwrap();
            assert!(
                reopened
                    .apply_child(PARENT, "claude", upsert(id))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(reopened.apply_child(PARENT,"claude",json!({"type":"timeline","id":id,"timestamp":TIMESTAMP,"item":{"type":"assistant_message","text":"late"}})).await.unwrap().is_none());
            assert!(
                reopened
                    .apply_child(PARENT, "claude", json!({"type":"remove","id":id}))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                reopened
                    .apply_child_history(PARENT, vec![("claude".into(), upsert(id))])
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(reopened.control(PARENT).await.unwrap(), control);
            assert_eq!(
                fs::read(generation_file(home.path(), &control)).unwrap(),
                bundle
            );
        }
        for history in case["histories"].as_array().unwrap() {
            let id = history["id"].as_str().unwrap();
            assert_eq!(
                json!(after.projected_rows(id).unwrap().unwrap()),
                history["rows"]
            );
            assert_eq!(before.epoch(id), after.epoch(id));
        }
        assert_eq!(json!(old.children.list()), case["before"]);
        assert_eq!(json!(before.list()), case["before"]);
        assert_eq!(
            fs::read(home.path().join(format!("{PARENT}.jsonl"))).unwrap(),
            original
        );
        assert_eq!(
            reopened
                .children_snapshot("other-parent")
                .await
                .unwrap()
                .get("root")
                .unwrap()["status"],
            "running"
        );
        let reference = reopened.control(PARENT).await.unwrap();
        assert_eq!(
            fs::metadata(generation_file(home.path(), &reference))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[tokio::test]
async fn independent_stores_serialize_child_updates_and_fixed_snapshots_keep_removed_history() {
    let home = tempfile::tempdir().unwrap();
    let mut tasks = Vec::new();
    for index in 0..24 {
        let store = TimelineStore::new(home.path());
        tasks.push(tokio::spawn(async move {
            store
                .apply_child(PARENT, "claude", upsert(&format!("child-{index}")))
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let store = TimelineStore::new(home.path());
    let frozen = store.children_snapshot(PARENT).await.unwrap();
    assert_eq!(frozen.list().len(), 24);
    let epoch = frozen.epoch("child-0").unwrap().to_owned();
    store
        .apply_child(PARENT, "claude", json!({"type":"remove","id":"child-0"}))
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .rows("child-0")
            .is_none()
    );
    assert_eq!(frozen.list().len(), 24);
    store
        .apply_child(PARENT, "codex", upsert("child-0"))
        .await
        .unwrap();
    let new = store.children_snapshot(PARENT).await.unwrap();
    assert_ne!(new.epoch("child-0").unwrap(), epoch);
    assert_eq!(new.get("child-0").unwrap()["provider"], "codex");
    // IDs never become paths, including slashes and names resembling parent scopes.
    store
        .apply_child(PARENT, "claude", upsert("../foreign/child"))
        .await
        .unwrap();
    assert!(
        store
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("../foreign/child")
            .is_some()
    );
    assert!(!home.path().join("foreign").exists());
}

#[tokio::test]
async fn child_generation_requires_exact_digest_regular_file_and_complete_validated_content() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store
        .apply_child(PARENT, "claude", upsert("root"))
        .await
        .unwrap();
    let control = store.control(PARENT).await.unwrap();
    let file = generation_file(home.path(), &control);
    let original = fs::read(&file).unwrap();
    for fault in [
        "json",
        "digest",
        "missing",
        "symlink",
        "fifo",
        "directory",
        "budget",
    ] {
        match fault {
            "json" => fs::write(&file, b"{").unwrap(),
            "digest" => fs::write(&file, b"{}").unwrap(),
            "missing" => fs::remove_file(&file).unwrap(),
            "symlink" => {
                fs::remove_file(&file).unwrap();
                symlink(home.path().join("private"), &file).unwrap();
            }
            "fifo" => {
                fs::remove_file(&file).unwrap();
                let path = std::ffi::CString::new(file.to_str().unwrap()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
            }
            "directory" => {
                fs::remove_file(&file).unwrap();
                fs::create_dir(&file).unwrap();
            }
            "budget" => fs::OpenOptions::new()
                .write(true)
                .open(&file)
                .unwrap()
                .set_len(16 * 1024 * 1024 + 1)
                .unwrap(),
            _ => unreachable!(),
        }
        assert!(store.children_snapshot(PARENT).await.is_err(), "{fault}");
        assert!(store.snapshot(PARENT).await.is_err(), "{fault}");
        assert!(
            store
                .apply_child(PARENT, "claude", upsert("new"))
                .await
                .is_err(),
            "{fault}"
        );
        assert_eq!(store.control(PARENT).await.unwrap(), control);
        match fault {
            "missing" => {}
            "directory" => fs::remove_dir(&file).unwrap(),
            _ => fs::remove_file(&file).unwrap(),
        }
        fs::write(&file, &original).unwrap();
    }
    assert_eq!(
        store.children_snapshot(PARENT).await.unwrap().list().len(),
        1
    );
}

#[tokio::test]
async fn child_candidate_validation_rejects_partial_batches_without_committing_any_updates() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store
        .apply_child(PARENT, "claude", upsert("root"))
        .await
        .unwrap();
    let control = store.control(PARENT).await.unwrap();
    for invalid in [
        json!({"type":"upsert","id":"bad","timestamp":TIMESTAMP,"status":"invented"}),
        json!({"type":"upsert","id":"bad","timestamp":TIMESTAMP,"toolCallId":42}),
        json!({"type":"timeline","id":"bad","timestamp":TIMESTAMP,"item":{"type":"unknown"}}),
        json!({"type":"upsert","id":"","timestamp":TIMESTAMP}),
        json!({"type":"timeline","id":"bad","timestamp":TIMESTAMP,"item":{"type":"assistant_message","text":"x".repeat(4*1024*1024)}}),
    ] {
        assert!(
            store
                .apply_child_history(
                    PARENT,
                    vec![
                        ("claude".into(), upsert("would-be-new")),
                        ("claude".into(), invalid)
                    ]
                )
                .await
                .is_err()
        );
        assert_eq!(store.control(PARENT).await.unwrap(), control);
        assert_eq!(
            store.children_snapshot(PARENT).await.unwrap().list().len(),
            1
        );
    }
}
