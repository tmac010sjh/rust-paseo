use std::{collections::BTreeMap, path::Path};

use paseo_storage::{
    ProviderSwitchInput, StorageError, TimelineEntry, TimelineRewindCut, TimelineStore,
};
use serde_json::{Value, json};

const AGENT: &str = "offline-rewind-agent";

fn oracle() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/rewind-oracle.json"
    ))
    .unwrap()
}

fn entry(value: &Value) -> TimelineEntry {
    serde_json::from_value(value.clone()).unwrap()
}

async fn seed(path: &Path, spec: &Value) -> TimelineStore {
    let store = TimelineStore::new(path);
    for value in spec["before"].as_array().unwrap() {
        store.append(AGENT, entry(value)).await.unwrap();
    }
    if let Some(after) = spec.get("after") {
        let input: ProviderSwitchInput = serde_json::from_value(json!({
            "messageId":"offline-switch","fromProvider":"claude","fromPersistence":null,
            "fromModel":null,"toProvider":"codex","toConfig":{"provider":"codex","cwd":"/offline"},
            "targetPersistence":null,"context":{}}))
        .unwrap();
        store
            .begin_provider_switch(AGENT, "offline-switch", input)
            .await
            .unwrap();
        store
            .commit_provider_switch(
                AGENT,
                "offline-switch",
                TimelineEntry {
                    timestamp: "2026-01-01T00:00:00.000Z".into(),
                    item: json!({"type":"provider_switch","fromProvider":"claude","toProvider":"codex",
                        "fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":null,
                        "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}}),
                    extra: BTreeMap::from([("provider".into(), json!("codex"))]),
                },
                None,
            )
            .await
            .unwrap();
        store
            .complete_provider_switch(AGENT, "offline-switch")
            .await
            .unwrap();
        for value in after.as_array().unwrap() {
            store.append(AGENT, entry(value)).await.unwrap();
        }
    }
    store
}

fn spec<'a>(oracle: &'a Value, name: &Value) -> &'a Value {
    oracle["setups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|spec| spec["name"] == *name)
        .unwrap()
}

fn error(error: StorageError) -> &'static str {
    match error {
        StorageError::TimelineRewindTarget => "TimelineRewindTargetError",
        StorageError::TimelineRewindPending => "TimelineRewindPendingError",
        StorageError::TimelineSwitchPending => "TimelineProviderSwitchPendingError",
        StorageError::TimelineRewindSegmentBoundary => "TimelineRewindSegmentBoundaryError",
        StorageError::TimelineRewindBoundary => "TimelineRewindBoundaryError",
        _ => "Error",
    }
}

fn outcome<T: serde::Serialize>(result: paseo_storage::Result<T>) -> Value {
    match result {
        Ok(value) => json!({"value":value}),
        Err(e) => json!({"error":error(e)}),
    }
}

fn without_id(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.remove("id");
    }
    value
}

async fn head(store: &TimelineStore) -> Value {
    let control = store.control(AGENT).await.unwrap();
    let rows = store.tail(AGENT, 100).await.unwrap().rows;
    let rewind = without_id(serde_json::to_value(control.rewind).unwrap());
    json!({"seq":rows.last().map_or(0,|row|row.seq),"size":rows.len(),"retirementCount":0,
        "activeSegmentStartSeq":control.active_segment_start_seq,"rewind":rewind,
        "providerSwitchOpen":control.provider_switch.is_some()})
}

#[tokio::test]
async fn released_node_150_reservation_steps_match_durable_cut_and_identity_semantics() {
    let oracle = oracle();
    for case in oracle["reservations"].as_array().unwrap() {
        let home = tempfile::tempdir().unwrap();
        let store = seed(home.path(), spec(&oracle, &case["setup"])).await;
        let history_path = home.path().join(format!("{AGENT}.jsonl"));
        let history = std::fs::read(&history_path).unwrap();
        for step in case["steps"].as_array().unwrap() {
            let args = &step["args"];
            let id = if args["intent"] == "wrong" {
                "wrong"
            } else {
                "current"
            };
            let actual = match step["op"].as_str().unwrap() {
                "begin" => {
                    let mut result = outcome(
                        store
                            .begin_rewind(AGENT, "current", args["messageId"].as_str().unwrap())
                            .await,
                    );
                    if let Some(value) = result.get_mut("value") {
                        *value = without_id(value.clone());
                    }
                    result
                }
                "cut" => {
                    let mut result = outcome(
                        store
                            .record_rewind_cut(
                                AGENT,
                                id,
                                serde_json::from_value(args["cut"].clone()).unwrap(),
                            )
                            .await,
                    );
                    if let Some(value) = result.get_mut("value") {
                        *value = without_id(value.clone());
                    }
                    result
                }
                "abandon" => outcome(store.abandon_rewind(AGENT, id).await),
                op => panic!("unexpected operation {op}"),
            };
            let expected = if step.get("error").is_some() {
                json!({"error":step["error"]})
            } else {
                json!({"value":step["value"]})
            };
            assert_eq!(actual, expected, "{case} / {step}");
            assert_eq!(head(&store).await, step["head"], "{case} / {step}");
            assert_eq!(std::fs::read(&history_path).unwrap(), history);
            // Reopening another independent store must observe exactly the cut
            // that was acknowledged, without importing a provider or rewriting rows.
            let reopened = TimelineStore::new(home.path());
            assert_eq!(head(&reopened).await, step["head"]);
        }
    }
}

#[tokio::test]
async fn released_node_159_recovery_judgments_match_confirmed_prompt_prefixes() {
    let oracle = oracle();
    for case in oracle["judgments"].as_array().unwrap() {
        let home = tempfile::tempdir().unwrap();
        let store = seed(home.path(), spec(&oracle, &case["setup"])).await;
        store
            .begin_rewind(AGENT, "current", case["target"].as_str().unwrap())
            .await
            .unwrap();
        let control_path = home.path().join(format!("{AGENT}.control.json"));
        let before = std::fs::read(&control_path).unwrap();
        let id = if case["intent"] == "wrong" {
            "wrong"
        } else {
            "current"
        };
        let actual = store
            .judge_rewind(
                AGENT,
                id,
                serde_json::from_value(case["history"].clone()).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            case["value"],
            "{case}"
        );
        assert_eq!(std::fs::read(&control_path).unwrap(), before);
    }
}

#[tokio::test]
async fn released_node_198_cut_boundaries_match_without_retiring_history() {
    let oracle = oracle();
    for case in oracle["boundaries"].as_array().unwrap() {
        let home = tempfile::tempdir().unwrap();
        let store = seed(home.path(), spec(&oracle, &case["setup"])).await;
        store
            .begin_rewind(AGENT, "current", case["target"].as_str().unwrap())
            .await
            .unwrap();
        if !case["cut"].is_null() {
            store
                .record_rewind_cut(
                    AGENT,
                    "current",
                    serde_json::from_value(case["cut"].clone()).unwrap(),
                )
                .await
                .unwrap();
        }
        let before = head(&store).await;
        let actual = outcome(store.rewind_retire_from_seq(AGENT, "current").await);
        let expected = if case.get("error").is_some() {
            json!({"error":case["error"]})
        } else {
            json!({"value":case["retireFromSeq"]})
        };
        assert_eq!(actual, expected, "{case}");
        assert_eq!(head(&store).await, before);
        assert_eq!(
            store.rewind_retire_from_seq(AGENT, "wrong").await.unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn durable_cuts_are_private_bounded_and_failures_preserve_the_open_intent() {
    use std::os::unix::fs::PermissionsExt;
    let home = tempfile::tempdir().unwrap();
    let oracle = oracle();
    let store = seed(home.path(), &oracle["setups"][0]).await;
    store.begin_rewind(AGENT, "current", "b").await.unwrap();
    let path = home.path().join(format!("{AGENT}.control.json"));
    let old = std::fs::read(&path).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // Old reservation files have no cut member and remain readable.
    let mut legacy: Value = serde_json::from_slice(&old).unwrap();
    legacy["rewind"].as_object_mut().unwrap().remove("cut");
    std::fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
    assert!(
        store
            .control(AGENT)
            .await
            .unwrap()
            .rewind
            .unwrap()
            .cut
            .is_none()
    );
    let old = std::fs::read(&path).unwrap();
    assert!(
        store
            .record_rewind_cut(
                AGENT,
                "current",
                TimelineRewindCut::After {
                    retained_message_id: Some("x".repeat(256 * 1024)),
                },
            )
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), old);
    store
        .record_rewind_cut(AGENT, "current", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    let expected = std::fs::read(&path).unwrap();
    for bad in [
        json!({"id":"current","messageId":"b","targetSeq":0}),
        json!({"id":"current","messageId":"b","targetSeq":3,"cut":{"kind":"invented"}}),
        json!({"id":"current","messageId":"b","targetSeq":3,"cut":{"kind":"at_target","extra":true}}),
        json!({"id":"current","messageId":"b","targetSeq":3,"cut":{"kind":"after"}}),
    ] {
        let mut corrupt: Value = serde_json::from_slice(&expected).unwrap();
        corrupt["rewind"] = bad;
        std::fs::write(&path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
        assert!(
            TimelineStore::new(home.path())
                .control(AGENT)
                .await
                .is_err()
        );
    }
    assert!(serde_json::from_value::<TimelineRewindCut>(json!({"kind":"after"})).is_err());
    assert_eq!(
        serde_json::from_value::<TimelineRewindCut>(
            json!({"kind":"after","retainedMessageId":null})
        )
        .unwrap(),
        TimelineRewindCut::After {
            retained_message_id: None
        }
    );
    std::fs::write(&path, &expected).unwrap();
    assert_eq!(
        TimelineStore::new(home.path())
            .rewind_retire_from_seq(AGENT, "current")
            .await
            .unwrap(),
        Some(3)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_cut_survives_caller_cancellation_without_blocking_the_worker() {
    use fs2::FileExt;
    use std::{future::Future, task::Poll};
    let oracle = oracle();
    let home = tempfile::tempdir().unwrap();
    let store = seed(home.path(), &oracle["setups"][0]).await;
    store.begin_rewind(AGENT, "current", "b").await.unwrap();
    let lock = std::fs::File::open(home.path().join(format!("{AGENT}.txn.lock"))).unwrap();
    FileExt::lock_exclusive(&lock).unwrap();
    let mut operation =
        Box::pin(store.record_rewind_cut(AGENT, "current", TimelineRewindCut::AtTarget {}));
    // One manual poll submits the blocking closure and its owned keyed lock.
    // The stable file lock holds the commit pending; no timing/sleep assumption.
    std::future::poll_fn(|cx| {
        assert!(operation.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(operation);
    assert!(
        store
            .control("independent-agent")
            .await
            .unwrap()
            .rewind
            .is_none()
    );
    FileExt::unlock(&lock).unwrap();
    let control = tokio::time::timeout(std::time::Duration::from_secs(5), store.control(AGENT))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        control.rewind.unwrap().cut,
        Some(TimelineRewindCut::AtTarget {})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_stores_reserve_once_and_stale_cuts_cannot_touch_new_intents() {
    let oracle = oracle();
    let home = tempfile::tempdir().unwrap();
    let a = seed(home.path(), &oracle["setups"][0]).await;
    let b = TimelineStore::new(home.path());
    let (one, two) = tokio::join!(
        a.begin_rewind(AGENT, "first", "b"),
        b.begin_rewind(AGENT, "second", "c")
    );
    assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
    let first = one.or(two).unwrap();
    a.abandon_rewind(AGENT, &first.id).await.unwrap();
    b.begin_rewind(AGENT, "replacement", "a").await.unwrap();
    assert!(
        a.record_rewind_cut(AGENT, &first.id, TimelineRewindCut::AtTarget {})
            .await
            .unwrap()
            .is_none()
    );
    a.abandon_rewind(AGENT, &first.id).await.unwrap();
    let intent = b.control(AGENT).await.unwrap().rewind.unwrap();
    assert_eq!(intent.id, "replacement");
    assert!(intent.cut.is_none());
}

#[tokio::test]
async fn cut_write_failure_preserves_exact_control_and_history_then_allows_retry() {
    use std::os::unix::fs::PermissionsExt;
    let oracle = oracle();
    let home = tempfile::tempdir().unwrap();
    let store = seed(home.path(), &oracle["setups"][0]).await;
    store.begin_rewind(AGENT, "current", "b").await.unwrap();
    let path = home.path().join(format!("{AGENT}.control.json"));
    let history_path = home.path().join(format!("{AGENT}.jsonl"));
    let before = std::fs::read(&path).unwrap();
    let history = std::fs::read(&history_path).unwrap();
    // Keep reads and stable lock working; only atomic temporary creation fails.
    // Restore permissions before assertions and temporary-directory cleanup.
    std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let result = store
        .record_rewind_cut(AGENT, "current", TimelineRewindCut::AtTarget {})
        .await;
    std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(result.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read(&history_path).unwrap(), history);
    assert!(
        store
            .control(AGENT)
            .await
            .unwrap()
            .rewind
            .unwrap()
            .cut
            .is_none()
    );
    store
        .record_rewind_cut(AGENT, "current", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    assert_eq!(
        store
            .rewind_retire_from_seq(AGENT, "current")
            .await
            .unwrap(),
        Some(3)
    );
}

#[tokio::test]
async fn oversized_prompt_index_and_source_row_fail_without_an_open_rewind_or_history_change() {
    use std::io::Write;
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let mut file = std::fs::File::create(&path).unwrap();
    for seq in 1..=8193 {
        if seq == 8193 {
            // The prompt index fills before the combined hot and cold projection.
            let intent = store.begin_rewind(AGENT, "at-limit", "m-1").await.unwrap();
            assert_eq!(intent.target_seq, 1);
            store.abandon_rewind(AGENT, &intent.id).await.unwrap();
        }
        writeln!(
            file,
            "{}",
            json!({"seq":seq,"timestamp":"offline", "item":{
            "type":"user_message","messageId":format!("m-{seq}"),"text":"offline"}})
        )
        .unwrap();
    }
    drop(file);
    let before = std::fs::read(&path).unwrap();
    let result = store.begin_rewind(AGENT, "too-large", "m-1").await;
    assert!(
        matches!(
            result,
            Err(StorageError::Invalid("rewind prompt index exceeds budget"))
        ),
        "unexpected rewind result {result:?}"
    );
    assert!(store.control(AGENT).await.unwrap().rewind.is_none());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    // A long unfinished row hits the bound even without a trailing newline.
    // History repair (PRD §3.1.1) moves the whole uncertain suffix into a
    // quarantine file before the rewind transaction, so no target remains and
    // no rewind opens, while the original bytes survive intact.
    let long_row = vec![b'x'; 4 * 1024 * 1024 + 2];
    std::fs::write(&path, &long_row).unwrap();
    assert!(matches!(
        store.begin_rewind(AGENT, "long-row", "m-1").await,
        Err(StorageError::TimelineRewindTarget)
    ));
    assert!(store.control(AGENT).await.unwrap().rewind.is_none());
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    let quarantined: Vec<_> = std::fs::read_dir(home.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".jsonl.corrupt.")
        })
        .collect();
    assert_eq!(quarantined.len(), 1);
    assert_eq!(std::fs::read(&quarantined[0]).unwrap(), long_row);
}
