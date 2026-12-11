use super::*;
use serde_json::{Value, json};
use tokio::time::timeout;

fn password(name: &str) -> String {
    match name {
        "at_limit" => "界".repeat(24),
        "over_limit" => "界".repeat(25),
        "empty" => String::new(),
        other => format!("synthetic-{other}"),
    }
}
fn status(store: &DaemonPasswordStore) -> Value {
    let status = store.status();
    json!({"configured":status.configured,"managed_by_env":status.managed_by_env,"version":store.version()})
}
async fn wait_for(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("password worker did not reach expected state");
}

#[tokio::test]
async fn real_node_password_state_oracle_and_private_persistence() {
    let home = tempfile::tempdir().unwrap();
    let storage = HomeStorage::new(home.path());
    storage.write_config(json!({"providers":{"future":{"untouched":true}},"daemon":{"auth":{"mode":"nodeCompatible"},"future":42}})).await.unwrap();
    let store = DaemonPasswordStore::with_cost(None, false, Some(storage.clone()), 4);
    let managed = DaemonPasswordStore::with_cost(None, true, None, 4);
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/password-oracle.json"
    ))
    .unwrap();
    let steps = [
        ("remove_unset", None, None, false),
        ("empty", Some("empty"), None, true),
        ("utf8_over_limit", Some("over_limit"), None, true),
        ("utf8_at_limit", Some("at_limit"), None, false),
        ("verify_initial", Some("at_limit"), None, false),
        ("remote_missing", Some("next"), None, false),
        ("remote_empty_current", Some("next"), Some("empty"), false),
        ("remote_wrong", Some("next"), Some("wrong"), false),
        ("remote_change", Some("next"), Some("at_limit"), false),
        ("verify_old", Some("at_limit"), None, false),
        ("verify_new", Some("next"), None, false),
        ("local_replace", Some("last"), None, true),
        ("same_password", Some("last"), None, true),
        ("remote_remove_wrong", None, Some("wrong"), false),
        ("remote_remove", None, Some("last"), false),
        ("verify_removed", Some("wrong"), None, false),
        ("remove_again", None, None, false),
        ("persist_failure", Some("next"), None, true),
        ("verify_after_failed_persist", Some("wrong"), None, false),
        ("retry_after_failed_persist", Some("next"), None, true),
        ("managed_set", Some("next"), None, true),
        ("managed_remove", None, None, true),
        ("managed_invalid_precedence", Some("empty"), None, true),
    ];
    let mut persisted = 0;
    for (index, (id, next, current, local)) in steps.into_iter().enumerate() {
        let subject = if id.starts_with("managed_") {
            &managed
        } else {
            &store
        };
        let failure = id == "persist_failure";
        if failure {
            tokio::fs::rename(
                home.path().join("config.json"),
                home.path().join("config.saved"),
            )
            .await
            .unwrap();
            tokio::fs::create_dir(home.path().join("config.json"))
                .await
                .unwrap();
        }
        let result = if id.starts_with("verify_") {
            let checked = subject.verify(&password(next.unwrap())).await;
            json!({"ok":checked.ok,"throttled":checked.throttled})
        } else {
            match subject
                .set_password(next.map(password), current.map(password), local)
                .await
            {
                Ok(result) => {
                    if result.changed {
                        persisted += 1;
                    }
                    json!({"password_configured":result.password_configured,"previous_configured":result.previous_configured,"changed":result.changed})
                }
                Err(error) => json!({"code":error.code(),"error":error.to_string()}),
            }
        };
        if failure {
            tokio::fs::remove_dir(home.path().join("config.json"))
                .await
                .unwrap();
            tokio::fs::rename(
                home.path().join("config.saved"),
                home.path().join("config.json"),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            json!({"id":id,"result":result,"status":status(subject),"persisted":persisted}),
            fixture["rows"][index],
            "case {id}"
        );
    }
    let config = storage.read_config().await.unwrap().unwrap();
    assert_eq!(config["providers"]["future"]["untouched"], true);
    assert_eq!(config["daemon"]["future"], 42);
    assert_eq!(config["daemon"]["auth"]["mode"], "nodeCompatible");
    let hash = config["daemon"]["auth"]["password"].as_str().unwrap();
    assert!(bcrypt::verify(password("next"), hash).unwrap());
    assert!(!format!("{store:?}").contains(hash));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(home.path().join("config.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[tokio::test]
async fn cancelled_mutations_keep_serial_order_capacity_and_disk_commit() {
    let home = tempfile::tempdir().unwrap();
    let storage = HomeStorage::new(home.path());
    let store = DaemonPasswordStore::with_cost(None, false, Some(storage.clone()), 4);
    let blocked = store
        .0
        .checks
        .clone()
        .acquire_many_owned(MAX_CHECKS as u32)
        .await
        .unwrap();
    let task_store = store.clone();
    let first = tokio::spawn(async move {
        task_store
            .set_password(Some(password("first")), None, true)
            .await
    });
    wait_for(|| store.0.mutations.available_permits() == MAX_MUTATIONS - 1).await;
    first.abort();
    let task_store = store.clone();
    let second = tokio::spawn(async move {
        task_store
            .set_password(Some(password("last")), Some(password("first")), false)
            .await
    });
    wait_for(|| store.0.mutations.available_permits() == MAX_MUTATIONS - 2).await;
    assert_eq!(store.version(), 0);
    drop(blocked);
    second.await.unwrap().unwrap();
    assert_eq!(store.version(), 2);
    assert!(!store.verify(&password("first")).await.ok);
    assert!(store.verify(&password("last")).await.ok);
    let config = storage.read_config().await.unwrap().unwrap();
    assert!(
        bcrypt::verify(
            password("last"),
            config["daemon"]["auth"]["password"].as_str().unwrap()
        )
        .unwrap()
    );
}

#[tokio::test]
async fn mutation_queue_is_bounded_and_cancelled_callers_do_not_free_accepted_slots() {
    let store = DaemonPasswordStore::with_cost(None, false, None, 4);
    let blocked = store
        .0
        .checks
        .clone()
        .acquire_many_owned(MAX_CHECKS as u32)
        .await
        .unwrap();
    let mut callers = Vec::new();
    for _ in 0..MAX_MUTATIONS {
        let store = store.clone();
        callers.push(tokio::spawn(async move {
            store.set_password(Some(password("last")), None, true).await
        }));
    }
    wait_for(|| store.0.mutations.available_permits() == 0).await;
    assert_eq!(
        store.set_password(None, None, true).await,
        Err(PasswordError::Capacity)
    );
    for caller in callers {
        caller.abort();
    }
    assert_eq!(store.0.mutations.available_permits(), 0);
    drop(blocked);
    wait_for(|| store.0.mutations.available_permits() == MAX_MUTATIONS).await;
    assert_eq!(store.version(), MAX_MUTATIONS as u64);
}

#[tokio::test]
async fn verification_queue_is_bounded_and_cancellation_keeps_check_capacity() {
    let store = DaemonPasswordStore::with_cost(None, false, None, 4);
    store
        .set_password(Some(password("last")), None, true)
        .await
        .unwrap();
    let blocked = store
        .0
        .checks
        .clone()
        .acquire_many_owned(MAX_CHECKS as u32)
        .await
        .unwrap();
    let mut callers = Vec::new();
    for _ in 0..MAX_CHECKS + MAX_CHECK_QUEUE {
        let store = store.clone();
        callers.push(tokio::spawn(async move {
            store.verify(&password("last")).await
        }));
    }
    wait_for(|| store.0.check_capacity.available_permits() == 0).await;
    assert_eq!(
        store.verify(&password("last")).await,
        PasswordVerification {
            ok: false,
            throttled: true
        }
    );
    for caller in callers {
        caller.abort();
    }
    assert_eq!(store.0.check_capacity.available_permits(), 0);
    drop(blocked);
    wait_for(|| store.0.check_capacity.available_permits() == MAX_CHECKS + MAX_CHECK_QUEUE).await;
}

#[tokio::test]
async fn current_thread_runtime_ticks_while_bcrypt_and_persistence_run() {
    let home = tempfile::tempdir().unwrap();
    let store =
        DaemonPasswordStore::with_cost(None, false, Some(HomeStorage::new(home.path())), 10);
    let worker = store.clone();
    let job = tokio::spawn(async move {
        worker
            .set_password(Some(password("last")), None, true)
            .await
    });
    wait_for(|| store.0.checks.available_permits() < MAX_CHECKS).await;
    let mut ticks = 0;
    while !job.is_finished() {
        tokio::time::sleep(Duration::from_millis(1)).await;
        ticks += 1;
    }
    job.await.unwrap().unwrap();
    assert!(ticks > 2, "bcrypt must not block the sole runtime worker");
}

#[tokio::test]
async fn queued_verification_cannot_admit_the_previous_password_after_version_changes() {
    let store = DaemonPasswordStore::with_cost(None, false, None, 4);
    store
        .set_password(Some(password("first")), None, true)
        .await
        .unwrap();
    let blocked = store
        .0
        .checks
        .clone()
        .acquire_many_owned(MAX_CHECKS as u32)
        .await
        .unwrap();
    let worker = store.clone();
    let job = tokio::spawn(async move { worker.verify(&password("first")).await });
    wait_for(|| store.0.check_capacity.available_permits() == MAX_CHECKS + MAX_CHECK_QUEUE - 1)
        .await;
    // Simulate the publish point of another accepted mutation while verification
    // is awaiting its compute permit. No credential enters the assertion output.
    let next = tokio::task::spawn_blocking(|| bcrypt::hash(password("last"), 4).unwrap())
        .await
        .unwrap();
    {
        let mut state = store.0.state.lock().unwrap();
        state.hash = Some(next.into());
        state.version += 1;
    }
    drop(blocked);
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/password-oracle.json"
    ))
    .unwrap();
    let checked = job.await.unwrap();
    assert_eq!(
        json!({"id":"replace_valid","result":{"ok":checked.ok,"throttled":checked.throttled},"status":status(&store)}),
        fixture["version_races"][0]
    );
    assert_eq!(store.0.pacing.lock().unwrap().failures, 0);
    assert!(store.verify(&password("last")).await.ok);
}

#[tokio::test]
async fn removing_password_does_not_turn_an_inflight_wrong_password_into_success() {
    let store = DaemonPasswordStore::with_cost(None, false, None, 4);
    store
        .set_password(Some(password("first")), None, true)
        .await
        .unwrap();
    let blocked = store
        .0
        .checks
        .clone()
        .acquire_many_owned(MAX_CHECKS as u32)
        .await
        .unwrap();
    let valid_store = store.clone();
    let valid = tokio::spawn(async move { valid_store.verify(&password("first")).await });
    let wrong_store = store.clone();
    let wrong = tokio::spawn(async move { wrong_store.verify(&password("wrong")).await });
    wait_for(|| store.0.check_capacity.available_permits() == MAX_CHECKS + MAX_CHECK_QUEUE - 2)
        .await;
    store.set_password(None, None, true).await.unwrap();
    drop(blocked);
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/password-oracle.json"
    ))
    .unwrap();
    for (index, (id, result)) in [
        ("remove_valid", valid.await.unwrap()),
        ("remove_wrong", wrong.await.unwrap()),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            json!({"id":id,"result":{"ok":result.ok,"throttled":result.throttled},"status":status(&store)}),
            fixture["version_races"][index + 1]
        );
    }
    assert!(store.verify(&password("wrong")).await.ok);
}

#[tokio::test(start_paused = true)]
async fn failure_pacing_matches_node_free_attempts_exponential_delay_and_idle_reset() {
    let mut pacing = Pacing::default();
    for _ in 0..3 {
        pacing.record(false);
        assert_eq!(pacing.reserve(), Duration::ZERO);
    }
    pacing.record(false);
    assert_eq!(pacing.reserve(), Duration::from_millis(500));
    assert_eq!(pacing.reserve(), Duration::from_millis(1000));
    for _ in 0..10 {
        pacing.record(false);
    }
    assert_eq!(pacing.backoff(), Duration::from_millis(5000));
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(pacing.reserve(), Duration::ZERO);
    assert_eq!(pacing.failures, 0);
    pacing.record(false);
    pacing.record(true);
    assert_eq!(pacing.failures, 0);
}
