//! Fault injection and multi-segment real-process switch coverage.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_failure_after_marker_reaps_target_and_retries_the_committed_repair() {
    let fixture = Fixture::new("").await;
    source_turn(&fixture).await;
    let record = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let path = fixture
        .home
        .path()
        .join("agents")
        .join(AgentRecord::project_directory(&record.cwd))
        .join(format!("{}.json", fixture.agent));
    let original = tokio::fs::read(&path).await.unwrap();
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::create_dir(&path).await.unwrap();
    let message = turn("codex", "disk-fault", "must not send before config commit");
    assert!(switch(&fixture, &message).await.is_err());
    fixture.reaped().await;
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    let pending = fixture
        .dispatcher
        .storage()
        .timelines
        .control(&fixture.agent)
        .await
        .unwrap();
    assert_eq!(
        pending.provider_switch.as_ref().unwrap().phase,
        paseo_storage::ProviderSwitchPhase::MarkerCommitted
    );
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap()
            .provider,
        "claude"
    );
    let history = rows(&fixture).await;
    assert_eq!(
        history
            .iter()
            .filter(|row| row.entry.item["type"] == "provider_switch")
            .count(),
        1
    );
    assert!(
        !fixture
            .runs
            .inner
            .timeline
            .receipt(&fixture.agent, "disk-fault", &message.fingerprint)
            .await
            .unwrap()
    );
    tokio::fs::remove_dir(&path).await.unwrap();
    tokio::fs::write(&path, original).await.unwrap();
    fixture
        .runs
        .inner
        .timeline
        .reconcile_provider_switch(&fixture.agent)
        .await
        .unwrap();
    let repaired = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    assert_eq!(repaired.provider, "codex");
    assert_eq!(
        repaired.extra["providerResume"]["native_id"],
        "codex-offline-session"
    );
    assert_eq!(
        fixture
            .dispatcher
            .manager()
            .get(&fixture.agent)
            .await
            .unwrap()
            .provider,
        "codex"
    );
    assert!(
        fixture
            .dispatcher
            .storage()
            .timelines
            .control(&fixture.agent)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(rows(&fixture).await, history);
    assert_eq!(
        fixture.logs("prompt").await.len(),
        1,
        "repair cannot send a prompt"
    );
    fixture.runs.shutdown().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_internal_preparation_reaps_target_and_leaves_source_history_intact() {
    for fault in ["hang", "pi-hang"] {
        let fixture = Fixture::new(fault).await;
        source_turn(&fixture).await;
        let before = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        let history = rows(&fixture).await;
        let runs = fixture.runs.clone();
        let id = fixture.agent.clone();
        let target = if fault == "hang" { "codex" } else { "pi" };
        let task = tokio::spawn(async move {
            let _guard = runs.inner.agent_locks.lock(id.clone()).await;
            runs.switch_first_turn(&id, &turn(target, "cancelled", "not admitted"))
                .await
        });
        timeout(Duration::from_secs(5), async {
            while fixture.logs("descendant").await.is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        fixture.reaped().await;
        assert_eq!(
            fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .as_ref(),
            before.as_ref()
        );
        assert_eq!(rows(&fixture).await, history);
        assert_eq!(fixture.logs("prompt").await.len(), 1);
        assert!(
            fixture
                .dispatcher
                .storage()
                .timelines
                .control(&fixture.agent)
                .await
                .unwrap()
                .provider_switch
                .is_none()
        );
        fixture.runs.shutdown().await;
        fixture.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_switches_keep_all_segments_and_allocate_distinct_pi_target_files() {
    let fixture = Fixture::new("").await;
    source_turn(&fixture).await;
    let mut pi_files = Vec::new();
    for (index, provider) in ["pi", "codex", "pi", "claude"].into_iter().enumerate() {
        let input = turn(
            provider,
            &format!("switch-{index}"),
            &format!("turn {index}"),
        );
        switch(&fixture, &input).await.unwrap();
        settled(&fixture).await;
        let record = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(record.provider, provider);
        assert_eq!(record.last_status, "idle");
        assert_eq!(record.extra["providerResume"]["provider"], provider);
        if provider == "pi" {
            pi_files.push(record.extra["providerResume"]["nativeHandle"].clone());
        }
        let prompts = fixture.logs("prompt").await;
        assert_eq!(prompts.len(), index + 2);
        assert!(
            prompts[index + 1]["text"]
                .as_str()
                .unwrap()
                .contains("[User] source conversation")
        );
        assert_eq!(
            rows(&fixture)
                .await
                .iter()
                .filter(|row| row.entry.item["type"] == "provider_switch")
                .count(),
            index + 1
        );
    }
    assert_eq!(pi_files.len(), 2);
    assert_ne!(pi_files[0], pi_files[1]);
    let final_rows = rows(&fixture).await;
    let user_rows = final_rows
        .iter()
        .filter(|row| row.entry.item["type"] == "user_message")
        .collect::<Vec<_>>();
    assert_eq!(user_rows.len(), 5);
    assert_eq!(user_rows[0].entry.extra["provider"], "claude");
    assert_eq!(user_rows[1].entry.extra["provider"], "pi");
    assert_eq!(user_rows[2].entry.extra["provider"], "codex");
    assert_eq!(user_rows[3].entry.extra["provider"], "pi");
    assert_eq!(user_rows[4].entry.extra["provider"], "claude");
    assert_eq!(
        fixture.logs("spawn").await.len(),
        5,
        "each preparation supplies its own first turn"
    );
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}
