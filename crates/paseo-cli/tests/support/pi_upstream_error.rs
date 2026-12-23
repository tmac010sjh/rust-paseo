//! Replay a gateway denial and an exhausted retry without contacting upstream.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_gateway_denial_preserves_error_and_leaves_daemon_usable() {
    replay_failure(
        "incident-replay",
        "PROVIDER_PERMISSION_DENIED",
        "xc API error (403): non_agent_workload_not_allowed",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_pi_rate_limit_preserves_error_and_leaves_daemon_usable() {
    replay_failure(
        "exhausted-retry",
        "PROVIDER_RATE_LIMITED",
        "ed API error (429): gift_api_limited",
    )
    .await;
}

async fn replay_failure(prompt: &str, code: &str, summary: &str) {
    let f = Fixture::with_pi_peer(include_bytes!("../fixtures/upstream_error_pi.py")).await;
    let created = f.invoke(&[
        "run",
        prompt,
        "--provider",
        "pi",
        "--cwd",
        f.cwd.path().to_str().unwrap(),
        "--no-wait",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !f.cwd.path().join("retry-ready").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("offline peer must reach the retry barrier");
    // Eight failed attempts still belong to a running prompt, not eight failed turns.
    assert_eq!(f.invoke(&["inspect", id, "--json"])["Status"], "running");
    std::fs::write(f.cwd.path().join("finish-retry"), "").unwrap();
    let record = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let record = f.dispatcher.storage().agents.get(id).unwrap();
            if record.last_status == "error"
                && f.dispatcher.agent_snapshot(&record).await.unwrap()["status"] == "error"
            {
                break record;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("final rejection must settle as an error");
    let error = format!("[{code}] {summary}");
    let failure = &record.metadata["paseo.lastFailure"];
    assert_eq!(failure["code"], code);
    for raw in [
        "account's concurrent request limit",
        "gpt-6.1-sol",
        "permission_error",
    ] {
        assert!(!failure.to_string().contains(raw));
    }
    assert_eq!(record.extra["lastError"], error);
    let snapshot = f.dispatcher.agent_snapshot(&record).await.unwrap();
    assert_eq!(snapshot["status"], "error");
    assert_eq!(snapshot["lastError"], error);
    assert!(
        record.archived_at.is_none(),
        "the daemon must not auto-archive an upstream rejection"
    );
    let inspected = f.invoke(&["inspect", id, "--json"]);
    assert_eq!(inspected["Status"], "error");
    assert_eq!(inspected["LastError"], error);
    assert_eq!(
        inspected["LastFailure"],
        record.metadata["paseo.lastFailure"]
    );
    assert_eq!(
        f.invoke(&["logs", id, "--filter", "tools", "--json"])["items"],
        json!([])
    );
    // A model refusal is not a daemon crash. The same agent can accept another turn.
    assert_eq!(
        f.invoke(&["send", id, "recover", "--json"])["status"],
        "completed"
    );
    f.idle(id).await;
    assert_eq!(f.invoke(&["inspect", id, "--json"])["Status"], "idle");
    f.server.shutdown().await.unwrap();
}
