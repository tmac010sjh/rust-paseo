//! Diagnostic replay for bug-20261216-f033f1; this is not a workaround for the gateway denial.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_gateway_denial_preserves_error_and_leaves_daemon_usable() {
    let f = Fixture::with_pi_peer(include_bytes!("../fixtures/upstream_error_pi.py")).await;
    let created = f.invoke(&[
        "run",
        "incident-replay",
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
    .expect("final denial must settle as an error");
    let error = "xc API error (403): {\"code\":\"non_agent_workload_not_allowed\",\"type\":\"permission_error\"} (stopReason=error, model=xc/gpt-6.1-sol)";
    assert_eq!(record.extra["lastError"], error);
    let snapshot = f.dispatcher.agent_snapshot(&record).await.unwrap();
    assert_eq!(snapshot["status"], "error");
    assert_eq!(snapshot["lastError"], error);
    assert!(
        record.archived_at.is_none(),
        "the daemon must not auto-archive a gateway denial"
    );
    assert_eq!(f.invoke(&["inspect", id, "--json"])["Status"], "error");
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
