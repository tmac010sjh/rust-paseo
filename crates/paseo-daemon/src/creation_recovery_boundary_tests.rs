use super::*;
use std::{fs, time::Duration};
use tokio::time::timeout;
use uuid::Uuid;

#[tokio::test]
async fn failed_agent_write_retains_its_claim_without_a_false_completion_or_late_launch() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let id = Uuid::new_v4().to_string();
    let request = |key: &str, rid: &str| {
        json!({"type":"agent.create.request","requestId":rid,
        "idempotencyKey":key,"agentId":id,"config":{"provider":"pi","cwd":cwd.path()}})
    };
    let expected = |rid: &str, code: &str, message: &str| {
        json!({"type":"rpc_error","payload":{
        "requestType":"agent.create.request","requestId":rid,"code":code,"error":message}})
    };
    let root = home.path().join("agents");
    let original = home.path().join("saved");
    if root.exists() {
        fs::rename(&root, &original).unwrap();
    }
    fs::write(&root, b"not a directory").unwrap();
    let before = d.provider_runs().admission_snapshot();
    assert_eq!(
        d.dispatch(request("once", "first")).await,
        expected(
            "first",
            "INTERNAL_ERROR",
            "Persistent storage operation failed"
        )
    );
    assert_eq!(fs::read(&root).unwrap(), b"not a directory");
    assert!(d.manager().list(true).await.is_empty());
    assert!(d.storage().agents.list_all().is_empty());
    assert_eq!(d.provider_runs().admission_snapshot(), before);
    let receipt = d
        .storage()
        .creations
        .read("agent", "once")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.in_flight.as_deref(), Some("agent"));
    assert_eq!(receipt.snapshot["agentId"], id);
    assert_eq!(receipt.snapshot["phase"], "accepted");
    assert_eq!(receipt.snapshot["agent"], Value::Null);
    fs::remove_file(&root).unwrap();
    if original.exists() {
        fs::rename(original, root).unwrap();
    }
    d.shutdown().await;
    drop(d);
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    for (key, rid, message) in [
        ("once", "replay", "Creation outcome requires reconciliation"),
        ("other", "different", "Resource ID is already claimed"),
    ] {
        let result = timeout(Duration::from_secs(5), d.dispatch(request(key, rid)))
            .await
            .expect("creation lease leaked");
        assert_eq!(result, expected(rid, "CONFLICT", message));
        assert!(d.manager().list(true).await.is_empty());
        assert!(d.storage().agents.list_all().is_empty());
        assert_eq!(
            d.storage()
                .creations
                .read("agent", "once")
                .await
                .unwrap()
                .unwrap()
                .snapshot,
            receipt.snapshot
        );
    }
    let mut independent = request("independent", "valid");
    let next = Uuid::new_v4().to_string();
    independent["agentId"] = json!(next);
    let success = d.dispatch(independent).await;
    assert_eq!(success["type"], "agent.create.response");
    assert_eq!(success["payload"]["agent"]["id"], next);
    assert_eq!(success["payload"]["creation"]["phase"], "completed");
    assert_eq!(d.manager().list(true).await.len(), 1);
    assert_eq!(d.provider_runs().admission_snapshot(), before);
    d.shutdown().await;
}
