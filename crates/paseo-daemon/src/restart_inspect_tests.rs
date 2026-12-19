//! bug-20261216-65d8b1: same-home, durable inspect across normal restarts.
use crate::{dispatch::SessionDispatcher, provider_runs::ProviderLaunchConfig};
use paseo_storage::{AgentRecord, write_json_atomic};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};

async fn open(home: &Path) -> Arc<SessionDispatcher> {
    let peer = home.join("pi-peer");
    let fixture = include_str!("../tests/fixtures/provider_peer.py").replace(
        "if text == \"hang\":\n                descendant()",
        "if text == \"hang\":\n                pass",
    );
    std::fs::write(&peer, fixture).unwrap();
    std::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700)).unwrap();
    SessionDispatcher::open_managed(
        home,
        ProviderLaunchConfig {
            pi: peer,
            startup_timeout: Duration::from_secs(5),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.join("peer.jsonl").to_string_lossy().into_owned(),
            )]
            .into(),
            shutdown_timeout: Duration::from_millis(100),
            ..ProviderLaunchConfig::default()
        },
    )
    .await
    .unwrap()
    .0
}

async fn inspect(dispatcher: &SessionDispatcher, id: &str) -> Value {
    let response = dispatcher
        .dispatch(json!({"type":"fetch_agent_request","requestId":"inspect","agentId":id}))
        .await;
    assert_eq!(response["type"], "fetch_agent_response", "{response}");
    assert!(response["payload"]["error"].is_null(), "{response}");
    response["payload"]["agent"].clone()
}

fn assert_record(snapshot: &Value, record: &AgentRecord) {
    assert_eq!(snapshot["id"], record.id);
    assert_eq!(snapshot["provider"], record.provider);
    assert_eq!(snapshot["cwd"], record.cwd);
    assert_eq!(snapshot["createdAt"], record.created_at);
    assert_eq!(snapshot["updatedAt"], record.updated_at);
    assert_eq!(snapshot["archivedAt"], json!(record.archived_at));
    let expected = if record.archived_at.is_some() {
        "closed"
    } else {
        record.last_status.as_str()
    };
    assert_eq!(snapshot["status"], expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immediately_restarting_acknowledged_idle_and_running_agents_keeps_original_ids() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    for active in [false, true] {
        let dispatcher = open(home.path()).await;
        let mut request = json!({"type":"agent.create.request","requestId":"create",
            "config":{"provider":"pi","cwd":cwd.path(),"title":"restart probe"}});
        if active {
            request["initialPrompt"] = json!("hang");
        }
        let response = dispatcher.dispatch(request).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        let acknowledged = response["payload"]["agent"].clone();
        let id = acknowledged["id"].as_str().unwrap().to_owned();
        assert_eq!(
            acknowledged["status"],
            if active { "running" } else { "idle" }
        );
        // The create ACK must refer to an actual disk commit, even before stop.
        let disk = home
            .path()
            .join("agents")
            .join(AgentRecord::project_directory(cwd.path().to_str().unwrap()))
            .join(format!("{id}.json"));
        let committed: AgentRecord =
            serde_json::from_slice(&std::fs::read(&disk).unwrap()).unwrap();
        assert_eq!(committed.id, id);
        assert_eq!(
            committed.last_status,
            acknowledged["status"].as_str().unwrap()
        );
        assert_record(&inspect(&dispatcher, &id).await, &committed);
        // No delay/poll between the successful create and shutdown.
        dispatcher.shutdown().await;
        let settled = dispatcher.storage().agents.get(&id).unwrap();
        drop(dispatcher);
        let restarted = open(home.path()).await;
        assert_record(&inspect(&restarted, &id).await, &settled);
        assert_eq!(*restarted.storage().agents.get(&id).unwrap(), *settled);
        assert!(restarted.storage().agents.load_issues().is_empty());
        restarted.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_storage_upgrade_preserves_terminal_records_and_does_not_resurrect_deleted_ids() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let mut expected = Vec::new();
    for (index, status) in ["idle", "error", "closed", "archived"].iter().enumerate() {
        let id = uuid::Uuid::new_v4().to_string();
        let mut record = json!({"id":id,"provider":"pi","cwd":cwd.path(),
            "createdAt":"2026-12-08T00:00:00.000Z","updatedAt":"2026-12-08T01:00:00.000Z",
            "lastStatus":if *status == "archived" { "idle" } else { status },
            "title":status,"customFutureField":{"preserved":true}});
        if *status == "archived" {
            record["archivedAt"] = json!("2026-12-08T02:00:00.000Z");
        }
        if *status == "error" {
            record["lastError"] = json!("offline terminal error");
        }
        let directory = if index % 2 == 0 {
            "agents"
        } else {
            "agents/legacy-project"
        };
        write_json_atomic(
            &home.path().join(directory).join(format!("{id}.json")),
            &record,
        )
        .unwrap();
        // Omitted labels/metadata/workspace fields exercise old persisted schemas.
        expected.push(serde_json::from_value::<AgentRecord>(record).unwrap());
    }
    let dispatcher = open(home.path()).await;
    assert!(dispatcher.storage().agents.load_issues().is_empty());
    for record in &expected {
        let snapshot = inspect(&dispatcher, &record.id).await;
        assert_record(&snapshot, record);
        assert_eq!(
            *dispatcher.storage().agents.get(&record.id).unwrap(),
            *record
        );
        if record.last_status == "error" {
            assert_eq!(snapshot["lastError"], record.extra["lastError"]);
        }
    }
    let deleted = expected.remove(0);
    dispatcher
        .storage()
        .agents
        .remove(&deleted.id)
        .await
        .unwrap();
    dispatcher.shutdown().await;
    drop(dispatcher);
    let restarted = open(home.path()).await;
    for record in &expected {
        assert_record(&inspect(&restarted, &record.id).await, record);
    }
    for id in [deleted.id, uuid::Uuid::new_v4().to_string()] {
        assert!(inspect(&restarted, &id).await.is_null());
        assert!(restarted.storage().agents.get(&id).is_none());
    }
    restarted.shutdown().await;
}
