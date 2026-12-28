//! Exercise permission rechecks under the project lock and old PTY watchers.
use super::*;
use crate::{dispatch::SessionDispatcher, transport::SessionOutput};
use std::{fs, os::unix::fs::PermissionsExt};

const WS: &str = "wks_0123456789abcdef";
const OTHER: &str = "wks_123456789abcdef0";

struct Fixture {
    _root: tempfile::TempDir,
    d: Arc<SessionDispatcher>,
    directory: PersistentDirectory,
    context: Arc<SessionContext>,
}
impl Fixture {
    async fn open() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("daemon");
        fs::create_dir(&home).unwrap();
        let mut grants = Vec::new();
        for (ws, script) in [(WS, "web"), (OTHER, "other")] {
            let cwd = root.path().join(ws);
            fs::create_dir(&cwd).unwrap();
            fs::write(
                cwd.join("paseo.json"),
                json!({"scripts":{script:{"type":"service","command":"/usr/bin/sleep 60"}}})
                    .to_string(),
            )
            .unwrap();
            grants.push(json!({"workspaceId":ws,"cwd":cwd,"scriptName":script,"argv":["/usr/bin/sleep","60"]}));
        }
        let policy = home.join("workspace-services.json");
        fs::write(&policy, json!(grants).to_string()).unwrap();
        fs::set_permissions(policy, fs::Permissions::from_mode(0o600)).unwrap();
        let d = SessionDispatcher::open(home).await.unwrap();
        for ws in [WS, OTHER] {
            let created=d.dispatch(json!({"type":"workspace.create.request","requestId":ws,
                "workspaceId":ws,"idempotencyKey":ws,"source":{"kind":"directory","path":root.path().join(ws)}})).await;
            assert_eq!(created["payload"]["workspace"]["id"], ws, "{created}");
        }
        let directory =
            PersistentDirectory::new(d.storage().snapshot(), paseo_git::GitService::default());
        let context = SessionContext::new(SessionOutput::channel(4).0, false);
        context.auth_method.set("local_credential").unwrap();
        Self {
            _root: root,
            d,
            directory,
            context,
        }
    }
    fn request(kind: &str) -> Value {
        json!({"type":kind,"workspaceId":WS,"requestId":"r","scriptName":"web","providerId":"local"})
    }
    async fn route(&self, kind: &str) -> Value {
        self.d
            .scripts
            .route(&self.directory, Some(&self.context), &Self::request(kind))
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn invalid_stopped_and_revoked_requests_never_start_services() {
    let f = Fixture::open().await;
    let scripts = &f.d.scripts;
    let mut updates = scripts.subscribe();
    for (field, value) in [
        ("providerId", "  "),
        ("providerId", "bad\nprovider"),
        ("requestId", ""),
        ("requestId", &"r".repeat(513)),
    ] {
        let mut request = Fixture::request(OPEN);
        request[field] = json!(value);
        let error = scripts
            .route(&f.directory, Some(&f.context), &request)
            .await
            .unwrap_err();
        assert_eq!(error.code, "INVALID_REQUEST");
        assert_eq!(error.message, "Invalid workspace script request");
    }
    assert_eq!(
        f.route(STOP).await["payload"]["error"],
        "Script 'web' is not running"
    );
    for (kind, expected) in [
        (CLOSE, "Script 'absent' did not produce a status record"),
        (OPEN, "Service 'absent' is not running"),
        (STOP, "Script 'absent' is not running"),
        (START, "Script 'absent' is not configured in paseo.json"),
    ] {
        let mut missing = Fixture::request(kind);
        missing["scriptName"] = json!("absent");
        let response = scripts
            .route(&f.directory, Some(&f.context), &missing)
            .await
            .unwrap();
        assert_eq!(response["payload"]["error"], expected);
        assert!(response["payload"]["script"].is_null());
    }
    let ws = f.d.storage().workspaces.get(WS).unwrap();
    for (field, value) in [
        ("internal", json!(true)),
        ("untrustedSource", json!("external")),
    ] {
        let mut blocked = (*ws).clone();
        blocked[field] = value;
        f.d.storage().workspaces.upsert(blocked).await.unwrap();
        let reply = f.route(LEGACY_START).await;
        assert_eq!(
            reply,
            json!({"type":"start_workspace_script_response","payload":{
            "requestId":"r","workspaceId":WS,"scriptName":"web","terminalId":null,
            "error":"Workspace automation is blocked"}})
        );
    }
    let mut moved = (*ws).clone();
    moved["cwd"] = json!(f._root.path().join("moved"));
    f.d.storage().workspaces.upsert(moved).await.unwrap();
    assert_eq!(
        f.route(LIST).await["payload"]["error"],
        format!("Workspace not found: {WS}")
    );
    f.d.storage()
        .workspaces
        .upsert((*ws).clone())
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::watch::channel(None);
    f.context.revoked.set(rx).unwrap();
    tx.send_replace(Some("revoked"));
    assert_eq!(
        f.route(START).await["payload"]["error"],
        "Tunnel exposure request was aborted"
    );
    f.context.stopping.send_replace(true);
    assert_eq!(
        scripts
            .perform(&f.directory, &f.context, &Fixture::request(START))
            .await
            .unwrap_err(),
        "Tunnel exposure request was aborted"
    );
    assert_eq!(f.route(START).await["payload"]["code"], "access_denied");
    f.context.stopping.send_replace(false);
    scripts.shutdown().await;
    assert_eq!(
        f.route(OPEN).await["payload"]["error"],
        "Tunnel providers are not available on this daemon"
    );
    assert_eq!(
        f.route(START).await["payload"]["error"],
        "Workspace scripts are not available on this daemon"
    );
    assert!(scripts.services.iter().all(|s| s.running().is_none()));
    assert!(matches!(
        updates.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    f.d.shutdown().await;
}

#[tokio::test]
async fn retired_pty_watcher_cannot_close_replacement_and_shutdown_drains_once() {
    let f = Fixture::open().await;
    let scripts = &f.d.scripts;
    let service = scripts
        .services
        .iter()
        .find(|s| s.grant.workspace == WS)
        .unwrap();
    let mut updates = scripts.subscribe();
    let first = f.route(LEGACY_START).await;
    let old = service.running().expect("legacy launch");
    assert_eq!(first["payload"]["terminalId"], old.terminal.id);
    assert_eq!(
        f.route(STOP).await["payload"]["script"]["lifecycle"],
        "stopped"
    );
    assert!(old.terminal.session.exit_status().is_some());
    let next = f.route(START).await;
    let current = service.running().unwrap();
    assert_ne!(current.terminal.id, old.terminal.id);
    assert_eq!(next["payload"]["script"]["terminalId"], current.terminal.id);
    assert!(!scripts.finish(service, Some(&old)).await);
    scripts.stop_workspace(OTHER).await;
    assert!(Arc::ptr_eq(&service.running().unwrap(), &current));
    assert!(current.terminal.session.exit_status().is_none());
    f.d.shutdown().await;
    scripts.shutdown().await;
    assert!(service.running().is_none());
    assert!(current.terminal.session.exit_status().is_some());
    for phase in ["running", "stopped", "running", "stopped"] {
        let update = updates.try_recv().unwrap();
        assert_eq!(update["payload"]["workspaceId"], WS);
        assert_eq!(update["payload"]["scripts"][0]["lifecycle"], phase);
    }
    assert!(matches!(
        updates.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}
