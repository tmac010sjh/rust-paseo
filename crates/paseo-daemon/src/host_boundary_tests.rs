use super::*;
use std::{fs, net::TcpListener, os::unix::fs::PermissionsExt};

#[test]
fn descriptions_preserve_endpoint_identity_and_exclude_routing_details() {
    // Parsing only. The local host directory never connects to these descriptions.
    for (input, expected) in [
        (" 1234 ", "tcp://127.0.0.1:1234"),
        ("_Local-Host.test:8900", "tcp://_local-host.test:8900"),
        ("unix:///tmp/example.sock", "unix:///tmp/example.sock"),
        ("/tmp/example.sock", "unix:///tmp/example.sock"),
        ("~/example.sock", "unix://~/example.sock"),
        ("pipe://local", "pipe://local"),
        (r"\\.\pipe\local", r"pipe://\\.\pipe\local"),
        (
            "tcp://label@EXAMPLE.test:1234/?note=omit",
            "tcp://example.test:1234",
        ),
        ("ws://LOCALHOST:80/path?note=omit", "ws://localhost"),
        ("wss://localhost:443/other", "wss://localhost"),
        ("wss://[::1]:444/endpoint", "wss://[::1]:444"),
        ("ws://[::ffff:127.0.0.1]", "ws://[::ffff:127.0.0.1]"),
        (
            "ssh://local@HOST.test:22/path?flag&note=omit&daemonPort=82",
            "ssh://host.test:22 (daemon port 82)",
        ),
        ("ssh://localhost", "ssh://localhost (daemon port 6767)"),
        (
            "relay://LOCALHOST:1234/node?note=omit",
            "relay://localhost:1234/node",
        ),
    ] {
        assert_eq!(parse_host_target_description(input).unwrap(), expected);
    }
}

#[test]
fn incomplete_targets_and_invalid_port_boundaries_report_only_public_errors() {
    for input in [
        " ",
        "~",
        "unix://",
        "unix://~",
        "pipe://",
        "pipe://~",
        r"\\.\pipe\",
        "tcp://localhost:1234#fragment",
        "tcp://localhost:1234/path",
        "tcp://",
        "ws://",
        "ws://a@b",
        "wss://node#fragment",
        "ws://-name",
        "ws://a!bad",
        "ws://a b",
        "ws://[]",
        "ws://[::q]",
        "ws://[::1",
        "ws://[::1]tail",
        "ws://[::1]:0",
        "ws://[::1]:65536",
        "ssh://a#part",
        "ssh://host?daemonPort=0",
        "ssh://host?daemonPort=abc",
        "relay://host:2",
        "relay://host:2/",
        "relay://host:2/a/b",
        "0",
        "65536",
        ":12",
        "::1:12",
        "-name:12",
        "host:0",
        "host:65536",
        "host",
        "host:bad",
    ] {
        let err = parse_host_target_description(input).unwrap_err();
        assert_eq!(err.code, "invalid_connection");
        assert_eq!(
            err.message,
            "Invalid host connection. Use host:port, ws(s)://, tcp://, unix://, pipe://, ssh:// or a pairing URL."
        );
    }
}

// Hold the handshake open so a connection failure cannot race the directory
// snapshots. No external server or persistent credentials are involved.
fn pending_host() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let connection = format!("ws://{addr}/?password={}", Uuid::new_v4());
    (listener, connection)
}

async fn open(home: &Path) -> Arc<HostStore> {
    HostStore::open(home.to_owned(), "self".into())
        .await
        .unwrap()
}

#[tokio::test]
async fn duplicate_sources_and_rejected_edits_preserve_the_last_saved_directory() {
    let home = tempfile::tempdir().unwrap();
    let store = open(home.path()).await;
    let (listener, connection) = pending_host();
    let addr = listener.local_addr().unwrap();
    let input = json!({"sourceKey":"first","connection":connection,"label":"named","metadata":{"group":"team"}});
    let first = store.add(&input).await.unwrap();
    assert_eq!(first["targetDescription"], format!("ws://{addr}"));
    assert!(first.get("connection").is_none());
    assert_eq!(store.add(&input).await.unwrap(), first);
    let id = first["registrationId"].as_str().unwrap();
    let file = home.path().join("hosts.json");
    let bytes = fs::read(&file).unwrap();
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    for (key, value) in [
        ("connection", json!("ws://other")),
        ("label", json!("other")),
        ("metadata", json!({})),
    ] {
        let mut changed = input.clone();
        changed[key] = value;
        let err = store.add(&changed).await.unwrap_err();
        assert_eq!(err.code, "source_conflict");
        assert_eq!(
            err.message,
            "This source key already exists. Update its registration explicitly."
        );
    }
    for (patch, code, msg) in [
        (
            json!({"replaceIdentity":true}),
            "invalid_connection",
            "Identity replacement requires a replacement connection",
        ),
        (
            json!({"label":false}),
            "INVALID_REQUEST",
            "Invalid host label",
        ),
        (
            json!({"label":"partial","metadata":{"group":2}}),
            "INVALID_REQUEST",
            "Invalid host metadata",
        ),
        (
            json!({"enabled":null}),
            "INVALID_REQUEST",
            "Invalid host enabled flag",
        ),
    ] {
        let err = store.update(id, &patch).await.unwrap_err();
        assert_eq!((err.code, err.message.as_ref()), (code, msg));
    }
    assert_eq!(fs::read(&file).unwrap(), bytes);
    assert_eq!(store.list().await["hosts"], json!([first]));
    let second = store
        .add(&json!({"connection":connection,"sourceKey":""}))
        .await
        .unwrap();
    assert_ne!(second["source"]["key"], "");
    let disabled = store
        .update(id, &json!({"label":null,"metadata":{},"enabled":false}))
        .await
        .unwrap();
    assert!(disabled["label"].is_null());
    assert_eq!(disabled["status"], "disabled");
    store.shutdown().await;
    let reopened = open(home.path()).await;
    assert_eq!(reopened.list().await["hosts"], json!([disabled, second]));
    let changed = reopened.update(id, &json!({"label":"new"})).await.unwrap();
    assert_eq!(changed["status"], "disabled");
    let changed = reopened
        .update(
            id,
            &json!({"replaceIdentity":true,"connection":connection.replacen("ws://", "tcp://", 1),"enabled":true}),
        )
        .await
        .unwrap();
    assert_eq!(changed["targetDescription"], format!("tcp://{addr}"));
    assert_eq!(changed["status"], "connecting");
    assert_eq!(changed["registrationId"], id);
    assert!(changed["serverId"].is_null() && changed["error"].is_null());
    reopened.remove(id).await.unwrap();
    assert_eq!(reopened.remove(id).await.unwrap_err().code, "host_unknown");
    assert_eq!(
        reopened.update(id, &json!({})).await.unwrap_err().code,
        "host_unknown"
    );
    assert_eq!(
        open(home.path()).await.list().await["hosts"],
        json!([second])
    );
}

#[tokio::test]
async fn failed_renames_leave_no_temporary_files_or_in_memory_changes() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let store = open(root).await;
    let (_listener, connection) = pending_host();
    let first = store.add(&json!({"connection":connection})).await.unwrap();
    let id = first["registrationId"].as_str().unwrap();
    let dest = root.join("hosts.json");
    let saved = root.join("saved");
    fs::rename(&dest, &saved).unwrap();
    fs::create_dir(&dest).unwrap();
    let result = HostStore::open(root.to_owned(), "self".into()).await;
    assert_eq!(
        result.err().unwrap().message,
        "Cannot read saved connected hosts"
    );
    for err in [
        store.remove(id).await.unwrap_err(),
        store
            .update(id, &json!({"enabled":false}))
            .await
            .unwrap_err(),
        store
            .add(&json!({"connection":connection}))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("INTERNAL_ERROR", "Cannot persist connected hosts")
        );
    }
    assert_eq!(store.list().await["hosts"], json!([first]));
    assert_eq!(fs::read_dir(root).unwrap().count(), 2);
    fs::remove_dir(&dest).unwrap();
    fs::rename(saved, &dest).unwrap();
    assert_eq!(open(root).await.list().await["hosts"], json!([first]));
    store.remove(id).await.unwrap();
    assert_eq!(open(root).await.list().await["hosts"], json!([]));
    fs::write(&dest, b"[").unwrap();
    let err = HostStore::open(root.to_owned(), "self".into())
        .await
        .err()
        .unwrap();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("INTERNAL_ERROR", "Cannot read saved connected hosts")
    );
    assert_eq!(fs::read(&dest).unwrap(), b"[");
}

#[tokio::test]
async fn full_host_directory_rejects_add_then_retries_once_under_the_same_source_key() {
    use crate::{
        dispatch::SessionDispatcher, lifecycle::metrics::RuntimeMetrics,
        session_context::SessionContext, transport::SessionOutput,
    };
    let home = tempfile::tempdir().unwrap();
    let store = open(home.path()).await;
    let (_listener, connection) = pending_host();
    let input = json!({"sourceKey":"reused","connection":connection});
    store.add(&input).await.unwrap();
    store.shutdown().await;
    let path = home.path().join("hosts.json");
    let seed = serde_json::from_slice::<Vec<SavedHost>>(&fs::read(&path).unwrap())
        .unwrap()
        .remove(0);
    let mut rows = Vec::new();
    for index in 0..MAX_HOSTS {
        let mut row = seed.clone();
        row.registration_id = format!("hst_{}", Uuid::new_v4());
        row.enabled = false;
        row.status = "disabled".into();
        row.source = HostSource {
            id: "imported".into(),
            key: format!("key-{index}"),
        };
        rows.push(row);
    }
    rows[0].source.key = "reused".into();
    rows[1].source.id = OWNER_SOURCE_ID.into();
    persist_rows(home.path(), &rows).await.unwrap();
    let before = fs::read(&path).unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    d.set_runtime_metrics(metrics.clone());
    let (out, _rx) = SessionOutput::channel(4);
    let context = SessionContext::new(out, false);
    context.auth_method.set("local_credential").unwrap();
    let add = json!({"type":"hosts.add.request","requestId":"retry","input":input});
    let failure = d.dispatch_session(add.clone(), &context).await.unwrap();
    assert_eq!(failure["type"], "rpc_error");
    assert_eq!(failure["payload"]["requestId"], "retry");
    assert_eq!(failure["payload"]["code"], "resource_limit");
    assert_eq!(
        failure["payload"]["error"],
        "Remove a host before adding another (limit 128)"
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    let removed = d
        .dispatch_session(
            json!({"type":"hosts.remove.request","requestId":"free",
        "registrationId":rows[1].registration_id}),
            &context,
        )
        .await
        .unwrap();
    assert_eq!(removed["type"], "hosts.remove.response");
    let added = d.dispatch_session(add.clone(), &context).await.unwrap();
    assert_eq!(added["type"], "hosts.add.response");
    assert_eq!(
        added["payload"]["host"]["source"],
        json!({"id":"owner","key":"reused"})
    );
    assert_eq!(d.dispatch_session(add, &context).await.unwrap(), added);
    assert_eq!(
        metrics.diagnostics_response().1.runtime.storage_operations,
        4
    );
    context.shutdown();
    d.shutdown().await;
    let listed = open(home.path()).await.list().await;
    let hosts = listed["hosts"].as_array().unwrap();
    assert_eq!(hosts.len(), MAX_HOSTS);
    assert_eq!(hosts[0]["registrationId"], rows[0].registration_id);
    assert_eq!(hosts.last().unwrap(), &added["payload"]["host"]);
}
