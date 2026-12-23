//! v0.21 label writes over the real loopback session transport. No shared home.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::{ClientSessionMessage, DaemonSessionMessage};
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};
use uuid::Uuid;

const LIST: &str = "workspace.label.list.request";
const SET: &str = "workspace.label.assignment.set.request";
const EDIT: &str = "workspace.label.update.request";
const PREVIEW: &str = "workspace.label.delete.inspect.request";
const DELETE: &str = "workspace.label.delete.request";

struct Client(WebSocketStream<TcpStream>);

async fn start(home: &Path) -> (SessionServer, Client, Client) {
    let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let token = &token[..43];
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        SessionDispatcher::open(home).await.unwrap(),
        LocalCredential::from_token(token).unwrap(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback() && addr.port() != 6767);
    let connect = async |id: &str| {
        let stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (mut socket, _) = client_async(format!("ws://{addr}"), stream).await.unwrap();
        let hello = json!({"type":"hello","clientId":id,"clientType":"cli","protocolVersion":1,
            "auth":{"kind":"localCredential","token":token},"capabilities":{"owned_subscriptions":true}});
        socket.send(Message::text(hello.to_string())).await.unwrap();
        let mut client = Client(socket);
        let status = client.next().await;
        assert_eq!(status["type"], "status");
        assert_eq!(status["payload"]["features"]["workspaceLabels"], true);
        client
    };
    (server, connect("writer").await, connect("reader").await)
}

impl Client {
    async fn next(&mut self) -> Value {
        let frame = timeout(Duration::from_secs(8), self.0.next())
            .await
            .expect("missing response or event")
            .unwrap()
            .unwrap();
        let envelope: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(envelope["type"], "session");
        let message = envelope["message"].clone();
        serde_json::from_value::<DaemonSessionMessage>(message.clone()).unwrap();
        message
    }

    // Do not skip unrelated frames: duplicates and released owners must fail.
    async fn request(&mut self, mut request: Value, expected: &str) -> Value {
        let id = Uuid::new_v4().to_string();
        request["requestId"] = json!(id);
        serde_json::from_value::<ClientSessionMessage>(request.clone()).unwrap();
        self.0
            .send(Message::text(
                json!({"type":"session","message":request}).to_string(),
            ))
            .await
            .unwrap();
        let response = self.next().await;
        assert_eq!(response["type"], expected, "{response}");
        let payload = &response["payload"];
        assert_eq!(payload["requestId"], id);
        if expected == "rpc_error" {
            assert_eq!(payload["requestType"], request["type"]);
        } else {
            assert!(payload["error"].is_null(), "{response}");
        }
        payload.clone()
    }

    async fn call(&mut self, request: Value) -> Value {
        let expected = request["type"]
            .as_str()
            .unwrap()
            .replace("request", "response");
        self.request(request, &expected).await
    }

    async fn create(&mut self, root: &Path, name: &str) -> String {
        let path = root.join(name);
        fs::create_dir(&path).unwrap();
        self.call(
            json!({"type":"workspace.create.request","source":{"kind":"directory","path":path}}),
        )
        .await["workspace"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn release(&mut self, owner: &Value) {
        let reply = self
            .call(json!({"type":"subscription.release.request","subscriptionId":owner}))
            .await;
        assert_eq!(reply["subscriptionId"], *owner);
    }

    async fn quiet(&mut self) {
        assert!(
            timeout(Duration::from_millis(150), self.0.next())
                .await
                .is_err(),
            "unsolicited frame"
        );
    }

    async fn check_rows(&mut self, expected: &[(&str, &[&str])]) {
        let page = self.call(json!({"type":"fetch_workspaces_request"})).await;
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), expected.len());
        for &(id, labels) in expected {
            let detail = self
                .call(json!({"type":"fetch_workspace_request","workspaceId":id}))
                .await;
            let entry = entries.iter().find(|row| row["id"] == id).unwrap();
            for row in [entry, &detail["workspace"]] {
                assert_eq!(row["id"], id);
                assert_eq!(row.get("labels").unwrap_or(&json!([])), &json!(labels));
            }
        }
    }
}

struct Watch {
    catalog: Value,
    directory: Value,
    generation: Value,
}

impl Watch {
    async fn open(reader: &mut Client) -> Self {
        let page = reader.call(json!({"type":LIST,"subscribe":{}})).await;
        assert_eq!(page["sync"]["mode"], "snapshot");
        let rows = reader
            .call(json!({"type":"fetch_workspaces_request","subscribe":{}}))
            .await;
        let catalog = page["subscriptionId"].clone();
        let directory = rows["subscriptionId"].clone();
        assert!(catalog.is_string() && directory.is_string() && catalog != directory);
        Self {
            catalog,
            directory,
            generation: page["sync"]["generation"].clone(),
        }
    }

    // Directory and catalog have independent producers. Match each once in either order.
    async fn changes(
        &self,
        reader: &mut Client,
        change: Option<(u64, Value)>,
        rows: &[(&str, &[&str])],
    ) {
        let mut expected = change.map(|(seq, mut event)| {
            event["seq"] = json!(seq);
            event["generation"] = self.generation.clone();
            event["subscriptionId"] = self.catalog.clone();
            event
        });
        let mut pending = rows.to_vec();
        while expected.is_some() || !pending.is_empty() {
            let event = reader.next().await;
            let payload = &event["payload"];
            if event["type"] == "workspace.label.update" {
                assert_eq!(Some(payload), expected.take().as_ref());
            } else {
                assert_eq!(event["type"], "workspace_update", "{event}");
                assert_eq!(payload["kind"], "upsert");
                assert_eq!(payload["subscriptionId"], self.directory);
                let row = &payload["workspace"];
                let i = pending
                    .iter()
                    .position(|(id, _)| row["id"] == *id)
                    .expect("unexpected workspace update");
                assert_eq!(
                    row.get("labels").unwrap_or(&json!([])),
                    &json!(pending.swap_remove(i).1)
                );
            }
        }
    }
}

fn assign(id: &str, name: &str, assigned: bool) -> Value {
    json!({"type":SET,"workspaceId":id,"label":{"name":name,"color":"sky"},"assigned":assigned})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_client_edits_conflict_catchup_release_and_two_restarts() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (server, mut writer, mut reader) = start(home.path()).await;
    let a = writer.create(root.path(), "A").await;
    let b = writer.create(root.path(), "B").await;
    let watch = Watch::open(&mut reader).await;
    let shared = json!({"name":"Shared Tag","color":"sky"});
    let keep = json!({"name":"Keep","color":"sky"});
    let renamed = json!({"name":"Renamed","color":"emerald"});
    let first = writer.call(assign(&a, "  Shared   Tag ", true)).await;
    assert_eq!(first["label"], shared);
    assert_eq!(first["workspaceLabels"], json!(["Shared Tag"]));
    watch
        .changes(
            &mut reader,
            Some((1, json!({"kind":"upsert","label":shared}))),
            &[(&a, &["Shared Tag"])],
        )
        .await;
    for assigned in [true, false, true] {
        let mut req = assign(&b, "SHARED tag", assigned);
        req["label"]["color"] = json!("red");
        let receipt = writer.call(req.clone()).await;
        let labels: &[&str] = if assigned { &["Shared Tag"] } else { &[] };
        assert_eq!(receipt["label"], shared);
        assert_eq!(receipt["workspaceLabels"], json!(labels));
        watch.changes(&mut reader, None, &[(&b, labels)]).await;
        writer.call(req).await; // idempotent; must not advance either stream
    }
    writer.call(assign(&b, "Keep", true)).await;
    watch
        .changes(
            &mut reader,
            Some((2, json!({"kind":"upsert","label":keep}))),
            &[(&b, &["Shared Tag", "Keep"])],
        )
        .await;
    let files = || {
        ["workspace-labels.json", "workspaces.json"]
            .map(|f| fs::read(home.path().join("projects").join(f)).unwrap())
    };
    let before = files();
    let collision = writer
        .request(
            json!({"type":EDIT,"name":"Shared Tag","newName":" KEEP ","color":"pink"}),
            "rpc_error",
        )
        .await;
    assert_eq!(collision["code"], "label_name_taken");
    let preview = writer
        .call(json!({"type":PREVIEW,"name":"shared tag"}))
        .await;
    assert_eq!(preview["affectedWorkspaceCount"], 2);
    assert_eq!(files(), before);
    reader.quiet().await;
    reader
        .check_rows(&[(&a, &["Shared Tag"]), (&b, &["Shared Tag", "Keep"])])
        .await;
    let edit = writer
        .call(json!({"type":EDIT,"name":"shared tag","newName":"Renamed","color":"emerald"}))
        .await;
    assert_eq!(edit["label"], renamed);
    assert_eq!(edit["affectedWorkspaceCount"], 2);
    watch
        .changes(
            &mut reader,
            Some((
                3,
                json!({"kind":"upsert","label":renamed,"previousName":"Shared Tag"}),
            )),
            &[(&a, &["Renamed"]), (&b, &["Renamed", "Keep"])],
        )
        .await;
    let cursor = json!({"generation":watch.generation,"afterSeq":2});
    let delta = reader.call(json!({"type":LIST,"sync":cursor})).await;
    assert_eq!(delta["labels"], json!([renamed]));
    assert_eq!(
        delta["sync"],
        json!({"mode":"changes","generation":watch.generation,"headSeq":3,"removals":[{"name":"Shared Tag","seq":3}]})
    );
    reader.release(&watch.catalog).await;
    reader.release(&watch.directory).await;
    let next = Watch::open(&mut reader).await;
    assert_ne!(watch.catalog, next.catalog);
    assert_ne!(watch.directory, next.directory);
    let keep = json!({"name":"Keep","color":"amber"});
    let color = json!({"type":EDIT,"name":"keep","color":"amber"});
    let original_rows = files()[1].clone();
    assert_eq!(
        writer.call(color.clone()).await["affectedWorkspaceCount"],
        0
    );
    next.changes(
        &mut reader,
        Some((4, json!({"kind":"upsert","label":keep}))),
        &[],
    )
    .await;
    writer.call(color).await;
    assert_eq!(files()[1], original_rows);
    writer.call(assign(&b, "renamed", false)).await;
    next.changes(&mut reader, None, &[(&b, &["Keep"])]).await;
    reader.release(&next.directory).await;
    reader.release(&next.catalog).await;
    writer.call(assign(&b, "renamed", true)).await;
    reader.quiet().await;
    drop((writer, reader));
    server.shutdown().await.unwrap();

    let (server, mut writer, mut reader) = start(home.path()).await;
    let restored = reader.call(json!({"type":LIST,"sync":cursor})).await;
    assert_eq!(restored["labels"], json!([renamed, keep]));
    assert_eq!(restored["sync"]["mode"], "snapshot");
    assert_ne!(restored["sync"]["generation"], watch.generation);
    assert_eq!(restored["sync"]["headSeq"], 0);
    reader
        .check_rows(&[(&a, &["Renamed"]), (&b, &["Keep", "Renamed"])])
        .await;
    let watch = Watch::open(&mut reader).await;
    for kind in [PREVIEW, DELETE] {
        let result = writer.call(json!({"type":kind,"name":"renamed"})).await;
        assert_eq!(result["affectedWorkspaceCount"], 2);
    }
    watch
        .changes(
            &mut reader,
            Some((1, json!({"kind":"remove","name":"Renamed"}))),
            &[(&a, &[]), (&b, &["Keep"])],
        )
        .await;
    assert_eq!(
        writer.call(json!({"type":DELETE,"name":"Renamed"})).await["affectedWorkspaceCount"],
        0
    );
    reader.quiet().await;
    drop((writer, reader));
    server.shutdown().await.unwrap();

    let (server, mut writer, reader) = start(home.path()).await;
    assert_eq!(
        writer.call(json!({"type":LIST})).await["labels"],
        json!([keep])
    );
    writer.check_rows(&[(&a, &[]), (&b, &["Keep"])]).await;
    drop((writer, reader));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filtered_membership_changes_allow_immediate_catalog_reads() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (server, mut writer, mut reader) = start(home.path()).await;
    let id = writer.create(root.path(), "work").await;
    let name = "UniqueLabelForQuery";
    let page = reader
        .call(json!({"type":"fetch_workspaces_request","subscribe":{},
        "filter":{"query":name}}))
        .await;
    assert_eq!(page["entries"], json!([]));
    let owner = &page["subscriptionId"];
    for (request, kind, display) in [
        (assign(&id, name, true), "upsert", name),
        (
            json!({"type":EDIT,"name":name,"newName":"Other"}),
            "remove",
            "Other",
        ),
    ] {
        // React to the workspace stream independently of the writing session.
        let (_, ()) = tokio::join!(writer.call(request), async {
            let event = reader.next().await;
            assert_eq!(event["type"], "workspace_update");
            let payload = &event["payload"];
            assert_eq!(payload["subscriptionId"], *owner);
            assert_eq!(payload["kind"], kind);
            if kind == "upsert" {
                assert_eq!(payload["workspace"]["id"], id);
                assert_eq!(payload["workspace"]["labels"], json!([name]));
            } else {
                assert_eq!(payload["id"], id);
            }
            let catalog = reader.call(json!({"type":LIST})).await;
            assert_eq!(catalog["labels"], json!([{"name":display,"color":"sky"}]));
        });
    }
    reader.release(owner).await;
    writer.call(assign(&id, name, true)).await;
    reader.quiet().await;
    drop((writer, reader));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_catchup_and_rename_deliver_once_and_release_owners_independently() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (server, mut writer, mut reader) = start(home.path()).await;
    let id = writer.create(root.path(), "work").await;
    let generation = reader.call(json!({"type":LIST})).await["sync"]["generation"].clone();
    let stream = |after| {
        json!({"type":LIST,"subscribe":{},
        "sync":{"generation":generation,"afterSeq":after}})
    };
    let first = writer.call(assign(&id, "First", true)).await;
    let (page, edit) = tokio::join!(
        reader.call(stream(0)),
        writer.call(json!({"type":EDIT,"name":"First","newName":"Second"}))
    );
    let old = &page["subscriptionId"];
    assert_eq!(page["sync"]["mode"], "changes");
    assert_eq!(page["sync"]["removals"], json!([]));
    // A racing edit belongs either in the bootstrap page or in a subsequent
    // event, never both. Client::call rejects any unexpected queued event.
    match page["sync"]["headSeq"].as_u64() {
        Some(1) => {
            assert_eq!(page["labels"], json!([first["label"]]));
            assert_eq!(
                reader.next().await,
                json!({"type":"workspace.label.update","payload":{
                    "kind":"upsert","label":edit["label"],"previousName":"First",
                    "generation":generation,"seq":2,"subscriptionId":old
                }})
            );
        }
        Some(2) => assert_eq!(page["labels"], json!([edit["label"]])),
        _ => panic!("unexpected bootstrap: {page}"),
    }
    reader.check_rows(&[(&id, &["Second"])]).await;
    let resumed = reader.call(stream(1)).await;
    let active = &resumed["subscriptionId"];
    assert_ne!(old, active);
    assert_eq!(resumed["labels"], json!([edit["label"]]));
    assert_eq!(
        resumed["sync"],
        json!({"mode":"changes","generation":generation,
        "headSeq":2,"removals":[{"name":"First","seq":2}]})
    );
    reader.release(old).await;
    writer.call(json!({"type":DELETE,"name":"Second"})).await;
    assert_eq!(
        reader.next().await,
        json!({"type":"workspace.label.update","payload":{
            "kind":"remove","name":"Second","generation":generation,"seq":3,"subscriptionId":active
        }})
    );
    reader.release(active).await;
    let future = reader
        .call(json!({"type":LIST,"sync":{"generation":generation,"afterSeq":4}}))
        .await;
    assert_eq!(future["sync"]["mode"], "snapshot");
    assert_eq!(future["sync"]["headSeq"], 3);
    assert_eq!(future["labels"], json!([]));
    writer.call(assign(&id, "Third", true)).await;
    reader.quiet().await;
    drop((writer, reader));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_directory_writes_preserve_assignments_and_count_archived_rows() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (server, mut one, mut two) = start(home.path()).await;
    let a = one.create(root.path(), "live").await;
    let b = two.create(root.path(), "archived").await;
    let (set, title) = tokio::join!(
        one.call(assign(&a, "Group", true)),
        two.call(json!({"type":"workspace.title.set.request","workspaceId":a,"title":"New title"}))
    );
    assert_eq!(set["workspaceLabels"], json!(["Group"]));
    assert_eq!(title["accepted"], true);
    two.call(assign(&b, "group", true)).await;
    one.call(json!({"type":"archive_workspace_request","workspaceId":b}))
        .await;
    for (req, code) in [
        (assign(&b, "Group", false), "workspace_not_found"),
        (assign(&a, "  ", true), "label_name_empty"),
        (
            json!({"type":EDIT,"name":"absent","color":"teal"}),
            "label_not_found",
        ),
    ] {
        assert_eq!(two.request(req, "rpc_error").await["code"], code);
    }
    let rename = one
        .call(json!({"type":EDIT,"name":"GROUP","newName":"group"}))
        .await;
    assert_eq!(rename["affectedWorkspaceCount"], 2);
    drop((one, two));
    server.shutdown().await.unwrap();

    let (server, mut one, mut two) = start(home.path()).await;
    let row = one
        .call(json!({"type":"fetch_workspace_request","workspaceId":a}))
        .await;
    assert_eq!(row["workspace"]["name"], "New title");
    two.check_rows(&[(&a, &["group"])]).await;
    for kind in [PREVIEW, DELETE] {
        assert_eq!(
            one.call(json!({"type":kind,"name":"Group"})).await["affectedWorkspaceCount"],
            2
        );
    }
    let rows: Vec<Value> =
        serde_json::from_slice(&fs::read(home.path().join("projects/workspaces.json")).unwrap())
            .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.get("labels").is_none()));
    drop((one, two));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_disk_write_is_silent_and_startup_recovers_before_indexing() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (server, mut writer, mut reader) = start(home.path()).await;
    let id = writer.create(root.path(), "work").await;
    let watch = Watch::open(&mut reader).await;
    let dir = home.path().join("projects");
    let journal = dir.join("workspace-labels.transaction.json");
    fs::create_dir(&journal).unwrap();
    let failed = writer
        .request(assign(&id, "First", true), "rpc_error")
        .await;
    assert_eq!(failed["code"], "workspace_label_failed");
    assert!(
        !failed["error"]
            .as_str()
            .unwrap()
            .contains(home.path().to_str().unwrap())
    );
    fs::remove_dir(&journal).unwrap();
    reader.quiet().await;
    reader.check_rows(&[(&id, &[])]).await;
    let label = json!({"name":"First","color":"sky"});
    writer.call(assign(&id, "First", true)).await;
    watch
        .changes(
            &mut reader,
            Some((1, json!({"kind":"upsert","label":label}))),
            &[(&id, &["First"])],
        )
        .await;
    drop((writer, reader));
    server.shutdown().await.unwrap();

    // Interrupt a rename after writing both data files, before marking committed.
    let path = dir.join("workspaces.json");
    let mut rows: Vec<Value> = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let before = json!({"workspaceId":id,"labels":["First"],"updatedAt":rows[0]["updatedAt"]});
    let after = json!({"workspaceId":id,"labels":["Torn"],"updatedAt":"2026-12-01T00:00:00.000Z"});
    let torn = json!([{"name":"Torn","color":"red"}]);
    fs::write(
        &journal,
        json!({"phase":"prepared","beforeLabels":[label],"afterLabels":torn,
        "beforeWorkspaces":[before],"afterWorkspaces":[after]})
        .to_string(),
    )
    .unwrap();
    rows[0]["labels"] = after["labels"].clone();
    rows[0]["updatedAt"] = after["updatedAt"].clone();
    fs::write(path, serde_json::to_vec(&rows).unwrap()).unwrap();
    fs::write(dir.join("workspace-labels.json"), torn.to_string()).unwrap();
    let (server, mut writer, mut reader) = start(home.path()).await;
    assert!(!journal.exists());
    assert_eq!(
        writer.call(json!({"type":LIST})).await["labels"],
        json!([label])
    );
    reader.check_rows(&[(&id, &["First"])]).await;
    drop((writer, reader));
    server.shutdown().await.unwrap();
}
