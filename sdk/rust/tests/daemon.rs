//! Requires the isolated, foreground Rust daemon owned by verify.py. Never skip.
#[path = "support/gate.rs"]
mod gate;

use gate::Gate;
use paseo_client::{Client, Config, Directory, Error, Event, Events, Gap};
use serde_json::{Value, json};
use std::{collections::HashSet, env, fs, net::SocketAddr, path::PathBuf, time::Duration};
use tokio::{task::JoinSet, time::timeout};

const LIMIT: Duration = Duration::from_secs(8);

fn fetch(id: &str) -> Value {
    json!({"type":"fetch_workspace_request","workspaceId":id})
}
fn rename(id: &str, title: &str) -> Value {
    json!({"type":"workspace.title.set.request","workspaceId":id,"title":title})
}

async fn rpc(client: &Client, request: Value) -> Value {
    client.rpc(request, LIMIT).await.unwrap()
}

// Reject late responses leaking into the push stream, including across a reconnect.
async fn event(events: &mut Events) -> Event {
    timeout(LIMIT, async {
        loop {
            match events.recv().await.expect("event stream closed") {
                Event::Message(message) => {
                    let kind = message["type"].as_str().unwrap();
                    assert!(
                        kind != "rpc_error"
                            && !kind.ends_with(".response")
                            && !kind.ends_with("_response")
                    );
                }
                other => return other,
            }
        }
    })
    .await
    .expect("event deadline")
}

async fn expect_update(events: &mut Events, id: &str, name: Option<&str>) {
    loop {
        let Event::Update(payload) = event(events).await else {
            panic!("expected update")
        };
        let workspace = &payload["workspace"];
        if workspace["id"] == id && name.is_none_or(|name| workspace["name"] == name) {
            return;
        }
    }
}

async fn concurrent_reads(client: &Client, gate: &Gate, ids: &[String]) {
    gate.reverse_pair().await;
    let mut reads = JoinSet::new();
    for i in 0..16 {
        let client = client.clone();
        let id = ids[i % ids.len()].clone();
        reads.spawn(async move {
            let data = rpc(&client, fetch(&id)).await;
            assert!(data["workspace"]["id"] == id);
            data["requestId"].as_str().unwrap().to_owned()
        });
    }
    let mut distinct = HashSet::new();
    while let Some(result) = reads.join_next().await {
        assert!(distinct.insert(result.unwrap()));
    }
    assert_eq!(distinct.len(), 16);
}

async fn late_responses(client: &Client, gate: &Gate, ids: &[String]) {
    for cancel in [false, true] {
        let (arrived, resume) = gate.hold().await;
        let task = {
            let client = client.clone();
            let request = fetch(&ids[0]);
            let limit = if cancel {
                LIMIT
            } else {
                Duration::from_secs(1)
            };
            tokio::spawn(async move { client.rpc(request, limit).await })
        };
        timeout(LIMIT, arrived).await.unwrap().unwrap();
        if cancel {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            assert_eq!(task.await.unwrap(), Err(Error::Timeout));
        }
        resume.send(true).unwrap();
        assert!(rpc(client, fetch(&ids[1])).await["workspace"]["id"] == ids[1]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_daemon() {
    timeout(Duration::from_secs(60), exercise_daemon())
        .await
        .expect("daemon regression timed out");
}

async fn exercise_daemon() {
    let addr: SocketAddr = env::var("SDK_TEST_ADDRESS")
        .expect("run verify.py")
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback() && addr.port() != 6767);
    let pid: u32 = env::var("SDK_TEST_PID").unwrap().parse().unwrap();
    let root = PathBuf::from(env::var_os("HOME").unwrap());
    let home = root.join("daemon");
    let instance: Value =
        serde_json::from_slice(&fs::read(home.join("paseo.pid")).unwrap()).unwrap();
    assert!(instance["pid"] == pid && instance["listen"] == addr.to_string());
    let credential = fs::read_to_string(home.join("local-credential")).unwrap();
    // No providers or real models: this isolated home has no active agents.
    let (agents, mut directory) = Client::connect_watching(
        Config::new(addr).with_local_credential(credential.trim()),
        Directory::Agents,
    )
    .await
    .unwrap();
    let Event::Snapshot(page) = event(&mut directory).await else {
        panic!("expected active agent snapshot")
    };
    assert!(page["entries"].as_array().unwrap().is_empty());
    agents.close().await;
    while directory.recv().await.is_some() {}

    let gate = Gate::start(addr).await;
    let mut config = Config::new(gate.address).with_local_credential(credential.trim());
    config.event_capacity = 8;
    let (client, mut events) = Client::connect_watching(config, Directory::Workspaces)
        .await
        .unwrap();
    let info = client.server_info().unwrap();
    assert_eq!(info["features"]["directorySync"], false);
    let Event::Snapshot(first) = event(&mut events).await else {
        panic!("initial snapshot")
    };
    assert!(first["entries"].as_array().unwrap().is_empty());
    let status = rpc(
        &client,
        json!({"type":"daemon.get_status.request","includeProviders":false}),
    )
    .await;
    assert!(status["pid"].as_f64() == Some(pid as f64) && status["serverId"] == info["serverId"]);
    let missing = client
        .rpc(
            json!({"type":"project.add.request","cwd":root.join("missing")}),
            LIMIT,
        )
        .await;
    assert!(matches!(missing,Err(Error::Remote{code}) if code=="directory_not_found"));
    let mut ids = vec![];
    for i in 0..2 {
        let path = root.join(format!("project-{i}"));
        fs::create_dir(&path).unwrap();
        let project = rpc(&client, json!({"type":"project.add.request","cwd":path})).await;
        let project_id = project["project"]["projectId"].as_str().unwrap();
        let projects = rpc(&client, json!({"type":"project.list.request"})).await;
        assert!(
            projects["projects"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["projectId"] == project_id)
        );
        let created = rpc(
            &client,
            json!({"type":"workspace.create.request","source":{"kind":"directory","path":path}}),
        )
        .await;
        let id = created["workspace"]["id"].as_str().unwrap().to_owned();
        assert!(created["workspace"]["projectId"] == project_id);
        expect_update(&mut events, &id, None).await;
        ids.push(id);
    }
    assert_ne!(ids[0], ids[1]);
    concurrent_reads(&client, &gate, &ids).await;
    late_responses(&client, &gate, &ids).await;

    let id = &ids[0];
    let mut slow = client.subscribe();
    for i in 0..12 {
        let title = format!("revision-{i}");
        rpc(&client, rename(id, &title)).await;
        expect_update(&mut events, id, Some(&title)).await;
    }
    assert!(matches!(slow.recv().await,Some(Event::Gap(Gap::Lagged(n))) if n>=4));
    assert_eq!(
        rpc(&client, fetch(id)).await["workspace"]["name"],
        "revision-11"
    );

    // Drop the connection after the server executed this write but before
    // the SDK sees its reply. The next session must only reissue the watch.
    let (arrived, resume) = gate.hold().await;
    let write = {
        let request = rename(id, "uncertain");
        let client = client.clone();
        tokio::spawn(async move { client.rpc(request, LIMIT).await })
    };
    arrived.await.unwrap();
    resume.send(false).unwrap();
    assert_eq!(write.await.unwrap(), Err(Error::Disconnected));
    loop {
        match event(&mut events).await {
            Event::Update(_) => continue,
            Event::Disconnected => break,
            _ => panic!("expected disconnect"),
        }
    }
    assert!(matches!(event(&mut events).await, Event::Reconnected));
    assert!(matches!(
        event(&mut events).await,
        Event::Gap(Gap::NoDirectorySync)
    ));
    let Event::Snapshot(snapshot) = event(&mut events).await else {
        panic!("expected recovery snapshot")
    };
    assert!(snapshot["subscriptionId"] != first["subscriptionId"]);
    assert!(
        snapshot["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["id"] == *id && w["name"] == "uncertain")
    );
    rpc(&client, rename(id, "after-reconnect")).await;
    expect_update(&mut events, id, Some("after-reconnect")).await;
    assert_eq!(
        rpc(&client, fetch(id)).await["workspace"]["name"],
        "after-reconnect"
    );
    tokio::join!(client.close(), client.close());
    assert_eq!(client.rpc(fetch(id), LIMIT).await, Err(Error::Closed));
    while events.recv().await.is_some() {}
    gate.finish().await;
}
