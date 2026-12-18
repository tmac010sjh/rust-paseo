//! Real `logs --tail 18` subprocesses during same/different-agent timeline writes.
//! All data and listeners are isolated; this never launches a provider.
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    process::Command,
    sync::{Barrier, watch},
    task::JoinSet,
    time::{Instant, timeout},
};

const AGENTS: [&str; 2] = [
    "00000000-0000-4000-8000-000000000781",
    "00000000-0000-4000-8000-000000000782",
];

async fn append(dispatcher: &SessionDispatcher, id: &str, seq: u64) {
    let response = dispatcher
        .dispatch(json!({"type":"agent.timeline.append.request",
        "requestId":format!("{id}-{seq}"),"agentId":id,
        "item":{"type":"plugin","id":format!("row-{seq}"),"kind":"test","version":1,
            "data":{"agent":id,"seq":seq}}}))
        .await;
    assert_eq!(
        response["type"], "agent.timeline.append.response",
        "{response}"
    );
    assert_eq!(response["payload"]["seq"], seq);
}

fn assert_tail(id: &str, items: &[Value]) {
    assert_eq!(items.len(), 18);
    assert!(
        items.last().unwrap()["data"]["seq"].as_u64().unwrap() >= 32,
        "the tail must include the rows committed before readers started"
    );
    for item in items {
        assert_eq!(item["type"], "plugin");
        assert_eq!(item["data"]["agent"], id);
    }
    for pair in items.windows(2) {
        assert_eq!(
            pair[1]["data"]["seq"].as_u64().unwrap(),
            pair[0]["data"]["seq"].as_u64().unwrap() + 1
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_cli_tails_succeed_while_same_and_other_agents_keep_writing() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    for id in AGENTS {
        let created = dispatcher
            .dispatch(json!({"type":"agent.create.request","requestId":id,
            "agentId":id,"config":{"provider":"pi","cwd":home.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        for seq in 1..=32 {
            append(&dispatcher, id, seq).await;
        }
    }
    let token = dispatcher
        .storage()
        .home
        .rotate_local_credential()
        .await
        .unwrap();
    let mut config = SessionServerConfig::default();
    config.transport.listen = "127.0.0.1:0".parse().unwrap();
    let server = SessionServer::bind(
        config,
        dispatcher.clone(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    assert_ne!(server.local_addr().port(), 6767);
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid":std::process::id(),
        "listen":format!("ws://{}/ws", server.local_addr())})
        .to_string(),
    )
    .unwrap();

    let barrier = Arc::new(Barrier::new(51));
    let mut reads = JoinSet::new();
    for n in 0..50 {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        let id = AGENTS[n % AGENTS.len()];
        // Exercise both the incident's plain output and the machine-readable contract.
        let as_json = n % 4 < 2;
        command
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .current_dir(home.path())
            .arg("--home")
            .arg(home.path())
            .args(["logs", id, "--tail", "18"])
            .kill_on_drop(true);
        if as_json {
            command.arg("--json");
        }
        let barrier = barrier.clone();
        reads.spawn(async move {
            barrier.wait().await;
            let started = Instant::now();
            let output = command.output().await.unwrap();
            assert!(
                output.status.success(),
                "exit {:?}: {}",
                output.status.code(),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                output.stderr.is_empty(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let items = if as_json {
                let data: Value = serde_json::from_slice(&output.stdout).unwrap();
                assert_eq!(data["agentId"], id);
                data["items"].as_array().unwrap().clone()
            } else {
                String::from_utf8(output.stdout)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect()
            };
            assert_tail(id, &items);
            started.elapsed()
        });
    }
    let (stop, mut stopped) = watch::channel(false);
    let writer = tokio::spawn(async move {
        barrier.wait().await;
        let mut seq = 33;
        loop {
            for id in AGENTS {
                append(&dispatcher, id, seq).await;
            }
            seq += 1;
            tokio::select! {
                _ = stopped.changed() => break,
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
        }
        seq - 33
    });
    let result = timeout(Duration::from_secs(10), async {
        let mut max = Duration::ZERO;
        while let Some(read) = reads.join_next().await {
            max = max.max(read.unwrap());
        }
        max
    })
    .await;
    stop.send(true).unwrap();
    let writes_per_agent = writer.await.unwrap();
    server.shutdown().await.unwrap();
    let max = result.expect("all 50 logs --tail 18 commands must finish within 10 seconds");
    assert!(writes_per_agent > 0, "writes must overlap the read load");
    eprintln!("50 CLI tails passed; max={max:?}; concurrent writes per agent={writes_per_agent}");
}
