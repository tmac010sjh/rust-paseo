//! Count descriptors in a dedicated test process, not the parallel test runner.
use super::*;
use paseo_daemon::provider_runs::ProviderLaunchConfig;
use std::{fs, os::unix::fs::PermissionsExt, path::Path};
use tokio::time::sleep;

fn fds(home: &Path) -> (usize, usize) {
    let timelines = home.join("timelines");
    let mut total = 0;
    let mut histories = 0;
    for fd in fs::read_dir("/proc/self/fd").unwrap().flatten() {
        total += 1;
        if fs::read_link(fd.path()).is_ok_and(|path| path.starts_with(&timelines)) {
            histories += 1;
        }
    }
    (total, histories)
}

async fn fixture() -> Fixture {
    let home = TempDir::new().unwrap();
    let pi = home.path().join("pi-peer");
    fs::write(&pi, include_bytes!("../fixtures/provider_peer.py")).unwrap();
    fs::set_permissions(&pi, fs::Permissions::from_mode(0o700)).unwrap();
    let providers = ProviderLaunchConfig {
        pi,
        env: [(
            "DAEMON_PEER_LOG".into(),
            home.path().join("peer.jsonl").display().to_string(),
        )]
        .into(),
        shutdown_timeout: Duration::from_millis(150),
        ..Default::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), providers)
        .await
        .unwrap();
    Fixture::bind(
        home,
        dispatcher,
        true,
        Default::default(),
        Default::default(),
        None,
    )
    .await
}

async fn rpc_channel(f: &Fixture, control: &mut Socket, id: &str) -> Channel {
    let mut channel = f.channel(control, id, false).await;
    // Legacy clients implicitly receive workspace checkout pushes. Negotiate
    // explicit ownership so each read below must be the matching RPC reply.
    let mut request = hello(Some(TOKEN));
    request["capabilities"] = json!({"owned_subscriptions":true});
    channel
        .send(&Frame::text(request.to_string()))
        .await
        .unwrap();
    let initial = recv(&mut channel).await;
    let status = &initial["message"]["payload"];
    assert_eq!(status["status"], "server_info");
    assert_eq!(status["features"]["ownedSubscriptions"], true);
    channel
}

async fn exercise(f: &Fixture, cwd: &Path, workspace: &Value, n: usize) -> String {
    let dispatch = &f.dispatcher;
    let agent = uuid::Uuid::new_v4().to_string();
    let created = dispatch
        .dispatch(json!({
            "type":"agent.create.request", "requestId":"create", "agentId":agent,
            "config":{"provider":"pi", "cwd":cwd}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");
    let cancel = n % 3 == 1;
    let text = if cancel { "hang" } else { "offline" };
    let sent = dispatch
        .dispatch(json!({
            "type":"send_agent_message_request", "requestId":"send", "agentId":agent,
            "messageId":"first", "text":text
        }))
        .await;
    assert_eq!(sent["payload"]["accepted"], true, "{sent}");
    if cancel {
        let created = dispatch
            .dispatch(json!({
                "type":"create_terminal_request", "requestId":"pty", "workspaceId":workspace,
                "cwd":cwd, "command":"/bin/cat"
            }))
            .await;
        let terminal = &created["payload"]["terminal"]["id"];
        assert!(terminal.is_string(), "{created}");
        let killed = dispatch
            .dispatch(
                json!({"type":"kill_terminal_request","requestId":"kill","terminalId":terminal}),
            )
            .await;
        assert_eq!(killed["payload"]["success"], true, "{killed}");
        let canceled = dispatch
            .dispatch(json!({"type":"cancel_agent_request","requestId":"cancel","agentId":agent}))
            .await;
        assert_eq!(canceled["payload"]["agent"]["status"], "idle", "{canceled}");
    } else {
        let result = dispatch
            .dispatch(json!({
                "type":"wait_for_finish_request", "requestId":"finish", "agentId":agent,
                "timeoutMs":5000
            }))
            .await;
        assert_eq!(result["payload"]["status"], "idle", "{result}");
    }
    agent
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_relay_fd_pressure() {
    const CHILD: &str = "PASEO_FD_PRESSURE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "fd_pressure::session_relay_fd_pressure",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let f = fixture().await;
    let mut control = f.socket().await;
    let cwd = TempDir::new().unwrap();
    let workspace = f
        .dispatcher
        .dispatch(json!({
            "type":"workspace.create.request", "requestId":"ws",
            "source":{"kind":"directory", "path":cwd.path()}
        }))
        .await;
    let workspace = &workspace["payload"]["workspace"]["id"];
    assert!(workspace.is_string());
    let baseline = fds(f.home.path());
    let mut peak = baseline.0;
    let mut agents = Vec::new();
    for n in 0..36 {
        if n == 33 {
            // In this single-test child only, leave 39 slots over baseline.
            // A leak of 33 histories plus relay sockets would now prevent
            // stdio pipe creation. A bounded cache still has ample headroom.
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: both calls use a valid local rlimit; never raise a limit.
            assert_eq!(
                unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
                0
            );
            limit.rlim_cur = limit.rlim_cur.min((baseline.0 + 39) as libc::rlim_t);
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        }
        let mut channel = rpc_channel(&f, &mut control, &format!("conn-{n}")).await;
        let (agent, ()) = tokio::join!(exercise(&f, cwd.path(), workspace, n), async {
            for _ in 0..4 {
                healthy_rpc(&mut channel).await;
            }
        });
        agents.push(agent);
        peak = peak.max(fds(f.home.path()).0);
    }
    // Check while the dispatcher, writers, and control socket are still live.
    let _ = timeout(Duration::from_secs(6), async {
        while fds(f.home.path()).1 != 0 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let settled = fds(f.home.path());
    eprintln!(
        "daemon FD (total, histories) baseline={baseline:?}, sampled peak={peak}, settled={settled:?}"
    );
    assert_eq!(settled.1, 0, "idle writers retained history files");
    // At round boundaries allow the 16 idle FD budget units and transient
    // relay/PTY cleanup, not one history descriptor for each new agent.
    assert!(settled.0 <= baseline.0 + 3 && peak <= baseline.0 + 24);
    let mut channel = rpc_channel(&f, &mut control, "reread").await;
    let page = call(
        &mut channel,
        json!({
            "type":"fetch_agent_timeline_request", "requestId":"read",
            "agentId":agents[0], "projection":"canonical"
        }),
    )
    .await;
    assert_eq!(page["payload"]["entries"][0]["seqStart"], 1, "{page}");
    f.server.shutdown().await.unwrap();
}
