#![cfg(target_os = "linux")]
//! Exercise real `send --prompt-file --no-wait --json` against a foreground service.
//! No installed CLI or external provider. Core PRD §6: diagnostics stay server-side.
use paseo_cli::{client::Client, target::DaemonTarget};
use paseo_daemon::{
    lifecycle::{
        service::{ForegroundConfig, run_foreground_with_ready},
        shutdown::{ShutdownCoordinator, ShutdownReason},
    },
    provider_runs::ProviderLaunchConfig,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::Output,
    time::{Duration, Instant},
};
use tokio::{process::Command, sync::oneshot, time::timeout};
use uuid::Uuid;

const CLI: &str = env!("CARGO_BIN_EXE_rust-paseo");
const LIMIT: Duration = Duration::from_secs(15);
const PROMPT: &str = "prompt-secret";

async fn cli(home: &Path, cwd: &Path, args: &[&str]) -> Output {
    timeout(
        LIMIT,
        Command::new(CLI)
            .env_clear()
            .env("HOME", home)
            .env("PATH", "/usr/bin:/bin")
            .current_dir(cwd)
            .arg("--home")
            .arg(home)
            .args(args)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("CLI deadline")
    .unwrap()
}

fn receipt(output: Output) -> Value {
    assert!(output.status.success() && output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

fn check_reaped(home: &Path, expected: usize) {
    let mut count = 0;
    let log = home.join("peer.jsonl");
    if log.exists() {
        for line in fs::read_to_string(log).unwrap().lines() {
            let row: Value = serde_json::from_str(line).unwrap();
            if matches!(row["kind"].as_str(), Some("spawn" | "descendant")) {
                count += 1;
                let pid = row["pid"].as_u64().unwrap();
                assert!(
                    !Path::new(&format!("/proc/{pid}")).exists(),
                    "unreaped peer"
                );
            }
        }
    }
    assert_eq!(count, expected);
}

fn category(fault: &str) -> &'static str {
    match fault {
        "spawn" | "interpreter" | "permission" => "spawn_failed",
        "handshake_exit" | "turn_exit" | "turn_clean_exit" | "clean_exit" | "signal" => "exited",
        "turn_killed" => "killed",
        "handshake_timeout" => "timeout",
        "handshake_rate" | "turn_rate" => "rate_limit",
        "handshake_network" | "turn_network" => "network",
        "handshake_reject" | "turn_reject" | "turn_reject_exit" | "protocol" => "protocol",
        _ => unreachable!(),
    }
}

// Only fixed labels may be printed on failure, even if a peer supplied the message.
fn startup_fields(message: &str) -> Option<(&'static str, &str)> {
    let (label, correlation) = message
        .strip_prefix("Provider startup failed [")?
        .strip_suffix(']')?
        .split_once("; correlation_id=")?;
    let safe_label = [
        "spawn_failed",
        "resource_exhausted",
        "exited",
        "killed",
        "terminated",
        "timeout",
        "protocol",
        "rate_limit",
        "network",
        "io",
        "stopped",
        "preparation",
    ]
    .into_iter()
    .find(|known| *known == label)
    .unwrap_or("unknown");
    Some((safe_label, correlation))
}

#[test]
fn startup_diagnostic_never_echoes_an_unknown_label() {
    let fields = startup_fields("Provider startup failed [private; correlation_id=123]").unwrap();
    assert_eq!(fields.0, "unknown");
    assert!(startup_fields("Provider startup failed [timeout; correlation_id=123").is_none());
    assert!(startup_fields("Provider startup failed [timeout; id=123]").is_none());
    assert!(startup_fields("unexpected [timeout; correlation_id=123]").is_none());
}

async fn exercise(
    home: &Path,
    cwd: &Path,
    client: &mut Client,
    provider: &str,
    fault: &str,
    supervised: bool,
) -> String {
    let id = Uuid::new_v4().to_string();
    let created = client
        .request(
            json!({"type":"agent.create.request", "agentId":id,
                   "config":{"provider":provider,"model":"fixture","cwd":cwd}}),
            LIMIT,
        )
        .await
        .unwrap();
    assert_eq!(created["agent"]["id"], id);
    let binary = home.join(format!("{provider}-peer"));
    fs::write(home.join("fault"), fault).unwrap();
    match fault {
        "spawn" => fs::rename(&binary, binary.with_extension("saved")).unwrap(),
        "interpreter" => {
            fs::rename(&binary, binary.with_extension("saved")).unwrap();
            fs::write(
                &binary,
                format!("#!{}/missing-interpreter\n", home.display()),
            )
            .unwrap();
            fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        }
        "permission" => fs::set_permissions(&binary, fs::Permissions::from_mode(0o600)).unwrap(),
        _ => {}
    }
    let args = [
        "send",
        &id,
        "--prompt-file",
        "prompt.txt",
        "--no-wait",
        "--json",
    ];
    let launch = if supervised { "guardian" } else { "direct" };
    let started = Instant::now();
    let output = cli(home, cwd, &args).await;
    let elapsed = started.elapsed();
    assert_eq!(output.status.code(), Some(1), "{provider}/{fault}");
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    let message = error["error"]["message"].as_str().unwrap();
    assert!(error == json!({"error":{"code":"DAEMON_REQUEST_FAILED","message":message}}));
    let category = category(fault);
    let (actual, correlation) = startup_fields(message).unwrap_or_else(|| {
        panic!("invalid startup format for {launch}/{provider}/{fault} after {elapsed:?}")
    });
    assert_eq!(
        actual, category,
        "{launch}/{provider}/{fault} after {elapsed:?}"
    );
    assert!(
        Uuid::parse_str(correlation).is_ok(),
        "invalid correlation for {launch}/{provider}/{fault} after {elapsed:?}"
    );
    let failed_peers = if category == "spawn_failed" { 0 } else { 2 };
    check_reaped(home, failed_peers);
    let inspected = client
        .request(json!({"type":"fetch_agent_request","agentId":id}), LIMIT)
        .await
        .unwrap();
    assert_eq!(inspected["agent"]["status"], "error");
    assert!(inspected["agent"]["lastError"] == message);
    let history = receipt(
        cli(
            home,
            cwd,
            &["logs", &id, "--filter", "user", "--tail", "1", "--json"],
        )
        .await,
    );
    let key = history["items"][0]["messageId"].as_str().unwrap();
    if matches!(fault, "spawn" | "interpreter") {
        fs::rename(binary.with_extension("saved"), &binary).unwrap();
    }
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(home.join("fault"), "").unwrap();
    // A retry of an admitted request must not execute again, even after repair.
    let replay = client
        .request(
            json!({"type":"send_agent_message_request","agentId":id,
                   "messageId":key,"text":PROMPT}),
            LIMIT,
        )
        .await
        .unwrap();
    assert_eq!(replay["accepted"], true);
    assert!(
        replay["guidance"]
            .as_str()
            .unwrap()
            .contains("execution outcome")
    );
    check_reaped(home, failed_peers);
    // A fresh logical send of identical text gets a new ID and must execute once.
    let sent = receipt(cli(home, cwd, &args).await);
    assert_eq!(sent["status"], "sent");
    assert_eq!(sent["agentId"], id);
    let wait = client
        .request(
            json!({"type":"wait_for_finish_request","agentId":id,"timeoutMs":8000}),
            LIMIT,
        )
        .await
        .unwrap();
    assert_eq!(wait["status"], "idle");
    correlation.to_owned()
}

async fn scenario(provider: &str, fault: &str, supervised: bool) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let home = home.path();
    let cwd = cwd.path();
    let base = include_str!("../../paseo-daemon/tests/fixtures/provider_peer.py");
    let branch = "\n    if provider == \"pi\":\n";
    assert_eq!(base.matches(branch).count(), 1);
    let peer = base
        .replace(
            "turn = None",
            concat!(include_str!("fixtures/startup_fault.py"), "\nturn = None"),
        )
        .replace(
            branch,
            &format!("\n    if reject_request(kind, message):\n        continue{branch}"),
        );
    let binary = home.join(format!("{provider}-peer"));
    fs::write(&binary, peer).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(cwd.join("prompt.txt"), PROMPT).unwrap();
    let config = ForegroundConfig {
        home: home.into(),
        listen: "127.0.0.1:0".parse().unwrap(),
        mcp_listen: None,
        unix_socket: None,
        creations: Default::default(),
        providers: ProviderLaunchConfig {
            pi: home.join("pi-peer"),
            claude: home.join("claude-peer"),
            codex: home.join("codex-peer"),
            antigravity: home.join("agy-peer"),
            supervisor_binary: supervised.then(|| CLI.into()),
            max_processes: 1,
            startup_timeout: Duration::from_secs(2),
            shutdown_timeout: Duration::from_millis(150),
            env: [
                (
                    "DAEMON_PEER_LOG".into(),
                    home.join("peer.jsonl").to_string_lossy().into_owned(),
                ),
                (
                    "STARTUP_FAULT_FILE".into(),
                    home.join("fault").to_string_lossy().into_owned(),
                ),
            ]
            .into(),
            ..Default::default()
        },
    };
    let shutdown = ShutdownCoordinator::default();
    let (ready, listening) = oneshot::channel();
    let task = tokio::spawn(run_foreground_with_ready(
        config,
        shutdown.clone(),
        move |info| {
            let address: std::net::SocketAddr = info.listen.as_deref().unwrap().parse().unwrap();
            assert!(address.ip().is_loopback() && !matches!(address.port(), 0 | 6767));
            let _ = ready.send(());
            Ok(())
        },
    ));
    timeout(LIMIT, listening).await.unwrap().unwrap();
    let mut client = Client::connect(&DaemonTarget::Local { home: home.into() }, home)
        .await
        .unwrap();
    let correlation = exercise(home, cwd, &mut client, provider, fault, supervised).await;
    drop(client);
    shutdown.request(ShutdownReason::Rpc);
    timeout(LIMIT, task).await.unwrap().unwrap().unwrap();
    check_reaped(
        home,
        if category(fault) == "spawn_failed" {
            1
        } else {
            3
        },
    );
    let text = fs::read_to_string(home.join("daemon.log")).unwrap();
    for secret in [
        PROMPT,
        "credential-secret",
        "secret-path",
        "bare-secret",
        "not-json",
        home.to_str().unwrap(),
        cwd.to_str().unwrap(),
    ] {
        assert!(!text.contains(secret), "private data in daemon log");
    }
    let mut failures = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["event"] == "provider_startup_failed");
    let row = failures.next().unwrap();
    assert!(failures.next().is_none());
    assert_eq!(row["correlation_id"], correlation);
    assert_eq!(row["provider"], provider);
    assert_eq!(row["category"], category(fault));
    for field in [
        "request_id",
        "agent_id",
        "message_id",
        "requestId",
        "agentId",
        "messageId",
    ] {
        assert!(row.get(field).is_none(), "client identifier in startup log");
    }
    if category(fault) == "spawn_failed" {
        assert_eq!(row["stage"], "spawn");
        // The guardian's own failure status is not a provider exit code.
        assert!(row["exit_code"].is_null());
        let expected = if fault == "permission" {
            "PermissionDenied (os error Some(13))"
        } else {
            "NotFound (os error Some(2))"
        };
        assert_eq!(row["cause"], expected);
    } else {
        assert_eq!(
            row["stage"],
            if fault.starts_with("turn_") {
                "first_turn"
            } else {
                "handshake"
            }
        );
        let stderr = row["stderr"].as_str().unwrap();
        assert!(stderr.len() <= 2048 && stderr.contains("permission denied"));
        match fault {
            "turn_killed" => assert_eq!(row["exit_code"], 128 + libc::SIGKILL),
            "clean_exit" | "turn_clean_exit" => assert_eq!(row["exit_code"], 0),
            "signal" => assert_eq!(row["exit_code"], 128 + libc::SIGUSR1),
            "handshake_exit" | "turn_exit" => assert_eq!(row["exit_code"], 23),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_send_startup_diagnostics_survive_guardian_and_direct_launch() {
    for supervised in [false, true] {
        for provider in ["pi", "claude", "codex"] {
            for fault in [
                "spawn",
                "permission",
                "handshake_exit",
                "handshake_timeout",
                "turn_exit",
                "turn_reject",
            ] {
                scenario(provider, fault, supervised).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_distinguishes_upstream_refusals_before_admission() {
    for provider in ["pi", "claude", "codex"] {
        for fault in [
            "handshake_rate",
            "turn_rate",
            "handshake_network",
            "turn_network",
        ] {
            scenario(provider, fault, true).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executable_with_missing_interpreter_preserves_spawn_errno() {
    for provider in ["pi", "codex"] {
        for supervised in [false, true] {
            scenario(provider, "interpreter", supervised).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_rejection_or_unexpected_exit_does_not_replay_or_leak() {
    for provider in ["pi", "claude", "codex"] {
        for fault in [
            "handshake_reject",
            "protocol",
            "signal",
            "clean_exit",
            "turn_clean_exit",
            "turn_killed",
        ] {
            scenario(provider, fault, false).await;
        }
    }
    // EOF just after Claude's error result must not erase the prior rejection.
    scenario("claude", "turn_reject_exit", false).await;
}
