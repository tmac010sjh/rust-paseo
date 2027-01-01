//! Real CLI subprocesses against the public daemon library and offline provider peers.
//! Every home, credential and listener belongs to this test; never use the host daemon.
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    provider_runs::ProviderLaunchConfig,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output},
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;

#[path = "support/cli_binary.rs"]
mod cli_binary;

#[cfg(target_os = "linux")]
#[path = "../../../tests/fixtures/provider_nofile.rs"]
mod nofile;
#[path = "support/pi_upstream_error.rs"]
mod pi_upstream_error;
#[path = "support/pr_checkout.rs"]
mod pr_checkout;
#[path = "support/provider_startup.rs"]
mod provider_startup;

struct Fixture {
    home: TempDir,
    cwd: TempDir,
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
    endpoint: String,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_pi_peer(include_bytes!(
            "../../paseo-daemon/tests/fixtures/provider_peer.py"
        ))
        .await
    }
    async fn with_pi_peer(pi_peer: &[u8]) -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        for name in ["pi", "claude", "codex"] {
            let path = home.path().join(format!("{name}-peer"));
            std::fs::write(
                &path,
                if name == "pi" {
                    pi_peer
                } else {
                    include_bytes!("../../paseo-daemon/tests/fixtures/provider_peer.py")
                },
            )
            .unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let config = ProviderLaunchConfig {
            pi: home.path().join("pi-peer"),
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.path()
                    .join("peer.jsonl")
                    .to_string_lossy()
                    .into_owned(),
            )]
            .into(),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_millis(150),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        let token = dispatcher
            .storage()
            .home
            .rotate_local_credential()
            .await
            .unwrap();
        let mut config = SessionServerConfig::default();
        config.transport.listen = "127.0.0.1:0".parse().unwrap();
        config.transport.unix_socket = Some(home.path().join("session.sock"));
        let server = SessionServer::bind(
            config,
            dispatcher.clone(),
            LocalCredential::from_token(&token).unwrap(),
        )
        .await
        .unwrap();
        assert_ne!(server.local_addr().port(), 6767);
        let endpoint = format!("ws://{}/ws", server.local_addr());
        std::fs::write(home.path().join("paseo.pid"), json!({"pid":std::process::id(),"listen":endpoint,"unixSocket":home.path().join("session.sock")}).to_string()).unwrap();
        Self {
            home,
            cwd,
            dispatcher,
            server,
            endpoint,
        }
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut command = cli_binary::command();
        command
            .env_clear()
            .env("HOME", self.home.path())
            .env("PATH", "/usr/bin:/bin")
            .current_dir(self.cwd.path())
            .arg("--home")
            .arg(self.home.path())
            .args(args);
        command
    }
    fn invoke(&self, args: &[&str]) -> Value {
        success(self.command(args).output().unwrap())
    }
    async fn idle(&self, id: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let response = self.dispatcher.dispatch(json!({"type":"wait_for_finish_request","requestId":"test-wait","agentId":id,"timeoutMs":1000})).await;
                if response["payload"]["status"] == "idle" { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
    }
}
fn success(output: Output) -> Value {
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
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("invalid JSON: {}", String::from_utf8_lossy(&output.stdout)))
}
fn failure(output: Output, code: &str) -> Value {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["error"]["code"], code, "{error}");
    error
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_prompt_file_over_16k_preserves_complete_utf8_message() {
    let f = Fixture::new().await;
    let created = f.invoke(&["run", "seed", "--provider", "pi", "--no-wait", "--json"]);
    let id = created["agentId"].as_str().unwrap();
    f.idle(id).await;
    let path = f.cwd.path().join("large-prompt.txt");
    // Include multibyte text and whitespace; neither truncation nor splitting
    // into separate turns is an acceptable workaround for the old byte cap.
    let prompt = format!("{}\n第二轮 $(no shell)\n", "x".repeat(16 * 1024 + 1));
    std::fs::write(&path, &prompt).unwrap();
    let sent = f.invoke(&[
        "send",
        id,
        "--prompt-file",
        path.to_str().unwrap(),
        "--no-wait",
        "--json",
    ]);
    assert_eq!(sent["status"], "sent");
    f.idle(id).await;
    let history = f.invoke(&["logs", id, "--filter", "user", "--json"]);
    assert_eq!(history["items"].as_array().unwrap().len(), 2);
    assert_eq!(history["items"][1]["text"], prompt);
    let peer = std::fs::read_to_string(f.home.path().join("peer.jsonl")).unwrap();
    let turns: Vec<Value> = peer
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["kind"] == "prompt")
        .collect();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[1]["text"], prompt);
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn supervisor_loop_over_unix_and_ws_with_real_provider_processes() {
    let f = Fixture::new().await;
    for provider in ["pi", "claude", "codex"] {
        let created = f.invoke(&[
            "run",
            "offline echo",
            "--provider",
            provider,
            "--model",
            "fixture",
            "--title",
            "supervisor",
            "--label",
            "suite=cli",
            "--no-wait",
            "--json",
        ]);
        let id = created["agentId"].as_str().unwrap();
        assert_eq!(created["provider"], provider);
        assert_eq!(created["title"], "supervisor");
        f.idle(id).await;
        let prefix = &id[..7];
        let inspected = f.invoke(&["agent", "inspect", prefix, "--json"]);
        assert_eq!(inspected["Id"], id);
        assert_eq!(inspected["Status"], "idle");
        assert_eq!(inspected["Archived"], false);
        let prompt = f.cwd.path().join("prompt.txt");
        std::fs::write(&prompt, "第二轮\n$(no shell)\n").unwrap();
        let sent = f.invoke(&[
            "send",
            prefix,
            "--prompt-file",
            prompt.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(sent["agentId"], id);
        assert_eq!(sent["status"], "completed");
        let logs = f.invoke(&["logs", prefix, "--tail", "2", "--json"]);
        assert_eq!(logs["agentId"], id);
        assert_eq!(logs["items"].as_array().unwrap().len(), 2);
        assert_eq!(logs["items"][1]["text"], "第二轮\n$(no shell)\n");
        let filtered = f.invoke(&["logs", id, "--tail", "1", "--filter", "user", "--json"]);
        assert_eq!(filtered["items"].as_array().unwrap().len(), 1);
        assert_eq!(filtered["items"][0]["type"], "user_message");
        let delivered = &filtered["items"][0];
        let message_id = delivered["messageId"].as_str().unwrap();
        assert_eq!(
            uuid::Uuid::parse_str(message_id).unwrap().get_version_num(),
            4
        );
        assert_eq!(delivered["clientMessageId"], message_id);
        // Identical user text is a new logical send; request or content derived
        // IDs must not silently deduplicate it on a daemon with durable receipts.
        let quiet = f
            .command(&["send", prefix, "第二轮\n$(no shell)\n", "--quiet"])
            .output()
            .unwrap();
        assert!(quiet.status.success() && quiet.stderr.is_empty());
        assert_eq!(String::from_utf8(quiet.stdout).unwrap().trim(), id);
        let last_two = f.invoke(&["logs", id, "--tail", "2", "--filter", "user", "--json"]);
        assert_eq!(last_two["items"].as_array().unwrap().len(), 2);
        assert_ne!(
            last_two["items"][0]["messageId"],
            last_two["items"][1]["messageId"]
        );
        assert_eq!(last_two["items"][0]["text"], last_two["items"][1]["text"]);
        assert_eq!(
            f.invoke(&["logs", id, "--tail", "0", "--json"])["items"],
            json!([])
        );
        let receipt = f.invoke(&["send", id, "hang", "--no-wait", "--json"]);
        assert_eq!(receipt["status"], "sent");
        assert_eq!(
            f.invoke(&["stop", prefix, "--json"])["agentIds"],
            json!([id])
        );
        assert_eq!(
            f.invoke(&["archive", prefix, "--json"])["status"],
            "archived"
        );
        assert_eq!(f.invoke(&["inspect", id, "--json"])["Archived"], true);
    }
    let rows = f.invoke(&["ls", "--all", "--global", "--label", "suite=cli", "--json"]);
    assert_eq!(rows.as_array().unwrap().len(), 3);
    let quiet = f
        .command(&["ls", "--all", "--global", "--quiet"])
        .output()
        .unwrap();
    assert!(quiet.status.success());
    let actual = String::from_utf8(quiet.stdout).unwrap();
    let ids: Vec<_> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let id = row["id"].as_str().unwrap();
            assert!(id.len() > 7);
            assert_eq!(row["shortId"], &id[..7]);
            &id[..7]
        })
        .collect();
    assert_eq!(actual.lines().collect::<Vec<_>>(), ids);
    let nested = f
        .command(&["agent", "ls", "--all", "-q", "--json"])
        .output()
        .unwrap();
    assert!(nested.status.success() && nested.stderr.is_empty());
    assert_eq!(nested.stdout, actual.as_bytes());
    assert_eq!(f.invoke(&["ls", "--json"]), json!([]));
    // Explicit WS uses a password only when supplied. A local credential is sent
    // only after the selected home publishes this very endpoint.
    std::fs::write(
        f.home.path().join("paseo.pid"),
        json!({"pid":std::process::id(),"listen":f.endpoint}).to_string(),
    )
    .unwrap();
    let ws = cli_binary::command()
        .env_clear()
        .env("HOME", f.home.path())
        .env("PASEO_HOME", f.home.path())
        .args(["--host", &f.endpoint, "ls", "--all", "--json"])
        .output()
        .unwrap();
    assert_eq!(success(ws).as_array().unwrap().len(), 3);
    assert_eq!(
        f.invoke(&["status", "--json"])["connectedDaemon"],
        "reachable"
    );
    f.server.shutdown().await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_run_reports_emfile_without_masking_it_as_a_timeout() {
    if let Some(output) = nofile::reexec("cli_run_reports_emfile_without_masking_it_as_a_timeout") {
        let records: Vec<Value> = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        let cli_id = records
            .iter()
            .find_map(|row| row["cli_emfile_correlation_id"].as_str())
            .expect("CLI must expose its correlation ID");
        assert!(
            records
                .iter()
                .any(|row| row["event"] == "provider_startup_failed"
                    && row["correlation_id"] == cli_id
                    && row["category"] == "resource_exhausted"
                    && row["stage"] == "spawn"
                    && row["cause"]
                        .as_str()
                        .is_some_and(|cause| cause.contains("Some(24)"))),
            "CLI and daemon journal must correlate the real spawn EMFILE: {records:?}"
        );
        return;
    }

    let low = nofile::Limit::lower(128);

    let fixture = Fixture::new().await;
    // Leave enough room for the client socket and request setup, but too few
    // descriptors for Provider's stdio pipes. This is private to this re-execed
    // integration-test process, never the shared test runner or host daemon.
    let held = low.leave_free(9);

    let started = Instant::now();
    let output = fixture
        .command(&[
            "run",
            "trigger a local descriptor exhaustion regression",
            "--provider",
            "pi",
            "--model",
            "offline-fixture",
            "--no-wait",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "CLI unexpectedly accepted the run"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "EMFILE must return before startup timeout"
    );
    let error: Value = serde_json::from_slice(&output.stderr).unwrap_or_else(|_| {
        panic!(
            "CLI error was not JSON: {}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    let message = error["error"]["message"].as_str().unwrap();
    assert!(message.contains("resource_exhausted"), "{message}");
    assert!(
        message.contains("local file descriptor limit exhausted"),
        "{message}"
    );
    assert!(
        !message.contains("timeout"),
        "EMFILE was masked as timeout: {message}"
    );
    let correlation_id = message
        .split("correlation_id=")
        .nth(1)
        .unwrap()
        .split(']')
        .next()
        .unwrap();
    assert_eq!(
        uuid::Uuid::parse_str(correlation_id)
            .unwrap()
            .get_version_num(),
        4
    );
    eprintln!("{}", json!({"cli_emfile_correlation_id":correlation_id}));
    drop(held);
    fixture.server.shutdown().await.unwrap();
    drop(low);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_forwards_unblocked_daemon_capabilities_end_to_end() {
    let f = Fixture::new().await;
    let repo = f.cwd.path().join("repo-with-worktree");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "CLI test")
            .env("GIT_AUTHOR_EMAIL", "cli-test@example.invalid")
            .env("GIT_COMMITTER_NAME", "CLI test")
            .env("GIT_COMMITTER_EMAIL", "cli-test@example.invalid")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-b", "main"]);
    std::fs::write(repo.join("README.md"), "isolated\n").unwrap();
    git(&["add", "README.md"]);
    git(&["commit", "-m", "initial"]);

    let image = f.cwd.path().join("tiny.png");
    std::fs::write(
        &image,
        base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
        )
        .unwrap(),
    )
    .unwrap();
    let worktree = success(
        f.command(&[
            "run",
            "image-backed worktree prompt",
            "--provider",
            "claude",
            "--mode",
            "acceptEdits",
            "--env",
            "CLI_TEST=per-agent-value",
            "--image",
            image.to_str().unwrap(),
            "--new-workspace",
            "worktree",
            "--worktree-mode",
            "branch-off",
            "--worktree-slug",
            "cli-e2e",
            "--new-branch",
            "feature/cli-e2e",
            "--cwd",
            repo.to_str().unwrap(),
            "--wait-timeout",
            "5s",
            "--json",
        ])
        .output()
        .unwrap(),
    );
    assert_eq!(worktree["status"], "completed");
    let id = worktree["agentId"].as_str().unwrap();
    let record = f.dispatcher.storage().agents.get(id).unwrap();
    assert_eq!(record.extra["env"]["CLI_TEST"], "per-agent-value");
    assert_eq!(record.extra["modeId"], "acceptEdits");
    let inspected = f.invoke(&["inspect", id, "--json"]);
    assert_eq!(inspected["Mode"], "acceptEdits");
    let workspace = f
        .invoke(&["workspace", "ls", "--json"])
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["workspaceId"] == record.workspace_id.as_deref().unwrap())
        .cloned()
        .unwrap();
    assert_eq!(workspace["isolation"], "worktree");
    assert!(
        Path::new(workspace["cwd"].as_str().unwrap())
            .join("README.md")
            .exists()
    );
    let timeline = f.invoke(&["logs", id, "--tail", "10", "--json"]);
    let initial = timeline["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "user_message")
        .unwrap();
    assert_eq!(initial["text"], "image-backed worktree prompt");
    let attached = initial["images"][0]["path"].as_str().unwrap();
    assert!(Path::new(attached).is_file());

    git(&["branch", "cli-existing"]);
    let checkout = f.invoke(&[
        "run",
        "existing branch prompt",
        "--provider",
        "pi",
        "--new-workspace",
        "worktree",
        "--worktree-mode",
        "checkout-branch",
        "--branch",
        "cli-existing",
        "--cwd",
        repo.to_str().unwrap(),
        "--wait-timeout",
        "5s",
        "--json",
    ]);
    assert_eq!(checkout["status"], "completed");
    let checkout_cwd = checkout["cwd"].as_str().unwrap();
    assert_ne!(Path::new(checkout_cwd), repo);
    assert!(Path::new(checkout_cwd).join("README.md").exists());
    let branch = Command::new("git")
        .current_dir(checkout_cwd)
        .args(["branch", "--show-current"])
        .output()
        .unwrap();
    assert!(branch.status.success());
    assert_eq!(
        String::from_utf8(branch.stdout).unwrap().trim(),
        "cli-existing"
    );

    let imported = success(
        f.command(&[
            "import",
            "claude-native-cli-import",
            "--provider",
            "claude",
            "--cwd",
            repo.to_str().unwrap(),
            "--label",
            "origin=cli-e2e",
            "--json",
        ])
        .output()
        .unwrap(),
    );
    assert_eq!(imported["status"], "created");
    assert_eq!(imported["provider"], "claude");

    let added = f.invoke(&[
        "host",
        "add",
        "ws://remote.example.com:8443/ws",
        "--label",
        "CLI test host",
        "--meta",
        "region=staging",
        "--json",
    ]);
    let host_id = added["registrationId"].as_str().unwrap();
    assert_eq!(added["metadata"]["region"], "staging");
    assert_eq!(
        f.invoke(&["host", "ls", "--json"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let updated = f.invoke(&[
        "host",
        "update",
        host_id,
        "--label",
        "Updated host",
        "--meta",
        "region=production",
        "--json",
    ]);
    assert_eq!(updated["label"], "Updated host");
    assert_eq!(updated["metadata"]["region"], "production");
    assert_eq!(
        f.invoke(&["host", "disable", host_id, "--json"])["enabled"],
        false
    );
    assert_eq!(
        f.invoke(&["host", "inspect", host_id, "--json"])["status"],
        "disabled"
    );
    f.invoke(&["host", "rm", host_id, "--json"]);
    assert_eq!(f.invoke(&["host", "ls", "--json"]), json!([]));

    let status = f.invoke(&["daemon", "status", "--json"]);
    assert_eq!(status["connectedDaemon"], "reachable");
    assert!(status["providers"].as_array().is_some());
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_create_uses_local_cwd_and_rename_preserves_identity() {
    let f = Fixture::new().await;
    let identity = f.home.path().join("cli-client-id");
    assert!(!identity.exists());
    let empty = f.command(&["project", "ls"]).output().unwrap();
    assert!(empty.status.success() && empty.stderr.is_empty() && empty.stdout.is_empty());
    let id = std::fs::read_to_string(&identity).unwrap();
    assert!(id.starts_with("cid_") && id.len() == 36);
    let meta = std::fs::metadata(&identity).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    for command in [
        &["project", "ls", "--json"][..],
        &["workspace", "ls", "--json"],
        &["ls", "--json"],
    ] {
        assert_eq!(f.invoke(command), json!([]));
        assert_eq!(std::fs::read_to_string(&identity).unwrap(), id);
        use std::os::unix::fs::MetadataExt;
        assert_eq!(std::fs::metadata(&identity).unwrap().ino(), meta.ino());
    }
    let created = f.invoke(&["project", "create", "--json"]);
    let id = created["projectId"].as_str().unwrap();
    assert_eq!(created["path"], json!(f.cwd.path().canonicalize().unwrap()));
    assert_eq!(f.invoke(&["project", "create", ".", "--json"]), created);
    let renamed = f.invoke(&["project", "rename", id, "  新名称  ", "--json"]);
    assert_eq!(renamed, json!({"projectId":id,"name":"新名称"}));
    let mut named = created.clone();
    named["name"] = json!("新名称");
    assert_eq!(f.invoke(&["project", "ls", "--json"]), json!([named]));
    assert_eq!(f.invoke(&["project", "create", "--json"]), named);
    failure(
        f.command(&["project", "rename", "missing", "bad", "--json"])
            .output()
            .unwrap(),
        "PROJECT_RENAME_FAILED",
    );
    assert_eq!(
        f.invoke(&["project", "rename", id, "--reset", "--json"]),
        json!({"projectId":id,"name":null})
    );
    assert_eq!(f.invoke(&["project", "ls", "--json"]), json!([created]));
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waits_directories_and_explicit_backend_errors() {
    let f = Fixture::new().await;
    let created = f.invoke(&[
        "run",
        "offline wait",
        "--provider",
        "pi",
        "--wait-timeout",
        "5s",
        "--json",
    ]);
    assert_eq!(created["status"], "completed");
    let workspaces = f.invoke(&["workspace", "ls", "--json"]);
    assert_eq!(workspaces.as_array().unwrap().len(), 1);
    let ws = workspaces[0]["workspaceId"].as_str().unwrap();
    let projects = f.invoke(&["project", "ls", "--json"]);
    assert_eq!(projects.as_array().unwrap().len(), 1);
    let project = projects[0]["projectId"].as_str().unwrap();
    let reused = f.invoke(&[
        "run",
        "same workspace",
        "--workspace",
        ws,
        "--provider",
        "claude",
        "--wait-timeout",
        "5s",
        "--json",
    ]);
    assert_eq!(reused["status"], "completed");
    assert_eq!(
        f.invoke(&["workspace", "ls", "--json"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        f.invoke(&["workspace", "archive", ws, "--json"])["workspaceId"],
        ws
    );
    assert_eq!(
        f.invoke(&["project", "delete", project, "--json"])["projectId"],
        project
    );
    assert_eq!(f.invoke(&["project", "ls", "--json"]), json!([]));
    let imported = f.invoke(&["import", "offline-native", "--provider", "pi", "--json"]);
    assert_eq!(imported["status"], "created");
    assert_eq!(imported["provider"], "pi");
    assert_eq!(f.invoke(&["host", "ls", "--json"]), json!([]));
    failure(
        f.command(&["inspect", "missing", "--json"])
            .output()
            .unwrap(),
        "AGENT_NOT_FOUND",
    );
    f.server.shutdown().await.unwrap();
}

fn lifecycle_command(home: &Path, args: &[&str]) -> Command {
    let mut command = cli_binary::command();
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .arg("--home")
        .arg(home)
        .args(args);
    command
}
fn lifecycle(home: &Path, args: &[&str]) -> Output {
    lifecycle_command(home, args).output().unwrap()
}
struct Cleanup<'a>(&'a Path);
impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let _ = lifecycle(
            self.0,
            &["daemon", "stop", "--force", "--timeout", "1", "--json"],
        );
    }
}
#[test]
fn single_binary_lifecycle_restart_and_foreign_process_protection() {
    let home = tempfile::tempdir().unwrap();
    let _cleanup = Cleanup(home.path());
    assert_eq!(
        success(lifecycle(home.path(), &["daemon", "status", "--json"]))["localDaemon"],
        "stopped"
    );
    let first = success(lifecycle(
        home.path(),
        &["daemon", "start", "--timeout", "10", "--json"],
    ));
    assert_eq!(first["action"], "started");
    assert_eq!(
        success(lifecycle(home.path(), &["daemon", "start", "--json"]))["action"],
        "already_running"
    );
    let status = success(lifecycle(home.path(), &["status", "--json"]));
    assert_eq!(status["pid"], first["pid"]);
    assert_eq!(status["connectedDaemon"], "reachable");
    assert!(
        status["listen"]
            .as_str()
            .unwrap()
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .ip()
            .is_loopback()
    );
    assert_eq!(
        success(lifecycle(home.path(), &["ls", "--json"])),
        json!([])
    );
    assert_eq!(
        success(lifecycle(home.path(), &["daemon", "stop", "--json"]))["action"],
        "stopped"
    );
    assert_eq!(
        success(lifecycle(home.path(), &["daemon", "stop", "--json"]))["action"],
        "not_running"
    );
    let second = success(lifecycle(
        home.path(),
        &["daemon", "start", "--timeout", "10", "--json"],
    ));
    assert_ne!(first["pid"], second["pid"]);
    assert_eq!(
        success(lifecycle(home.path(), &["daemon", "stop", "--json"]))["action"],
        "stopped"
    );
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid":std::process::id(),"listen":"127.0.0.1:0"}).to_string(),
    )
    .unwrap();
    failure(
        lifecycle(home.path(), &["daemon", "stop", "--force", "--json"]),
        "DAEMON_FOREIGN_INSTANCE",
    );
    assert!(Path::new(&format!("/proc/{}", std::process::id())).exists());
    // Stale, foreign instance files are preserved on start too.
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid":u32::MAX,"listen":"127.0.0.1:0"}).to_string(),
    )
    .unwrap();
    let started = Instant::now();
    failure(
        lifecycle(
            home.path(),
            &["daemon", "start", "--timeout", "2", "--json"],
        ),
        "DAEMON_START_FAILED",
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(home.path().join("paseo.pid").exists());
}

#[test]
fn single_binary_supervisor_roundtrip_and_persistence() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let _cleanup = Cleanup(home.path());
    let bin = home.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    // The daemon discovers providers through its real inherited PATH, with no
    // test hooks in the shipped binary and no installed provider credentials.
    let peer = bin.join("pi");
    std::fs::write(
        &peer,
        include_bytes!("../../paseo-daemon/tests/fixtures/provider_peer.py"),
    )
    .unwrap();
    std::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700)).unwrap();
    let invoke = |args: &[&str]| {
        success(
            lifecycle_command(home.path(), args)
                .current_dir(cwd.path())
                .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
                .env("DAEMON_PEER_LOG", home.path().join("peer.jsonl"))
                .output()
                .unwrap(),
        )
    };
    invoke(&["daemon", "start", "--timeout", "10", "--json"]);
    let created = invoke(&[
        "run",
        "supervisor task",
        "--provider",
        "pi",
        "--model",
        "xc/gpt-6.1-sol",
        "--thinking",
        "max",
        "--title",
        "isolated supervisor",
        "--cwd",
        cwd.path().to_str().unwrap(),
        "--no-wait",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    let limit = Instant::now() + Duration::from_secs(10);
    loop {
        let inspected = invoke(&["inspect", id, "--json"]);
        if inspected["Status"] == "idle" {
            break;
        }
        assert!(Instant::now() < limit, "offline turn never settled");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(invoke(&["ls", "--all", "--global", "--json"])[0]["id"], id);
    assert_eq!(
        invoke(&["send", id, "another turn", "--json"])["status"],
        "completed"
    );
    let before = invoke(&["logs", id, "--json", "--tail", "200"]);
    assert!(
        before["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["text"] == "another turn")
    );
    invoke(&["daemon", "stop", "--json"]);
    invoke(&["daemon", "start", "--timeout", "10", "--json"]);
    assert_eq!(invoke(&["logs", id, "--json", "--tail", "200"]), before);
    assert_eq!(
        invoke(&["inspect", id, "--json"])["Name"],
        "isolated supervisor"
    );
    assert_eq!(invoke(&["stop", id, "--json"])["agentIds"], json!([id]));
    assert_eq!(invoke(&["archive", id, "--json"])["status"], "archived");
    let workspaces = invoke(&["workspace", "ls", "--json"]);
    let projects = invoke(&["project", "ls", "--json"]);
    invoke(&[
        "workspace",
        "archive",
        workspaces[0]["workspaceId"].as_str().unwrap(),
        "--json",
    ]);
    invoke(&[
        "project",
        "delete",
        projects[0]["projectId"].as_str().unwrap(),
        "--json",
    ]);
    invoke(&["daemon", "stop", "--json"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follow_subscribes_then_snapshots_and_emits_only_new_items() {
    use std::io::{BufRead, BufReader, Read};
    use std::process::Stdio;
    let f = Fixture::new().await;
    let created = f.invoke(&[
        "run",
        "history",
        "--provider",
        "pi",
        "--wait-timeout",
        "5s",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    let mut follower = f
        .command(&["logs", id, "--tail", "0", "--follow", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = follower.stderr.take().unwrap();
    let (ready, receiver) = std::sync::mpsc::channel();
    let diagnostics = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        ready.send(first).unwrap();
        let mut rest = String::new();
        reader.read_to_string(&mut rest).unwrap();
        rest
    });
    let ready = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(ready.starts_with("--- Following"));
    for n in 0..3 {
        let result = f.dispatcher.dispatch(json!({"type":"agent.timeline.append.request","requestId":format!("append-{n}"),"agentId":id,"item":{"type":"plugin","id":format!("item-{n}"),"kind":"test","version":1,"data":{"n":n}}})).await;
        assert_eq!(result["type"], "agent.timeline.append.response");
    }
    let stdout = follower.stdout.take().unwrap();
    let (output, received) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            output.send(line.unwrap()).unwrap();
        }
    });
    let mut lines = Vec::new();
    for _ in 0..3 {
        lines.push(received.recv_timeout(Duration::from_secs(5)).unwrap());
    }
    unsafe {
        libc::kill(follower.id() as i32, libc::SIGINT);
    }
    assert!(follower.wait().unwrap().success());
    reader.join().unwrap();
    assert!(diagnostics.join().unwrap().is_empty());
    assert!(received.try_recv().is_err());
    let items: Vec<Value> = lines
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        items
            .iter()
            .map(|item| item["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["item-0", "item-1", "item-2"]
    );
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_queue_permission_and_auth_errors_have_clean_outputs() {
    let f = Fixture::new().await;
    let hung = f.invoke(&[
        "run",
        "hang",
        "--provider",
        "claude",
        "--wait-timeout",
        "50ms",
        "--json",
    ]);
    assert_eq!(hung["status"], "timeout");
    let id = hung["agentId"].as_str().unwrap();
    let receipt = f.invoke(&[
        "send",
        id,
        "queued text",
        "--behavior",
        "queue",
        "--no-wait",
        "--json",
    ]);
    assert_eq!(receipt["status"], "queued");
    assert_eq!(receipt["activeTurnBehavior"], "queue");
    assert_eq!(f.invoke(&["stop", "--all", "--json"])["stoppedCount"], 1);
    let permission = f.invoke(&[
        "run",
        "perm-request",
        "--provider",
        "claude",
        "--wait-timeout",
        "5s",
        "--json",
    ]);
    assert_eq!(permission["status"], "permission");
    assert_eq!(
        f.invoke(&["stop", permission["agentId"].as_str().unwrap(), "--json"])["stoppedCount"],
        1
    );
    // A local credential is never taken from an unrelated home for --host.
    let unrelated = tempfile::tempdir().unwrap();
    let denied = cli_binary::command()
        .env_clear()
        .env("HOME", unrelated.path())
        .args(["--host", &f.endpoint, "ls", "--json"])
        .output()
        .unwrap();
    failure(denied, "AUTH_REQUIRED");
    let denied = f
        .command(&["ls", "--json"])
        .env("PASEO_PASSWORD", "test-wrong-password")
        .output()
        .unwrap();
    failure(denied, "AUTH_FAILED");
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_run_input_never_allocates_workspace_or_agent() {
    let f = Fixture::new().await;
    for (args, code) in [
        (vec!["run", "input", "--json"], "MISSING_PROVIDER"),
        (
            vec![
                "run",
                "input",
                "--provider",
                "pi/inline",
                "--model",
                "different",
                "--json",
            ],
            "CONFLICTING_MODEL_OPTIONS",
        ),
        (
            vec!["run", "input", "--provider", "pi", "--model", " ", "--json"],
            "INVALID_MODEL",
        ),
        (
            vec!["run", "input", "--provider", "pi/", "--json"],
            "INVALID_PROVIDER",
        ),
        (
            vec![
                "run",
                "input",
                "--provider",
                "pi",
                "--wait-timeout",
                "NaN",
                "--json",
            ],
            "INVALID_TIMEOUT",
        ),
        (
            vec![
                "run",
                "input",
                "--provider",
                "pi",
                "--image",
                "/no-such-cli-image.webp",
                "--json",
            ],
            "IMAGE_READ_ERROR",
        ),
    ] {
        failure(f.command(&args).output().unwrap(), code);
    }
    let worktree_cases: Value =
        serde_json::from_str(include_str!("fixtures/worktree_vectors.json")).unwrap();
    for case in worktree_cases
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case.get("code").is_some())
    {
        let mut args = vec!["run", "input", "--provider", "pi", "--json"];
        args.extend(
            case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap()),
        );
        failure(f.command(&args).output().unwrap(), "INVALID_OPTIONS");
    }
    assert_eq!(f.invoke(&["ls", "--all", "--json"]), json!([]));
    assert_eq!(f.invoke(&["workspace", "ls", "--json"]), json!([]));
    assert_eq!(f.invoke(&["project", "ls", "--json"]), json!([]));
    f.server.shutdown().await.unwrap();
}

const OUTPUT_SCHEMA: &str = r#"{"type":"object","required":["ok","count"],"properties":{"ok":{"const":true},"count":{"type":"integer","minimum":1}},"additionalProperties":false}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn structured_runs_validate_retry_on_same_agent_and_preserve_output_modes() {
    let f = Fixture::with_pi_peer(include_bytes!("fixtures/structured_peer.py")).await;
    for prompt in ["structured-json", "structured-fenced", "structured-retry"] {
        let data = f.invoke(&[
            "run",
            prompt,
            "--provider",
            "pi",
            "--output-schema",
            OUTPUT_SCHEMA,
            "--wait-timeout",
            "5s",
            "--json",
        ]);
        assert_eq!(data, json!({"ok":true,"count":2}));
    }
    let rows = f.invoke(&["ls", "--global", "--json"]);
    assert_eq!(
        rows.as_array().unwrap().len(),
        3,
        "corrections must reuse the created agent"
    );
    let log = std::fs::read_to_string(f.home.path().join("peer.jsonl")).unwrap();
    let prompts: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(prompts.len(), 4);
    assert!(
        prompts[0]["text"]
            .as_str()
            .unwrap()
            .contains("You must respond with JSON only that matches this JSON Schema:")
    );
    assert!(
        prompts[3]["text"]
            .as_str()
            .unwrap()
            .contains("Previous response was invalid with validation errors:")
    );
    let retries = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| {
            let history = f.invoke(&[
                "logs",
                row["id"].as_str().unwrap(),
                "--filter",
                "user",
                "--json",
            ]);
            history["items"].as_array().unwrap().len() == 2
        })
        .unwrap();
    let history = f.invoke(&[
        "logs",
        retries["id"].as_str().unwrap(),
        "--filter",
        "user",
        "--json",
    ]);
    assert!(history["items"][1]["messageId"].as_str().is_some());
    let schema_file = f.cwd.path().join("schema.json");
    std::fs::write(&schema_file, OUTPUT_SCHEMA).unwrap();
    for (flag, expected) in [
        ("--format=yaml", "\"count\": 2\n\"ok\": true\n"),
        ("--format=table", "AGENT ID"),
    ] {
        let output = f
            .command(&[
                "run",
                "structured-json",
                "--provider",
                "pi",
                "--output-schema",
                schema_file.to_str().unwrap(),
                flag,
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let text = String::from_utf8(output.stdout).unwrap();
        if flag == "--format=yaml" {
            let mut lines: Vec<_> = text.lines().collect();
            lines.sort_unstable();
            assert_eq!(lines.join("\n"), expected.trim_end());
        } else {
            assert!(text.starts_with(expected));
            assert!(text.contains("completed"));
        }
    }
    let output = f
        .command(&[
            "run",
            "structured-json",
            "--provider",
            "pi",
            "--output-schema",
            OUTPUT_SCHEMA,
            "--json",
            "--quiet",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let text = String::from_utf8(output.stdout).unwrap();
    uuid::Uuid::parse_str(text.trim()).unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn structured_failures_are_bounded_and_invalid_schema_never_creates_resources() {
    let f = Fixture::with_pi_peer(include_bytes!("fixtures/structured_peer.py")).await;
    for (schema, code) in [
        (" ", "INVALID_OUTPUT_SCHEMA"),
        ("{bad", "INVALID_OUTPUT_SCHEMA"),
        (r#"{"type":"invalid"}"#, "INVALID_OUTPUT_SCHEMA"),
        (
            r#"{"$ref":"https://example.invalid/no-network"}"#,
            "INVALID_OUTPUT_SCHEMA",
        ),
    ] {
        failure(
            f.command(&[
                "run",
                "structured-json",
                "--provider",
                "pi",
                "--output-schema",
                schema,
                "--json",
            ])
            .output()
            .unwrap(),
            code,
        );
    }
    failure(
        f.command(&[
            "run",
            "structured-json",
            "--provider",
            "pi",
            "--output-schema",
            OUTPUT_SCHEMA,
            "--no-wait",
            "--json",
        ])
        .output()
        .unwrap(),
        "INVALID_OPTIONS",
    );
    assert_eq!(f.invoke(&["workspace", "ls", "--json"]), json!([]));
    assert_eq!(f.invoke(&["ls", "--all", "--json"]), json!([]));
    for scenario in [
        "structured-invalid",
        "structured-malformed",
        "structured-empty",
        "structured-timeout",
    ] {
        let error = failure(
            f.command(&[
                "run",
                scenario,
                "--provider",
                "pi",
                "--output-schema",
                OUTPUT_SCHEMA,
                "--wait-timeout",
                "1s",
                "--json",
            ])
            .output()
            .unwrap(),
            "OUTPUT_SCHEMA_FAILED",
        );
        if scenario == "structured-timeout" {
            assert_eq!(
                error["error"]["message"],
                "Timed out waiting for structured output"
            );
        }
    }
    let log = std::fs::read_to_string(f.home.path().join("peer.jsonl")).unwrap();
    let prompts: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        prompts.len(),
        8,
        "two invalid runs get 3 attempts each; empty and timeout get one"
    );
    assert_eq!(
        f.invoke(&["ls", "--global", "--json"])
            .as_array()
            .unwrap()
            .len(),
        4
    );
    f.invoke(&["stop", "--all", "--json"]);
    f.server.shutdown().await.unwrap();
}
