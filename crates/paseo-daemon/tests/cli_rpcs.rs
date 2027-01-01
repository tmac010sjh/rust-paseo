//! End-to-end daemon tests for CLI-required RPCs:
//! hosts.*, daemon.get_status.request, import_agent_request,
//! worktree workspace provisioning, atomic initialPrompt creation,
//! and per-agent env/mode/images delivery.
use std::{os::unix::fs::PermissionsExt, path::Path, process::Command, sync::Arc, time::Duration};

use paseo_daemon::{dispatch::SessionDispatcher, provider_runs::ProviderLaunchConfig};
use serde_json::{Value, json};
use tempfile::TempDir;

const TINY_PNG_B64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

const ENV_PROBE_PEER: &str = r#"#!/usr/bin/python3
import json, os, sys
from pathlib import Path

provider = Path(sys.argv[0]).name.split("-")[0]
log_path = os.environ["DAEMON_PEER_LOG"]

def log(kind, **fields):
    data = {"kind": kind, "provider": provider, **fields}
    fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps(data) + "\n").encode())
    finally:
        os.close(fd)

def emit(v):
    print(json.dumps(v), flush=True)

log(
    "spawn",
    argv=sys.argv[1:],
    cli_test=os.environ.get("CLI_TEST"),
    cwd=os.getcwd(),
)
native = provider + "-native-1"
if provider == 'pi' and '--session' in sys.argv:
    session_file = Path(sys.argv[sys.argv.index('--session') + 1])
    if session_file.exists() and session_file.stat().st_size:
        native = json.loads(session_file.read_text().splitlines()[0])['id']
    else:
        session_file.write_text(json.dumps({'type': 'session', 'version': 3, 'id': native, 'cwd': os.getcwd()}) + '\n')
for line in sys.stdin:
    msg = json.loads(line)
    kind = msg.get("type") if provider != "codex" else msg.get("method")
    if provider == "pi":
        if kind == "get_state":
            emit({"type": "response", "id": msg["id"], "command": kind, "success": True, "data": {"sessionId": native}})
        elif kind == "prompt":
            text = msg["message"]
            log("prompt", text=text)
            emit({"type": "response", "id": msg["id"], "command": kind, "success": True, "data": {"agentInvoked": True}})
            emit({"type": "message_start", "message": {"role": "assistant", "content": []}})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "ok:" + (text if len(text) < 8192 else "long prompt received")}})
            emit({"type": "agent_end", "willRetry": False, "messages": []})
            emit({"type": "agent_settled"})
        else:
            emit({"type": "response", "id": msg["id"], "command": kind, "success": True, "data": {}})
    elif provider == "claude":
        if kind == "control_request":
            subtype = msg["request"]["subtype"]
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": msg["request_id"], "response": {}}})
            if subtype == "initialize":
                emit({"type": "system", "subtype": "init", "session_id": native})
        elif kind == "user":
            text = msg["message"]["content"]
            log("prompt", text=text)
            emit({"type": "stream_event", "session_id": native, "event": {"type": "message_start", "message": {"id": "m1"}}})
            emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}})
            emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ok:" + text}}})
            emit({"type": "result", "subtype": "success", "is_error": False, "session_id": native, "uuid": "r1", "result": "ok:" + text})
"#;

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_repo(dir: &Path) {
    git(dir, &["init", "-b", "main"]);
    std::fs::write(dir.join("README.md"), "hello\n").unwrap();
    git(dir, &["add", "README.md"]);
    git(dir, &["commit", "-m", "init"]);
}

async fn open_with_probe_peers(home: &Path) -> Arc<SessionDispatcher> {
    for name in ["pi", "claude"] {
        let p = home.join(format!("{name}-peer"));
        std::fs::write(&p, ENV_PROBE_PEER).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let cfg = ProviderLaunchConfig {
        pi: home.join("pi-peer"),
        claude: home.join("claude-peer"),
        codex: home.join("missing-codex"),
        antigravity: home.join("missing-agy"),
        opencode: home.join("missing-opencode"),
        env: [(
            "DAEMON_PEER_LOG".into(),
            home.join("peer.jsonl").to_string_lossy().into_owned(),
        )]
        .into(),
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_millis(200),
        ..ProviderLaunchConfig::default()
    };
    SessionDispatcher::open_with_providers(home, cfg)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_get_status_and_server_info_advertise_rpc() {
    let home = TempDir::new().unwrap();
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid": std::process::id(), "startedAt": "2026-12-10T00:00:00Z", "listen": "127.0.0.1:49152"}).to_string(),
    )
    .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({"daemon": {"relay": {"enabled": true, "endpoint": "relay.example.com:443", "publicEndpoint": "relay.example.com:443", "useTls": true, "publicUseTls": true}}}).to_string(),
    )
    .unwrap();

    let dispatcher = open_with_probe_peers(home.path()).await;
    let info = dispatcher.initial_state();
    assert_eq!(info["payload"]["features"]["daemonStatusRpc"], true);
    assert_eq!(info["payload"]["features"]["backgroundWorkspaces"], true);
    assert_eq!(info["payload"]["features"]["backgroundAgents"], true);

    let res = dispatcher
        .dispatch(json!({"type": "daemon.get_status.request", "requestId": "st-1"}))
        .await;
    assert_eq!(res["type"], "daemon.get_status.response");
    assert_eq!(res["payload"]["requestId"], "st-1");
    assert_eq!(res["payload"]["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(res["payload"]["startedAt"], "2026-12-10T00:00:00Z");
    assert_eq!(res["payload"]["listen"], "127.0.0.1:49152");
    assert_eq!(res["payload"]["relay"]["endpoint"], "relay.example.com:443");
    let providers = res["payload"]["providers"].as_array().unwrap();
    assert_eq!(providers.len(), 5);
    assert!(
        providers
            .iter()
            .any(|p| p["provider"] == "pi" && p["available"] == true)
    );
    assert!(
        providers
            .iter()
            .any(|p| p["provider"] == "claude" && p["available"] == true)
    );
    assert!(
        providers
            .iter()
            .any(|p| p["provider"] == "codex" && p["available"] == false)
    );

    let no_prov = dispatcher
        .dispatch(json!({"type": "daemon.get_status.request", "requestId": "st-2", "includeProviders": false}))
        .await;
    assert_eq!(no_prov["payload"]["providers"], json!([]));
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hosts_crud_persists_sanitized_targets_and_enforces_errors() {
    let home = TempDir::new().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();

    let empty = dispatcher
        .dispatch(json!({"type": "hosts.list.request", "requestId": "h-list-0"}))
        .await;
    assert_eq!(empty["type"], "hosts.list.response");
    assert_eq!(empty["payload"]["directory"]["hosts"], json!([]));

    let added = dispatcher
        .dispatch(json!({
            "type": "hosts.add.request",
            "requestId": "h-add-1",
            "input": {
                "connection": "wss://remote.example.com:8443/ws?password=super-secret-token",
                "label": "Remote Box",
                "metadata": {"env": "staging"},
                "sourceKey": "cli-key-1"
            }
        }))
        .await;
    assert_eq!(added["type"], "hosts.add.response");
    let host = &added["payload"]["host"];
    let reg_id = host["registrationId"].as_str().unwrap().to_owned();
    assert!(reg_id.starts_with("hst_"));
    assert_eq!(host["label"], "Remote Box");
    assert_eq!(host["enabled"], true);
    assert_eq!(host["status"], "connecting");
    assert_eq!(host["targetDescription"], "wss://remote.example.com:8443");
    assert!(!added.to_string().contains("super-secret-token"));

    // Idempotent add with identical sourceKey and payload returns same registration.
    let replay = dispatcher
        .dispatch(json!({
            "type": "hosts.add.request",
            "requestId": "h-add-2",
            "input": {
                "connection": "wss://remote.example.com:8443/ws?password=super-secret-token",
                "label": "Remote Box",
                "metadata": {"env": "staging"},
                "sourceKey": "cli-key-1"
            }
        }))
        .await;
    assert_eq!(replay["payload"]["host"]["registrationId"], reg_id);

    // Same sourceKey with different input fails with source_conflict.
    let conflict = dispatcher
        .dispatch(json!({
            "type": "hosts.add.request",
            "requestId": "h-add-3",
            "input": {
                "connection": "127.0.0.1:7777",
                "sourceKey": "cli-key-1"
            }
        }))
        .await;
    assert_eq!(conflict["type"], "rpc_error");
    assert_eq!(conflict["payload"]["code"], "source_conflict");

    // Bad connection fails with invalid_connection and never leaks secret.
    let bad = dispatcher
        .dispatch(json!({
            "type": "hosts.add.request",
            "requestId": "h-add-bad",
            "input": {"connection": "ws://user:secret-pass@bad.host/ws"}
        }))
        .await;
    assert_eq!(bad["type"], "rpc_error");
    assert_eq!(bad["payload"]["code"], "invalid_connection");
    assert!(!bad.to_string().contains("secret-pass"));

    // Update: disable & change label and metadata.
    let updated = dispatcher
        .dispatch(json!({
            "type": "hosts.update.request",
            "requestId": "h-upd-1",
            "registrationId": reg_id,
            "patch": {"enabled": false, "label": "Renamed", "metadata": {"env": "prod"}}
        }))
        .await;
    assert_eq!(updated["type"], "hosts.update.response");
    assert_eq!(updated["payload"]["host"]["enabled"], false);
    assert_eq!(updated["payload"]["host"]["status"], "disabled");
    assert_eq!(updated["payload"]["host"]["label"], "Renamed");
    assert_eq!(updated["payload"]["host"]["metadata"]["env"], "prod");

    // replaceIdentity without connection fails with invalid_connection.
    let bad_replace = dispatcher
        .dispatch(json!({
            "type": "hosts.update.request",
            "requestId": "h-upd-bad",
            "registrationId": reg_id,
            "patch": {"replaceIdentity": true}
        }))
        .await;
    assert_eq!(bad_replace["type"], "rpc_error");
    assert_eq!(bad_replace["payload"]["code"], "invalid_connection");

    // Persistence across dispatcher restart.
    dispatcher.shutdown().await;
    let restarted = SessionDispatcher::open(home.path()).await.unwrap();
    let listed = restarted
        .dispatch(json!({"type": "hosts.list.request", "requestId": "h-list-1"}))
        .await;
    assert_eq!(
        listed["payload"]["directory"]["hosts"][0]["registrationId"],
        reg_id
    );
    assert_eq!(
        listed["payload"]["directory"]["hosts"][0]["status"],
        "disabled"
    );

    // Remove and verify host_unknown on subsequent update.
    let removed = restarted
        .dispatch(json!({
            "type": "hosts.remove.request",
            "requestId": "h-rm-1",
            "registrationId": reg_id
        }))
        .await;
    assert_eq!(removed["type"], "hosts.remove.response");

    let missing = restarted
        .dispatch(json!({
            "type": "hosts.remove.request",
            "requestId": "h-rm-2",
            "registrationId": reg_id
        }))
        .await;
    assert_eq!(missing["type"], "rpc_error");
    assert_eq!(missing["payload"]["code"], "host_unknown");
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn import_agent_request_creates_deduplicates_and_unarchives() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();

    let imported = dispatcher
        .dispatch(json!({
            "type": "import_agent_request",
            "requestId": "imp-1",
            "provider": "claude",
            "sessionId": "ext-session-42",
            "cwd": cwd.path(),
            "labels": {"origin": "cli"}
        }))
        .await;
    assert_eq!(imported["type"], "status");
    assert_eq!(imported["payload"]["status"], "agent_resumed");
    let agent_id = imported["payload"]["agentId"].as_str().unwrap().to_owned();
    assert_eq!(imported["payload"]["agent"]["provider"], "claude");
    assert_eq!(imported["payload"]["agent"]["labels"]["origin"], "cli");
    assert_eq!(
        imported["payload"]["agent"]["persistence"]["sessionId"],
        "ext-session-42"
    );

    // Importing an already active provider session fails cleanly.
    let dup = dispatcher
        .dispatch(json!({
            "type": "import_agent_request",
            "requestId": "imp-dup",
            "providerId": "claude",
            "providerHandleId": "ext-session-42",
            "cwd": cwd.path()
        }))
        .await;
    assert_eq!(dup["type"], "status");
    assert_eq!(dup["payload"]["status"], "agent_create_failed");
    assert!(
        dup["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("already imported")
    );

    // Archiving and re-importing unarchives the same agent ID.
    let archived = dispatcher
        .dispatch(json!({
            "type": "archive_agent_request",
            "requestId": "arch-1",
            "agentId": agent_id
        }))
        .await;
    assert_eq!(archived["type"], "agent_archived");

    let reimported = dispatcher
        .dispatch(json!({
            "type": "import_agent_request",
            "requestId": "imp-2",
            "providerId": "claude",
            "providerHandleId": "ext-session-42",
            "cwd": cwd.path(),
            "labels": {"reimported": "yes"}
        }))
        .await;
    assert_eq!(reimported["payload"]["status"], "agent_resumed");
    assert_eq!(reimported["payload"]["agentId"], agent_id);
    assert_eq!(reimported["payload"]["agent"]["archivedAt"], Value::Null);
    assert_eq!(
        reimported["payload"]["agent"]["labels"]["reimported"],
        "yes"
    );
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worktree_workspace_provisioning_creates_real_git_worktree() {
    let home = TempDir::new().unwrap();
    let repo = TempDir::new().unwrap();
    init_repo(repo.path());
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();

    let created = dispatcher
        .dispatch(json!({
            "type": "workspace.create.request",
            "requestId": "wt-1",
            "source": {
                "kind": "worktree",
                "cwd": repo.path(),
                "action": "branch-off",
                "worktreeSlug": "feature-wt",
                "branchName": "feat/cli-wt",
                "baseBranch": "main"
            }
        }))
        .await;
    assert_eq!(created["type"], "workspace.create.response", "{created}");
    let ws = &created["payload"]["workspace"];
    assert_eq!(ws["workspaceKind"], "worktree");
    let wt_dir = Path::new(ws["workspaceDirectory"].as_str().unwrap());
    assert!(wt_dir.starts_with(home.path().join("worktrees")));
    assert!(wt_dir.join("README.md").exists());

    // A PR request is admitted, but this repository has no configured origin.
    // Positive local-remote coverage lives in pr_worktree_checkout.rs.
    let pr = dispatcher
        .dispatch(json!({
            "type": "workspace.create.request",
            "requestId": "wt-pr",
            "source": {
                "kind": "worktree",
                "cwd": repo.path(),
                "action": "checkout",
                "githubPrNumber": 42
            }
        }))
        .await;
    assert_eq!(pr["type"], "rpc_error");
    assert_eq!(pr["payload"]["code"], "INTERNAL_ERROR");
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_initial_prompts_reach_pi_and_remain_readable() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let dispatcher = open_with_probe_peers(home.path()).await;
    for (index, text) in ["é".repeat(64 * 1024), "a".repeat(1024 * 1024)]
        .into_iter()
        .enumerate()
    {
        let id = format!("00000000-0000-4000-8000-{index:012}");
        let created = dispatcher
            .dispatch(json!({
                "type":"agent.create.request", "requestId":"create", "agentId":id,
                "config":{"provider":"pi","cwd":cwd.path()},"initialPrompt":text
            }))
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let finished = dispatcher.dispatch(json!({"type":"wait_for_finish_request","requestId":"wait","agentId":id,"timeoutMs":5000})).await;
        assert_eq!(finished["payload"]["status"], "idle", "{finished}");
        // A canonical page beginning at the prompt returns that row on its own.
        let page = dispatcher.dispatch(json!({
            "type":"fetch_agent_timeline_request","requestId":"history","agentId":id,
            "direction":"after","projection":"canonical","limit":1,
            "cursor":{"epoch":dispatcher.dispatch(json!({"type":"fetch_agent_timeline_request","requestId":"tail","agentId":id,"limit":1})).await["payload"]["epoch"],"seq":0}
        })).await;
        assert_eq!(
            page["type"], "fetch_agent_timeline_response",
            "{}",
            page["payload"]["code"]
        );
        let saved = page["payload"]["entries"][0]["item"]["text"]
            .as_str()
            .unwrap();
        assert!(
            saved == text,
            "canonical text differs ({} bytes)",
            saved.len()
        );
    }
    let log = std::fs::read_to_string(home.path().join("peer.jsonl")).unwrap();
    let prompts: Vec<_> = log
        .lines()
        .filter_map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            (value["kind"] == "prompt").then(|| value["text"].as_str().unwrap().len())
        })
        .collect();
    assert_eq!(prompts, [128 * 1024, 1024 * 1024]);
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn invalid_initial_prompts_fail_before_allocating_agents_or_workspaces() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let dispatcher = open_with_probe_peers(home.path()).await;
    for text in [
        String::new(),
        format!("{}a", "é".repeat(512 * 1024)),
        "\u{1}".repeat(512 * 1024),
    ] {
        let response = dispatcher.dispatch(json!({
            "type":"agent.create.request","requestId":"invalid","config":{"provider":"pi","cwd":cwd.path()},"initialPrompt":text
        })).await;
        assert_eq!(response["payload"]["code"], "INVALID_REQUEST", "{response}");
        let compound = dispatcher
            .dispatch(json!({
                "type":"workspace.create.request","requestId":"compound",
                "source":{"kind":"directory","path":cwd.path()},
                "agent":{"config":{"provider":"pi","cwd":cwd.path()},"initialPrompt":text}
            }))
            .await;
        assert_eq!(compound["payload"]["code"], "INVALID_REQUEST", "{compound}");
    }
    assert!(dispatcher.storage().agents.list_all().is_empty());
    assert!(dispatcher.storage().workspaces.list_active().is_empty());
    assert!(!home.path().join("peer.jsonl").exists());
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_initial_prompt_env_mode_and_images_reach_provider() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let dispatcher = open_with_probe_peers(home.path()).await;

    let ws = dispatcher
        .dispatch(json!({
            "type": "workspace.create.request",
            "requestId": "ws-1",
            "source": {"kind": "directory", "path": cwd.path()}
        }))
        .await;
    let ws_id = ws["payload"]["workspace"]["id"].as_str().unwrap();

    let created = dispatcher
        .dispatch(json!({
            "type": "agent.create.request",
            "requestId": "ag-1",
            "workspaceId": ws_id,
            "config": {
                "provider": "claude",
                "cwd": cwd.path(),
                "modeId": "acceptEdits",
                "title": "atomic-claude"
            },
            "env": {"CLI_TEST": "hello-from-env"},
            "initialPrompt": "describe image",
            "clientMessageId": "msg-atomic-1",
            "images": [{"data": TINY_PNG_B64, "mimeType": "image/png"}],
            "labels": {"suite": "atomic"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");
    let agent = &created["payload"]["agent"];
    let agent_id = agent["id"].as_str().unwrap();
    assert_eq!(agent["currentModeId"], "acceptEdits");

    let finished = dispatcher
        .dispatch(json!({
            "type": "wait_for_finish_request",
            "requestId": "wait-1",
            "agentId": agent_id,
            "timeoutMs": 5000
        }))
        .await;
    assert_eq!(finished["payload"]["status"], "idle", "{finished}");

    // Verify timeline contains the clean user message + materialized image metadata.
    let tl = dispatcher
        .dispatch(json!({
            "type": "fetch_agent_timeline_request",
            "requestId": "tl-1",
            "agentId": agent_id,
            "direction": "tail",
            "limit": 20
        }))
        .await;
    let entries = tl["payload"]["entries"].as_array().unwrap();
    let user_entry = entries
        .iter()
        .find(|e| e["item"]["type"] == "user_message")
        .expect("user_message timeline entry");
    assert_eq!(user_entry["item"]["text"], "describe image");
    assert_eq!(user_entry["item"]["messageId"], "msg-atomic-1");
    let img_path = user_entry["item"]["images"][0]["path"].as_str().unwrap();
    assert!(Path::new(img_path).exists());

    // Verify spawned provider process received CLI_TEST env and --permission-mode acceptEdits.
    let log_text = std::fs::read_to_string(home.path().join("peer.jsonl")).unwrap();
    let records: Vec<Value> = log_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let spawn = records
        .iter()
        .find(|r| r["kind"] == "spawn" && r["provider"] == "claude")
        .expect("claude spawn log");
    assert_eq!(spawn["cli_test"], "hello-from-env");
    let argv: Vec<&str> = spawn["argv"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        argv.windows(2)
            .any(|w| w == ["--permission-mode", "acceptEdits"]),
        "argv={argv:?}"
    );

    // Mode update RPC persists and reflects in agent_snapshot.
    let mode_res = dispatcher
        .dispatch(json!({
            "type": "set_agent_mode_request",
            "requestId": "mode-1",
            "agentId": agent_id,
            "modeId": "plan"
        }))
        .await;
    assert_eq!(mode_res["type"], "set_agent_mode_response");
    assert_eq!(mode_res["payload"]["accepted"], true);
    let fetched = dispatcher
        .dispatch(json!({
            "type": "fetch_agent_request",
            "requestId": "fetch-1",
            "agentId": agent_id
        }))
        .await;
    assert_eq!(fetched["payload"]["agent"]["currentModeId"], "plan");

    // Follow-up send with images and sourceAgentId also succeeds.
    let send_res = dispatcher
        .dispatch(json!({
            "type": "send_agent_message_request",
            "requestId": "send-img",
            "agentId": agent_id,
            "text": "second image",
            "messageId": "msg-img-2",
            "sourceAgentId": "caller-agent-1",
            "images": [{"data": TINY_PNG_B64, "mimeType": "image/png"}]
        }))
        .await;
    assert_eq!(send_res["type"], "send_agent_message_response");
    assert_eq!(send_res["payload"]["accepted"], true);
    let finished2 = dispatcher
        .dispatch(json!({
            "type": "wait_for_finish_request",
            "requestId": "wait-2",
            "agentId": agent_id,
            "timeoutMs": 5000
        }))
        .await;
    assert_eq!(finished2["payload"]["status"], "idle");
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn session_titles_follow_the_first_prompt_and_survive_later_turns() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let dispatcher = open_with_probe_peers(home.path()).await;
    let create = json!({
        "type":"workspace.create.request", "requestId":"create", "idempotencyKey":"first",
        "source":{"kind":"directory","path":cwd.path()},
        "agent":{"config":{"provider":"pi","cwd":cwd.path()},
                 "initialPrompt":format!("\n  Review\t {}\nSecond line", "🦀".repeat(30))}
    });
    let first = dispatcher.dispatch(create.clone()).await;
    let replay = dispatcher.dispatch(create).await;
    let title = format!("Review {}", "🦀".repeat(26));
    assert_eq!(first["payload"]["workspace"]["name"], title);
    assert_eq!(first["payload"]["agent"]["title"], title);
    assert_eq!(
        replay["payload"]["agent"]["id"],
        first["payload"]["agent"]["id"]
    );
    let second = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"create-two",
            "source":{"kind":"directory","path":cwd.path()},
            "agent":{"config":{"provider":"pi","cwd":cwd.path()}}
        }))
        .await;
    let workspace = &second["payload"]["workspace"]["id"];
    assert!(workspace.is_string());
    assert_ne!(workspace, &first["payload"]["workspace"]["id"]);
    let id = &second["payload"]["agent"]["id"];
    for (message_id, text) in [("m1", "Check   installation"), ("m2", "Follow up")] {
        let sent = dispatcher
            .dispatch(json!({
                "type":"send_agent_message_request","requestId":message_id,"agentId":id,
                "text":text,"messageId":message_id
            }))
            .await;
        assert_eq!(sent["payload"]["accepted"], true, "{sent}");
        let finished = dispatcher
            .dispatch(json!({
                "type":"wait_for_finish_request","requestId":"wait","agentId":id,"timeoutMs":5000
            }))
            .await;
        assert_eq!(finished["payload"]["status"], "idle", "{finished}");
        let fetch = dispatcher
            .dispatch(json!({
                "type":"fetch_agent_request","requestId":"fetch","agentId":id
            }))
            .await;
        assert_eq!(fetch["payload"]["agent"]["title"], "Check installation");
        assert_eq!(
            dispatcher
                .storage()
                .workspaces
                .get(workspace.as_str().unwrap())
                .unwrap()["title"],
            "Check installation"
        );
    }
    dispatcher.shutdown().await;
}
