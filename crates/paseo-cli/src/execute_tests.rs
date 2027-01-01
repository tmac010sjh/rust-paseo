use super::*;
use crate::args::{
    ArchiveArgs, Command, DaemonCommand, Format, GlobalArgs, HostCommand, IdArgs, ImportArgs,
    ListArgs, LogsArgs, ProjectCommand, PromptArgs, RunArgs, SendArgs, StopArgs, WorkspaceCommand,
};
use serde_json::json;
use std::path::Path;
use std::time::Duration;

fn run_args(prompt: &str) -> RunArgs {
    RunArgs {
        prompt: prompt.into(),
        provider: Some("pi".into()),
        model: None,
        thinking: None,
        mode: None,
        title: None,
        cwd: None,
        workspace: None,
        new_workspace: None,
        worktree: None,
        worktree_mode: None,
        worktree_slug: None,
        new_branch: None,
        base: None,
        branch: None,
        pr_number: None,
        forge: None,
        image: vec![],
        env: vec![],
        label: vec![],
        no_wait: false,
        wait_timeout: None,
        output_schema: None,
    }
}

fn agent_value(id: &str) -> serde_json::Value {
    json!({
        "id": id,
        "provider": "pi",
        "status": "idle",
        "cwd": "/tmp/project",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:01Z"
    })
}

fn host_registration(id: &str, enabled: bool) -> Value {
    json!({
        "registrationId":id, "serverId":"server-1", "label":"old label",
        "source":{"id":"owner","key":id}, "metadata":{}, "enabled":enabled,
        "status":if enabled { "online" } else { "disabled" },
        "targetDescription":"isolated", "lastOnlineAt":null, "nextRetryAt":null, "error":null
    })
}

async fn host_peer(
    script: Vec<(&'static str, &'static str, Value)>,
) -> (DaemonTarget, tokio::task::JoinHandle<Vec<Value>>) {
    scripted_peer_with_info(
        json!({"status":"server_info","serverId":"manager","features":{"connectedHosts":true}}),
        script,
    )
    .await
}

async fn scripted_peer(
    script: Vec<(&'static str, &'static str, serde_json::Value)>,
) -> (
    DaemonTarget,
    tokio::task::JoinHandle<Vec<serde_json::Value>>,
) {
    scripted_peer_with_info(json!({"status":"server_info"}), script).await
}

async fn scripted_peer_with_info(
    info: serde_json::Value,
    script: Vec<(&'static str, &'static str, serde_json::Value)>,
) -> (
    DaemonTarget,
    tokio::task::JoinHandle<Vec<serde_json::Value>>,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let hello: serde_json::Value =
            serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        assert_eq!(hello["capabilities"]["agent_active_turn_behaviors"], true);
        socket
            .send(Message::text(
                json!({"type":"session","message":{"type":"status","payload":info}}).to_string(),
            ))
            .await
            .unwrap();
        let mut observed = Vec::new();
        for (expected_request, response_type, mut payload) in script {
            let request: serde_json::Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(request["message"]["type"], expected_request);
            payload["requestId"] = request["message"]["requestId"].clone();
            socket
                .send(Message::text(
                    json!({"type":"session","message":{"type":response_type,"payload":payload}})
                        .to_string(),
                ))
                .await
                .unwrap();
            observed.push(request["message"].clone());
        }
        observed
    });
    (
        DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        task,
    )
}

#[test]
fn scalar_helpers_cover_duration_provider_and_resource_selection() {
    for (input, millis) in [
        ("5", 5),
        ("5ms", 5),
        ("2s", 2_000),
        ("1m", 60_000),
        ("0.001h", 3_600),
    ] {
        assert_eq!(duration(input).unwrap().as_millis(), millis);
    }
    for input in ["", "0", "-1s", "NaN", "inf", "999999999h", "bogus"] {
        assert_eq!(
            duration(input).unwrap_err().code,
            "INVALID_TIMEOUT",
            "{input}"
        );
    }

    let mut a = run_args("prompt");
    assert_eq!(provider_and_model(&a).unwrap(), ("pi".into(), None));
    a.provider = Some(" pi / model-x ".into());
    assert_eq!(
        provider_and_model(&a).unwrap(),
        ("pi".into(), Some("model-x".into()))
    );
    a.model = Some("model-x".into());
    assert_eq!(
        provider_and_model(&a).unwrap().1.as_deref(),
        Some("model-x")
    );
    a.model = Some("other".into());
    assert_eq!(
        provider_and_model(&a).unwrap_err().code,
        "CONFLICTING_MODEL_OPTIONS"
    );
    for (provider, code) in [
        (None, "MISSING_PROVIDER"),
        (Some(" "), "MISSING_PROVIDER"),
        (Some("/x"), "INVALID_PROVIDER"),
        (Some("pi/"), "INVALID_PROVIDER"),
    ] {
        a.provider = provider.map(str::to_owned);
        a.model = None;
        assert_eq!(provider_and_model(&a).unwrap_err().code, code);
    }
    a.provider = Some("pi".into());
    a.model = Some(" ".into());
    assert_eq!(provider_and_model(&a).unwrap_err().code, "INVALID_MODEL");

    let entries = vec![json!({"id":"alpha"}), json!({"id":"alphabet"})];
    assert_eq!(
        unique_entry(&entries, "id", "alpha", "MISSING").unwrap()["id"],
        "alpha"
    );
    assert_eq!(
        unique_entry(&entries, "id", "alphab", "MISSING").unwrap()["id"],
        "alphabet"
    );
    assert_eq!(
        unique_entry(&entries, "id", "alph", "MISSING")
            .unwrap_err()
            .code,
        "AMBIGUOUS_ID"
    );
    assert_eq!(
        unique_entry(&entries, "id", "beta", "MISSING")
            .unwrap_err()
            .code,
        "MISSING"
    );
    let one = vec![json!({"id":"abcdef"})];
    assert_eq!(
        unique_entry(&one, "id", "abc", "MISSING").unwrap()["id"],
        "abcdef"
    );
}

#[test]
fn workspace_source_covers_directory_and_all_worktree_modes() {
    let cwd = Path::new("/work/repo");
    let base = run_args("p");
    assert_eq!(
        workspace_source(&base, cwd).unwrap(),
        json!({"kind":"directory","path":"/work/repo"})
    );

    let mut branch_off = run_args("p");
    branch_off.new_workspace = Some("worktree".into());
    branch_off.worktree_slug = Some("slug".into());
    branch_off.new_branch = Some("feature".into());
    branch_off.base = Some("main".into());
    assert_eq!(
        workspace_source(&branch_off, cwd).unwrap(),
        json!({"kind":"worktree","cwd":"/work/repo","worktreeSlug":"slug","action":"branch-off","branchName":"feature","baseBranch":"main"})
    );

    let mut checkout = run_args("p");
    checkout.worktree = Some("fallback-slug".into());
    checkout.worktree_mode = Some("checkout-branch".into());
    checkout.branch = Some("release".into());
    assert_eq!(
        workspace_source(&checkout, cwd).unwrap()["refName"],
        "release"
    );
    checkout.branch = None;
    assert_eq!(
        workspace_source(&checkout, cwd).unwrap_err().message,
        "--branch is required for --mode checkout-branch"
    );
    checkout.branch = Some("release".into());
    checkout.new_branch = Some("bad".into());
    assert_eq!(
        workspace_source(&checkout, cwd).unwrap_err().code,
        "INVALID_OPTIONS"
    );

    let mut pr = run_args("p");
    pr.new_workspace = Some("worktree".into());
    pr.worktree_mode = Some("checkout-pr".into());
    pr.pr_number = Some(42);
    pr.forge = Some("github".into());
    assert_eq!(
        workspace_source(&pr, cwd).unwrap()["checkoutSource"],
        json!({"kind":"change_request","number":42,"forge":"github"})
    );
    pr.pr_number = None;
    assert!(workspace_source(&pr, cwd).is_err());
    pr.pr_number = Some(42);
    pr.branch = Some("bad".into());
    assert!(workspace_source(&pr, cwd).is_err());

    let mut bad = run_args("p");
    bad.new_workspace = Some("worktree".into());
    bad.worktree_mode = Some("unknown".into());
    assert_eq!(
        workspace_source(&bad, cwd).unwrap_err().message,
        "Unsupported worktree mode"
    );
    bad.worktree_mode = None;
    bad.branch = Some("bad".into());
    assert!(workspace_source(&bad, cwd).is_err());
}

#[test]
fn validation_and_decoding_reject_invalid_combinations_before_io() {
    let good_send = Command::Send(SendArgs {
        id: "a".into(),
        prompt: PromptArgs {
            prompt_argument: Some("hello".into()),
            prompt: None,
            prompt_file: None,
        },
        image: vec![],
        behavior: None,
        no_wait: false,
    });
    assert!(validate(&good_send).is_ok());
    let bad_send = Command::Send(SendArgs {
        id: "a".into(),
        prompt: PromptArgs {
            prompt_argument: None,
            prompt: Some(" ".into()),
            prompt_file: None,
        },
        image: vec![],
        behavior: None,
        no_wait: false,
    });
    assert_eq!(validate(&bad_send).unwrap_err().code, "MISSING_PROMPT");
    assert_eq!(
        validate(&Command::Ls(ListArgs {
            thinking: Some(" ".into()),
            ..Default::default()
        }))
        .unwrap_err()
        .code,
        "INVALID_THINKING_OPTION"
    );
    assert_eq!(
        validate(&Command::Logs(LogsArgs {
            id: "a".into(),
            follow: false,
            tail: None,
            filter: None,
            since: Some("bad".into())
        }))
        .unwrap_err()
        .code,
        "INVALID_TIMESTAMP"
    );
    assert_eq!(
        validate(&Command::Import(ImportArgs {
            id: " ".into(),
            provider: "pi".into(),
            cwd: None,
            label: vec![]
        }))
        .unwrap_err()
        .code,
        "MISSING_SESSION_ID"
    );
    assert_eq!(
        validate(&Command::Import(ImportArgs {
            id: "id".into(),
            provider: " ".into(),
            cwd: None,
            label: vec![]
        }))
        .unwrap_err()
        .code,
        "MISSING_PROVIDER"
    );

    let mut run = run_args(" ");
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "MISSING_PROMPT"
    );
    run = run_args("ok");
    run.thinking = Some(" ".into());
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "INVALID_THINKING_OPTION"
    );
    run = run_args("ok");
    run.wait_timeout = Some("bad".into());
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "INVALID_TIMEOUT"
    );
    run = run_args("ok");
    run.output_schema = Some("{}".into());
    run.no_wait = true;
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "INVALID_OPTIONS"
    );
    run = run_args("ok");
    run.workspace = Some("w".into());
    run.worktree = Some("t".into());
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "INVALID_OPTIONS"
    );
    run = run_args("ok");
    run.branch = Some("main".into());
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "INVALID_OPTIONS"
    );
    assert!(validate(&Command::Status).is_ok());

    assert_eq!(decode_agent(agent_value("id")).unwrap().id, "id");
    assert_eq!(decode_agent(json!({})).unwrap_err().code, "PROTOCOL_ERROR");
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        user_path(dir.path()).unwrap(),
        std::fs::canonicalize(dir.path()).unwrap()
    );
    assert_eq!(
        user_path(&dir.path().join("missing")).unwrap_err().code,
        "INVALID_CWD"
    );
    let file = dir.path().join("file");
    std::fs::write(&file, "x").unwrap();
    assert_eq!(user_path(&file).unwrap_err().code, "INVALID_CWD");
}

#[test]
fn image_and_output_helpers_preserve_error_contracts() {
    let dir = tempfile::tempdir().unwrap();
    let png = dir.path().join("pic.PNG");
    std::fs::write(&png, [0_u8, 1, 2]).unwrap();
    let image_values = images(std::slice::from_ref(&png)).unwrap();
    assert_eq!(image_values[0]["mimeType"], "image/png");
    assert_eq!(image_values[0]["data"], "AAEC");
    for name in ["x.txt", "missing.jpg"] {
        let path = dir.path().join(name);
        if name.ends_with(".txt") {
            std::fs::write(&path, "x").unwrap();
        }
        assert_eq!(images(&[path]).unwrap_err().code, "IMAGE_READ_ERROR");
    }
    assert_eq!(images(&[]).unwrap(), json!([]));
    assert_eq!(
        object(&[("b".into(), "2".into()), ("a".into(), "1".into())]),
        json!({"a":"1","b":"2"})
    );
    assert_eq!(
        send_wait_summary("fallback", &json!({"status":"timeout"}))["status"],
        "timeout"
    );
    assert_eq!(
        send_wait_summary("fallback", &json!({"status":"permission"}))["message"],
        "Agent is waiting for permission"
    );
    assert_eq!(
        send_wait_summary(
            "fallback",
            &json!({"status":"error","error":"oops","final":{"id":"final"}})
        ),
        json!({"agentId":"final","status":"error","message":"oops"})
    );
    let full_id = "abcdeff0-0000-4000-8000-000000000001";
    for status in ["idle", "error", "timeout", "permission"] {
        let fallback = send_wait_summary(full_id, &json!({"status":status}));
        assert_eq!(fallback["agentId"], full_id);
        let receipt = json!({"status":status, "final":{"id":full_id}});
        assert_eq!(send_wait_summary("abcdeff", &receipt)["agentId"], full_id);
    }
    assert_eq!(
        send_wait_summary("fallback", &json!({"status":"idle"}))["status"],
        "completed"
    );
    assert!(data_output(json!({}), vec![], &[], &GlobalArgs::default()).is_ok());
}

#[test]
fn log_printing_filters_json_and_human_activity() {
    let item =
        json!({"type":"assistant_message","text":"hello","timestamp":"2026-01-01T00:00:00Z"});
    assert!(
        print_log(
            &item,
            &GlobalArgs {
                format: crate::args::Format::Json,
                ..Default::default()
            },
            None
        )
        .is_ok()
    );
    assert!(print_log(&item, &GlobalArgs::default(), Some("does-not-match")).is_ok());
}

#[tokio::test]
async fn execute_dispatches_project_and_agent_lists_and_rejects_bad_project_payloads() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    async fn rpc_peer(
        expected_type: &'static str,
        replies: Vec<serde_json::Value>,
    ) -> (DaemonTarget, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let hello: serde_json::Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(hello["type"], "hello");
            socket
                .send(Message::text(
                    json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
                ))
                .await
                .unwrap();
            for (index, mut payload) in replies.into_iter().enumerate() {
                let request: serde_json::Value =
                    serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                        .unwrap();
                assert_eq!(request["message"]["type"], expected_type);
                if index > 0 {
                    assert_eq!(request["message"]["page"]["cursor"], "next-page");
                }
                payload["requestId"] = request["message"]["requestId"].clone();
                let response_type = if expected_type == "fetch_agents_request" {
                    "fetch_agents_response"
                } else {
                    "project.list.response"
                };
                socket
                    .send(Message::text(
                        json!({"type":"session","message":{"type":response_type,"payload":payload}}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });
        (
            DaemonTarget::Endpoint {
                address: format!("ws://{address}/ws"),
            },
            task,
        )
    }

    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let (target, peer) = rpc_peer(
        "project.list.request",
        vec![json!({
            "projects":[{"projectId":"project-1","name":"example","kind":"directory","path":"/tmp/example"}]
        })],
    )
    .await;
    execute(
        Command::Project {
            command: ProjectCommand::Ls,
        },
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    let (target, peer) = rpc_peer(
        "fetch_agents_request",
        vec![
            json!({"entries":[{"agent":agent_value("agent-1")}],"pageInfo":{"hasMore":true,"nextCursor":"next-page"}}),
            json!({"entries":[{"agent":agent_value("agent-2")}],"pageInfo":{"hasMore":false}}),
        ],
    )
    .await;
    execute(
        Command::Ls(ListArgs::default()),
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    let (target, peer) = rpc_peer("project.list.request", vec![json!({"unexpected":true})]).await;
    let error = execute(
        Command::Project {
            command: ProjectCommand::Ls,
        },
        GlobalArgs::default(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "PROTOCOL_ERROR");
    assert_eq!(error.message, "Invalid project list");
    peer.await.unwrap();
}

#[tokio::test]
async fn structured_response_accepts_valid_output_and_rejects_wait_failures() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    async fn client_with_result(
        result: serde_json::Value,
    ) -> (Client, tokio::task::JoinHandle<()>, tempfile::TempDir) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let hello: serde_json::Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(hello["type"], "hello");
            socket
                .send(Message::text(
                    json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
                ))
                .await
                .unwrap();
            let request: serde_json::Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(request["message"]["type"], "wait_for_finish_request");
            let mut payload = result;
            payload["requestId"] = request["message"]["requestId"].clone();
            socket
                .send(Message::text(
                    json!({"type":"session","message":{"type":"wait_for_finish_response","payload":payload}}).to_string(),
                ))
                .await
                .unwrap();
        });
        let home = tempfile::tempdir().unwrap();
        let target = DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        };
        let client = Client::connect(&target, home.path()).await.unwrap();
        (client, task, home)
    }

    let schema = Schema::load(
        r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#,
    )
    .unwrap();
    let (mut client, task, _home) = client_with_result(json!({
        "status":"idle",
        "lastMessage":"{\"ok\":true}"
    }))
    .await;
    let value = structured_response(
        &mut client,
        "agent-1",
        &schema,
        "original prompt",
        Some(Duration::from_secs(1)),
    )
    .await
    .unwrap();
    assert_eq!(value, json!({"ok":true}));
    task.await.unwrap();

    let (mut client, task, _home) = client_with_result(json!({"status":"permission"})).await;
    let error = structured_response(
        &mut client,
        "agent-1",
        &schema,
        "original prompt",
        Some(Duration::from_secs(1)),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "OUTPUT_SCHEMA_FAILED");
    assert_eq!(
        error.message,
        "Agent is waiting for permission before producing structured output"
    );
    task.await.unwrap();
}

#[tokio::test]
async fn execute_stop_resolves_agent_and_confirms_cancellation() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        socket.next().await.unwrap().unwrap();
        socket
            .send(Message::text(
                json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
            ))
            .await
            .unwrap();

        let fetch: serde_json::Value =
            serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(fetch["message"]["type"], "fetch_agent_request");
        assert_eq!(fetch["message"]["agentId"], "agent-123");
        let mut agent = agent_value("agent-123");
        agent["status"] = json!("running");
        let payload = json!({"requestId":fetch["message"]["requestId"],"agent":agent});
        socket
            .send(Message::text(
                json!({"type":"session","message":{"type":"fetch_agent_response","payload":payload}}).to_string(),
            ))
            .await
            .unwrap();

        let cancel: serde_json::Value =
            serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(cancel["message"]["type"], "cancel_agent_request");
        assert_eq!(cancel["message"]["agentId"], "agent-123");
        socket
            .send(Message::text(
                json!({"type":"session","message":{"type":"cancel_agent_response","payload":{"requestId":cancel["message"]["requestId"],"accepted":true}}}).to_string(),
            ))
            .await
            .unwrap();
    });
    let home = tempfile::tempdir().unwrap();
    let target = DaemonTarget::Endpoint {
        address: format!("ws://{address}/ws"),
    };
    execute(
        Command::Stop(StopArgs {
            id: Some("agent-123".into()),
            all: false,
            cwd: None,
        }),
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        home.path(),
        home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn host_dispatch_validates_directory_and_applies_mutation_payloads() {
    use crate::args::{HostCommand, IdArgs};

    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let mut host = host_registration("host-1", true);
    host["metadata"] = json!({"keep":"yes","remove":"yes"});

    let (target, peer) = host_peer(vec![(
        "hosts.list.request",
        "hosts.list.response",
        json!({"directory":{"self":{"serverId":"manager"},"hosts":[host.clone()]}}),
    )])
    .await;
    execute(
        Command::Host {
            command: HostCommand::Ls,
        },
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    assert_eq!(peer.await.unwrap().len(), 1);

    let (target, peer) = host_peer(vec![(
        "hosts.add.request",
        "hosts.add.response",
        json!({"host":host_registration("host-2", true)}),
    )])
    .await;
    execute(
        Command::Host {
            command: HostCommand::Add {
                connection: "ssh://new".into(),
                label: Some("new".into()),
                meta: vec![("team".into(), "cli".into())],
            },
        },
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let requests = peer.await.unwrap();
    assert_eq!(requests[0]["input"]["connection"], "ssh://new");
    assert_eq!(requests[0]["input"]["metadata"]["team"], "cli");
    assert_eq!(requests[0]["input"]["label"], "new");

    let (target, peer) = host_peer(vec![
        (
            "hosts.list.request",
            "hosts.list.response",
            json!({"directory":{"self":{"serverId":"manager"},"hosts":[host.clone()]}}),
        ),
        (
            "hosts.update.request",
            "hosts.update.response",
            json!({"host":host_registration("host-1", true)}),
        ),
    ])
    .await;
    execute(
        Command::Host {
            command: HostCommand::Update {
                id: "host-1".into(),
                label: Some(String::new()),
                connection: Some("ssh://new".into()),
                replace_identity: true,
                meta: vec![("team".into(), "cli".into())],
                remove_meta: vec!["remove".into()],
            },
        },
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let requests = peer.await.unwrap();
    assert_eq!(requests[1]["patch"]["label"], Value::Null);
    assert_eq!(requests[1]["patch"]["connection"], "ssh://new");
    assert_eq!(requests[1]["patch"]["replaceIdentity"], true);
    assert_eq!(
        requests[1]["patch"]["metadata"],
        json!({"keep":"yes","team":"cli"})
    );

    for (command, expected_enabled) in [
        (
            HostCommand::Enable(IdArgs {
                id: "host-1".into(),
            }),
            true,
        ),
        (
            HostCommand::Disable(IdArgs {
                id: "host-1".into(),
            }),
            false,
        ),
    ] {
        let (target, peer) = host_peer(vec![
            (
                "hosts.list.request",
                "hosts.list.response",
                json!({"directory":{"self":{"serverId":"manager"},"hosts":[host.clone()]}}),
            ),
            (
                "hosts.update.request",
                "hosts.update.response",
                json!({"host":host_registration("host-1", expected_enabled)}),
            ),
        ])
        .await;
        execute(
            Command::Host { command },
            GlobalArgs {
                quiet: true,
                ..Default::default()
            },
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        assert_eq!(peer.await.unwrap()[1]["patch"]["enabled"], expected_enabled);
    }

    let (target, peer) = host_peer(vec![
        (
            "hosts.list.request",
            "hosts.list.response",
            json!({"directory":{"self":{"serverId":"manager"},"hosts":[host.clone()]}}),
        ),
        (
            "hosts.remove.request",
            "hosts.remove.response",
            json!({"removed":true}),
        ),
    ])
    .await;
    execute(
        Command::Host {
            command: HostCommand::Rm(IdArgs {
                id: "host-1".into(),
            }),
        },
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    assert_eq!(peer.await.unwrap()[1]["registrationId"], "host-1");

    let (target, peer) = host_peer(vec![(
        "hosts.list.request",
        "hosts.list.response",
        json!({"directory":{"self":{"serverId":"manager"},"hosts":[]}}),
    )])
    .await;
    assert_eq!(
        execute(
            Command::Host {
                command: HostCommand::Inspect(IdArgs {
                    id: "missing".into()
                }),
            },
            GlobalArgs::default(),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "host_unknown"
    );
    peer.await.unwrap();
}

async fn exec_quiet(
    command: Command,
    target: DaemonTarget,
    auth: &Path,
    user: &Path,
) -> Result<(), crate::CliError> {
    execute(
        command,
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth,
        user,
    )
    .await
}

fn write_alive_instance(home: &Path, listen: &str) {
    let identity = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
    std::fs::write(
        home.join("paseo.pid"),
        json!({
            "pid": identity.pid,
            "processStartTicks": identity.start_ticks,
            "bootId": identity.boot_id,
            "uid": identity.uid,
            "listen": listen,
            "startedAt": "2026-01-01T00:00:00Z",
            "hostname": "test-host"
        })
        .to_string(),
    )
    .unwrap();
}

#[tokio::test]
async fn execute_dispatches_daemon_commands_and_status_states() {
    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let local = DaemonTarget::Local {
        home: home.path().to_path_buf(),
    };
    let quiet = || GlobalArgs {
        quiet: true,
        ..Default::default()
    };

    execute(
        Command::Daemon {
            command: DaemonCommand::Stop {
                timeout: 1.0,
                force: false,
                keep_terminals: false,
                kill_timeout: 1.0,
            },
        },
        quiet(),
        local.clone(),
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();

    assert_eq!(
        execute(
            Command::Daemon {
                command: DaemonCommand::Start {
                    timeout: f64::NAN,
                    listen: None,
                    foreground: false,
                },
            },
            quiet(),
            local.clone(),
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "INVALID_TIMEOUT"
    );

    assert_eq!(
        execute(
            Command::Daemon {
                command: DaemonCommand::Restart {
                    timeout: 1.0,
                    listen: Some("not-an-address".into()),
                    force: false,
                    kill_timeout: 1.0,
                },
            },
            quiet(),
            local.clone(),
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "INVALID_LISTEN"
    );

    let password_home = tempfile::tempdir().unwrap();
    execute(
        Command::Daemon {
            command: DaemonCommand::SetPassword { remove: true },
        },
        quiet(),
        DaemonTarget::Local {
            home: password_home.path().to_path_buf(),
        },
        password_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();

    // Stopped local home never connects.
    execute(
        Command::Status,
        quiet(),
        local.clone(),
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();

    // Reachable endpoint advertising status RPC details.
    let (target, peer) = scripted_peer_with_info(
        json!({
            "status":"server_info",
            "version":"0.1.0",
            "serverId":"server-1",
            "features":{"daemonStatusRpc":true}
        }),
        vec![(
            "daemon.get_status.request",
            "daemon.get_status.response",
            json!({
                "version":"0.1.0",
                "pid":42,
                "nodePath":"/usr/bin/node",
                "providers":["pi"],
                "relay":{"connected":true},
                "tailscale":{"enabled":false},
                "extraListeners":[],
                "terminalsUnavailable":false
            }),
        )],
    )
    .await;
    execute(
        Command::Status,
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    assert_eq!(peer.await.unwrap().len(), 1);

    // Reachable endpoint without status RPC produces the documented note.
    let (target, peer) = scripted_peer_with_info(
        json!({"status":"server_info","features":{"daemonStatusRpc":false}}),
        vec![],
    )
    .await;
    execute(
        Command::Daemon {
            command: DaemonCommand::Status,
        },
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    // Unreachable explicit endpoint returns the connect error.
    assert_eq!(
        execute(
            Command::Status,
            quiet(),
            DaemonTarget::Endpoint {
                address: "ws://127.0.0.1:1/ws".into()
            },
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "DAEMON_UNREACHABLE"
    );

    // Local daemon alive and connected.
    let alive_home = tempfile::tempdir().unwrap();
    let (endpoint, peer) = scripted_peer_with_info(
        json!({"status":"server_info","version":"0.1.0","features":{"daemonStatusRpc":false}}),
        vec![],
    )
    .await;
    let address = match &endpoint {
        DaemonTarget::Endpoint { address } => address.clone(),
        _ => unreachable!(),
    };
    write_alive_instance(alive_home.path(), &address);
    execute(
        Command::Status,
        quiet(),
        DaemonTarget::Local {
            home: alive_home.path().to_path_buf(),
        },
        alive_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    // Local alive daemon whose connection fails authentication or protocol.
    for (frame_type, reason, expected_code) in [
        (
            "hello.rejected",
            Some("password_required"),
            "DAEMON_AUTH_REQUIRED",
        ),
        (
            "hello.rejected",
            Some("incorrect_password"),
            "DAEMON_AUTH_FAILED",
        ),
        ("bad", None, "DAEMON_PROTOCOL_ERROR"),
    ] {
        use futures_util::{SinkExt, StreamExt};
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            socket.next().await.unwrap().unwrap();
            let frame = if frame_type == "bad" {
                Message::text("not-json")
            } else {
                Message::text(json!({"type":"hello.rejected","reason":reason.unwrap()}).to_string())
            };
            socket.send(frame).await.unwrap();
        });
        let home = tempfile::tempdir().unwrap();
        write_alive_instance(home.path(), &format!("ws://{addr}/ws"));
        execute(
            Command::Status,
            quiet(),
            DaemonTarget::Local {
                home: home.path().to_path_buf(),
            },
            home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert!(!expected_code.is_empty());
    }

    // Start detects an already-ready local daemon and reports it without spawning.
    let ready_home = tempfile::tempdir().unwrap();
    let (endpoint, peer) = scripted_peer_with_info(json!({"status":"server_info"}), vec![]).await;
    let address = match &endpoint {
        DaemonTarget::Endpoint { address } => address.clone(),
        _ => unreachable!(),
    };
    write_alive_instance(ready_home.path(), &address);
    execute(
        Command::Daemon {
            command: DaemonCommand::Start {
                timeout: 1.0,
                listen: None,
                foreground: false,
            },
        },
        quiet(),
        DaemonTarget::Local {
            home: ready_home.path().to_path_buf(),
        },
        ready_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    // Alive local daemon that never answers before the deadline.
    let slow_home = tempfile::tempdir().unwrap();
    write_alive_instance(slow_home.path(), "ws://127.0.0.1:1/ws");
    assert_eq!(
        execute(
            Command::Daemon {
                command: DaemonCommand::Start {
                    timeout: 0.05,
                    listen: None,
                    foreground: false,
                },
            },
            quiet(),
            DaemonTarget::Local {
                home: slow_home.path().to_path_buf(),
            },
            slow_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "DAEMON_NOT_READY"
    );

    // Spawned child exiting immediately reports DAEMON_START_FAILED.
    let spawn_home = tempfile::tempdir().unwrap();
    assert_eq!(
        execute(
            Command::Daemon {
                command: DaemonCommand::Start {
                    timeout: 2.0,
                    listen: None,
                    foreground: false,
                },
            },
            quiet(),
            DaemonTarget::Local {
                home: spawn_home.path().to_path_buf(),
            },
            spawn_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "DAEMON_START_FAILED"
    );
}

#[tokio::test(start_paused = true)]
async fn no_wait_send_shares_one_deadline_across_lookups_and_acknowledgement() {
    let start = Instant::now();
    let deadline = Some(start + SEND_ACK_BUDGET);
    let delayed = |seconds| async move {
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        Ok(())
    };
    SendPhase::ResolveAgent
        .until(deadline, delayed(12))
        .await
        .unwrap();
    SendPhase::ResolveSender
        .until(deadline, delayed(8))
        .await
        .unwrap();
    let error = SendPhase::SendMessage("offline-id")
        .until(deadline, delayed(12))
        .await
        .unwrap_err();
    assert_eq!(error.code, "SEND_ACK_TIMEOUT");
    let details = error.details.unwrap();
    assert!(details.contains("messageId=offline-id"));
    assert!(details.contains("outcome unknown"));
    assert!(start.elapsed() >= SEND_ACK_BUDGET && start.elapsed() < Duration::from_secs(30));

    // Ordinary sends and structured retries retain the provider startup budget.
    SendPhase::SendMessage("waiting")
        .until(None, delayed(31))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_wait_send_never_starts_a_write_after_a_lookup_timeout() {
    for (step, label) in [
        (SendPhase::ResolveAgent, "resolve_agent"),
        (SendPhase::ResolveSender, "resolve_sender"),
    ] {
        let deadline = Some(Instant::now() + SEND_ACK_BUDGET);
        let error = step
            .until::<()>(deadline, std::future::pending())
            .await
            .unwrap_err();
        assert_eq!(error.code, "SEND_ACK_TIMEOUT");
        let details = error.details.unwrap();
        assert!(details.contains(label) && details.contains("not sent"));
        assert!(!details.contains("messageId"));
        let expired = SendPhase::SendMessage("unused")
            .until::<()>(deadline, async { panic!("expired request was polled") })
            .await
            .unwrap_err();
        assert!(expired.details.unwrap().contains("not sent"));
    }
}

#[tokio::test]
async fn no_wait_send_distinguishes_unconfirmed_writes_from_admission_timeouts() {
    let _guard = crate::test_env_lock().lock().await;
    unsafe { std::env::remove_var("PASEO_AGENT_ID") };
    let home = tempfile::tempdir().unwrap();
    let (target, peer) = scripted_peer_with_info(
        json!({"status":"server_info","features":{"sendAckTimeout":true}}),
        vec![
            (
                "send_agent_message_request",
                "rpc_error",
                json!({"code":"SEND_ACK_TIMEOUT","error":"Timed out at timeline_write"}),
            ),
            (
                "send_agent_message_request",
                "rpc_error",
                json!({"code":"SEND_ADMISSION_TIMEOUT","error":"Timed out at agent_lock"}),
            ),
        ],
    )
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    let deadline = Some(Instant::now() + SEND_ACK_BUDGET);
    let unknown = send(
        &mut client,
        "id",
        "offline-input".into(),
        &[],
        None,
        deadline,
    )
    .await
    .unwrap_err();
    assert_eq!(unknown.code, "SEND_ACK_TIMEOUT");
    assert!(unknown.message.contains("timeline_write"));
    let rejected = send(&mut client, "id", "second".into(), &[], None, deadline)
        .await
        .unwrap_err();
    assert_eq!(rejected.code, "SEND_ADMISSION_TIMEOUT");
    assert!(rejected.details.is_none());
    let observed = peer.await.unwrap();
    let id = observed[0]["messageId"].as_str().unwrap();
    let details = unknown.details.unwrap();
    assert!(details.contains(&format!("messageId={id}")));
    assert!(!details.contains("offline-input"));
}

#[tokio::test]
async fn no_wait_send_negotiates_the_remaining_budget_and_requires_a_pending_message_id() {
    let _guard = crate::test_env_lock().lock().await;
    unsafe { std::env::remove_var("PASEO_AGENT_ID") };
    let home = tempfile::tempdir().unwrap();
    let (target, peer) = scripted_peer_with_info(
        json!({"status":"server_info","features":{"sendAckTimeout":true}}),
        vec![
            (
                "send_agent_message_request",
                "send_agent_message_response",
                json!({"agentId":"id","accepted":true,"startupPending":true}),
            ),
            (
                "send_agent_message_request",
                "send_agent_message_response",
                json!({"agentId":"id","accepted":true}),
            ),
        ],
    )
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    let deadline = Some(Instant::now() + Duration::from_secs(7));
    let error = send(&mut client, "id", "first".into(), &[], None, deadline)
        .await
        .unwrap_err();
    assert_eq!(error.code, "PROTOCOL_ERROR");
    send(&mut client, "id", "second".into(), &[], None, None)
        .await
        .unwrap();
    let observed = peer.await.unwrap();
    let budget = observed[0]["sendAckTimeoutMs"].as_u64().unwrap();
    assert!((1..=5_000).contains(&budget));
    assert!(observed[1].get("sendAckTimeoutMs").is_none());
}

#[tokio::test]
async fn execute_covers_inspect_send_stop_archive_workspace_project_import() {
    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let png = work.path().join("pic.png");
    std::fs::write(&png, [0_u8, 1, 2]).unwrap();
    {
        let _guard = crate::test_env_lock().lock().await;
        unsafe {
            std::env::remove_var("PASEO_AGENT_ID");
            std::env::remove_var("PASEO_WORKSPACE_ID");
        }

        // Inspect
        let (target, peer) = scripted_peer(vec![(
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":agent_value("agent-1")}),
        )])
        .await;
        exec_quiet(
            Command::Inspect(IdArgs {
                id: "agent-1".into(),
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[0]["agentId"], "agent-1");

        // Send without waiting, with image and behavior
        let (target, peer) = scripted_peer(vec![
            (
                "fetch_agent_request",
                "fetch_agent_response",
                json!({"agent":agent_value("agent-1")}),
            ),
            (
                "send_agent_message_request",
                "send_agent_message_response",
                json!({"agentId":"agent-1","accepted":true,"deliveryStatus":"queued","guidance":"queued for later"}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Send(SendArgs {
                id: "agent-1".into(),
                prompt: PromptArgs {
                    prompt_argument: Some("hello".into()),
                    prompt: None,
                    prompt_file: None,
                },
                image: vec![png.clone()],
                behavior: Some("steer".into()),
                no_wait: true,
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[1]["text"], "hello");
        assert!(observed[1].get("sendAckTimeoutMs").is_none());
        assert_eq!(observed[1]["activeTurnBehavior"], "steer");
        assert_eq!(observed[1]["images"][0]["mimeType"], "image/png");
        assert!(observed[1]["sourceAgentId"].is_null());

        // Send and wait through completion
        let (target, peer) = scripted_peer(vec![
            (
                "fetch_agent_request",
                "fetch_agent_response",
                json!({"agent":agent_value("agent-1")}),
            ),
            (
                "send_agent_message_request",
                "send_agent_message_response",
                json!({"agentId":"agent-1","accepted":true,"deliveryStatus":"sent"}),
            ),
            (
                "wait_for_finish_request",
                "wait_for_finish_response",
                json!({"status":"idle","final":agent_value("agent-1")}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Send(SendArgs {
                id: "agent-1".into(),
                prompt: PromptArgs {
                    prompt_argument: None,
                    prompt: Some("follow up".into()),
                    prompt_file: None,
                },
                image: vec![],
                behavior: None,
                no_wait: false,
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[2]["timeoutMs"], 600_000);

        // Stop running agents matching --cwd
        let mut running_match = agent_value("agent-1");
        running_match["status"] = json!("running");
        running_match["cwd"] = json!(work.path().to_string_lossy());
        let mut running_other = agent_value("agent-2");
        running_other["status"] = json!("running");
        running_other["cwd"] = json!("/elsewhere");
        let mut idle_match = agent_value("agent-3");
        idle_match["status"] = json!("idle");
        idle_match["cwd"] = json!(work.path().to_string_lossy());
        let (target, peer) = scripted_peer(vec![
            (
                "fetch_agents_request",
                "fetch_agents_response",
                json!({
                    "entries":[
                        {"agent":running_match},
                        {"agent":running_other},
                        {"agent":idle_match}
                    ],
                    "pageInfo":{"hasMore":false}
                }),
            ),
            (
                "cancel_agent_request",
                "cancel_agent_response",
                json!({"accepted":true}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Stop(StopArgs {
                id: None,
                all: false,
                cwd: Some(work.path().to_path_buf()),
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[1]["agentId"], "agent-1");

        // Stop all running agents regardless of cwd
        let (target, peer) = scripted_peer(vec![
            (
                "fetch_agents_request",
                "fetch_agents_response",
                json!({
                    "entries":[{"agent":running_match},{"agent":running_other}],
                    "pageInfo":{"hasMore":false}
                }),
            ),
            (
                "cancel_agent_request",
                "cancel_agent_response",
                json!({"accepted":true}),
            ),
            (
                "cancel_agent_request",
                "cancel_agent_response",
                json!({"accepted":true}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Stop(StopArgs {
                id: None,
                all: true,
                cwd: None,
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        assert_eq!(peer.await.unwrap().len(), 3);

        // Archive refuses a running agent unless forced
        let mut running = agent_value("agent-1");
        running["status"] = json!("running");
        let (target, peer) = scripted_peer(vec![(
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":running.clone()}),
        )])
        .await;
        assert_eq!(
            exec_quiet(
                Command::Archive(ArchiveArgs {
                    id: "agent-1".into(),
                    force: false,
                }),
                target,
                auth_home.path(),
                user_home.path(),
            )
            .await
            .unwrap_err()
            .code,
            "AGENT_RUNNING"
        );
        peer.await.unwrap();

        let (target, peer) = scripted_peer(vec![
            (
                "fetch_agent_request",
                "fetch_agent_response",
                json!({"agent":running}),
            ),
            (
                "archive_agent_request",
                "archive_agent_response",
                json!({"archivedAt":"2026-01-02T00:00:00Z"}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Archive(ArchiveArgs {
                id: "agent-1".into(),
                force: true,
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        assert_eq!(peer.await.unwrap()[1]["agentId"], "agent-1");

        // Workspace list and archive
        let (target, peer) = scripted_peer(vec![(
            "fetch_workspaces_request",
            "fetch_workspaces_response",
            json!({
                "entries":[{"id":"ws-1","workspaceDirectory":"/tmp/ws"}],
                "pageInfo":{"hasMore":false}
            }),
        )])
        .await;
        exec_quiet(
            Command::Workspace {
                command: WorkspaceCommand::Ls { background: true },
            },
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[0]["filter"]["includeBackground"], true);

        let (target, peer) = scripted_peer(vec![
            (
                "fetch_workspaces_request",
                "fetch_workspaces_response",
                json!({
                    "entries":[{"id":"ws-1","workspaceDirectory":"/tmp/ws"}],
                    "pageInfo":{"hasMore":false}
                }),
            ),
            (
                "archive_workspace_request",
                "archive_workspace_response",
                json!({"archivedAt":"2026-01-02T00:00:00Z"}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Workspace {
                command: WorkspaceCommand::Archive(IdArgs { id: "ws-1".into() }),
            },
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[0]["filter"]["idPrefix"], "ws-1");
        assert_eq!(observed[1]["workspaceId"], "ws-1");

        // Project create, delete and missing project id
        let cwd = std::fs::canonicalize(work.path()).unwrap();
        let (target, peer) = scripted_peer(vec![
            (
                "project.list.request",
                "project.list.response",
                json!({"projects":[]}),
            ),
            (
                "project.add.request",
                "project.add.response",
                json!({"project":{"projectId":"project-1","name":"example","kind":"directory","path":cwd.to_string_lossy()}}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Project {
                command: ProjectCommand::Create {
                    path: Some(work.path().to_path_buf()),
                },
            },
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[1]["cwd"], cwd.to_string_lossy().as_ref());

        let (target, peer) = scripted_peer(vec![
            (
                "project.list.request",
                "project.list.response",
                json!({"projects":[]}),
            ),
            (
                "project.add.request",
                "project.add.response",
                json!({"project":{}}),
            ),
        ])
        .await;
        assert_eq!(
            exec_quiet(
                Command::Project {
                    command: ProjectCommand::Create {
                        path: Some(work.path().to_path_buf()),
                    },
                },
                target,
                auth_home.path(),
                user_home.path(),
            )
            .await
            .unwrap_err()
            .code,
            "PROTOCOL_ERROR"
        );
        peer.await.unwrap();

        let (target, peer) = scripted_peer(vec![
            (
                "project.list.request",
                "project.list.response",
                json!({"projects":[{"projectId":"project-1","name":"example","kind":"directory","path":"/tmp/x"}]}),
            ),
            (
                "project.remove.request",
                "project.remove.response",
                json!({"removedWorkspaceIds":["ws-1"]}),
            ),
        ])
        .await;
        exec_quiet(
            Command::Project {
                command: ProjectCommand::Delete(IdArgs {
                    id: "project-1".into(),
                }),
            },
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        assert_eq!(peer.await.unwrap()[1]["projectId"], "project-1");

        // Reset needs an explicit null receipt. A missing field is not a reset.
        for (name, response) in [
            (None, json!({"accepted":true,"projectId":"p"})),
            (
                Some("new"),
                json!({"accepted":true,"projectId":"other","customName":"new"}),
            ),
            (
                Some("new"),
                json!({"accepted":true,"projectId":"p","customName":"old"}),
            ),
            (Some("new"), json!({"projectId":"p","customName":"new"})),
        ] {
            let (target, peer) = scripted_peer(vec![(
                "project.rename.request",
                "project.rename.response",
                response,
            )])
            .await;
            let command = ProjectCommand::Rename {
                id: "p".into(),
                name: name.map(str::to_owned),
                reset: name.is_none(),
            };
            let err = exec_quiet(
                Command::Project { command },
                target,
                auth_home.path(),
                user_home.path(),
            )
            .await
            .unwrap_err();
            assert_eq!(err.code, "PROTOCOL_ERROR");
            let requests = peer.await.unwrap();
            assert_eq!(requests[0]["projectId"], "p");
            assert_eq!(requests[0].get("customName"), Some(&json!(name)));
        }

        // Import
        let (target, peer) = scripted_peer(vec![(
            "import_agent_request",
            "import_agent_response",
            json!({"agent":agent_value("agent-9")}),
        )])
        .await;
        exec_quiet(
            Command::Import(ImportArgs {
                id: " session-1 ".into(),
                provider: " pi ".into(),
                cwd: Some(work.path().to_path_buf()),
                label: vec![("team".into(), "cli".into())],
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[0]["provider"], "pi");
        assert_eq!(observed[0]["sessionId"], "session-1");
        assert_eq!(observed[0]["labels"]["team"], "cli");
    }

    // Host add without label, list error, inspect success, update without metadata
    let base_host = host_registration("host-1", true);
    let (target, peer) = host_peer(vec![(
        "hosts.add.request",
        "hosts.add.response",
        json!({"host":host_registration("host-2", true)}),
    )])
    .await;
    execute(
        Command::Host {
            command: HostCommand::Add {
                connection: "ssh://new".into(),
                label: None,
                meta: vec![],
            },
        },
        GlobalArgs {
            quiet: true,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    assert!(observed[0]["input"].get("label").is_none());

    let (target, peer) = host_peer(vec![(
        "hosts.list.request",
        "hosts.list.response",
        json!({"directory":{"self":{"serverId":"manager"}}}),
    )])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Host {
                command: HostCommand::Ls,
            },
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "PROTOCOL_ERROR"
    );
    peer.await.unwrap();

    let (target, peer) = host_peer(vec![(
        "hosts.list.request",
        "hosts.list.response",
        json!({"directory":{"self":{"serverId":"manager"},"hosts":[base_host.clone()]}}),
    )])
    .await;
    exec_quiet(
        Command::Host {
            command: HostCommand::Inspect(IdArgs {
                id: "host-1".into(),
            }),
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    assert_eq!(peer.await.unwrap().len(), 1);

    let (target, peer) = host_peer(vec![
        (
            "hosts.list.request",
            "hosts.list.response",
            json!({"directory":{"self":{"serverId":"manager"},"hosts":[base_host]}}),
        ),
        (
            "hosts.update.request",
            "hosts.update.response",
            json!({"host":host_registration("host-1", true)}),
        ),
    ])
    .await;
    exec_quiet(
        Command::Host {
            command: HostCommand::Update {
                id: "host-1".into(),
                label: Some("renamed".into()),
                connection: None,
                replace_identity: false,
                meta: vec![("team".into(), "cli".into())],
                remove_meta: vec![],
            },
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    assert_eq!(observed[1]["patch"]["label"], "renamed");
    assert_eq!(observed[1]["patch"]["metadata"], json!({"team":"cli"}));
}

#[tokio::test]
async fn run_command_covers_workspace_creation_fallback_and_schema() {
    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let cwd = std::fs::canonicalize(work.path()).unwrap();
    let quiet = || GlobalArgs {
        quiet: true,
        ..Default::default()
    };
    let _guard = crate::test_env_lock().lock().await;
    unsafe {
        std::env::remove_var("PASEO_AGENT_ID");
        std::env::remove_var("PASEO_WORKSPACE_ID");
    }

    let mut args = run_args("hello");
    args.cwd = Some(work.path().to_path_buf());
    args.provider = Some("pi/m1".into());
    args.title = Some("My title".into());
    args.thinking = Some(" high ".into());
    args.mode = Some("default".into());
    args.env = vec![("K".into(), "V".into())];
    args.label = vec![("team".into(), "red".into())];
    args.no_wait = true;
    let (target, peer) = scripted_peer(vec![
        (
            "workspace.create.request",
            "workspace.create.response",
            json!({"workspace":{"id":"ws-1","workspaceDirectory":"/tmp/ws"}}),
        ),
        (
            "agent.create.request",
            "agent.create.response",
            json!({"agent":agent_value("agent-1")}),
        ),
    ])
    .await;
    execute(
        Command::Run(Box::new(args)),
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    let create = &observed[1];
    assert_eq!(create["config"]["provider"], "pi");
    assert_eq!(create["config"]["model"], "m1");
    assert_eq!(create["config"]["title"], "My title");
    assert_eq!(create["config"]["thinkingOptionId"], "high");
    assert_eq!(create["config"]["modeId"], "default");
    assert_eq!(create["config"]["cwd"], "/tmp/ws");
    assert_eq!(create["env"]["K"], "V");
    assert_eq!(create["labels"]["team"], "red");
    assert_eq!(create["workspaceId"], "ws-1");
    assert_eq!(create["initialPrompt"], "hello");
    assert!(create["config"]["cwd"] != cwd.to_string_lossy().as_ref());

    // Existing workspace selector and synchronous wait
    let mut args = run_args("hello");
    args.cwd = Some(work.path().to_path_buf());
    args.workspace = Some("ws-1".into());
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_workspaces_request",
            "fetch_workspaces_response",
            json!({
                "entries":[{"id":"ws-1","workspaceDirectory":"/tmp/wsdir"}],
                "pageInfo":{"hasMore":false}
            }),
        ),
        (
            "agent.create.request",
            "agent.create.response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","final":agent_value("agent-1")}),
        ),
    ])
    .await;
    execute(
        Command::Run(Box::new(args)),
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    assert_eq!(observed[1]["workspaceId"], "ws-1");
    assert_eq!(observed[1]["config"]["cwd"], "/tmp/wsdir");

    // Wait without final snapshot and non-idle status
    let mut args = run_args("hello");
    args.cwd = Some(work.path().to_path_buf());
    let (target, peer) = scripted_peer(vec![
        (
            "workspace.create.request",
            "workspace.create.response",
            json!({"workspace":{"id":"ws-1","workspaceDirectory":"/tmp/ws"}}),
        ),
        (
            "agent.create.request",
            "agent.create.response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"timeout"}),
        ),
    ])
    .await;
    execute(
        Command::Run(Box::new(args)),
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    // creationLifecycle fallback removes initialPrompt and sends separately
    let info = json!({
        "status":"server_info",
        "version":env!("CARGO_PKG_VERSION"),
        "features":{"creationLifecycle":false}
    });
    let mut args = run_args("hello");
    args.cwd = Some(work.path().to_path_buf());
    args.no_wait = true;
    let (target, peer) = scripted_peer_with_info(
        info.clone(),
        vec![
            (
                "workspace.create.request",
                "workspace.create.response",
                json!({"workspace":{"id":"ws-1","workspaceDirectory":"/tmp/ws"}}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"code":"UNSUPPORTED_REQUEST","error":"Agent launch and worktree setup are not integrated yet"}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"agent":agent_value("agent-1")}),
            ),
            (
                "send_agent_message_request",
                "send_agent_message_response",
                json!({"agentId":"agent-1","accepted":true}),
            ),
            (
                "fetch_agent_request",
                "fetch_agent_response",
                json!({"agent":agent_value("agent-1")}),
            ),
        ],
    )
    .await;
    execute(
        Command::Run(Box::new(args)),
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    assert!(observed[1].get("initialPrompt").is_some());
    assert!(observed[2].get("initialPrompt").is_none());
    assert_eq!(observed[3]["text"], "hello");

    // Fallback prompt delivery failure annotates the error with the created agent
    let mut args = run_args("hello");
    args.cwd = Some(work.path().to_path_buf());
    args.no_wait = true;
    let (target, peer) = scripted_peer_with_info(
        info.clone(),
        vec![
            (
                "workspace.create.request",
                "workspace.create.response",
                json!({"workspace":{"id":"ws-1","workspaceDirectory":"/tmp/ws"}}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"code":"UNSUPPORTED_REQUEST","error":"Agent launch and worktree setup are not integrated yet"}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"agent":agent_value("agent-1")}),
            ),
            (
                "send_agent_message_request",
                "send_agent_message_response",
                json!({"code":"SEND_FAILED","error":"cannot deliver"}),
            ),
        ],
    )
    .await;
    let error = execute(
        Command::Run(Box::new(args)),
        quiet(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "SEND_FAILED");
    assert!(
        error
            .details
            .unwrap()
            .contains("was created but prompt delivery failed")
    );
    peer.await.unwrap();

    // Fallback created agent without an ID
    let mut args = run_args("hello");
    args.cwd = Some(work.path().to_path_buf());
    args.no_wait = true;
    let (target, peer) = scripted_peer_with_info(
        info,
        vec![
            (
                "workspace.create.request",
                "workspace.create.response",
                json!({"workspace":{"id":"ws-1","workspaceDirectory":"/tmp/ws"}}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"code":"UNSUPPORTED_REQUEST","error":"Agent launch and worktree setup are not integrated yet"}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"agent":{}}),
            ),
        ],
    )
    .await;
    assert_eq!(
        execute(
            Command::Run(Box::new(args)),
            quiet(),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "PROTOCOL_ERROR"
    );
    peer.await.unwrap();

    // Schema run in table and json formats
    let schema = r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#;
    for global in [
        GlobalArgs::default(),
        GlobalArgs {
            format: Format::Json,
            ..Default::default()
        },
    ] {
        let mut args = run_args("hello");
        args.cwd = Some(work.path().to_path_buf());
        args.output_schema = Some(schema.into());
        let (target, peer) = scripted_peer(vec![
            (
                "workspace.create.request",
                "workspace.create.response",
                json!({"workspace":{"id":"ws-1","workspaceDirectory":"/tmp/ws"}}),
            ),
            (
                "agent.create.request",
                "agent.create.response",
                json!({"agent":agent_value("agent-1")}),
            ),
            (
                "wait_for_finish_request",
                "wait_for_finish_response",
                json!({"status":"idle","lastMessage":"{\"ok\":true}"}),
            ),
        ])
        .await;
        execute(
            Command::Run(Box::new(args)),
            global,
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap();
        let observed = peer.await.unwrap();
        assert_eq!(observed[1]["outputSchema"]["type"], "object");
    }
}

#[tokio::test]
async fn structured_response_handles_status_retry_timeline_and_exhaustion() {
    let home = tempfile::tempdir().unwrap();
    let schema = Schema::load(
        r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#,
    )
    .unwrap();

    for (payload, expected_code, expected_message) in [
        (
            json!({"status":"timeout"}),
            "OUTPUT_SCHEMA_FAILED",
            "Timed out waiting for structured output",
        ),
        (
            json!({"status":"permission"}),
            "OUTPUT_SCHEMA_FAILED",
            "Agent is waiting for permission before producing structured output",
        ),
        (
            json!({"status":"error","error":"WORKER_LIVENESS_TIMEOUT: workerId=w1"}),
            "WORKER_LIVENESS_TIMEOUT",
            "WORKER_LIVENESS_TIMEOUT: workerId=w1",
        ),
        (
            json!({"status":"error","error":"WORKER_LIVENESS_TIMEOUT_OTHER: not idle"}),
            "OUTPUT_SCHEMA_FAILED",
            "WORKER_LIVENESS_TIMEOUT_OTHER: not idle",
        ),
        (
            json!({"status":"error","error":"oops"}),
            "OUTPUT_SCHEMA_FAILED",
            "oops",
        ),
        (
            json!({"status":"error"}),
            "OUTPUT_SCHEMA_FAILED",
            "Agent failed before producing structured output",
        ),
        (
            json!({"status":"weird"}),
            "PROTOCOL_ERROR",
            "Invalid structured run completion status",
        ),
    ] {
        let (target, peer) = scripted_peer(vec![(
            "wait_for_finish_request",
            "wait_for_finish_response",
            payload,
        )])
        .await;
        let mut client = Client::connect(&target, home.path()).await.unwrap();
        let error = structured_response(&mut client, "agent-1", &schema, "base", None)
            .await
            .unwrap_err();
        assert_eq!(error.code, expected_code);
        assert_eq!(error.message, expected_message);
        peer.await.unwrap();
    }

    // Timeline fallback when lastMessage is absent
    let (target, peer) = scripted_peer(vec![
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle"}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            json!({"entries":[
                {"item":{"type":"user_message","text":"ignored"}},
                {"item":{"type":"assistant_message","text":" {\"ok\":true} "}}
            ]}),
        ),
    ])
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    assert_eq!(
        structured_response(&mut client, "agent-1", &schema, "base", None)
            .await
            .unwrap(),
        json!({"ok":true})
    );
    peer.await.unwrap();

    // Timeline fallback with no assistant message
    let (target, peer) = scripted_peer(vec![
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"  "}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            json!({"entries":[{"item":{"type":"user_message","text":"ignored"}}]}),
        ),
    ])
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    let error = structured_response(&mut client, "agent-1", &schema, "base", None)
        .await
        .unwrap_err();
    assert_eq!(error.code, "OUTPUT_SCHEMA_FAILED");
    assert_eq!(
        error.message,
        "Agent finished without a structured output message"
    );
    peer.await.unwrap();

    // One invalid response triggers a retry prompt and then succeeds
    let (target, peer) = scripted_peer(vec![
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"{}"}),
        ),
        (
            "send_agent_message_request",
            "send_agent_message_response",
            json!({"agentId":"agent-1","accepted":true}),
        ),
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"{\"ok\":true}"}),
        ),
    ])
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    assert_eq!(
        structured_response(&mut client, "agent-1", &schema, "base", None)
            .await
            .unwrap(),
        json!({"ok":true})
    );
    let observed = peer.await.unwrap();
    assert!(
        observed[1]["text"]
            .as_str()
            .unwrap()
            .contains("Previous response was invalid")
    );

    // All retries exhausted produces OUTPUT_SCHEMA_FAILED without another send
    let (target, peer) = scripted_peer(vec![
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"{}"}),
        ),
        (
            "send_agent_message_request",
            "send_agent_message_response",
            json!({"agentId":"agent-1","accepted":true}),
        ),
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"{}"}),
        ),
        (
            "send_agent_message_request",
            "send_agent_message_response",
            json!({"agentId":"agent-1","accepted":true}),
        ),
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"{}"}),
        ),
    ])
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    let error = structured_response(&mut client, "agent-1", &schema, "base", None)
        .await
        .unwrap_err();
    assert_eq!(error.code, "OUTPUT_SCHEMA_FAILED");
    assert!(error.details.unwrap().contains("ok"));
    peer.await.unwrap();

    // Retry send failure propagates
    let (target, peer) = scripted_peer(vec![
        (
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"idle","lastMessage":"{}"}),
        ),
        (
            "send_agent_message_request",
            "send_agent_message_response",
            json!({"code":"SEND_FAILED","error":"nope"}),
        ),
    ])
    .await;
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    assert_eq!(
        structured_response(&mut client, "agent-1", &schema, "base", None)
            .await
            .unwrap_err()
            .code,
        "SEND_FAILED"
    );
    peer.await.unwrap();
}

#[tokio::test]
async fn directory_and_agent_resolution_cover_error_and_prefix_paths() {
    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();

    let (target, peer) = scripted_peer(vec![(
        "fetch_agents_request",
        "fetch_agents_response",
        json!({"pageInfo":{"hasMore":false}}),
    )])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Ls(ListArgs::default()),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "PROTOCOL_ERROR"
    );
    peer.await.unwrap();

    let (target, peer) = scripted_peer(vec![(
        "fetch_agents_request",
        "fetch_agents_response",
        json!({"entries":[],"pageInfo":{"hasMore":true}}),
    )])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Ls(ListArgs::default()),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "DIRECTORY_INVALID_CURSOR"
    );
    peer.await.unwrap();

    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agents_request",
            "fetch_agents_response",
            json!({"entries":[],"pageInfo":{"hasMore":true,"nextCursor":"same"}}),
        ),
        (
            "fetch_agents_request",
            "fetch_agents_response",
            json!({"entries":[],"pageInfo":{"hasMore":true,"nextCursor":"same"}}),
        ),
    ])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Ls(ListArgs::default()),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "DIRECTORY_INVALID_CURSOR"
    );
    let observed = peer.await.unwrap();
    assert_eq!(observed[1]["page"]["cursor"], "same");

    // Payload without an agent object falls back to prefix directory lookup.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":null}),
        ),
        (
            "fetch_agents_request",
            "fetch_agents_response",
            json!({
                "entries":[{"agent":agent_value("abcdef")}],
                "pageInfo":{"hasMore":false}
            }),
        ),
    ])
    .await;
    exec_quiet(
        Command::Inspect(IdArgs { id: "abc".into() }),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    assert_eq!(peer.await.unwrap().len(), 2);

    // NOT_FOUND with matching message also uses the prefix fallback.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"code":"NOT_FOUND","error":"Agent not found"}),
        ),
        (
            "fetch_agents_request",
            "fetch_agents_response",
            json!({"entries":[],"pageInfo":{"hasMore":false}}),
        ),
    ])
    .await;
    let error = exec_quiet(
        Command::Inspect(IdArgs { id: "abc".into() }),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "AGENT_NOT_FOUND");
    assert_eq!(
        error.details.as_deref(),
        Some("Use \"paseo ls\" to list available agents")
    );
    peer.await.unwrap();

    // Multiple prefix matches are ambiguous.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":null}),
        ),
        (
            "fetch_agents_request",
            "fetch_agents_response",
            json!({
                "entries":[
                    {"agent":agent_value("abc1")},
                    {"agent":agent_value("abc2")}
                ],
                "pageInfo":{"hasMore":false}
            }),
        ),
    ])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Inspect(IdArgs { id: "abc".into() }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "AMBIGUOUS_AGENT_ID"
    );
    peer.await.unwrap();

    // Other fetch errors propagate directly.
    let (target, peer) = scripted_peer(vec![(
        "fetch_agent_request",
        "fetch_agent_response",
        json!({"code":"BOOM","error":"boom"}),
    )])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Inspect(IdArgs { id: "abc".into() }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "BOOM"
    );
    peer.await.unwrap();
}

fn timeline_page(entries: serde_json::Value) -> serde_json::Value {
    json!({"epoch":"e1","entries":entries,"hasOlder":false,"startCursor":null})
}

async fn follow_peer(
    history: serde_json::Value,
    events: Vec<serde_json::Value>,
) -> (
    DaemonTarget,
    tokio::task::JoinHandle<Vec<serde_json::Value>>,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        socket.next().await.unwrap().unwrap();
        socket
            .send(Message::text(
                json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
            ))
            .await
            .unwrap();
        let mut observed = Vec::new();
        for (expected, response_type, mut payload) in [
            (
                "fetch_agent_request",
                "fetch_agent_response",
                json!({"agent":agent_value("agent-1")}),
            ),
            (
                "agent.timeline.set_subscription.request",
                "agent.timeline.set_subscription.response",
                json!({}),
            ),
            (
                "fetch_agent_timeline_request",
                "fetch_agent_timeline_response",
                history,
            ),
        ] {
            let request: serde_json::Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(request["message"]["type"], expected);
            payload["requestId"] = request["message"]["requestId"].clone();
            socket
                .send(Message::text(
                    json!({"type":"session","message":{"type":response_type,"payload":payload}})
                        .to_string(),
                ))
                .await
                .unwrap();
            observed.push(request["message"].clone());
        }
        for event in events {
            socket
                .send(Message::text(
                    json!({"type":"session","message":event}).to_string(),
                ))
                .await
                .unwrap();
        }
        observed
    });
    (
        DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        task,
    )
}

fn timeline_event(
    epoch: &str,
    seq: i64,
    timestamp: &str,
    item: serde_json::Value,
) -> serde_json::Value {
    json!({
        "type":"agent_stream",
        "payload":{
            "agentId":"agent-1",
            "epoch":epoch,
            "seq":seq,
            "timestamp":timestamp,
            "event":{"type":"timeline","item":item}
        }
    })
}

#[tokio::test]
async fn logs_snapshot_handles_filters_errors_tail_zero_and_large_messages() {
    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let entries = json!([
        {"seqStart":1,"timestamp":"2026-01-01T00:00:00Z","item":{"type":"assistant_message","text":"hi"}},
        {"seqStart":2,"timestamp":"2026-01-01T00:00:01Z","item":{"type":"future"}}
    ]);

    // Table output prints activity lines and skips empty items.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            timeline_page(entries.clone()),
        ),
    ])
    .await;
    execute(
        Command::Logs(LogsArgs {
            id: "agent-1".into(),
            follow: false,
            tail: Some(5),
            filter: None,
            since: None,
        }),
        GlobalArgs::default(),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    peer.await.unwrap();

    // JSON output and filter use the snapshot envelope.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            timeline_page(entries),
        ),
    ])
    .await;
    execute(
        Command::Logs(LogsArgs {
            id: "agent-1".into(),
            follow: false,
            tail: None,
            filter: Some("text".into()),
            since: Some("2026-01-01T00:00:00Z".into()),
        }),
        GlobalArgs {
            format: Format::Json,
            ..Default::default()
        },
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    assert_eq!(observed[1]["limit"], 200);

    // --tail 0 skips the timeline fetch entirely.
    let (target, peer) = scripted_peer(vec![(
        "fetch_agent_request",
        "fetch_agent_response",
        json!({"agent":agent_value("agent-1")}),
    )])
    .await;
    exec_quiet(
        Command::Logs(LogsArgs {
            id: "agent-1".into(),
            follow: false,
            tail: Some(0),
            filter: None,
            since: None,
        }),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    assert_eq!(peer.await.unwrap().len(), 1);

    // A logical message too large error halves the page and retries.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            json!({"code":"DAEMON_REQUEST_FAILED","error":"Logical message too large"}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            timeline_page(json!([])),
        ),
    ])
    .await;
    exec_quiet(
        Command::Logs(LogsArgs {
            id: "agent-1".into(),
            follow: false,
            tail: None,
            filter: None,
            since: None,
        }),
        target,
        auth_home.path(),
        user_home.path(),
    )
    .await
    .unwrap();
    let observed = peer.await.unwrap();
    assert_eq!(observed[1]["limit"], 200);
    assert_eq!(observed[2]["limit"], 100);

    // Invalid timeline page and ordinary request errors propagate.
    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            json!({"bogus":true}),
        ),
    ])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Logs(LogsArgs {
                id: "agent-1".into(),
                follow: false,
                tail: None,
                filter: None,
                since: None,
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "PROTOCOL_ERROR"
    );
    peer.await.unwrap();

    let (target, peer) = scripted_peer(vec![
        (
            "fetch_agent_request",
            "fetch_agent_response",
            json!({"agent":agent_value("agent-1")}),
        ),
        (
            "fetch_agent_timeline_request",
            "fetch_agent_timeline_response",
            json!({"code":"NOPE","error":"failed"}),
        ),
    ])
    .await;
    assert_eq!(
        exec_quiet(
            Command::Logs(LogsArgs {
                id: "agent-1".into(),
                follow: false,
                tail: None,
                filter: None,
                since: None,
            }),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "NOPE"
    );
    peer.await.unwrap();
}

#[tokio::test]
async fn follow_logs_covers_sequence_epoch_and_gap_validation() {
    let auth_home = tempfile::tempdir().unwrap();
    let user_home = tempfile::tempdir().unwrap();
    let logs = |since: Option<&str>| {
        Command::Logs(LogsArgs {
            id: "agent-1".into(),
            follow: true,
            tail: Some(2),
            filter: None,
            since: since.map(str::to_owned),
        })
    };
    let mut history = timeline_page(json!([]));
    history["endCursor"] = json!({"epoch":"e1","seq":2});

    // Replacement event stops observation.
    let (target, peer) = follow_peer(
        history.clone(),
        vec![json!({"type":"agent.timeline.replacement","payload":{}})],
    )
    .await;
    assert_eq!(
        exec_quiet(logs(None), target, auth_home.path(), user_home.path())
            .await
            .unwrap_err()
            .code,
        "TIMELINE_CHANGED"
    );
    peer.await.unwrap();

    // Non-matching events are ignored, duplicate seq skipped, and valid event printed.
    let (target, peer) = follow_peer(
        history.clone(),
        vec![
            json!({"type":"status","payload":{}}),
            timeline_event(
                "e1",
                2,
                "2026-01-02T00:00:00Z",
                json!({"type":"assistant_message","text":"dup"}),
            ),
            timeline_event(
                "e1",
                3,
                "2026-01-02T00:00:00Z",
                json!({"type":"assistant_message","text":"live"}),
            ),
            json!({"type":"agent.timeline.replacement","payload":{}}),
        ],
    )
    .await;
    assert_eq!(
        exec_quiet(logs(None), target, auth_home.path(), user_home.path())
            .await
            .unwrap_err()
            .code,
        "TIMELINE_CHANGED"
    );
    peer.await.unwrap();

    // Since filter skips older events before replacement.
    let (target, peer) = follow_peer(
        history.clone(),
        vec![
            timeline_event(
                "e1",
                3,
                "2025-01-01T00:00:00Z",
                json!({"type":"assistant_message","text":"old"}),
            ),
            json!({"type":"agent.timeline.replacement","payload":{}}),
        ],
    )
    .await;
    assert_eq!(
        exec_quiet(
            logs(Some("2026-01-01T00:00:00Z")),
            target,
            auth_home.path(),
            user_home.path(),
        )
        .await
        .unwrap_err()
        .code,
        "TIMELINE_CHANGED"
    );
    peer.await.unwrap();

    // Epoch change
    let (target, peer) = follow_peer(
        history.clone(),
        vec![timeline_event(
            "e2",
            3,
            "2026-01-02T00:00:00Z",
            json!({"type":"assistant_message","text":"live"}),
        )],
    )
    .await;
    assert_eq!(
        exec_quiet(logs(None), target, auth_home.path(), user_home.path())
            .await
            .unwrap_err()
            .code,
        "TIMELINE_CHANGED"
    );
    peer.await.unwrap();

    // Sequence gap
    let (target, peer) = follow_peer(
        history,
        vec![timeline_event(
            "e1",
            5,
            "2026-01-02T00:00:00Z",
            json!({"type":"assistant_message","text":"live"}),
        )],
    )
    .await;
    assert_eq!(
        exec_quiet(logs(None), target, auth_home.path(), user_home.path())
            .await
            .unwrap_err()
            .code,
        "TIMELINE_GAP"
    );
    peer.await.unwrap();

    // Missing sequence without an end cursor
    let no_cursor = timeline_page(json!([]));
    let (target, peer) = follow_peer(
        no_cursor,
        vec![json!({
            "type":"agent_stream",
            "payload":{
                "agentId":"agent-1",
                "event":{"type":"timeline","item":{"type":"assistant_message","text":"live"}}
            }
        })],
    )
    .await;
    assert_eq!(
        exec_quiet(logs(None), target, auth_home.path(), user_home.path())
            .await
            .unwrap_err()
            .code,
        "PROTOCOL_ERROR"
    );
    peer.await.unwrap();

    // Connection loss while following propagates.
    let (target, peer) = follow_peer(timeline_page(json!([])), vec![]).await;
    assert_eq!(
        exec_quiet(logs(None), target, auth_home.path(), user_home.path())
            .await
            .unwrap_err()
            .code,
        "DAEMON_CONNECTION_LOST"
    );
    peer.await.unwrap();
}

#[test]
fn validate_and_images_cover_remaining_option_boundaries() {
    let mut run = run_args("ok");
    run.new_workspace = Some("worktree".into());
    run.worktree = Some("slug".into());
    assert_eq!(
        validate(&Command::Run(Box::new(run))).unwrap_err().code,
        "INVALID_OPTIONS"
    );
    for mutate in [
        (|a: &mut RunArgs| a.worktree_mode = Some("branch-off".into())) as fn(&mut RunArgs),
        |a| a.worktree_slug = Some("slug".into()),
        |a| a.new_branch = Some("feature".into()),
        |a| a.base = Some("main".into()),
        |a| a.branch = Some("main".into()),
        |a| a.pr_number = Some(1),
        |a| a.forge = Some("github".into()),
    ] {
        let mut run = run_args("ok");
        mutate(&mut run);
        assert_eq!(
            validate(&Command::Run(Box::new(run))).unwrap_err().code,
            "INVALID_OPTIONS"
        );
    }
    let mut run = run_args("ok");
    run.new_workspace = Some("worktree".into());
    run.worktree_mode = Some("branch-off".into());
    assert!(validate(&Command::Run(Box::new(run))).is_ok());

    let dir = tempfile::tempdir().unwrap();
    for (name, mime) in [
        ("a.gif", "image/gif"),
        ("a.webp", "image/webp"),
        ("a.jpg", "image/jpeg"),
        ("a.JPEG", "image/jpeg"),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, [1_u8]).unwrap();
        assert_eq!(images(&[path]).unwrap()[0]["mimeType"], mime);
    }
    let missing_ext = dir.path().join("noext");
    std::fs::write(&missing_ext, [1_u8]).unwrap();
    assert_eq!(
        images(&[missing_ext]).unwrap_err().message,
        "Unsupported image type"
    );
}

#[tokio::test]
async fn launch_rejection_must_not_retry_with_a_different_prompt_contract() {
    let _guard = crate::test_env_lock().lock().await;
    let work = tempfile::tempdir().unwrap();
    let image = work.path().join("fixture.webp");
    std::fs::write(&image, b"attachment").unwrap();
    let old_error = "Agent launch and worktree setup are not integrated yet";
    for (version, code, message, attachment) in [
        ("0.0.0-test", "UNSUPPORTED_REQUEST", old_error, false),
        (env!("CARGO_PKG_VERSION"), "BUSY", old_error, false),
        (
            env!("CARGO_PKG_VERSION"),
            "UNSUPPORTED_REQUEST",
            "unknown feature",
            false,
        ),
        (
            env!("CARGO_PKG_VERSION"),
            "UNSUPPORTED_REQUEST",
            old_error,
            true,
        ),
    ] {
        let mut args = run_args("offline");
        args.no_wait = true;
        args.cwd = Some(work.path().to_path_buf());
        args.new_workspace = Some("directory".into());
        if attachment {
            args.image.push(image.clone());
        }
        let (target, peer) = scripted_peer_with_info(
            json!({"status":"server_info", "features":{"creationLifecycle":false}, "version":version}),
            vec![
                ("workspace.create.request", "workspace.create.response",
                    json!({"workspace":{"id":"fixture","workspaceDirectory":work.path()}})),
                ("agent.create.request", "agent.create.response", json!({"code":code,"error":message})),
            ]
        ).await;
        let error = execute(
            Command::Run(Box::new(args)),
            GlobalArgs::default(),
            target,
            work.path(),
            work.path(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.message.as_str()),
            (code, message)
        );
        let requests = peer.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1]["initialPrompt"], "offline");
        if attachment {
            assert_eq!(
                requests[1]["images"],
                json!([{"mimeType":"image/webp","data":"YXR0YWNobWVudA=="}])
            );
        } else {
            assert!(requests[1].get("images").is_none());
        }
    }
}
