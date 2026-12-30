use super::*;
use tokio::io::AsyncReadExt;

// The only endpoint is the listener in this harness. No daemon, provider or
// workspace is started. The peer records the exact requests sent by the CLI.
#[tokio::test]
async fn explicit_workspace_overrides_inherited_context_and_wait_errors_are_terminal() {
    for (kind, caller, code, message) in [
        (
            "worktree",
            "parent",
            "WORKER_LIVENESS_TIMEOUT",
            "WORKER_LIVENESS_TIMEOUT: no activity",
        ),
        ("local", "  ", "AGENT_TURN_FAILED", "turn failed"),
    ] {
        let peer = Peer::new().await;
        let root = peer.home.path().canonicalize().unwrap();
        let selected = root.join("selected");
        let child = peer
            .cli(&[
                "run",
                "offline",
                "--provider",
                "pi",
                "--new-workspace",
                kind,
                "--wait-timeout",
                "1250ms",
            ])
            .env("PASEO_WORKSPACE_ID", "inherited")
            .env("PASEO_AGENT_ID", caller)
            .spawn()
            .unwrap();
        let mut ws = peer.hello().await;
        send(&mut ws, "status", json!({"status":"server_info"})).await;
        let workspace = reply(
            &mut ws,
            "workspace.create.request",
            "workspace.create.response",
            json!({"workspace":{"id":"chosen","workspaceDirectory":selected}}),
        )
        .await;
        let source = if kind == "worktree" {
            json!({"kind":"worktree","cwd":root,"action":"branch-off"})
        } else {
            json!({"kind":"directory","path":root})
        };
        assert_eq!(workspace["source"], source);
        let agent = json!({"id":"test-id","provider":"pi","status":"running","cwd":selected,
            "createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"});
        let create = reply(
            &mut ws,
            "agent.create.request",
            "agent.create.response",
            json!({"agent":agent}),
        )
        .await;
        assert_eq!(create["workspaceId"], "chosen");
        assert_eq!(create["config"], json!({"cwd":selected,"provider":"pi"}));
        assert_eq!(create["initialPrompt"], "offline");
        if caller.trim().is_empty() {
            assert!(create.get("callerAgentId").is_none());
        } else {
            assert_eq!(create["callerAgentId"], caller);
        }
        let finish = reply(
            &mut ws,
            "wait_for_finish_request",
            "wait_for_finish_response",
            json!({"status":"error","error":message,"final":null}),
        )
        .await;
        assert_eq!(finish["agentId"], "test-id");
        assert_eq!(finish["timeoutMs"], 1250);
        assert_ne!(finish["requestId"], create["requestId"]);
        assert_ne!(workspace["requestId"], create["requestId"]);
        assert_ne!(workspace["requestId"], finish["requestId"]);
        let output = wait(child).await;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr).unwrap(),
            json!({"error":{"code":code,"message":message}})
        );
        let mut byte = [0];
        assert_eq!(
            timeout(Duration::from_secs(2), ws.get_mut().read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
    }
}
