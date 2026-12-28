//! Hold the per-agent lane across selection, then change eligibility before
//! releasing the mutation. Never clear a newer owner's attention.
use super::*;
use futures_util::FutureExt;

#[tokio::test]
async fn clear_rechecks_workspace_membership_archive_and_permissions_after_waiting() {
    for race in ["moved", "archived", "removed", "permission", "mark"] {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let ws=d.dispatch(json!({"type":"workspace.create.request","requestId":"ws","source":{"kind":"directory","path":cwd.path()}})).await;
        let workspace = ws["payload"]["workspace"]["id"].as_str().unwrap();
        let created = d
            .dispatch(
                json!({"type":"agent.create.request","requestId":"new","workspaceId":workspace,
            "config":{"cwd":cwd.path(),"provider":"codex"}}),
            )
            .await;
        let agent = created["payload"]["agent"]["id"].as_str().unwrap();
        if race != "mark" {
            assert!(
                d.timeline
                    .attention(agent, Mutation::MarkUnread)
                    .await
                    .unwrap()
            );
        }
        let hold = d.agent_locks.lock(agent.to_owned()).await;
        let method = if race == "mark" {
            "workspace.mark_unread.request"
        } else {
            "workspace.clear_attention.request"
        };
        let req = json!({"type":method,"requestId":"race","workspaceId":workspace});
        let mut pending = std::pin::pin!(d.dispatch(req));
        assert!(pending.as_mut().now_or_never().is_none(), "{race}");
        if race == "removed" {
            d.storage().agents.remove(agent).await.unwrap();
        } else {
            d.storage()
                .agents
                .update(agent, move |r| {
                    match race {
                        "archived" => r.archived_at = Some(now()),
                        "moved" => r.workspace_id = None,
                        _ => {
                            r.extra.insert(
                                "providerResume".into(),
                                json!({"provider":"codex","native_id":"active"}),
                            );
                            r.extra.insert(
                                "codexAsyncQuestions".into(),
                                json!({"q":{"id":"q","metadata":{"threadId":"active"}}}),
                            );
                        }
                    }
                    Ok(())
                })
                .await
                .unwrap()
                .unwrap();
        }
        let before = d.storage().agents.get(agent);
        drop(hold);
        let reply = pending.await;
        let payload = &reply["payload"];
        assert_eq!(payload["requestId"], "race");
        if race == "mark" {
            assert_eq!(reply["type"], "workspace.mark_unread.response");
            assert_eq!(payload["success"], false);
            assert_eq!(payload["error"], "Agent is no longer settled and read");
            assert!(payload["markedAgentId"].is_null());
        } else {
            assert_eq!(reply["type"], "workspace.clear_attention.response");
            assert_eq!(payload["success"], true);
            assert_eq!(payload["clearedAgentIds"], json!([]));
            assert_eq!(payload["results"][0]["clearedAgentIds"], json!([]));
        }
        assert_eq!(d.storage().agents.get(agent), before);
        if race == "permission" || race == "mark" {
            assert_eq!(d.providers.pending_permissions(agent).await.len(), 1);
        }
        d.shutdown().await;
    }
}
