//! ACKs and updates share one bounded connection FIFO.
use super::*;
use crate::{
    git_execution::GitExecution, resource_locks::ResourceLocks, terminal_service::TerminalService,
};
use tokio::sync::mpsc::error::TryRecvError;

#[tokio::test]
async fn missed_directory_or_label_change_stops_the_socket_and_reconnect_reads_the_commit() {
    timeout(Duration::from_secs(20), async {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let workspace = d
            .dispatch(json!({"type":"workspace.create.request","requestId":"ws",
            "source":{"kind":"directory","path":cwd.path()}}))
            .await;
        let id = workspace["payload"]["workspace"]["id"].as_str().unwrap();
        for labels in [false, true] {
            let (kind, response) = if labels {
                (
                    "workspace.label.list.request",
                    "workspace.label.list.response",
                )
            } else {
                ("fetch_agents_request", "fetch_agents_response")
            };
            let request = json!({"type":kind,"requestId":"watch","subscribe":{}});
            let (out, mut rx) = SessionOutput::channel(1);
            let old = SessionContext::with_ownership(out, false, true);
            let mut stop = old.stopping.subscribe();
            old.subscribe_directory(d.clone(), &request).await.unwrap();
            // Leave the ACK in the only slot until the real registry change arrives.
            if labels {
                let update = d
                    .dispatch(
                        json!({"type":"workspace.label.assignment.set.request","requestId":"label",
                    "workspaceId":id,"label":{"name":"review","color":"sky"},"assigned":true}),
                    )
                    .await;
                assert_eq!(
                    update["type"], "workspace.label.assignment.set.response",
                    "{update}"
                );
            } else {
                let created = d
                    .dispatch(json!({"type":"agent.create.request","requestId":"new",
                    "agentId":AGENT,"workspaceId":id,"config":{"provider":"pi","cwd":cwd.path()}}))
                    .await;
                assert_eq!(created["type"], "agent.create.response", "{created}");
            }
            stop.changed().await.unwrap();
            assert!(*stop.borrow());
            let initial = json(rx.try_recv().unwrap());
            assert_eq!(initial["type"], response);
            let field = if labels { "labels" } else { "entries" };
            assert_eq!(initial["payload"][field], json!([]));
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
            old.shutdown();
            assert!(old.directories.lock().unwrap().is_empty());

            let (out, mut rx) = SessionOutput::channel(1);
            let new = SessionContext::with_ownership(out, false, true);
            new.subscribe_directory(d.clone(), &request).await.unwrap();
            let ack = json(rx.try_recv().unwrap());
            assert_eq!(ack["type"], response);
            let p = &ack["payload"];
            assert_eq!(p["requestId"], "watch");
            assert_ne!(p["subscriptionId"], initial["payload"]["subscriptionId"]);
            if labels {
                assert_eq!(p["labels"], json!([{"name":"review","color":"sky"}]));
                assert_eq!(p["sync"]["headSeq"], 1);
            } else {
                assert_eq!(p["entries"].as_array().unwrap().len(), 1);
                assert_eq!(p["entries"][0]["agent"]["id"], AGENT);
            }
            assert!(!*new.stopping.borrow());
            new.shutdown();
            assert!(new.directories.lock().unwrap().is_empty());
        }
        d.shutdown().await;
    })
    .await
    .expect("missing stop after a saturated subscription");
}

#[tokio::test]
async fn session_release_routes_all_three_domain_ids_and_acks_each_only_once() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    assert!(
        tokio::process::Command::new("/usr/bin/git")
            .args(["init", "-q"])
            .arg(root.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .status()
            .await
            .unwrap()
            .success()
    );
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let service = TerminalService::new(home.path());
    let guard = ResourceLocks::default().lock("ws".into()).await;
    let created = service
        .create(
            &json!({"command":"/bin/cat"}),
            root.path().to_owned(),
            "ws".into(),
            guard,
        )
        .await
        .unwrap();
    let terminal = service.get(created["id"].as_str().unwrap()).await.unwrap();
    let git = GitExecution::new(
        tokio::task::spawn_blocking(paseo_git::GitService::default)
            .await
            .unwrap(),
    );
    let (out, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(out, false, true);
    ctx.terminals
        .subscribe(
            &service,
            &json!({"type":"subscribe_terminal_request","terminalId":terminal.id,
        "requestId":"terminal","restore":{"mode":"live"}}),
        )
        .await
        .unwrap();
    ctx.terminal_collections
        .subscribe(
            service.clone(),
            d.storage().snapshot(),
            &json!({"requestId":"collection"}),
        )
        .await
        .unwrap();
    ctx.diffs
        .subscribe(
            git.clone(),
            &json!({"type":"subscribe_checkout_diff_request","requestId":"diff",
        "cwd":root.path(),"compare":{"mode":"uncommitted"}}),
        )
        .await
        .unwrap();
    let mut ids = Vec::new();
    for rid in ["terminal", "collection", "diff"] {
        let ack = json(rx.try_recv().unwrap());
        assert_eq!(ack["payload"]["requestId"], rid);
        ids.push(
            ack["payload"]["subscriptionId"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    for id in ids {
        let request = json!({"requestId":"close","subscriptionId":id});
        assert!(ctx.release(&request).unwrap());
        assert_eq!(
            json(rx.try_recv().unwrap()),
            json!({"type":"subscription.release.response","payload":request})
        );
        assert!(!ctx.release(&request).unwrap());
    }
    assert!(!*ctx.stopping.borrow());
    assert!(!terminal.session.is_closing());
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    ctx.shutdown();
    service.shutdown().await;
    terminal.session.wait().await;
    git.shutdown().await;
    assert_eq!(git.metrics().0, 0);
    d.shutdown().await;
}

#[tokio::test]
async fn lost_abort_still_fences_a_late_timeline_update_or_writer_retirement() {
    let (_home, timeline) = fixture().await;
    for retire in [false, true] {
        let (out, mut rx) = SessionOutput::channel(4);
        let ctx = SessionContext::with_ownership(out, false, true);
        ctx.subscribe(&timeline, &subscribe(json!([AGENT])))
            .await
            .unwrap();
        let ack = json(rx.try_recv().unwrap());
        let id = ack["payload"]["subscriptionId"].as_str().unwrap();
        // Keep the receiver alive past release, simulating a producer already
        // executing when abort is requested. The owner check must also fence it.
        let receiver = ctx
            .tasks
            .lock()
            .unwrap()
            .get_mut(id)
            .unwrap()
            .pop()
            .unwrap();
        let request = json!({"requestId":"close","subscriptionId":id});
        assert!(ctx.release(&request).unwrap());
        assert_eq!(
            json(rx.try_recv().unwrap()),
            json!({"type":"subscription.release.response","payload":request})
        );
        if retire {
            timeline.retire(AGENT).await;
        } else {
            assert_eq!(
                timeline.publish(AGENT, event()).await.unwrap()["payload"]["seq"],
                1
            );
        }
        timeout(Duration::from_secs(5), receiver)
            .await
            .unwrap()
            .unwrap();
        assert!(!*ctx.stopping.borrow());
        assert_eq!(ctx.stopping.receiver_count(), 0);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        ctx.shutdown();
    }
}
