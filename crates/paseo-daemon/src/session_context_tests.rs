use super::*;
use crate::dispatch::SessionDispatcher;
use crate::transport::{SessionFrame, SessionOutput};
use std::time::Duration;
use tokio::time::timeout;

fn json(frame: SessionFrame) -> Value {
    match frame {
        SessionFrame::Json(value) => value,
        SessionFrame::Stream(stream) => {
            let mut envelope: Value =
                serde_json::from_str(&stream.render(usize::MAX).unwrap()).unwrap();
            envelope["message"].take()
        }
        SessionFrame::Binary(_) => panic!("unexpected binary frame"),
    }
}

#[tokio::test]
async fn workspace_title_persists_milliseconds_and_rejects_missing_without_writing() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let file = home.path().join("projects/workspaces.json");
    let read = || std::fs::read(&file).unwrap();
    let before = read();
    let mut expected: Value = serde_json::from_slice(&before).unwrap();
    let fetch = json!({"type":"fetch_workspaces_request","requestId":"read"});
    let mut page = d.dispatch(fetch.clone()).await;
    assert!(page["payload"].get("subscriptionId").is_none());
    let initial = &page["payload"]["entries"][0];
    assert_eq!(initial["id"], ws["id"]);
    assert_eq!(initial.get("title"), Some(&Value::Null));
    assert_eq!(initial["name"], expected[0]["displayName"]);
    assert_eq!(initial["project"]["workspaceName"], initial["name"]);
    assert_eq!(initial["updatedAt"], expected[0]["updatedAt"]);
    assert_eq!(initial["statusEnteredAt"], expected[0]["createdAt"]);
    let set = |id: &Value| {
        json!({"type":"workspace.title.set.request","requestId":"set",
        "workspaceId":id,"title":"\u{feff}\t研发  一 🌱　"})
    };
    assert_eq!(
        d.dispatch(set(&json!("missing"))).await,
        json!({
        "type":"workspace.title.set.response","payload":{"requestId":"set","workspaceId":"missing",
        "accepted":false,"title":null,"error":"Workspace not found"}})
    );
    assert_eq!(read(), before);
    assert_eq!(d.dispatch(fetch.clone()).await, page);
    for _ in 0..2 {
        let seq = d.storage().workspaces.commit_sequence();
        let response = d.dispatch(set(&ws["id"])).await;
        assert_eq!(
            response["payload"],
            json!({"requestId":"set","workspaceId":ws["id"],
            "accepted":true,"title":"研发  一 🌱","error":null})
        );
        assert_eq!(d.storage().workspaces.commit_sequence(), seq + 1);
        let saved: Value = serde_json::from_slice(&read()).unwrap();
        let stamp = saved[0]["updatedAt"].as_str().unwrap();
        let parsed = chrono::DateTime::parse_from_rfc3339(stamp).unwrap();
        assert_eq!(
            stamp,
            parsed.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        );
        expected[0]["title"] = json!("研发  一 🌱");
        expected[0]["updatedAt"] = json!(stamp);
        assert_eq!(saved, expected);

        // A retry must not mask a stale first read or change unrelated fields.
        let row = &mut page["payload"]["entries"][0];
        row["title"] = saved[0]["title"].clone();
        row["name"] = row["title"].clone();
        row["project"]["workspaceName"] = row["title"].clone();
        row["updatedAt"] = saved[0]["updatedAt"].clone();
        assert_eq!(d.dispatch(fetch.clone()).await, page);
    }
    let persisted = read();
    d.shutdown().await;
    drop(d);

    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(reopened.dispatch(fetch).await, page);
    assert_eq!(read(), persisted);
    reopened.shutdown().await;
}

#[tokio::test]
async fn workspace_title_retry_notifies_only_when_the_timestamp_is_visible() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let id = ws["id"].as_str().unwrap();
    let fetch = json!({"type":"fetch_workspaces_request","requestId":"read"});
    let set = |title: &Value| {
        json!({"type":"workspace.title.set.request","requestId":"set",
        "workspaceId":id,"title":title})
    };
    for modern in [false, true] {
        // Make the retry change updatedAt deterministically, even on a fast clock.
        const BEFORE: &str = "2025-01-20T00:00:00.000Z";
        d.storage()
            .workspaces
            .update(id, |record| {
                record["title"] = json!("同名");
                record["updatedAt"] = json!(BEFORE);
                Ok(())
            })
            .await
            .unwrap()
            .unwrap();
        let (out, mut rx) = SessionOutput::channel(8);
        let ctx = SessionContext::with_ownership(out, false, true);
        ctx.workspace_waiting_status.set(modern).unwrap();
        let mut page = d.dispatch_session(fetch.clone(), &ctx).await.unwrap();
        let expected = &page["payload"]["entries"][0];
        for key in [
            "branch",
            "baseBranch",
            "updatedAt",
            "waitingOn",
            "heartbeatCount",
        ] {
            assert_eq!(expected.get(key).is_some(), modern, "{key}");
        }
        assert_eq!(expected["id"], id);
        assert_eq!(expected["title"], "同名");
        assert_eq!(expected["name"], "同名");
        assert_eq!(expected["project"]["workspaceName"], "同名");
        if modern {
            assert_eq!(expected["updatedAt"], BEFORE);
        }
        assert_eq!(
            page["payload"]["pageInfo"].get("totalCount").is_some(),
            modern
        );
        let mut subscribe = fetch.clone();
        subscribe["subscribe"] = json!({});
        assert!(d.dispatch_session(subscribe, &ctx).await.is_none());
        let mut snapshot = json(rx.try_recv().unwrap());
        let owner = snapshot["payload"]
            .as_object_mut()
            .unwrap()
            .remove("subscriptionId")
            .unwrap();
        assert!(owner.as_str().is_some_and(|id| !id.is_empty()));
        assert_eq!(snapshot, page);

        // A timestamp-only retry is silent on 0.18.2. Setting and clearing
        // an explicit title equal to the directory name changes only the
        // title on that client, even though both display names stay put.
        let mut expected_record = d.storage().workspaces.get(id).unwrap().as_ref().clone();
        for (input, title) in [
            (json!("同名"), json!("同名")),
            (json!("  同名　"), json!("同名")),
            (Value::Null, Value::Null),
            (json!("　"), Value::Null),
            (ws["name"].clone(), ws["name"].clone()),
            (Value::Null, Value::Null),
            (json!("改名"), json!("改名")),
        ] {
            let sequence = d.storage().workspaces.commit_sequence();
            let response = timeout(
                Duration::from_secs(3),
                d.dispatch_session(set(&input), &ctx),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                response,
                json!({"type":"workspace.title.set.response","payload":{
                    "requestId":"set","workspaceId":id,"accepted":true,"title":title,"error":null}})
            );
            assert_eq!(d.storage().workspaces.commit_sequence(), sequence + 1);
            let [saved]: [Value; 1] = serde_json::from_slice(
                &std::fs::read(home.path().join("projects/workspaces.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(&saved, d.storage().workspaces.get(id).unwrap().as_ref());
            assert_ne!(saved["updatedAt"].as_str().unwrap(), BEFORE);
            expected_record["title"] = title.clone();
            expected_record["updatedAt"] = saved["updatedAt"].clone();
            assert_eq!(saved, expected_record);

            // Two writes can land in the same millisecond. Even a modern
            // subscriber only gets a callback if the visible row changed.
            let expected = &mut page["payload"]["entries"][0];
            let previous = expected.clone();
            let name = if title.is_null() { &ws["name"] } else { &title };
            expected["title"] = title.clone();
            expected["name"] = name.clone();
            expected["project"]["workspaceName"] = name.clone();
            if modern {
                expected["updatedAt"] = saved["updatedAt"].clone();
            }
            if *expected != previous {
                assert_eq!(
                    json(rx.try_recv().unwrap()),
                    json!({"type":"workspace_update","payload":{
                        "kind":"upsert","subscriptionId":owner,"workspace":expected}})
                );
            }
            assert!(rx.try_recv().is_err());
            let read = d.dispatch_session(fetch.clone(), &ctx).await.unwrap();
            assert_eq!(read, page);
        }
        ctx.shutdown();
    }
    d.shutdown().await;
}

#[tokio::test]
async fn workspace_title_waits_for_both_unfiltered_and_filtered_owners() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(out, false, true);
    ctx.workspace_waiting_status.set(true).unwrap();
    let mut owners = BTreeMap::new();
    for (id, filter, count) in [
        ("all", json!({}), 1),
        ("matching", json!({"query":"orchid-needle"}), 0),
    ] {
        let request = json!({"type":"fetch_workspaces_request","requestId":id,
            "filter":filter,"subscribe":{}});
        assert!(d.dispatch_session(request, &ctx).await.is_none());
        let page = json(rx.try_recv().unwrap());
        assert_eq!(page["payload"]["entries"].as_array().unwrap().len(), count);
        owners.insert(id, page["payload"]["subscriptionId"].clone());
    }
    assert_ne!(owners["all"], owners["matching"]);

    for (title, filtered_kind) in [("orchid-needle", "upsert"), ("renamed", "remove")] {
        let request = json!({"type":"workspace.title.set.request","requestId":title,
            "workspaceId":ws["id"],"title":title});
        let response = timeout(Duration::from_secs(3), d.dispatch_session(request, &ctx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response["payload"]["accepted"], true);
        // Both owners must have queued their changes before the reply. Their
        // relative order depends on which observer ran first.
        let mut events = [json(rx.try_recv().unwrap()), json(rx.try_recv().unwrap())];
        assert!(rx.try_recv().is_err());
        if events[0]["payload"]["subscriptionId"] == owners["matching"] {
            events.swap(0, 1);
        }
        for (event, owner, kind) in [
            (&events[0], "all", "upsert"),
            (&events[1], "matching", filtered_kind),
        ] {
            assert_eq!(event["type"], "workspace_update");
            let payload = &event["payload"];
            assert_eq!(payload["subscriptionId"], owners[owner]);
            assert_eq!(payload["kind"], kind);
            if kind == "upsert" {
                assert_eq!(payload["workspace"]["id"], ws["id"]);
                assert_eq!(payload["workspace"]["title"], title);
            } else {
                assert_eq!(payload["id"], ws["id"]);
            }
        }
    }
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn workspace_title_release_unblocks_pending_update_wait() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let ctx = SessionContext::with_ownership(out, false, true);
    let subscribe = json!({"type":"fetch_workspaces_request","requestId":"watch","subscribe":{}});
    assert!(d.dispatch_session(subscribe, &ctx).await.is_none());
    let snapshot = json(rx.try_recv().unwrap());
    let owner = &snapshot["payload"]["subscriptionId"];
    let sequence = d.storage().workspaces.commit_sequence();

    // Poll before releasing so the waiter already holds the owner's receiver.
    // No commit can advance it, so only releasing the subscription can wake it.
    let pending = ctx.wait_for_workspace_updates(sequence + 1);
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    let release = json!({"type":"subscription.release.request","requestId":"stop",
        "subscriptionId":owner});
    assert!(d.dispatch_session(release, &ctx).await.is_none());
    timeout(Duration::from_secs(3), pending).await.unwrap();
    assert_eq!(d.storage().workspaces.commit_sequence(), sequence);
    assert_eq!(
        json(rx.try_recv().unwrap()),
        json!({"type":"subscription.release.response",
            "payload":{"requestId":"stop","subscriptionId":owner}})
    );
    assert!(rx.try_recv().is_err());
    ctx.shutdown();
    d.shutdown().await;
}

fn workspace_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn workspace_title_concurrent_renames_preserve_each_update_before_its_reply() {
    let reader = workspace_runtime();
    let writer = workspace_runtime();
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::with_ownership(out, false, true);
    ctx.workspace_waiting_status.set(true).unwrap();
    let (d, ws, sibling) = reader.block_on(async {
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
        // A path-only create reuses the existing workspace.
        let create = json!({"type":"workspace.create.request","requestId":"sibling",
            "source":{"kind":"directory","path":cwd.path(),"projectId":ws["projectId"]}});
        let sibling = d.dispatch(create).await["payload"]["workspace"].clone();
        assert_eq!(sibling["projectId"], ws["projectId"]);
        assert_ne!(sibling["id"], ws["id"]);
        let subscribe = json!({"type":"fetch_workspaces_request","requestId":"watch",
            "filter":{"query":ws["id"]},"subscribe":{}});
        assert!(d.dispatch_session(subscribe, &ctx).await.is_none());
        let all = json!({"type":"fetch_workspaces_request","requestId":"all","subscribe":{}});
        assert!(d.dispatch_session(all, &ctx).await.is_none());
        (d, ws, sibling)
    });
    let snapshot = json(rx.try_recv().unwrap());
    assert_eq!(snapshot["payload"]["entries"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["payload"]["entries"][0]["id"], ws["id"]);
    let all = json(rx.try_recv().unwrap());
    assert_eq!(all["payload"]["entries"].as_array().unwrap().len(), 2);
    let released = &all["payload"]["subscriptionId"];
    assert_ne!(*released, snapshot["payload"]["subscriptionId"]);
    let rename = |title: &str| {
        let request = json!({"type":"workspace.title.set.request","requestId":title,
            "workspaceId":ws["id"],"title":title});
        Box::pin(d.dispatch_session(request, &ctx))
    };
    let mut first = rename("first");
    let mut second = rename("second");
    let registry = &d.storage().workspaces;
    let mut commits = registry.subscribe_commits();

    // Park the observer while both requests compete for the same workspace.
    writer.block_on(async {
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        let commit = timeout(Duration::from_secs(3), commits.recv())
            .await
            .unwrap()
            .unwrap();
        // The second rename must not block a different workspace in the same
        // project. This write also drains any earlier writes to workspaces.json.
        let side = json!({"type":"workspace.title.set.request","requestId":"side",
            "workspaceId":sibling["id"],"title":"independent"});
        // The registry broadcasts before the blocking writer returns. Keep
        // polling both renames so the first can release the project lock.
        let reply = tokio::select! {
            biased;
            _ = &mut first => panic!("first reply preceded its update"),
            _ = &mut second => panic!("second reply preceded its update"),
            result = timeout(Duration::from_secs(3), d.dispatch(side)) =>
                result.expect("sibling rename blocked on the paused observer"),
        };
        assert_eq!(reply["payload"]["accepted"], true);
        assert_eq!(reply["payload"]["workspaceId"], sibling["id"]);
        assert_eq!(reply["payload"]["title"], "independent");
        assert_eq!(registry.commit_sequence(), commit.sequence + 1);
        assert_eq!(
            registry.get(ws["id"].as_str().unwrap()).unwrap()["title"],
            "first"
        );

        // Both observers are still parked. Releasing one must not let the
        // second write replace the first title before the other sees it.
        let release = json!({"type":"subscription.release.request","requestId":"stop",
            "subscriptionId":released});
        assert!(d.dispatch_session(release, &ctx).await.is_none());
        assert_eq!(
            json(rx.try_recv().unwrap()),
            json!({"type":"subscription.release.response",
                "payload":{"requestId":"stop","subscriptionId":released}})
        );
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        assert_eq!(registry.commit_sequence(), commit.sequence + 1);
        assert!(rx.try_recv().is_err());
    });

    reader.block_on(async {
        for (title, pending) in [("first", first), ("second", second)] {
            let reply = timeout(Duration::from_secs(3), pending)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reply["payload"]["requestId"], title);
            assert_eq!(reply["payload"]["workspaceId"], ws["id"]);
            assert_eq!(reply["payload"]["accepted"], true);
            assert_eq!(reply["payload"]["title"], title);
            let update = json(rx.try_recv().unwrap());
            assert_eq!(update["type"], "workspace_update");
            let payload = &update["payload"];
            assert_eq!(payload["kind"], "upsert");
            assert_eq!(
                payload["subscriptionId"],
                snapshot["payload"]["subscriptionId"]
            );
            assert_eq!(payload["workspace"]["id"], ws["id"]);
            assert_eq!(payload["workspace"]["title"], title);
            let saved: Vec<Value> = serde_json::from_slice(
                &std::fs::read(home.path().join("projects/workspaces.json")).unwrap(),
            )
            .unwrap();
            let record = |id: &Value| saved.iter().find(|r| r["workspaceId"] == *id).unwrap();
            assert_eq!(record(&ws["id"])["title"], title);
            assert_eq!(
                record(&ws["id"])["updatedAt"],
                payload["workspace"]["updatedAt"]
            );
            assert_eq!(record(&sibling["id"])["title"], "independent");
            assert!(rx.try_recv().is_err());
        }
        ctx.shutdown();
        d.shutdown().await;
    });
}

#[test]
fn workspace_title_concurrent_renames_resume_on_release_without_polling_the_old_observer() {
    let reader = workspace_runtime();
    let writer = workspace_runtime();
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::with_ownership(out, false, true);
    let subscribe = json!({"type":"fetch_workspaces_request","requestId":"watch","subscribe":{}});
    let (d, ws) = reader.block_on(async {
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
        assert!(d.dispatch_session(subscribe.clone(), &ctx).await.is_none());
        (d, ws)
    });
    let owner = json(rx.try_recv().unwrap())["payload"]["subscriptionId"].clone();
    let set = |title: &str| {
        json!({"type":"workspace.title.set.request","requestId":title,
            "workspaceId":ws["id"],"title":title})
    };
    writer.block_on(async {
        let mut first = Box::pin(d.dispatch_session(set("first"), &ctx));
        let mut second = Box::pin(d.dispatch(set("second")));
        let pin = json!({"type":"workspace.pin.set.request","requestId":"pin",
            "workspaceId":ws["id"],"pinned":true});
        // The pin can pass the pending title delivery, but even a standalone
        // rename must wait for delivery or release of the first subscription.
        let pinned = tokio::select! {
            biased;
            _ = &mut first => panic!("first reply preceded its update"),
            _ = &mut second => panic!("standalone rename overtook the first"),
            result = timeout(Duration::from_secs(3), d.dispatch(pin)) => result.unwrap(),
        };
        assert_eq!(pinned["payload"]["accepted"], true);
        let pinned_at = &pinned["payload"]["pinnedAt"];
        assert!(pinned_at.is_string());

        let (out, mut live_rx) = SessionOutput::channel(4);
        let live = SessionContext::with_ownership(out, false, true);
        live.workspace_waiting_status.set(true).unwrap();
        assert!(d.dispatch_session(subscribe, &live).await.is_none());
        let snapshot = json(live_rx.try_recv().unwrap());
        let entry = &snapshot["payload"]["entries"][0];
        assert_eq!(entry["title"], "first");
        assert_eq!(entry["pinnedAt"], *pinned_at);
        assert!(futures_util::poll!(&mut first).is_pending());
        let release = json!({"type":"subscription.release.request","requestId":"stop",
            "subscriptionId":owner});
        assert!(d.dispatch_session(release, &ctx).await.is_none());
        assert_eq!(
            json(rx.try_recv().unwrap()),
            json!({"type":"subscription.release.response",
                "payload":{"requestId":"stop","subscriptionId":owner}})
        );
        // The reader runtime is still parked. An abort request alone cannot
        // make it run the observer's destructor.
        let reply = timeout(Duration::from_secs(3), first)
            .await
            .expect("released observer still holds up the rename")
            .unwrap();
        assert_eq!(reply["payload"]["title"], "first");
        let reply = timeout(Duration::from_secs(3), second).await.unwrap();
        assert_eq!(reply["payload"]["title"], "second");
        let update = timeout(Duration::from_secs(3), live_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let update = json(update);
        assert_eq!(update["type"], "workspace_update");
        assert_eq!(
            update["payload"]["subscriptionId"],
            snapshot["payload"]["subscriptionId"]
        );
        let row = &update["payload"]["workspace"];
        assert_eq!(row["title"], "second");
        assert_eq!(row["pinnedAt"], *pinned_at);
        let saved: Vec<Value> = serde_json::from_slice(
            &std::fs::read(home.path().join("projects/workspaces.json")).unwrap(),
        )
        .unwrap();
        for key in ["title", "pinnedAt", "updatedAt"] {
            assert_eq!(saved[0][key], row[key], "{key}");
        }
        assert!(live_rx.try_recv().is_err());
        live.shutdown();
    });
    reader.block_on(d.shutdown());
    assert!(rx.try_recv().is_err());
    ctx.shutdown();
}

#[tokio::test]
async fn workspace_title_updates_precede_reply_and_follow_live_owners() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let ws = d.ensure_workspace_for_cwd(cwd.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(out, false, true);
    ctx.workspace_waiting_status.set(true).unwrap();
    let mut owners = vec![];
    for id in ["first", "second"] {
        let request = json!({"type":"fetch_workspaces_request","requestId":id,"subscribe":{}});
        assert!(d.dispatch_session(request, &ctx).await.is_none());
        let page = json(rx.try_recv().unwrap());
        let owner = page["payload"]["subscriptionId"].as_str().unwrap();
        let uuid = uuid::Uuid::parse_str(owner).unwrap();
        assert_eq!(uuid.get_version_num(), 4);
        assert_eq!(uuid.to_string(), owner);
        owners.push(owner.to_owned());
    }
    assert_ne!(owners[0], owners[1]);
    let release = |owner: &str| {
        assert!(
            ctx.release(&json!({"requestId":"release","subscriptionId":owner}))
                .unwrap()
        );
    };
    release(&owners[0]);
    assert_eq!(
        json(rx.try_recv().unwrap())["payload"]["subscriptionId"],
        owners[0]
    );
    let set = |title: Value| {
        json!({"type":"workspace.title.set.request","requestId":"set",
        "workspaceId":ws["id"],"title":title})
    };
    for (input, title) in [
        (json!(" 初始 "), json!("初始")),
        (Value::Null, Value::Null),
        (json!(" 第二次 "), json!("第二次")),
        (json!("　"), Value::Null),
    ] {
        let response = timeout(Duration::from_secs(3), d.dispatch_session(set(input), &ctx))
            .await
            .unwrap()
            .unwrap();
        // The server can enqueue the RPC reply as soon as dispatch returns.
        let event = json(rx.try_recv().unwrap());
        assert_eq!(event["type"], "workspace_update");
        assert_eq!(event["payload"]["subscriptionId"], owners[1]);
        let row = &event["payload"]["workspace"];
        assert_eq!(row["title"], title);
        assert_eq!(
            &row["name"],
            if title.is_null() { &ws["name"] } else { &title }
        );
        assert_eq!(row["project"]["workspaceName"], row["name"]);
        assert_eq!(response["type"], "workspace.title.set.response");
        assert_eq!(response["payload"]["title"], title);
        assert!(rx.try_recv().is_err());
    }
    release(&owners[1]);
    assert_eq!(
        json(rx.try_recv().unwrap())["payload"]["subscriptionId"],
        owners[1]
    );
    let detached = d
        .dispatch_session(set(json!("detached")), &ctx)
        .await
        .unwrap();
    assert_eq!(detached["payload"]["accepted"], true);
    assert!(rx.try_recv().is_err());
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_directory_subscriptions_snapshot_stream_updates_and_release() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()},"title":"before"
        }))
        .await["payload"]["workspace"]
        .clone();
    let agent_id = "00000000-0000-4000-8000-000000000881";
    let created = dispatcher
        .dispatch(json!({
            "type":"agent.create.request","requestId":"agent","agentId":agent_id,
            "workspaceId":workspace["id"],"config":{"provider":"pi","cwd":cwd.path(),"title":"seed"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");

    let (output, mut rx) = SessionOutput::channel(32);
    let context = SessionContext::with_ownership(output, false, true);
    assert!(
        dispatcher
            .dispatch_session(
                json!({
                    "type":"fetch_agents_request","requestId":"agents","subscribe":{},
                    "filter":{"workspaceId":workspace["id"]}
                }),
                &context
            )
            .await
            .is_none()
    );
    let agents = json(rx.recv().await.unwrap());
    assert_eq!(agents["type"], "fetch_agents_response");
    assert_eq!(agents["payload"]["entries"].as_array().unwrap().len(), 1);
    let agent_subscription = agents["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();

    assert!(dispatcher.dispatch_session(json!({
        "type":"fetch_workspaces_request","requestId":"workspaces","subscribe":{"subscriptionId":"legacy-value"}
    }), &context).await.is_none());
    let workspaces = json(rx.recv().await.unwrap());
    assert_eq!(workspaces["type"], "fetch_workspaces_response");
    assert_eq!(workspaces["payload"]["entries"][0]["id"], workspace["id"]);
    let workspace_subscription = workspaces["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(
        workspace_subscription, "legacy-value",
        "owned hosts assign subscription IDs"
    );

    let second = dispatcher.dispatch(json!({
        "type":"agent.create.request","requestId":"second","agentId":"00000000-0000-4000-8000-000000000882",
        "workspaceId":workspace["id"],"config":{"provider":"pi","cwd":cwd.path(),"title":"arrived"}
    })).await;
    assert_eq!(second["type"], "agent.create.response", "{second}");
    let update = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let message = json(rx.recv().await.unwrap());
            if message["type"] == "agent_update"
                && message["payload"]["agent"]["id"] == "00000000-0000-4000-8000-000000000882"
            {
                break message;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(update["payload"]["kind"], "upsert");
    assert_eq!(update["payload"]["subscriptionId"], agent_subscription);

    // Agent and workspace observers run independently. Drain both before
    // asserting anything about the next ACK on the shared connection.
    let token = dispatcher.manager().begin_run(agent_id).await.unwrap();
    for (agent_status, workspace_status) in [("running", "running"), ("idle", "done")] {
        if agent_status == "idle" {
            dispatcher
                .manager()
                .finish_run(agent_id, token)
                .await
                .unwrap();
        }
        timeout(Duration::from_secs(3), async {
            let (mut agent_seen, mut workspace_seen) = (false, false);
            while !agent_seen || !workspace_seen {
                let message = json(rx.recv().await.unwrap());
                let payload = &message["payload"];
                match message["type"].as_str() {
                    Some("agent_update") => {
                        assert_eq!(payload["subscriptionId"], agent_subscription);
                        assert_eq!(payload["agent"]["id"], agent_id);
                        assert_eq!(payload["agent"]["status"], agent_status);
                        agent_seen = true;
                    }
                    Some("workspace_update") => {
                        assert_eq!(payload["subscriptionId"], workspace_subscription);
                        assert_eq!(payload["workspace"]["id"], workspace["id"]);
                        assert_eq!(payload["workspace"]["status"], workspace_status);
                        workspace_seen = true;
                    }
                    _ => panic!("unexpected directory message: {message}"),
                }
            }
        })
        .await
        .unwrap();
    }
    let archived = dispatcher
        .dispatch(json!({
            "type":"archive_agent_request","requestId":"archive","agentId":agent_id
        }))
        .await;
    assert_eq!(archived["type"], "agent_archived");
    // Archival first cancels outstanding work. The observer can see that
    // intermediate idle commit before the durable archive marker.
    let removed = timeout(Duration::from_secs(3), async {
        loop {
            let message = json(rx.recv().await.unwrap());
            assert_eq!(message["type"], "agent_update");
            assert_eq!(message["payload"]["subscriptionId"], agent_subscription);
            if message["payload"]["kind"] == "remove" {
                break message;
            }
            assert_eq!(message["payload"]["agent"]["id"], agent_id);
            assert_eq!(message["payload"]["agent"]["status"], "idle");
        }
    })
    .await
    .unwrap();
    assert_eq!(removed["payload"]["agentId"], agent_id);

    assert!(dispatcher.dispatch_session(json!({
        "type":"subscription.release.request","requestId":"release","subscriptionId":agent_subscription
    }), &context).await.is_none());
    let released = json(rx.recv().await.unwrap());
    assert_eq!(
        released,
        json!({"type":"subscription.release.response","payload":{"requestId":"release","subscriptionId":agent_subscription}})
    );
    context.shutdown();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_sync_requests_fall_back_to_full_snapshot_without_claiming_sync_support() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let created = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()}
        }))
        .await;
    assert_eq!(created["type"], "workspace.create.response");
    let response = dispatcher
        .dispatch(json!({
            "type":"fetch_workspaces_request","requestId":"sync",
            "sync":{"generation":"expired","afterSeq":42}
        }))
        .await;
    assert_eq!(response["type"], "fetch_workspaces_response", "{response}");
    assert_eq!(response["payload"]["entries"].as_array().unwrap().len(), 1);
    assert!(response["payload"]["sync"].is_null());
    assert_eq!(
        dispatcher.initial_state()["payload"]["features"]["directorySync"],
        false
    );
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_directory_replacement_release_and_storage_removals() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()},"title":"Seed"
        }))
        .await["payload"]["workspace"]["id"]
        .clone();
    let agent_id = "00000000-0000-4000-8000-000000000883";
    let created = dispatcher
        .dispatch(json!({
            "type":"agent.create.request","requestId":"seed","agentId":agent_id,
            "workspaceId":workspace,
            "config":{"provider":"pi","cwd":cwd.path(),"title":"Seed"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response");
    let (output, mut rx) = SessionOutput::channel(16);
    let context = SessionContext::new(output, false);
    for (id, filter, size) in [
        ("legacy:1", json!({}), 1),
        ("legacy:2", json!({"workspaceId":"different"}), 0),
        ("legacy:2", json!({}), 1),
    ] {
        assert!(
            dispatcher
                .dispatch_session(
                    json!({
                        "type":"fetch_agents_request","requestId":"list","filter":filter,
                        "subscribe":{"subscriptionId":id}
                    }),
                    &context
                )
                .await
                .is_none()
        );
        let result = json(rx.recv().await.unwrap());
        assert_eq!(result["payload"]["subscriptionId"], id);
        assert_eq!(result["payload"]["entries"].as_array().unwrap().len(), size);
        assert_eq!(context.directories.lock().unwrap().len(), 1);
    }
    assert!(dispatcher.dispatch_session(json!({
        "type":"fetch_workspaces_request","requestId":"ws","subscribe":{"subscriptionId":"legacy:ws"}
    }), &context).await.is_none());
    let response = json(rx.recv().await.unwrap());
    assert_eq!(response["payload"]["entries"][0]["id"], workspace);
    dispatcher.storage().agents.remove(agent_id).await.unwrap();
    let event = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        event,
        json!({"type":"agent_update","payload":{"kind":"remove","agentId":agent_id}})
    );
    dispatcher
        .storage()
        .workspaces
        .remove(workspace.as_str().unwrap())
        .await
        .unwrap();
    let event = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(event["type"], "workspace_update");
    assert_eq!(event["payload"]["kind"], "remove");
    assert_eq!(event["payload"]["id"], workspace);
    assert!(event["payload"].get("subscriptionId").is_none());
    for id in ["legacy:ws", "legacy:2"] {
        assert!(context.release(&json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})).unwrap());
        assert_eq!(
            json(rx.recv().await.unwrap())["payload"]["subscriptionId"],
            id
        );
    }
    assert!(context.directories.lock().unwrap().is_empty());
    context.shutdown();
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn directory_capacity_is_checked_before_ack_and_recovered_on_release() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(2);
    let context = SessionContext::with_ownership(output, false, true);
    let request =
        json!({"type":"workspace.label.list.request","requestId":"labels","subscribe":{}});
    let mut last = Value::Null;
    for _ in 0..32 {
        assert!(
            dispatcher
                .dispatch_session(request.clone(), &context)
                .await
                .is_none()
        );
        last = json(rx.recv().await.unwrap())["payload"]["subscriptionId"].clone();
    }
    let error = dispatcher
        .dispatch_session(request.clone(), &context)
        .await
        .unwrap();
    assert_eq!(error["payload"]["code"], "CONFLICT");
    assert!(rx.try_recv().is_err());
    assert!(context.release(&json!({"type":"subscription.release.request","requestId":"release","subscriptionId":last})).unwrap());
    assert_eq!(
        json(rx.recv().await.unwrap())["type"],
        "subscription.release.response"
    );
    assert!(
        dispatcher
            .dispatch_session(request, &context)
            .await
            .is_none()
    );
    assert_eq!(
        json(rx.recv().await.unwrap())["type"],
        "workspace.label.list.response"
    );
    context.shutdown();
    assert!(context.directories.lock().unwrap().is_empty());
    dispatcher.shutdown().await;
}

#[test]
fn legacy_rewind_cursors_decode_only_the_released_positive_decimal_suffix() {
    let (output, _rx) = SessionOutput::channel(1);
    let context = SessionContext::new(output, false);
    for (epoch, expected, count) in [
        ("offline", "offline", 0),
        ("offline.r1", "offline", 1),
        ("offline.r12", "offline", 12),
        ("offline.r1.r2", "offline.r1", 2),
        ("offline.r0", "offline.r0", 0),
        ("offline.r01", "offline.r01", 0),
        ("offline.r+1", "offline.r+1", 0),
        ("offline.r-1", "offline.r-1", 0),
    ] {
        let mut cursor = json!({"epoch":epoch,"seq":4});
        context.normalize_timeline_cursor(&mut cursor);
        assert_eq!(
            cursor,
            json!({"epoch":expected,"seq":4,"retirementCount":count})
        );
    }
    context.timeline_rewind_operations.set(true).unwrap();
    let mut modern = json!({"epoch":"offline.r12","seq":4});
    context.normalize_timeline_cursor(&mut modern);
    assert_eq!(modern, json!({"epoch":"offline.r12","seq":4}));
}

#[tokio::test]
async fn c2_ack_binary_and_shared_stream_use_one_fifo() {
    let (_home, timeline) = fixture().await;
    let (a_tx, mut a_rx) = SessionOutput::channel(8);
    let a = SessionContext::new(a_tx.clone(), false);
    let (b_tx, mut b_rx) = SessionOutput::channel(8);
    let b = SessionContext::new(b_tx, false);
    a.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    b.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    a_tx.try_send_binary(vec![1, 2, 3]).unwrap();
    timeline.publish(AGENT, event()).await.unwrap();
    assert!(matches!(a_rx.recv().await.unwrap(), SessionFrame::Json(_)));
    assert!(matches!(
        a_rx.recv().await.unwrap(),
        SessionFrame::Binary(_)
    ));
    assert!(matches!(b_rx.recv().await.unwrap(), SessionFrame::Json(_)));
    let SessionFrame::Stream(a_frame) = a_rx.recv().await.unwrap() else {
        panic!("stream")
    };
    let SessionFrame::Stream(b_frame) = b_rx.recv().await.unwrap() else {
        panic!("stream")
    };
    assert!(Arc::ptr_eq(&a_frame.capsule, &b_frame.capsule));
    assert!(!Arc::ptr_eq(&a_frame.subscription, &b_frame.subscription));
    let weak = Arc::downgrade(&a_frame.capsule);
    drop((a_frame, b_frame));
    a.shutdown();
    b.shutdown();
    assert!(weak.upgrade().is_none());
}

const AGENT: &str = "00000000-0000-4000-8000-000000000888";
async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    (
        home,
        DurableTimeline::new(
            dispatcher.storage().snapshot(),
            dispatcher.manager().clone(),
        ),
    )
}
fn subscribe(ids: Value) -> Value {
    json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":ids})
}
fn event() -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"hello"}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_session_stops_without_blocking_healthy_session_or_writer() {
    let (_home, timeline) = fixture().await;
    let (slow_tx, _slow_rx) = SessionOutput::channel(1);
    let slow = SessionContext::new(slow_tx, false);
    let mut stopped = slow.stopping.subscribe();
    slow.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    // The unread ack occupies its entire queue. Delivery of the next event
    // closes this owner instead of waiting for that client to start reading.
    let (fast_tx, mut fast_rx) = SessionOutput::channel(8);
    let fast = SessionContext::new(fast_tx, false);
    fast.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    let ack = json(fast_rx.recv().await.unwrap());
    timeline.publish(AGENT, event()).await.unwrap();
    timeout(Duration::from_secs(3), stopped.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*stopped.borrow());
    let row = json(
        timeout(Duration::from_secs(3), fast_rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        row["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    assert_eq!(row["payload"]["seq"], 1);
    assert!(!*fast.stopping.borrow());
    slow.shutdown();
    assert!(slow.tasks.lock().unwrap().is_empty());
    timeline.publish(AGENT, event()).await.unwrap();
    assert_eq!(json(fast_rx.recv().await.unwrap())["payload"]["seq"], 2);
    fast.shutdown();
    assert!(fast.tasks.lock().unwrap().is_empty());
    drop(fast);
    assert!(
        timeout(Duration::from_secs(3), fast_rx.recv())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_replacement_preserves_old_owner_and_shutdown_rejects_new_tasks() {
    let (_home, timeline) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(8);
    let context = SessionContext::new(output, false);
    context
        .subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    let ack = json(rx.recv().await.unwrap());
    let error = context
        .subscribe(&timeline, &subscribe(json!([AGENT, "missing-agent"])))
        .await
        .unwrap_err();
    assert_eq!(error.code, "NOT_FOUND");
    timeline.publish(AGENT, event()).await.unwrap();
    let row = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        row["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    context.shutdown();
    let error = context
        .subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert!(context.tasks.lock().unwrap().is_empty());
}

#[cfg(test)]
#[path = "timeline_session_boundary_tests.rs"]
mod timeline_session_boundary_tests;

#[path = "session_release_tests.rs"]
mod session_release_tests;
#[path = "directory_subscription_failure_tests.rs"]
mod subscription_failure_tests;
