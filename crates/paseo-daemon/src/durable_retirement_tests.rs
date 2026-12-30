use super::retirement::RewindCommand;
use super::*;
use paseo_storage::TimelineRewindCut;
const AGENT: &str = "00000000-0000-4000-8000-000000000777";
async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
        .await
        .unwrap();
    let response=dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":home.path()}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    let timeline = DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    );
    (home, timeline)
}
fn user(id: &str) -> Value {
    json!({"type":"timeline","provider":"pi","turnId":id,"item":{"type":"user_message","messageId":id,"clientMessageId":format!("client-{id}"),"text":id}})
}
async fn rewind(timeline: &DurableTimeline, id: &str, target: &str) -> Value {
    timeline
        .request(AGENT, |tx| {
            Command::Rewind(
                RewindCommand::Begin {
                    intent_id: id.into(),
                    message_id: target.into(),
                },
                tx,
            )
        })
        .await
        .unwrap();
    timeline
        .request(AGENT, |tx| {
            Command::Rewind(
                RewindCommand::Cut {
                    intent_id: id.into(),
                    cut: TimelineRewindCut::AtTarget {},
                },
                tx,
            )
        })
        .await
        .unwrap();
    timeline
        .request(AGENT, |tx| {
            Command::Rewind(RewindCommand::Complete(id.into()), tx)
        })
        .await
        .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_codex_settles_unknown_rewind_before_admitting_a_new_turn() {
    use crate::provider_runs::ProviderLaunchConfig;
    use std::{os::unix::fs::PermissionsExt, time::Duration};
    for (history, retired, open) in [("a,b,c", 0, false), ("a", 1, false), ("foreign", 0, true)] {
        let (home, timeline) = fixture().await;
        let binary = home.path().join("codex-peer");
        let messages = history
            .split(',')
            .map(|id| format!("('{id}', 't-{id}')"))
            .collect::<Vec<_>>()
            .join(",");
        let peer = include_str!("../../paseo-providers/tests/fixtures/history_codex.py")
            .replace(
                "scenario = os.environ['MOCK_SCENARIO']",
                "scenario = 'legacy'",
            )
            .replace(
                "messages = [('m1', 't1'), ('m2', 't2'), ('m3', 't2'), ('m4', 't3')]",
                &format!("messages = [{messages}]"),
            );
        std::fs::write(&binary, peer).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        timeline
            .storage
            .agents
            .update(AGENT, |record| {
                record.provider = "codex".into();
                record.extra.insert(
                    "providerResume".into(),
                    json!({"provider":"codex","native_id":"source","cwd":record.cwd}),
                );
                Ok(())
            })
            .await
            .unwrap();
        for id in ["a", "b", "c"] {
            let mut event = user(id);
            event["provider"] = json!("codex");
            event["providerMessageId"] = json!(id);
            timeline.publish(AGENT, event).await.unwrap();
        }
        timeline
            .storage
            .timelines
            .begin_rewind(AGENT, "unknown", "c")
            .await
            .unwrap();
        let dispatcher = crate::dispatch::SessionDispatcher::open_with_providers(
            home.path(),
            ProviderLaunchConfig {
                codex: binary,
                startup_timeout: Duration::from_secs(3),
                shutdown_timeout: Duration::from_millis(100),
                ..ProviderLaunchConfig::default()
            },
        )
        .await
        .unwrap();
        let timeline = dispatcher.timeline_for_test();
        let runs = dispatcher.provider_runs();
        let result = runs
            .send(&json!({"agentId":AGENT,"messageId":"new","text":"offline"}))
            .await;
        assert_eq!(result.is_ok(), !open, "history {history}: {result:?}");
        runs.shutdown().await;
        let control = timeline.storage.timelines.control(AGENT).await.unwrap();
        assert_eq!(control.rewind.is_some(), open, "{history}");
        assert_eq!(control.retirements.len(), retired, "{history}");
        let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
        assert_eq!(control, snapshot.manifest.control);
        let wire = std::fs::read_to_string(home.path().join("wire.jsonl")).unwrap();
        assert!(wire.contains("thread/resume") && wire.contains("thread/read"));
        assert_eq!(wire.contains("turn/start"), !open, "{history}");
        assert!(!wire.contains("thread/fork") && !wire.contains("thread/rollback"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_read_version_pins_raw_prefix_and_unmerged_retirement_facts() {
    let (_home, timeline) = fixture().await;
    for id in ["a", "b"] {
        timeline.publish(AGENT, user(id)).await.unwrap();
    }
    let old = timeline
        .request(AGENT, Command::CanonicalSnapshot)
        .await
        .unwrap();
    assert_eq!(old.manifest.head, 2);
    assert_eq!(old.rows.len(), 2);
    assert!(old.manifest.control.retirements.is_empty());
    rewind(&timeline, "r1", "b").await;
    rewind(&timeline, "r2", "a").await;
    timeline.publish(AGENT, user("new")).await.unwrap();
    let mut prefix = vec![];
    old.manifest
        .scan(|row| {
            prefix.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(prefix, vec![1, 2]);
    assert!(old.manifest.control.retirements.is_empty());
    let cold = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    let raw = cold
        .request(AGENT, Command::CanonicalSnapshot)
        .await
        .unwrap();
    assert!(raw.rows.is_empty());
    assert_eq!(raw.manifest.head, 5);
    assert_eq!(raw.manifest.control.retirements.len(), 2);
    let page = cold
        .fetch(
            &json!({"agentId":AGENT,"projection":"canonical","limit":20}),
            json!({"provider":"pi"}),
        )
        .await
        .unwrap();
    assert_eq!(page["payload"]["retirementCount"], 2);
    assert_eq!(
        page["payload"]["retirements"],
        json!([{"seq":3,"retireFromSeq":2},{"seq":4,"retireFromSeq":1}])
    );
    assert_eq!(
        page["payload"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["seqStart"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 2, 5]
    );
    // Canonical disk reads never install or decode the writer's hot cache.
    assert!(
        cold.request(AGENT, Command::CanonicalSnapshot)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_writer_fixed_snapshot_barrier_covers_view_manifest_inode_and_old_prefix() {
    let (_home, timeline) = fixture().await;
    for id in ["a", "b"] {
        timeline.publish(AGENT, user(id)).await.unwrap();
    }
    let old = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let old_manifest_len = old.manifest.complete_len;
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let b = barrier.clone();
    let old_view = old.view.clone();
    let old_manifest = old.manifest.clone();
    let reader = tokio::task::spawn_blocking(move || {
        b.wait();
        b.wait();
        let cold = old_manifest.replay("pi".into()).unwrap();
        assert_eq!(cold.rows().unwrap(), old_view.rows().unwrap());
        assert_eq!(cold.head(), 2);
        let mut canonical = Vec::new();
        old_manifest
            .scan(|row| {
                canonical.push(row.seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(canonical, vec![1, 2]);
        for direction in ["tail", "before", "after"] {
            let selected = old_view
                .select(direction, Some(0), 0, false, 2, PAGE_BYTES)
                .unwrap();
            assert!(selected.retirements.is_empty());
        }
    });
    tokio::task::spawn_blocking({
        let b = barrier.clone();
        move || {
            b.wait();
        }
    })
    .await
    .unwrap();
    assert_eq!(rewind(&timeline, "r1", "b").await["seq"], 3);
    assert_eq!(rewind(&timeline, "r2", "a").await["seq"], 4);
    timeline.publish(AGENT, user("new")).await.unwrap();
    tokio::task::spawn_blocking({
        let b = barrier.clone();
        move || {
            b.wait();
        }
    })
    .await
    .unwrap();
    reader.await.unwrap();
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.head, 5);
    assert_eq!(snapshot.view.size(), 1);
    assert_eq!(snapshot.manifest.head, 5);
    assert_eq!(old.view.size(), 2);
    assert_eq!(old.manifest.complete_len, old_manifest_len);
    let before = std::fs::metadata(
        timeline
            .storage
            .home
            .path()
            .join(format!("timelines/{AGENT}.jsonl")),
    )
    .unwrap()
    .len();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    for event in [
        json!({"type":"timeline","provider":"pi","turnId":"b","item":{"type":"assistant_message","text":"late"}}),
        json!({"type":"timeline","provider":"pi","turnId":"a","item":{"type":"reasoning","text":"late"}}),
    ] {
        assert!(timeline.publish(AGENT, event).await.unwrap().is_null());
    }
    let after = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(after.head, 5);
    assert!(Arc::ptr_eq(&snapshot.view, &after.view));
    assert_eq!(
        std::fs::metadata(
            timeline
                .storage
                .home
                .path()
                .join(format!("timelines/{AGENT}.jsonl"))
        )
        .unwrap()
        .len(),
        before
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), live.recv())
            .await
            .is_err()
    );
    let restarted = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    assert_eq!(
        restarted.publish(AGENT, user("restart")).await.unwrap()["payload"]["seq"],
        6
    );
    assert_eq!(
        restarted
            .request(AGENT, |tx| Command::Rewind(
                RewindCommand::Judge {
                    intent_id: "r1".into(),
                    prompts: vec![]
                },
                tx
            ))
            .await
            .unwrap()["kind"],
        "absent"
    );
}
#[tokio::test]
async fn stale_writer_cannot_persist_output_after_an_independent_store_retires_its_turn() {
    let (_home, timeline) = fixture().await;
    let mut state = State::new(None, None);
    state.load(&timeline.storage, AGENT).await.unwrap();
    state
        .publish(&timeline.storage, AGENT, user("a"), None)
        .await
        .unwrap();
    let store = paseo_storage::TimelineStore::new(timeline.storage.home.path().join("timelines"));
    store.begin_rewind(AGENT, "external", "a").await.unwrap();
    store
        .record_rewind_cut(AGENT, "external", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store.complete_rewind(AGENT, "external").await.unwrap();
    let path = timeline
        .storage
        .home
        .path()
        .join(format!("timelines/{AGENT}.jsonl"));
    let committed = std::fs::read(&path).unwrap();
    let late = json!({"type":"timeline","provider":"pi","turnId":"a",
        "item":{"type":"assistant_message","text":"late independent-store output"}});
    assert!(
        state
            .publish(&timeline.storage, AGENT, late.clone(), None)
            .await
            .is_err()
    );
    assert!(!state.loaded);
    assert_eq!(std::fs::read(&path).unwrap(), committed);
    state.load(&timeline.storage, AGENT).await.unwrap();
    assert!(
        state
            .publish(&timeline.storage, AGENT, late, None)
            .await
            .unwrap()
            .is_null()
    );
    assert_eq!(state.head, 2);
    assert_eq!(std::fs::read(&path).unwrap(), committed);
    assert_eq!(
        state
            .publish(&timeline.storage, AGENT, user("b"), None)
            .await
            .unwrap()["payload"]["seq"],
        3
    );
}

#[tokio::test]
async fn reload_after_committed_retirement_delivers_once_before_later_source_output() {
    let (_home, timeline) = fixture().await;
    let mut state = State::new(None, None);
    state.load(&timeline.storage, AGENT).await.unwrap();
    state
        .publish(&timeline.storage, AGENT, user("a"), None)
        .await
        .unwrap();
    let mut observer = state.sender.subscribe();
    // Commit on disk but deliberately skip the normal in-memory install, as a
    // post-rename error would. The next command is required to recover first.
    timeline
        .storage
        .timelines
        .begin_rewind(AGENT, "cut", "a")
        .await
        .unwrap();
    timeline
        .storage
        .timelines
        .record_rewind_cut(AGENT, "cut", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    timeline
        .storage
        .timelines
        .complete_rewind(AGENT, "cut")
        .await
        .unwrap();
    state.loaded = false;
    state.load(&timeline.storage, AGENT).await.unwrap();
    let recovered = observer.try_recv().unwrap();
    assert!(recovered.rewind);
    assert_eq!(recovered.retirement_count, 1);
    assert_eq!(recovered.legacy()["payload"]["seq"], 2);
    assert!(observer.try_recv().is_err());
    state.load(&timeline.storage, AGENT).await.unwrap();
    assert!(observer.try_recv().is_err());
    state
        .publish(&timeline.storage, AGENT, user("b"), None)
        .await
        .unwrap();
    assert_eq!(observer.try_recv().unwrap().legacy()["payload"]["seq"], 3);
    assert_eq!(state.view.rows().unwrap().len(), 1);
}

#[tokio::test]
async fn pinned_prefix_tool_stays_running_while_new_view_completes_across_retirement() {
    let (_home, timeline) = fixture().await;
    timeline.publish(AGENT, user("shared")).await.unwrap();
    let tool = |status| {
        json!({"type":"timeline","provider":"pi","turnId":"shared",
        "item":{"type":"tool_call","callId":"prefix","name":"offline-shell","status":status,
            "error":null,"detail":{"type":"unknown","input":null,"output":null}}})
    };
    timeline.publish(AGENT, tool("running")).await.unwrap();
    timeline.publish(AGENT, user("b")).await.unwrap();
    let old = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    rewind(&timeline, "cut", "b").await;
    timeline.publish(AGENT, tool("completed")).await.unwrap();
    let current = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(!Arc::ptr_eq(&old.view, &current.view));
    let old_rows = old.view.rows().unwrap();
    assert_eq!(
        old_rows
            .iter()
            .map(|row| row["seqStart"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(old_rows[1]["item"]["status"], "running");
    assert_eq!(
        old_rows[1]["sourceSeqRanges"],
        json!([{"startSeq":2,"endSeq":2}])
    );
    assert_eq!(
        old.manifest.replay("pi".into()).unwrap().rows().unwrap(),
        old_rows
    );
    let mut source = Vec::new();
    old.manifest
        .scan(|row| {
            source.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(source, vec![1, 2, 3]);
    let rows = current.view.rows().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["seqStart"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(rows[1]["item"]["status"], "completed");
    assert_eq!(
        rows[1]["sourceSeqRanges"],
        json!([{"startSeq":2,"endSeq":2},{"startSeq":5,"endSeq":5}])
    );
    assert_eq!(current.head, 5);
    assert_eq!(
        current
            .manifest
            .replay("pi".into())
            .unwrap()
            .rows()
            .unwrap(),
        rows
    );
    for projection in ["canonical", "projected"] {
        let page = timeline
            .fetch(
                &json!({"agentId":AGENT,"projection":projection,"limit":0}),
                json!({"provider":"pi"}),
            )
            .await
            .unwrap();
        assert_eq!(page["payload"]["window"]["maxSeq"], 5);
    }
}

#[tokio::test]
async fn receipt_cold_scan_crosses_retirement_gap_and_survives_restart() {
    let (_home, timeline) = fixture().await;
    timeline
        .begin_run(AGENT, user("a"), "fingerprint".into())
        .await
        .unwrap();
    timeline.cancel_run(AGENT).await.unwrap();
    rewind(&timeline, "retire", "a").await;
    for index in 0..HISTORY + 1 {
        timeline
            .publish(AGENT, user(&format!("new-{index}")))
            .await
            .unwrap();
    }
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(snapshot.rows.first().unwrap().seq > 2);
    for writer in [
        &timeline,
        &DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone()),
    ] {
        assert!(
            writer
                .receipt(AGENT, "client-a", "fingerprint")
                .await
                .unwrap()
        );
        assert!(
            !writer
                .receipt(AGENT, "missing", "fingerprint")
                .await
                .unwrap()
        );
        assert_eq!(
            writer
                .receipt(AGENT, "client-a", "different")
                .await
                .unwrap_err()
                .code,
            "CONFLICT"
        );
    }
}

#[tokio::test]
async fn actual_writer_all_node_states_and_projected_pages_use_resident_storage_kernel() {
    let oracle: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/retirement-oracle.json"
    ))
    .unwrap();
    let mut states = 0;
    let mut pages = 0;
    for case in oracle["cases"].as_array().unwrap() {
        let (_home, timeline) = fixture().await;
        timeline
            .storage
            .agents
            .update(AGENT, |record| {
                record.provider = "claude".into();
                Ok(())
            })
            .await
            .unwrap();
        for entry in case["seed"].as_array().unwrap() {
            timeline
                .storage
                .timelines
                .append(AGENT, serde_json::from_value(entry.clone()).unwrap())
                .await
                .unwrap();
        }
        for (index, state) in case["states"].as_array().unwrap().iter().enumerate() {
            let action = &state["action"];
            match action["kind"].as_str().unwrap() {
                "seed" => {}
                "ingest" => {
                    let entry = &action["entry"];
                    let mut event = json!({"type":"timeline","provider":entry["provider"],"item":entry["item"]});
                    if let Some(turn) = entry.get("turnId") {
                        event["turnId"] = turn.clone();
                    }
                    // Provider acknowledgment belongs to the stored prompt, and
                    // is copied by the writer just like the source provider.
                    if let Some(id) = entry.get("providerMessageId") {
                        event["providerMessageId"] = id.clone();
                    }
                    let result = timeline.publish(AGENT, event).await.unwrap();
                    assert_eq!(result.is_null(), action["result"] == "dropped");
                }
                "rewind" => {
                    assert_eq!(
                        rewind(
                            &timeline,
                            &format!("r{index}"),
                            action["target"].as_str().unwrap()
                        )
                        .await,
                        action["retirement"]
                    );
                }
                "switch" => {
                    let input=serde_json::from_value(json!({"messageId":"switch","fromProvider":"claude","fromPersistence":null,"fromModel":null,"toProvider":"codex","toConfig":{"provider":"codex","cwd":timeline.storage.agents.get(AGENT).unwrap().cwd},"targetPersistence":null,"context":{}})).unwrap();
                    let intent = timeline
                        .request(AGENT, |tx| {
                            Command::ProviderSwitch(
                                switches::SwitchCommand::Begin(Box::new(input)),
                                tx,
                            )
                        })
                        .await
                        .unwrap();
                    let id = intent["id"].as_str().unwrap().to_owned();
                    let marker = state["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|row| row["item"]["type"] == "provider_switch")
                        .unwrap();
                    let item = marker["item"].clone();
                    timeline.request(AGENT,|tx|Command::ProviderSwitch(switches::SwitchCommand::Commit{intent_id:id.clone(),event:json!({"type":"timeline","provider":"codex","item":item}),target_persistence:None},tx)).await.unwrap();
                    timeline
                        .request(AGENT, |tx| {
                            Command::ProviderSwitch(switches::SwitchCommand::Complete(id), tx)
                        })
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
            assert_eq!(snapshot.head, state["head"]["seq"].as_u64().unwrap());
            assert_eq!(
                snapshot.view.size(),
                state["head"]["size"].as_u64().unwrap() as usize
            );
            let cold = snapshot.manifest.replay("claude".into()).unwrap();
            assert_eq!(cold.rows().unwrap(), snapshot.view.rows().unwrap());
            let mut actual = snapshot.view.rows().unwrap();
            for row in &mut actual {
                row["timestamp"] = json!("2026-01-01T00:00:00.000Z");
            }
            assert_eq!(
                json!(actual),
                state["rows"],
                "full rows {} {action}",
                case["name"]
            );
            for page in state["pages"].as_array().unwrap() {
                let options = &page["options"];
                let selected = snapshot
                    .view
                    .select(
                        options["direction"].as_str().unwrap(),
                        options["cursor"]["seq"].as_u64(),
                        options["limit"].as_u64().unwrap() as usize,
                        options["wholeTurns"] == true,
                        snapshot.head,
                        PAGE_BYTES,
                    )
                    .unwrap();
                assert_eq!(
                    json!({"anchors":selected.entries.iter().map(|row|row["seqStart"].clone()).collect::<Vec<_>>(),"start":selected.start,"end":selected.end,"hasOlder":selected.has_older,"hasNewer":selected.has_newer,"retirements":selected.retirements,"reset":false,"staleCursor":false,"gap":false}),
                    page["result"],
                    "{} {options}",
                    case["name"]
                );
                pages += 1;
            }
            states += 1;
        }
    }
    assert_eq!((states, pages), (39, 2874));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_websocket_dual_rewind_versions_and_independent_marker_capabilities() {
    use crate::{
        auth::LocalCredential,
        server::{SessionServer, SessionServerConfig},
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{client_async, tungstenite::Message};
    async fn recv(socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) -> Value {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Text(text) = frame else {
            panic!("JSON frame expected")
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        let wire = value["message"].clone();
        serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(wire.clone()).unwrap();
        wire
    }
    async fn send(
        socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        wire: Value,
    ) {
        socket
            .send(Message::text(
                json!({"type":"session","message":wire}).to_string(),
            ))
            .await
            .unwrap();
    }
    let home = tempfile::tempdir().unwrap();
    let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
        .await
        .unwrap();
    assert_eq!(dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":home.path()}})).await["type"],"agent.create.response");
    let timeline = dispatcher.timeline_for_test();
    timeline.publish(AGENT, user("a")).await.unwrap();
    timeline.publish(AGENT, user("b")).await.unwrap();
    const KEY: &str = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG";
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher.clone(),
        LocalCredential::from_token(KEY).unwrap(),
    )
    .await
    .unwrap();
    let mut sockets = Vec::new();
    for rewinds in [false, true] {
        for markers in [false, true] {
            let address = server.local_addr();
            let (mut socket, _) = client_async(
                format!("ws://{address}"),
                tokio::net::TcpStream::connect(address).await.unwrap(),
            )
            .await
            .unwrap();
            socket.send(Message::text(json!({"type":"hello","clientId":format!("C-{rewinds}-{markers}"),"clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":KEY},"capabilities":{"owned_subscriptions":true,"timeline_rewind_operations":rewinds,"timeline_provider_switches":markers}}).to_string())).await.unwrap();
            assert_eq!(recv(&mut socket).await["type"], "status");
            send(&mut socket,json!({"type":"agent.timeline.set_subscription.request","requestId":"sub","agentIds":[AGENT]})).await;
            assert_eq!(
                recv(&mut socket).await["type"],
                "agent.timeline.set_subscription.response"
            );
            send(&mut socket,json!({"type":"fetch_agent_timeline_request","requestId":"initial","agentId":AGENT,"limit":0})).await;
            let initial = recv(&mut socket).await;
            assert_eq!(initial["payload"]["endCursor"]["seq"], 2);
            sockets.push((
                rewinds,
                markers,
                socket,
                initial["payload"]["endCursor"].clone(),
            ));
        }
    }
    rewind(&timeline, "r1", "a").await;
    for (rewinds, _, socket, old_cursor) in &mut sockets {
        let wire = recv(socket).await;
        assert_eq!(
            wire["type"],
            if *rewinds {
                "agent.timeline.rewind"
            } else {
                "agent.timeline.replacement"
            }
        );
        assert_eq!(
            wire["payload"]["epoch"].as_str().unwrap().ends_with(".r1"),
            !*rewinds
        );
        send(socket,json!({"type":"fetch_agent_timeline_request","requestId":"stale","agentId":AGENT,"direction":"after","cursor":old_cursor,"limit":0})).await;
        let old_page = recv(socket).await;
        assert_eq!(old_page["payload"]["reset"], !*rewinds);
        assert_eq!(old_page["payload"]["staleCursor"], !*rewinds);
        assert_eq!(old_page["payload"]["endCursor"]["seq"], 3);
        send(socket,json!({"type":"fetch_agent_timeline_request","requestId":"empty","agentId":AGENT,"limit":0})).await;
        let page = recv(socket).await;
        assert_eq!(page["type"], "fetch_agent_timeline_response", "{page}");
        assert!(page["payload"]["entries"].as_array().unwrap().is_empty());
        assert_eq!(page["payload"]["retirements"].is_array(), *rewinds);
        send(socket,json!({"type":"fetch_agent_timeline_request","requestId":"cursor","agentId":AGENT,"direction":"after","cursor":page["payload"]["endCursor"],"limit":1})).await;
        assert_eq!(recv(socket).await["payload"]["reset"], false);
    }
    let input=serde_json::from_value(json!({"messageId":"sw","fromProvider":"pi","fromPersistence":null,"fromModel":null,"toProvider":"codex","toConfig":{"provider":"codex","cwd":home.path()},"targetPersistence":null,"context":{}})).unwrap();
    let intent = timeline
        .request(AGENT, |tx| {
            Command::ProviderSwitch(switches::SwitchCommand::Begin(Box::new(input)), tx)
        })
        .await
        .unwrap();
    let id = intent["id"].as_str().unwrap().to_owned();
    timeline.request(AGENT,|tx|Command::ProviderSwitch(switches::SwitchCommand::Commit{intent_id:id.clone(),event:json!({"type":"timeline","provider":"codex","item":{"type":"provider_switch","fromProvider":"pi","toProvider":"codex","fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":null,"context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}}}),target_persistence:None},tx)).await.unwrap();
    timeline
        .request(AGENT, |tx| {
            Command::ProviderSwitch(switches::SwitchCommand::Complete(id), tx)
        })
        .await
        .unwrap();
    timeline.publish(AGENT, user("new")).await.unwrap();
    for (rewinds, markers, socket, _) in &mut sockets {
        let mut wire = recv(socket).await;
        if *markers {
            assert_eq!(wire["payload"]["seq"], 4);
            wire = recv(socket).await;
        }
        assert_eq!(wire["payload"]["seq"], 5);
        assert_eq!(
            wire["payload"]["epoch"].as_str().unwrap().ends_with(".r1"),
            !*rewinds
        );
        for projection in ["canonical", "projected"] {
            send(socket,json!({"type":"fetch_agent_timeline_request","requestId":"marker-page","agentId":AGENT,"direction":"after","projection":projection,"limit":1,
                "cursor":{"epoch":wire["payload"]["epoch"],"seq":3}})).await;
            let page = recv(socket).await;
            let payload = &page["payload"];
            assert_eq!(payload["reset"], false, "{page}");
            assert_eq!(payload["endCursor"]["seq"], 4, "{page}");
            assert_eq!(
                payload["entries"].as_array().unwrap().len(),
                usize::from(*markers),
                "{page}"
            );
            send(socket,json!({"type":"fetch_agent_timeline_request","requestId":"after-marker","agentId":AGENT,"direction":"after","projection":projection,"limit":1,"cursor":payload["endCursor"]})).await;
            let next = recv(socket).await;
            assert_eq!(next["payload"]["endCursor"]["seq"], 5, "{next}");
            assert_eq!(
                next["payload"]["entries"][0]["item"]["messageId"], "new",
                "{next}"
            );
        }
        socket.close(None).await.unwrap();
    }
    server.shutdown().await.unwrap();
    dispatcher.shutdown().await;
}

#[path = "rewind_reconnect_tests.rs"]
mod rewind_reconnect_tests;

#[path = "rewind_batch_tests.rs"]
mod rewind_batch_tests;

#[tokio::test]
async fn live_assistant_window_preserves_pages_restart_continuation_and_rewind() {
    let (_home, timeline) = fixture().await;
    timeline.publish(AGENT, user("first")).await.unwrap();
    let message = |id: usize| {
        json!({"type":"timeline","provider":"pi","turnId":"first",
        "item":{"type":"assistant_message","messageId":format!("m-{id}"),"text":"part"}})
    };
    let total = HISTORY * 3;
    for first in (1..=total).step_by(COMMIT_ROWS) {
        let sends = (first..first + COMMIT_ROWS).map(|i| timeline.publish(AGENT, message(i)));
        futures_util::future::try_join_all(sends).await.unwrap();
    }
    let pinned = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert!(pinned.view.size() < HISTORY * 2);
    assert_eq!(
        pinned.view.folded_rows() + pinned.view.size() as u64,
        pinned.head
    );
    timeline.publish(AGENT, message(total)).await.unwrap();
    let latest = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let full = latest.manifest.replay("pi".into()).unwrap();
    assert_eq!(full.size(), total + 1);
    assert_eq!(
        full.rows().unwrap().last().unwrap()["item"]["text"],
        "partpart"
    );
    assert_eq!(
        pinned.view.rows().unwrap().last().unwrap()["item"]["text"],
        "part"
    );
    let restarted = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    for service in [&timeline, &restarted] {
        let snap = service.request(AGENT, Command::Snapshot).await.unwrap();
        assert!(snap.view.size() < HISTORY * 2);
        let boundary = snap.view.folded_through();
        assert!(boundary > 1);
        for (direction, cursor, limit, whole) in [
            ("tail", None, 18, false),
            ("tail", None, 0, false),
            ("tail", None, 1, true),
            ("before", Some(boundary + 1), 18, false),
            ("before", Some(boundary + 5), 18, false),
            ("before", Some(boundary + 5), 2, true),
            ("after", Some(boundary - 2), 18, false),
            ("after", Some(boundary), 18, false),
            ("after", Some(0), 0, false),
        ] {
            let expected = full
                .select(
                    direction,
                    cursor,
                    limit,
                    whole,
                    snap.head,
                    paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES,
                )
                .unwrap();
            let mut request =
                json!({"agentId":AGENT,"direction":direction,"limit":limit,"wholeTurns":whole});
            if let Some(seq) = cursor {
                request["cursor"] = json!({"epoch":snap.epoch,"seq":seq});
            }
            let response = service
                .fetch(&request, json!({"provider":"pi"}))
                .await
                .unwrap();
            let page = &response["payload"];
            assert_eq!(page["startCursor"]["seq"], json!(expected.start));
            assert_eq!(page["endCursor"]["seq"], json!(expected.end));
            assert_eq!(page["hasOlder"], expected.has_older);
            assert_eq!(page["hasNewer"], expected.has_newer);
            assert_eq!(page["entries"].as_array().unwrap(), &expected.entries);
        }
    }
    assert_eq!(rewind(&timeline, "long", "first").await["retireFromSeq"], 1);
    assert!(
        timeline
            .publish(AGENT, message(total + 1))
            .await
            .unwrap()
            .is_null()
    );
    let after = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(after.view.size(), 0);
    assert_eq!(
        pinned.manifest.replay("pi".into()).unwrap().size(),
        total + 1
    );
}
