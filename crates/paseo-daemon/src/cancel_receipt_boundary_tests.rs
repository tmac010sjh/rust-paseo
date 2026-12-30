//! Exercise the public cancel response while a real offline process owns the
//! only permit. The pending message and the running turn settle independently.
use super::*;
use std::fs;
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_hold_still_reaps_the_process_tree_and_retry_only_changes_the_queue() {
    timeout(Duration::from_secs(25), async {
        let mut case = Replay::open().await;
        assert_eq!(case.send("running", "audit:tree", "interrupt").await.unwrap()["payload"]["accepted"],true);
        let _gate = case.gate("audit:tree").await;
        let turn = case.event("turn_started").await;
        let id = case.f.agent.clone();
        let d = case.f.dispatcher.clone();
        let queue = case.f.runs.queue();
        let before = d.manager().get(&id).await.unwrap();
        assert_eq!(case.f.logs("descendant").await.len(),1);
        let request = json!({"type":"send_agent_message_request","requestId":"delegate","agentId":id,
            "messageId":"pending","sourceAgentId":"source","sourceAgentServerId":"offline","text":"later"});
        assert_eq!(d.dispatch(request.clone()).await["payload"]["code"], "permission_denied");
        let queued = d.host_agent_request(&request, Some("offline"), true).await.unwrap();
        assert_eq!(queued,json!({"type":"send_agent_message_response","payload":{
            "requestId":"delegate","agentId":id,"messageId":"pending","accepted":true,"deliveryStatus":"queued",
            "activeTurnBehavior":"queue","error":null}}));
        let snapshot=queue.sync(&id,&Value::Null).await.unwrap();
        let pending=&snapshot["snapshot"]["items"][0]["value"];
        assert_eq!(pending["sender"],json!({"kind":"agent_message","agentId":"source","serverId":"offline"}));
        assert_eq!(pending["held"],false);
        let mut changes=queue.subscribe(&id).await.unwrap();
        let replay=d.host_agent_request(&request, Some("offline"), true).await.unwrap();
        assert_eq!(replay["payload"]["messageId"], pending["id"]);
        assert_eq!(replay["payload"]["accepted"],true);
        assert!(replay["payload"]["guidance"].is_string());
        assert_eq!(d.manager().get(&id).await.unwrap(),before);
        let path=case.f.home.path().join("agent-queues");
        let saved=case.f.home.path().join("backed-up");
        fs::rename(&path,&saved).unwrap();
        fs::write(&path,b"not a directory").unwrap();
        let stop=json!({"type":"cancel_agent_request","requestId":"stop","agentId":id});
        assert_eq!(d.dispatch(stop).await,json!({"type":"rpc_error","payload":{
            "requestId":"stop","requestType":"cancel_agent_request","code":"INTERNAL_ERROR",
            "error":"Queue persistence failed"}}));
        assert_eq!(case.event("turn_canceled").await,turn);
        case.settled(1).await;
        let settled=d.manager().get(&id).await.unwrap();
        assert_eq!(settled.revision,before.revision+1);
        assert_eq!(queue.sync(&id,&Value::Null).await.unwrap(),snapshot);
        assert_eq!(changes.try_recv(),Err(TryRecvError::Empty));
        fs::remove_file(&path).unwrap();
        fs::rename(saved,&path).unwrap();
        assert_eq!(DurableQueue::new(path.clone()).list(&id).await.unwrap()[0].payload(),*pending);
        case.cancel().await;
        let delta=changes.try_recv().unwrap();
        assert_eq!(delta["prevSeq"],snapshot["sync"]["headSeq"]);
        assert_eq!(delta["epoch"],snapshot["sync"]["epoch"]);
        assert_eq!(delta["event"]["meta"]["held"],true);
        let mut held=pending.clone();
        held["held"]=json!(true);
        assert_eq!(delta["event"]["upserts"][0]["value"],held);
        assert_eq!(DurableQueue::new(path).list(&id).await.unwrap()[0].payload(),held);
        case.cancel().await;
        assert_eq!(changes.try_recv(),Err(TryRecvError::Empty));
        assert_eq!(d.manager().get(&id).await.unwrap(),settled);
        assert_eq!(case.f.runs.admission_snapshot()["total_cancelled"],1);
        assert_eq!(case.f.logs("prompt").await.len(),1);
        case.settled(1).await;
        d.shutdown().await;
    }).await.expect("cancel failed to release the agent or its process slot");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_file_limit_returns_a_negative_receipt_and_earlier_messages_survive_restart() {
    timeout(Duration::from_secs(35), async {
        let mut case = Replay::open().await;
        assert_eq!(
            case.send("owner", "audit:owner", "interrupt")
                .await
                .unwrap()["payload"]["accepted"],
            true
        );
        let _gate = case.gate("audit:owner").await;
        let turn = case.event("turn_started").await;
        let id = case.f.agent.clone();
        let text = "x".repeat(900_000);
        for key in ["a", "b", "c", "d"] {
            let ack = case.send(key, &text, "queue").await.unwrap();
            assert_eq!(ack["payload"]["deliveryStatus"], "queued");
            assert_eq!(ack["payload"]["requestId"], key);
        }
        let failure = case.send("e", &text, "queue").await.unwrap();
        assert_eq!(
            failure,
            json!({"type":"send_agent_message_response","payload":{
            "agentId":id,"requestId":"e","accepted":false,"error":"Queue file exceeds limit"}})
        );
        let retry = case.send("e", "smaller", "queue").await.unwrap();
        assert_eq!(retry["payload"]["deliveryStatus"], "queued");
        case.cancel().await;
        assert_eq!(case.event("turn_canceled").await, turn);
        case.settled(1).await;
        case.f.dispatcher.shutdown().await;
        let home = case.f.home;
        drop(case.f.dispatcher);
        drop(case.f.runs);
        let reopened = SessionDispatcher::open(home.path()).await.unwrap();
        for (index, key) in ["a", "b", "c", "d", "e"].into_iter().enumerate() {
            let response = reopened
                .dispatch(
                    json!({"type":"agent.queue.withdraw.request","requestId":"withdraw",
                "agentId":id,"messageId":key}),
                )
                .await;
            assert_eq!(response["type"], "agent.queue.withdraw.response");
            let payload = &response["payload"];
            assert_eq!(payload["withdrawn"], true);
            assert_eq!(payload["error"], Value::Null);
            assert_eq!(payload["item"]["id"], key);
            assert_eq!(payload["item"]["held"], true);
            assert_eq!(payload["item"]["seq"], index + 1);
            assert!(payload["item"]["text"] == if key == "e" { "smaller" } else { text.as_str() });
        }
        assert!(
            reopened
                .provider_runs()
                .queue()
                .list(&id)
                .await
                .unwrap()
                .is_empty()
        );
        reopened.shutdown().await;
    })
    .await
    .expect("queue did not drain after restart");
}
