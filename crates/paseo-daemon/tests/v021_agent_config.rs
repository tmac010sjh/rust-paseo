use paseo_daemon::dispatch::SessionDispatcher;
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};

#[tokio::test]
async fn expected_provider_guards_match_real_node_without_persisting_stale_settings() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/agent-config-guard.json"
    ))
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let id = "00000000-0000-4000-8000-000000000017";
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":cwd.path()}})).await;
    assert_eq!(workspace["payload"]["error"], Value::Null);
    let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"agent","agentId":id,"workspaceId":workspace["payload"]["workspace"]["id"],"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_ne!(created["type"], "rpc_error");
    for case in fixture["cases"].as_array().unwrap() {
        let before =
            serde_json::to_value(dispatcher.storage().agents.get(id).unwrap().as_ref()).unwrap();
        let result = dispatcher.dispatch(case["request"].clone()).await;
        assert_eq!(result, case["response"], "{}", case["name"]);
        serde_json::from_value::<DaemonSessionMessage>(result).unwrap();
        if case["applied"] == 0 {
            assert_eq!(
                serde_json::to_value(dispatcher.storage().agents.get(id).unwrap().as_ref())
                    .unwrap(),
                before
            );
        }
    }
    // The stale guard precedes mode validation: a value from the old provider
    // must not be interpreted against a replacement provider's mode set.
    let rejected = dispatcher.dispatch(json!({"type":"set_agent_mode_request","requestId":"stale-mode","agentId":id,"expectedProvider":"claude","modeId":"provider-specific-old-mode"})).await;
    assert_eq!(rejected["type"], "set_agent_mode_response");
    assert_eq!(rejected["payload"]["accepted"], false);
    assert_eq!(
        dispatcher.initial_state()["payload"]["features"]["providerSwitching"],
        true
    );
    assert_ne!(
        dispatcher.initial_state()["payload"]["features"]["timelineRewindOperations"],
        true
    );
    let before =
        serde_json::to_value(dispatcher.storage().agents.get(id).unwrap().as_ref()).unwrap();
    dispatcher.shutdown().await;
    drop(dispatcher);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        serde_json::to_value(reopened.storage().agents.get(id).unwrap().as_ref()).unwrap(),
        before
    );
    reopened.shutdown().await;
}
