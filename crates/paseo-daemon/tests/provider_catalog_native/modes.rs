use super::*;

#[tokio::test]
async fn web_draft_create_switch_and_fetch_use_the_same_permission_modes() {
    let f = Fixture::native(Duration::from_secs(5)).await;
    let d = &f.dispatcher;
    let ws = call(
        d,
        json!({"type":"workspace.create.request","requestId":"ws",
        "source":{"kind":"directory","path":f.cwd}}),
    )
    .await;
    let snapshot = call(
        d,
        json!({"type":"get_providers_snapshot_request","requestId":"snapshot","cwd":f.cwd}),
    )
    .await;
    for (provider, default, bypass) in [
        ("codex", "auto", "full-access"),
        ("claude", "default", "bypassPermissions"),
        ("antigravity", "default", "bypassPermissions"),
    ] {
        let entry = snapshot["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["provider"] == provider)
            .unwrap();
        assert_eq!(entry["defaultModeId"], default, "{entry}");
        let draft = f
            .query("list_provider_modes_request", provider, &f.cwd)
            .await;
        let modes = &draft["modes"];
        assert_eq!(entry["modes"], *modes);
        assert_eq!(modes[0]["id"], default);
        let created = call(d, json!({"type":"agent.create.request","requestId":format!("create-{provider}"),
            "workspaceId":ws["workspace"]["id"],"config":{"provider":provider,"cwd":f.cwd,"modeId":bypass}})).await;
        let agent = &created["agent"];
        assert_eq!(agent["availableModes"], *modes, "{created}");
        assert_eq!(agent["currentModeId"], bypass);
        let id = &agent["id"];
        for mode in modes.as_array().unwrap() {
            assert_eq!(mode["isUnattended"] == true, mode["id"] == bypass);
            let response = call(
                d,
                json!({"type":"set_agent_mode_request","requestId":"mode",
                "agentId":id,"expectedProvider":provider,"modeId":mode["id"]}),
            )
            .await;
            assert_eq!(response["accepted"], true);
            let fetched = call(
                d,
                json!({"type":"fetch_agent_request","requestId":"read","agentId":id}),
            )
            .await;
            assert_eq!(fetched["agent"]["currentModeId"], mode["id"]);
            assert_eq!(fetched["agent"]["availableModes"], *modes);
        }
        let before = d.storage().agents.get(id.as_str().unwrap()).unwrap();
        let rejected = d.dispatch(json!({"type":"set_agent_mode_request","requestId":"bad",
            "agentId":id,"expectedProvider":provider,"modeId":if provider=="codex" {"unknown"} else {"full-access"}})).await;
        assert_eq!(rejected["type"], "rpc_error", "{rejected}");
        assert_eq!(
            d.storage().agents.get(id.as_str().unwrap()).unwrap().extra,
            before.extra
        );
    }
    d.shutdown().await;
}
