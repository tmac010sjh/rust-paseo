use super::*;
use crate::args::ListArgs;
use serde_json::json;

fn agent(id: &str) -> AgentSnapshot {
    serde_json::from_value(json!({
        "id": id,
        "provider": "pi",
        "status": "idle",
        "cwd": "/home/user/project",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:01Z"
    }))
    .unwrap()
}

#[test]
fn model_selection_and_run_summary_handle_defaults_and_optional_titles() {
    let mut empty = agent("a");
    assert_eq!(empty.display_model(), None);
    assert_eq!(empty.thinking(), "auto");
    empty.model = Some(" configured ".into());
    assert_eq!(empty.display_model(), Some("configured"));
    empty.runtime_info = Some(json!({"model":" runtime-model "}));
    assert_eq!(empty.display_model(), Some("runtime-model"));
    empty.runtime_info = Some(json!({"model":"default"}));
    assert_eq!(empty.display_model(), Some("configured"));
    empty.model = Some(" default ".into());
    assert_eq!(empty.display_model(), None);
    empty.effective_thinking_option_id = Some("max".into());
    assert_eq!(empty.thinking(), "max");
    empty.effective_thinking_option_id = Some("".into());
    assert_eq!(empty.thinking(), "");

    assert_eq!(
        run_summary(&agent("created")),
        json!({
            "agentId":"created", "status":"created", "provider":"pi", "cwd":"/home/user/project"
        })
    );
    let mut running = agent("running");
    running.status = "running".into();
    running.title = Some("Title".into());
    assert_eq!(run_summary(&running)["status"], "running");
    assert_eq!(run_summary(&running)["title"], "Title");
}

#[test]
fn inspect_summary_normalizes_usage_capabilities_modes_permissions_and_labels() {
    let mut value = agent("rich");
    value.title = Some("Name".into());
    value.model = Some("model".into());
    value.effective_thinking_option_id = Some("think".into());
    value.archived_at = Some("2026-01-02T00:00:00Z".into());
    value.current_mode_id = Some("plan".into());
    value.last_usage = Some(
        json!({"inputTokens":12,"outputTokens":null,"cachedInputTokens":3,"totalCostUsd":0.5}),
    );
    value.capabilities = Some(
        json!({"supportsStreaming":true,"supportsSessionPersistence":1,"supportsDynamicModes":false,"supportsMcpServers":true}),
    );
    value.available_modes = Some(vec![
        json!({"id":"default","label":"Default","extra":true}),
        json!({"extra":"ignored"}),
    ]);
    value.pending_permissions = vec![
        json!({"id":"p1","name":"shell"}),
        json!({"name":null}),
        json!({}),
    ];
    value.labels.insert("paseo.worktree".into(), json!("wt"));
    value
        .labels
        .insert("paseo.parent-agent-id".into(), json!("parent"));
    let result = inspect_summary(&value);
    assert_eq!(result["Name"], "Name");
    assert_eq!(result["Model"], "model");
    assert_eq!(result["Archived"], true);
    assert_eq!(result["Mode"], "plan");
    assert_eq!(
        result["LastUsage"],
        json!({"InputTokens":12,"OutputTokens":0,"CachedTokens":3,"CostUsd":0.5})
    );
    assert_eq!(
        result["Capabilities"],
        json!({"Streaming":true,"Persistence":false,"DynamicModes":false,"McpServers":true})
    );
    assert_eq!(
        result["AvailableModes"],
        json!([{"id":"default","label":"Default"},{}])
    );
    assert_eq!(
        result["PendingPermissions"],
        json!([{"id":"p1","tool":"shell"},{"tool":"unknown"},{"tool":"unknown"}])
    );
    assert_eq!(result["Worktree"], "wt");
    assert_eq!(result["ParentAgentId"], "parent");
}

#[test]
fn list_options_cover_scope_filters_labels_thinking_and_validation() {
    assert_eq!(
        list_fetch_options(&ListArgs::default()).unwrap(),
        json!({"scope":"active"})
    );
    let all = ListArgs {
        all: true,
        global: false,
        background: false,
        label: vec!["scope=one".into(), "scope=two".into()],
        thinking: Some(" max ".into()),
    };
    assert_eq!(
        list_fetch_options(&all).unwrap(),
        json!({"filter":{"includeArchived":true,"includeBackground":true,"labels":{"scope":"two"},"thinkingOptionId":"max"}})
    );
    let global = ListArgs {
        global: true,
        ..Default::default()
    };
    assert_eq!(list_fetch_options(&global).unwrap(), json!({}));
    let background = ListArgs {
        background: true,
        ..Default::default()
    };
    assert_eq!(
        list_fetch_options(&background).unwrap(),
        json!({"scope":"active","filter":{"includeBackground":true}})
    );
    let invalid = ListArgs {
        thinking: Some("  ".into()),
        ..Default::default()
    };
    assert_eq!(
        list_fetch_options(&invalid).unwrap_err().code,
        "INVALID_THINKING_OPTION"
    );
}

#[test]
fn list_summary_filters_archived_labels_sorts_status_and_formats_age() {
    let mut running = agent("running");
    running.status = "running".into();
    running.created_at = "2026-01-01T00:00:00Z".into();
    running.title = Some("Run".into());
    running.labels.insert("team".into(), json!("red"));
    running.model = Some("model".into());
    let mut archived = agent("archived");
    archived.archived_at = Some("2026-01-03T00:00:00Z".into());
    archived.created_at = "bad timestamp".into();
    let mut idle = agent("idle");
    idle.created_at = "2025-12-31T23:00:00Z".into();
    let mut other = agent("other");
    other.status = "error".into();
    other.created_at = "2025-12-30T00:00:00Z".into();
    let agents = vec![archived, other, idle, running];
    let args = ListArgs {
        all: true,
        label: vec!["team=red".into()],
        ..Default::default()
    };
    let filtered = list_summary(&agents, &args, 1_767_571_200_000, "/home/user");
    assert_eq!(filtered.as_array().unwrap().len(), 1);
    assert_eq!(filtered[0]["id"], "running");
    assert_eq!(filtered[0]["provider"], "pi/model");
    assert_eq!(filtered[0]["cwd"], "~/project");
    assert_eq!(filtered[0]["created"], "4 days ago");

    let args = ListArgs::default();
    let visible = list_summary(&agents, &args, 1_767_571_200_000, "");
    assert_eq!(
        visible
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["running", "idle", "other"]
    );
    assert_eq!(visible[1]["created"], "4 days ago");
    assert_eq!(visible[2]["created"], "6 days ago");
    assert_eq!(relative_age("bad", 0), "NaN days ago");
    assert_eq!(
        relative_age("2026-01-01T00:00:00Z", 1_767_571_200_000),
        "4 days ago"
    );
    assert_eq!(
        relative_age("2026-01-01T00:00:00Z", 1_767_571_200_000 - 1),
        "3 days ago"
    );
    assert_eq!(
        relative_age("2026-01-01T00:00:00Z", 1_767_225_600_000 + 3_600_000),
        "1 hours ago"
    );
    assert_eq!(
        relative_age("2026-01-01T00:00:00Z", 1_767_225_600_000 + 60_000),
        "1 minutes ago"
    );
    assert_eq!(
        relative_age("2026-01-01T00:00:00Z", 1_767_225_600_000 + 59_999),
        "just now"
    );
}

#[test]
fn timestamp_and_receipt_helpers_preserve_protocol_semantics() {
    assert_eq!(
        timestamp_ms("2026-01-01T00:00:00Z"),
        Some(1_767_225_600_000)
    );
    assert_eq!(timestamp_ms("invalid"), None);
    assert_eq!(
        send_no_wait_summary(
            "id",
            &json!({"deliveryStatus":null,"activeTurnBehavior":""})
        ),
        json!({"agentId":"id","status":"sent","message":"Message sent, not waiting for completion"})
    );
    assert_eq!(
        send_no_wait_summary(
            "id",
            &json!({"deliveryStatus":"queued","guidance":null,"activeTurnBehavior":"interrupt"})
        ),
        json!({"agentId":"id","status":"queued","message":"Message queued for delivery after the current turn ends","activeTurnBehavior":"interrupt"})
    );
    assert_eq!(
        send_no_wait_summary(
            "id",
            &json!({"deliveryStatus":"sent","activeTurnBehavior":"steer"})
        )["activeTurnBehavior"],
        "steer"
    );
}

#[test]
fn no_wait_send_distinguishes_pending_startup_from_legacy_guidance() {
    let mut receipt = json!({"messageId":"key", "guidance":"previously delivered"});
    let legacy = send_no_wait_summary("id", &receipt);
    assert_eq!(legacy["status"], "sent");
    assert!(legacy.get("messageId").is_none());

    receipt["startupPending"] = json!(true);
    let pending = send_no_wait_summary("id", &receipt);
    assert_eq!(pending["status"], "admitted");
    assert_eq!(pending["messageId"], "key");
    assert!(pending["message"].as_str().unwrap().contains("pending"));

    receipt["deliveryStatus"] = json!("queued");
    receipt["activeTurnBehavior"] = json!("queue");
    let queued = send_no_wait_summary("id", &receipt);
    assert_eq!(queued["status"], "queued");
    assert_eq!(queued["messageId"], "key");
    assert_eq!(queued["activeTurnBehavior"], "queue");
}

#[test]
fn workspace_and_project_summaries_copy_known_fields_and_use_safe_defaults() {
    assert_eq!(
        workspace_summary(
            &json!({"id":"w","projectDisplayName":"P","name":"N","workspaceDirectory":"/w","workspaceKind":"worktree","background":true,"ignored":1})
        ),
        json!({"workspaceId":"w","project":"P","name":"N","cwd":"/w","isolation":"worktree","background":true})
    );
    assert_eq!(
        workspace_summary(&json!({"workspaceKind":"local","background":1})),
        json!({"isolation":"local","background":false})
    );
    assert_eq!(
        project_summary(
            &json!({"projectId":"p","projectDisplayName":"P","projectKind":"git","projectRootPath":"/p","extra":true})
        ),
        json!({"projectId":"p","name":"P","kind":"git","path":"/p"})
    );
    assert_eq!(project_summary(&json!({})), json!({}));
}
