use super::*;
use serde_json::json;

#[test]
fn remaining_tool_and_item_variants_format_semantically() {
    assert_eq!(
        format_item(&json!({
            "type":"tool_call",
            "name":"agent_message",
            "agentMessage":{"event":"message","sender":{"id":"sender-1"},"text":""}
        })),
        "[Message received] sender-1"
    );
    for (detail, expected) in [
        (json!({"type":"search","query":"needle"}), "[Search] needle"),
        (
            json!({"type":"fetch","url":"https://x"}),
            "[Fetch] https://x",
        ),
        (
            json!({"type":"worktree_setup","branchName":"main"}),
            "[Worktree setup] main",
        ),
        (json!({"type":"plan"}), "[Plan]"),
        (
            json!({"type":"sub_agent","subAgentType":"Explore","description":"find it"}),
            "[Explore] find it",
        ),
        (
            json!({"type":"sub_agent","description":"fallback"}),
            "[Task] fallback",
        ),
        (
            json!({"type":"plain_text","label":"Label"}),
            "[Custom] Label",
        ),
    ] {
        let name = if detail["type"] == "plain_text" {
            "custom"
        } else {
            "tool"
        };
        assert_eq!(
            format_item(&json!({"type":"tool_call","name":name,"detail":detail})),
            expected
        );
    }
    assert_eq!(
        format_item(&json!({
            "type":"tool_call",
            "name":"task",
            "detail":{"type":"unknown"},
            "metadata":{"subAgentActivity":"working"}
        })),
        "[Task] working"
    );
    assert_eq!(
        format_item(&json!({
            "type":"tool_call",
            "name":"mcp__srv__tool",
            "mcp":{"server":"srv","tool":"tool"},
            "detail":{"type":"unknown","input":{"key":"value"}}
        })),
        "[srv.tool] {\"key\":\"value\"}"
    );
    let long_input = json!({"data":"x".repeat(500)});
    let rendered = format_item(&json!({
        "type":"tool_call",
        "name":"mcp__srv__tool",
        "mcp":{"server":"srv","tool":"tool"},
        "detail":{"type":"unknown","input":long_input}
    }));
    assert!(rendered.ends_with("..."));
    assert_eq!(rendered.chars().count(), "[srv.tool] ".len() + 403);
    assert_eq!(
        format_item(&json!({
            "type":"todo",
            "items":[
                {"completed":true,"text":"done"},
                {"completed":false,"text":"todo"}
            ]
        })),
        "[Tasks]\n- [x] done\n- [ ] todo"
    );
    assert_eq!(
        format_item(&json!({"type":"compaction","status":"completed"})),
        "[Compacted]"
    );
    assert_eq!(
        format_item(&json!({
            "type":"provider_switch",
            "fromProvider":"pi",
            "toProvider":"claude"
        })),
        "[Switched provider: pi -> claude]"
    );
}

#[test]
fn external_names_keep_their_namespace_and_only_unknown_calls_show_input() {
    for name in [
        "fs.read",
        "srv:read",
        "svc/read",
        "svc__read_file",
        "a__b__c",
    ] {
        let call = json!({"type":"tool_call", "name":name,
            "detail":{"type":"unknown","input":{"path":"src"}}});
        assert_eq!(format_item(&call), format!(r#"[{name}] {{"path":"src"}}"#));
        let text = json!({"type":"tool_call", "name":name,
            "detail":{"type":"plain_text","label":"  read   file ","input":{"path":"private"}}});
        assert_eq!(format_item(&text), format!("[{name}] read file"));
    }
    assert_eq!(
        format_item(&json!({"type":"tool_call","name":"svc__read",
        "detail":{"type":"unknown","input":42}})),
        "[svc__read]"
    );
    assert_eq!(format_item(&json!({"type":"todo","items":null})), "[Tasks]");
    assert_eq!(
        format_item(&json!({"type":"compaction","status":"pending"})),
        ""
    );
}
