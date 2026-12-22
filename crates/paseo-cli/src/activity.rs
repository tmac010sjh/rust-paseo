//! Text presentation for already-projected timeline items (v0.21 activity-curator).
//! Keep machine-readable logs on their original JSON path.
use serde_json::Value;

fn string<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or("")
}

fn humanize(name: &str) -> String {
    let name = name.trim();
    if name.contains([':', '.', '/']) || name.contains("__") {
        return name.to_owned();
    }
    let normalized = name
        .split(['.', '_', '-'])
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    let mut chars = normalized.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().collect::<String>() + chars.as_str()
    })
}

fn summary(text: &str) -> String {
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.chars().count() > 200 {
        normalized.chars().take(197).collect::<String>() + "..."
    } else {
        normalized
    }
}

fn tool(item: &Value) -> String {
    let notification = &item["agentMessage"];
    if notification["event"] == "message" {
        let sender = &notification["sender"];
        let title = sender["title"]
            .as_str()
            .unwrap_or_else(|| string(sender, "id"));
        let body = string(notification, "text").trim();
        return format!(
            "[Message received] {title}{}",
            if body.is_empty() {
                String::new()
            } else {
                format!("\n{body}")
            }
        );
    }
    let detail = &item["detail"];
    let name = string(item, "name");
    let (label, context) = match string(detail, "type") {
        "shell" => ("Shell".to_owned(), string(detail, "command")),
        "read" => ("Read".to_owned(), string(detail, "filePath")),
        "edit" => ("Edit".to_owned(), string(detail, "filePath")),
        "write" => ("Write".to_owned(), string(detail, "filePath")),
        "search" => ("Search".to_owned(), string(detail, "query")),
        "fetch" => ("Fetch".to_owned(), string(detail, "url")),
        "worktree_setup" => ("Worktree setup".to_owned(), string(detail, "branchName")),
        "sub_agent" => (
            detail["subAgentType"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or("Task")
                .to_owned(),
            string(detail, "description"),
        ),
        "plan" => ("Plan".to_owned(), ""),
        _ => {
            let label = if let (Some(server), Some(tool)) =
                (item["mcp"]["server"].as_str(), item["mcp"]["tool"].as_str())
            {
                format!("{server}.{tool}")
            } else {
                humanize(name)
            };
            let context = if string(detail, "type") == "plain_text" {
                string(detail, "label")
            } else if name.eq_ignore_ascii_case("task") {
                string(&item["metadata"], "subAgentActivity")
            } else {
                ""
            };
            (label, context)
        }
    };
    let context = summary(context);
    // External tools retain their bounded input just like the upstream curator.
    let segments: Vec<_> = name.split("__").filter(|s| !s.is_empty()).collect();
    let external = item.get("mcp").is_some_and(Value::is_object)
        || name.contains(['.', ':', '/'])
        || segments.len() >= 3
        || (segments.len() == 2 && segments[1].contains('_'));
    let context = if external && string(detail, "type") == "unknown" {
        detail.get("input").map_or(context.clone(), |input| {
            let json = input.to_string();
            if json.chars().count() > 400 {
                json.chars().take(400).collect::<String>() + "..."
            } else {
                json
            }
        })
    } else {
        context
    };
    if context.is_empty() {
        format!("[{label}]")
    } else {
        format!("[{label}] {context}")
    }
}

/// Official labels distinguish reasoning, prompts and diagnostics from real work.
pub fn format_item(item: &Value) -> String {
    let text = string(item, "text").trim();
    match string(item, "type") {
        "user_message" => format!("[User] {text}"),
        "assistant_message" => text.to_owned(),
        "reasoning" if !text.is_empty() => format!("[Thought] {text}"),
        "tool_call" => tool(item),
        "error" => format!("[Error] {}", string(item, "message")),
        "todo" => {
            let mut out = "[Tasks]".to_owned();
            if let Some(items) = item["items"].as_array() {
                for entry in items {
                    out.push_str(&format!(
                        "\n- [{}] {}",
                        if entry["completed"] == true { "x" } else { " " },
                        string(entry, "text")
                    ));
                }
            }
            out
        }
        "compaction" if item["status"] == "completed" => "[Compacted]".into(),
        "provider_switch" => format!(
            "[Switched provider: {} -> {}]",
            string(item, "fromProvider"),
            string(item, "toProvider")
        ),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn labels_distinguish_tools_reasoning_prompts_errors_and_notifications() {
        let cases: Vec<(Value, &str)> = vec![
            (
                json!({"type":"user_message","text":"  prompt  "}),
                "[User] prompt",
            ),
            (
                json!({"type":"assistant_message","text":"  answer  "}),
                "answer",
            ),
            (
                json!({"type":"reasoning","text":"  thinking  "}),
                "[Thought] thinking",
            ),
            (
                json!({"type":"error","message":"stream interrupted"}),
                "[Error] stream interrupted",
            ),
            (
                json!({"type":"tool_call","name":"bash","detail":{"type":"shell","command":"printf\n  ok"}}),
                "[Shell] printf ok",
            ),
            (
                json!({"type":"tool_call","name":"read","detail":{"type":"read","filePath":"src/main.rs"}}),
                "[Read] src/main.rs",
            ),
            (
                json!({"type":"tool_call","name":"edit","detail":{"type":"edit","filePath":"a"}}),
                "[Edit] a",
            ),
            (
                json!({"type":"tool_call","name":"write","detail":{"type":"write","filePath":"b"}}),
                "[Write] b",
            ),
            (
                json!({"type":"tool_call","name":"codemode","detail":{"type":"unknown","input":{}}}),
                "[Codemode]",
            ),
            (
                json!({"type":"tool_call","name":"mcp__agy_fast__batch_search","detail":{"type":"unknown","input":{"pattern":"x"}}}),
                "[mcp__agy_fast__batch_search] {\"pattern\":\"x\"}",
            ),
            (
                json!({"type":"tool_call","name":"agent_message","agentMessage":{"event":"message","sender":{"id":"sender","title":"Peer"},"text":" hello "}}),
                "[Message received] Peer\nhello",
            ),
        ];
        for (item, expected) in cases {
            assert_eq!(format_item(&item), expected);
        }
    }

    #[test]
    fn published_v021_activity_vectors_match() {
        let oracle: Value =
            serde_json::from_str(include_str!("../tests/fixtures/pi_activity_oracle.json"))
                .unwrap();
        for vector in oracle["vectors"].as_array().unwrap() {
            assert_eq!(
                format_item(&vector["item"]),
                vector["text"].as_str().unwrap(),
                "{}",
                vector["item"]
            );
        }
    }

    #[test]
    fn summaries_are_bounded_and_unicode_safe() {
        let item = json!({"type":"tool_call","name":"bash","detail":{"type":"shell","command":"测".repeat(300)}});
        let result = format_item(&item);
        assert_eq!(result.chars().count(), "[Shell] ".len() + 200);
        assert!(result.ends_with("..."));
        assert_eq!(format_item(&json!({"type":"reasoning","text":"  "})), "");
        assert_eq!(format_item(&json!({"type":"future"})), "");
    }
}

#[cfg(test)]
#[path = "activity_tests.rs"]
mod activity_tests;
