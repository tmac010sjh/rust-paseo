//! Bounded provider-switch history attachment, matched against the released helper.
use serde::Deserialize;
use serde_json::{Value, json};

const TAIL_LIMIT: usize = 80;
const DEFAULT_BUDGET: usize = 100_000;
const OMITTED: &str = "[Earlier chat history omitted]\n";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HandoffInput {
    pub(crate) rows: Vec<Value>,
    pub(crate) has_older: bool,
    pub(crate) from_provider: String,
    pub(crate) to_provider: String,
    pub(crate) agent_title: Option<String>,
    pub(crate) cwd: Option<String>,
    pub(crate) budget_chars: Option<usize>,
}

fn len(text: &str) -> usize {
    text.encode_utf16().count()
}
fn slice(text: &str, start: usize, end: usize) -> String {
    let units: Vec<_> = text.encode_utf16().collect();
    String::from_utf16_lossy(&units[start.min(units.len())..end.min(units.len())])
}
fn trim(text: &str) -> &str {
    // ECMAScript trim includes BOM, but not Unicode NEL.
    text.trim_matches(|ch: char| ch == '\u{feff}' || (ch.is_whitespace() && ch != '\u{85}'))
}
fn collapse(text: &str) -> String {
    let mut output = String::new();
    let mut whitespace = false;
    for ch in text.chars() {
        if ch == '\u{feff}' || (ch.is_whitespace() && ch != '\u{85}') {
            whitespace = true;
        } else {
            if whitespace && !output.is_empty() {
                output.push(' ');
            }
            output.push(ch);
            whitespace = false;
        }
    }
    output
}
fn humanize(name: &str) -> String {
    let name = trim(name);
    if name.is_empty() {
        return name.into();
    }
    if name.contains([':', '.', '/']) || name.contains("__") {
        return name.into();
    }
    sentence(name)
        .split(' ')
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}
fn sentence(name: &str) -> String {
    let mut words = String::new();
    let mut separator = false;
    for ch in name.chars() {
        if matches!(ch, '.' | '_' | '-') {
            if !separator {
                words.push(' ');
            }
            separator = true;
        } else {
            words.push(ch);
            separator = false;
        }
    }
    let words = trim(&words).to_lowercase();
    let mut chars = words.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => words,
    }
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or("")
}
fn nonempty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.into())
}

fn paseo_leaf(item: &Value) -> Option<String> {
    let name = trim(text(item, "name")).to_lowercase();
    let leaf = if let Some(mcp) = item.get("mcp") {
        let server = trim(text(mcp, "server")).to_lowercase();
        (server == "paseo" || server.starts_with("paseo_"))
            .then(|| trim(text(mcp, "tool")).to_lowercase())
    } else if name.contains("__") {
        let segments: Vec<_> = name
            .split("__")
            .filter(|segment| !segment.is_empty())
            .collect();
        (segments.len() >= 3
            && segments[0] == "mcp"
            && (segments[1] == "paseo" || segments[1].starts_with("paseo_")))
        .then(|| segments[2..].join("__"))
    } else if let Some((server, tool)) = name.split_once('.') {
        (server == "paseo" || server.starts_with("paseo_")).then(|| tool.into())
    } else {
        name.strip_prefix("paseo_")
            .filter(|suffix| !suffix.starts_with('_'))
            .map(str::to_owned)
    };
    leaf.filter(|leaf| {
        leaf.split(|ch: char| !ch.is_ascii_alphanumeric())
            .rfind(|s| !s.is_empty())
            != Some("speak")
    })
}

// Display metadata for core tools only; no tool is launched by this module.
fn paseo_display(leaf: &str, input: &Value) -> (String, Option<String>) {
    let (label, keys): (&str, &[&str]) = match leaf {
        "create_agent" => ("Create agent", &["title", "initialPrompt"]),
        "send_agent_prompt" => ("Send message", &["prompt"]),
        "get_agent_status" => ("Check agent", &["agentId"]),
        "get_agent_activity" => ("Read agent activity", &["agentId"]),
        "list_agents" => ("List agents", &["query", "workspaceId", "cwd"]),
        "update_agent" => ("Update agent", &["name", "agentId"]),
        "set_agent_mode" => ("Set agent mode", &["modeId"]),
        "cancel_agent" => ("Cancel agent", &["agentId"]),
        "archive_agent" => ("Archive agent", &["agentId"]),
        "kill_agent" => ("Kill agent", &["agentId"]),
        "list_pending_permissions" => ("List permissions", &[]),
        "respond_to_permission" => ("Respond to permission", &["agentId"]),
        "create_workspace" => (
            "Create workspace",
            &["title", "branchName", "branch", "path"],
        ),
        "list_hosts" => ("List hosts", &[]),
        "list_workspaces" => ("List workspaces", &["query", "projectId", "cwd"]),
        "inspect_workspace" => ("Inspect workspace", &["workspaceId"]),
        "rename_workspace" => ("Rename workspace", &["title"]),
        "update_workspace" => ("Update workspace", &["title", "workspaceId"]),
        "archive_workspace" => ("Archive workspace", &["workspaceId"]),
        "list_workspace_scripts" => ("List scripts", &[]),
        "start_workspace_script" => ("Start script", &["scriptName"]),
        "stop_workspace_script" => ("Stop script", &["scriptName"]),
        "create_terminal" => ("Create terminal", &["name", "command"]),
        "list_terminals" => ("List terminals", &[]),
        "capture_terminal" => ("Read terminal", &["terminalId"]),
        "send_terminal_keys" => ("Send keys", &["keys"]),
        "kill_terminal" => ("Kill terminal", &["terminalId"]),
        "subscribe_change_request" => ("Watch change request", &["url"]),
        "unsubscribe_change_request" => ("Stop watching change request", &["url"]),
        "change_request_update" => ("Change request update", &[]),
        _ => return (sentence(leaf), None),
    };
    // Selection uses `isPresent` before formatting. An unrenderable first
    // array must not accidentally fall through to a different input field.
    let value = keys.iter().find_map(|key| {
        let value = input.get(*key)?;
        let candidate = if leaf == "create_workspace" && *key == "path" {
            Value::String(
                value
                    .as_str()?
                    .rsplit(['/', '\\'])
                    .find(|part| !part.is_empty())
                    .unwrap_or("")
                    .into(),
            )
        } else {
            value.clone()
        };
        let present = match &candidate {
            Value::String(s) => !trim(s).is_empty(),
            Value::Array(items) => !items.is_empty(),
            Value::Number(_) => true,
            _ => false,
        };
        present.then_some(candidate)
    });
    fn summarize(value: &str) -> Option<String> {
        let partial = len(value) > 480;
        let normalized = collapse(&slice(value, 0, 480));
        if normalized.is_empty() {
            return None;
        }
        if len(&normalized) <= 120 && !partial {
            return Some(normalized);
        }
        let mut units: Vec<_> = normalized.encode_utf16().take(119).collect();
        if units
            .last()
            .is_some_and(|unit| (0xd800..=0xdbff).contains(unit))
        {
            units.pop();
        }
        Some(format!("{}…", trim(&String::from_utf16_lossy(&units))))
    }
    let summary = value.and_then(|value| match value {
        Value::String(value) => summarize(&value),
        Value::Number(value) => Some(value.to_string()),
        Value::Array(items) => {
            let first = summarize(items.first()?.as_str()?)?;
            Some(if items.len() > 1 {
                format!("{first} +{}", items.len() - 1)
            } else {
                first
            })
        }
        _ => None,
    });
    (label.into(), summary)
}

fn tool_display(item: &Value) -> (String, Option<String>) {
    let detail = &item["detail"];
    let name = text(item, "name");
    if detail["type"] == "unknown"
        && let Some(leaf) = paseo_leaf(item)
    {
        return paseo_display(&leaf, &detail["input"]);
    }
    let fallback = || {
        if let Some(mcp) = item.get("mcp") {
            format!("{}.{}", text(mcp, "server"), text(mcp, "tool"))
        } else if trim(name).is_empty() {
            name.into()
        } else {
            humanize(name)
        }
    };
    if trim(name).eq_ignore_ascii_case("terminal") {
        return (
            "Terminal".into(),
            (detail["type"] == "plain_text")
                .then(|| text(detail, "label"))
                .and_then(nonempty),
        );
    }
    if detail["type"] == "unknown" {
        return match trim(name).to_lowercase().as_str() {
            "task" => (
                "Task".into(),
                nonempty(text(&item["metadata"], "subAgentActivity")),
            ),
            "thinking" => ("Thinking".into(), None),
            _ => (fallback(), None),
        };
    }
    let (label, key) = match text(detail, "type") {
        "shell" => ("Shell", "command"),
        "read" => ("Read", "filePath"),
        "edit" => ("Edit", "filePath"),
        "write" => ("Write", "filePath"),
        "search" => ("Search", "query"),
        "fetch" => ("Fetch", "url"),
        "worktree_setup" => ("Worktree setup", "branchName"),
        "sub_agent" => (
            detail["subAgentType"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or("Task"),
            "description",
        ),
        "plan" => ("Plan", ""),
        _ => return (fallback(), nonempty(text(detail, "label"))),
    };
    (label.into(), nonempty(text(detail, key)))
}

fn entries(rows: &[Value]) -> Vec<String> {
    let mut entries = Vec::new();
    for row in rows {
        let item = &row["item"];
        match text(item, "type") {
            "user_message" => entries.push(format!("[User] {}", trim(text(item, "text")))),
            "assistant_message" => {
                let body = trim(text(item, "text"));
                if !body.is_empty() {
                    entries.push(format!("[Assistant] {body}"));
                }
            }
            "provider_switch" => entries.push(format!(
                "[Switched provider: {} -> {}]",
                text(item, "fromProvider"),
                text(item, "toProvider")
            )),
            "tool_call" => {
                let message = &item["agentMessage"];
                if message["event"] == "message" {
                    let sender = &message["sender"];
                    entries.push(format!(
                        "[Message received] {}",
                        sender["title"].as_str().unwrap_or(text(sender, "id"))
                    ));
                    let body = trim(text(message, "text"));
                    if !body.is_empty() {
                        entries.push(body.into());
                    }
                    continue;
                }
                let legacy = match message["event"].as_str() {
                    Some("finished") => Some("agent_finished"),
                    Some("errored") => Some("agent_errored"),
                    Some("permission-required") => Some("agent_needs_permission"),
                    Some("closed") => Some("agent_closed"),
                    _ => None,
                };
                let item = if let Some(name) = legacy {
                    let mut legacy = item.clone();
                    legacy["name"] = json!(name);
                    legacy["detail"] = json!({"type":"plain_text","label":message["sender"]["title"].as_str().unwrap_or(text(&message["sender"],"id")),"text":text(message,"text")});
                    legacy
                } else {
                    item.clone()
                };
                let (label, summary) = tool_display(&item);
                let summary = summary
                    .map(|s| collapse(&s))
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        if len(&s) > 200 {
                            format!("{}...", slice(&s, 0, 197))
                        } else {
                            s
                        }
                    });
                entries.push(match summary {
                    Some(s) => format!("[{label}] {s}"),
                    None => format!("[{label}]"),
                });
                if matches!(
                    text(&item, "name"),
                    "heartbeat"
                        | "agent_message"
                        | "agent_finished"
                        | "agent_errored"
                        | "agent_needs_permission"
                        | "agent_closed"
                ) && item["detail"]["type"] == "plain_text"
                {
                    let body = trim(text(&item["detail"], "text"));
                    if !body.is_empty() {
                        entries.push(body.into());
                    }
                }
            }
            _ => {}
        }
    }
    entries
}

fn wrap(input: &HandoffInput, body: &str) -> String {
    let mut header = format!(
        "Chat history from this Paseo conversation before switching from {} to {}.",
        input.from_provider, input.to_provider
    );
    for (label, value) in [
        ("Conversation", input.agent_title.as_deref()),
        ("Directory", input.cwd.as_deref()),
    ] {
        if let Some(value) = value.map(trim).filter(|value| !value.is_empty()) {
            header.push_str(&format!("\n{label}: {}", slice(value, 0, 1000)));
        }
    }
    format!("<chat-history-summary>\n{header}\n\n{body}\n</chat-history-summary>")
}

pub(crate) fn build(input: &HandoffInput) -> Value {
    let budget = input.budget_chars.unwrap_or(DEFAULT_BUDGET);
    let has_older = input.has_older || input.rows.len() > TAIL_LIMIT;
    let rows = &input.rows[input.rows.len().saturating_sub(TAIL_LIMIT)..];
    let entries = entries(rows);
    if entries.is_empty() && !has_older {
        return json!({"attachment":null,"summary":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":budget}});
    }
    let body_budget = budget.saturating_sub(len(&wrap(input, "")));
    let (body, included, char_truncated) = if entries.is_empty() {
        (OMITTED.trim_end().into(), 0, false)
    } else {
        let joined = entries.join("\n");
        let prefix = if has_older { OMITTED } else { "" };
        if len(prefix) + len(&joined) <= body_budget {
            (format!("{prefix}{joined}"), entries.len(), false)
        } else {
            let mut selected = Vec::new();
            let mut remaining = body_budget.saturating_sub(len(OMITTED));
            for entry in entries.iter().rev() {
                let size = len(entry) + usize::from(!selected.is_empty());
                if size > remaining {
                    if selected.is_empty() && remaining > 0 {
                        let marker = "\n[Message truncated]\n";
                        selected.push(if remaining > len(marker) + 2 {
                            let available = remaining - len(marker);
                            let head = available.div_ceil(2);
                            format!(
                                "{}{marker}{}",
                                slice(entry, 0, head),
                                slice(entry, len(entry) - (available - head), len(entry))
                            )
                        } else {
                            slice(entry, 0, remaining)
                        });
                    }
                    break;
                }
                selected.push(entry.clone());
                remaining -= size;
            }
            let included = selected.len();
            selected.reverse();
            (format!("{OMITTED}{}", selected.join("\n")), included, true)
        }
    };
    let text = wrap(input, &body);
    let mut summary = json!({"includedItems":included,"truncated":has_older || char_truncated,"charCount":len(&text),"budgetChars":budget});
    let mut reasons = Vec::new();
    if has_older {
        reasons.push("tail_window_limit");
    }
    if char_truncated {
        reasons.push("char_budget");
    }
    if !reasons.is_empty() {
        summary["omittedReasons"] = json!(reasons);
    }
    json!({"attachment":{"type":"text","mimeType":"text/plain","contextKind":"chat_history","title":"Chat history","text":text},"summary":summary})
}

/// Native codecs accept text; preserve the released ordering of the separate
/// history attachment and user block at that final boundary only.
pub(crate) fn render(handoff: &Value, prompt: &str) -> String {
    match handoff["attachment"]["text"].as_str() {
        Some(history) => trim(&format!("{history}\n\n{prompt}")).to_owned(),
        None => prompt.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn host_operator_reopened_queue_keeps_human_and_qualified_messages_distinct() {
        use crate::durable_queue::{DurableQueue, QueuedTurn};
        use paseo_protocol::host_operator::delivery::{MarkedDelivery, delivery_id};

        let home = tempfile::tempdir().unwrap();
        let queue = DurableQueue::new(home.path().join("queue"));
        let sender = json!({"kind":"agent_message","agentId":"peer","serverId":"remote"});
        for (id, text, sender) in [
            ("a", "/review", sender),
            ("b", "ordinary", json!({"kind":"user"})),
            (
                "c",
                "follow up",
                json!({"kind":"agent_message","agentId":"local","title":"Local agent"}),
            ),
        ] {
            let turn = QueuedTurn {
                id: id.into(),
                message_id: Some(id.into()),
                seq: 0,
                text: text.into(),
                sender,
                fingerprint: format!("fp-{id}"),
                enqueued_at: crate::dispatch::now(),
                images: vec![],
                held: false,
                dispatching: false,
                urgent: false,
                provider_switch: None,
                session_mode: None,
            };
            queue.enqueue("recipient", turn).await.unwrap();
        }
        drop(queue);
        let reopened = DurableQueue::new(home.path().join("queue"));
        let batch = reopened.claim_batch("recipient", None).await.unwrap();
        assert_eq!(batch.len(), 3);
        let mut rows = Vec::new();
        let mut prompts = Vec::new();
        for turn in &batch {
            let sender = serde_json::from_value::<paseo_protocol::QueuedMessageSender>(
                turn.payload()["sender"].take(),
            )
            .unwrap();
            let sender = serde_json::to_value(sender).unwrap();
            let marked = MarkedDelivery::from_queued(&sender, &turn.id, &turn.text, true)
                .unwrap()
                .unwrap();
            let item = marked.timeline_item();
            assert_eq!(delivery_id(&item), turn.message_id.as_deref());
            rows.push(json!({"item":item}));
            prompts.push(marked.prompt());
        }
        assert_eq!(
            entries(&rows),
            [
                "[Message received] peer",
                "/review",
                "[User] ordinary",
                "[Message received] Local agent",
                "follow up"
            ]
        );
        assert_eq!(
            rows[0]["item"]["agentMessage"]["sender"]["serverId"],
            "remote"
        );
        assert!(prompts[0].contains("source-server-id=\"remote\""));
        assert!(prompts[1].contains("kind=\"user-message\""));
        assert!(prompts[2].contains("source-agent-title=\"Local agent\""));
    }

    #[test]
    fn host_operator_handoff_keeps_agent_and_human_roles_separate() {
        use paseo_protocol::host_operator::{MessageOrigin, delivery::MarkedDelivery};
        let origin = MessageOrigin::Agent {
            id: "sender",
            server: Some("source-host"),
        };
        let message = MarkedDelivery::new(origin, "id", "peer text", None).unwrap();
        // A human can paste an entire marker. Never infer the sending role
        // from text, nor look up a qualified sender's title on this host.
        let copied = message.prompt();
        let rows = [
            json!({"item":message.timeline_item()}),
            json!({"item":{"type":"user_message","text":copied}}),
        ];
        assert_eq!(
            entries(&rows),
            [
                "[Message received] sender".to_owned(),
                "peer text".to_owned(),
                format!("[User] {copied}"),
            ]
        );
    }

    #[test]
    fn released_handoff_oracle_matches_all_attachments_budgets_and_summaries() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/switch-handoff-oracle.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let input = serde_json::from_value(case["input"].clone()).unwrap();
            let result = build(&input);
            assert_eq!(result, case["result"], "{}", case["name"]);
            let prompt = render(&result, "target prompt");
            assert_eq!(prompt, case["renderedPrompt"], "{}", case["name"]);
            assert!(!prompt.contains("must not copy"));
        }
    }
}

#[cfg(test)]
#[path = "handoff_boundary_tests.rs"]
mod handoff_boundary_tests;
