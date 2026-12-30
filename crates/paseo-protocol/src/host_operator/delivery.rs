//! Conversion at the message-admission boundary, not a parser of provider text.
//! The caller supplies the authenticated, resolved origin. The marker and the
//! client-visible row must both be derived from it, never from one another.
use super::{MessageOrigin, identifier};
use serde_json::{Value, json};
use std::fmt::Write;

const CALL_PREFIX: &str = "paseo-agent-message:";

/// One member of a marked provider batch. A single agent send also needs a
/// marker. Ordinary, unmarked human sends retain their existing data path.
pub struct MarkedDelivery<'a> {
    origin: MessageOrigin<'a>,
    message_id: &'a str,
    body: &'a str,
    title: Option<&'a str>,
}

impl<'a> MarkedDelivery<'a> {
    /// Recover attribution only from the persisted queue sender. None is the
    /// unmarked, single human path. Unsupported senders must never take it.
    pub fn from_queued(
        sender: &'a Value,
        message_id: &'a str,
        text: &'a str,
        batched: bool,
    ) -> Result<Option<Self>, &'static str> {
        let origin = match sender["kind"].as_str() {
            Some("agent_message") => MessageOrigin::Agent {
                id: identifier(&sender["agentId"]).ok_or("Invalid queued agent")?,
                server: sender
                    .get("serverId")
                    .map(|s| identifier(s).ok_or("Invalid queued source host"))
                    .transpose()?,
            },
            Some("user") if sender.get("agentId").is_none() && sender.get("serverId").is_none() => {
                // JS /<paseo-(?:message|system)\b/ uses an ASCII word boundary.
                // A pasted marker must remain human text during provider replay.
                if !batched
                    && !["<paseo-message", "<paseo-system"].iter().any(|prefix| {
                        text.match_indices(*prefix).any(|(pos, _)| {
                            text.as_bytes()
                                .get(pos + prefix.len())
                                .is_none_or(|c| !c.is_ascii_alphanumeric() && *c != b'_')
                        })
                    })
                {
                    return Ok(None);
                }
                MessageOrigin::Person
            }
            _ => return Err("Unsupported queued message sender"),
        };
        Self::new(origin, message_id, text, sender["title"].as_str()).map(Some)
    }

    pub fn new(
        origin: MessageOrigin<'a>,
        message_id: &'a str,
        text: &'a str,
        local_title: Option<&'a str>,
    ) -> Result<Self, &'static str> {
        if message_id.is_empty() || message_id.len() > 512 {
            return Err("Invalid message ID");
        }
        // JS trimStart includes BOM but not NEXT LINE. Length in the marker
        // is the UTF-16 length of this exact, otherwise untouched body.
        let body = text
            .trim_start_matches(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'));
        let title = local_title.filter(|title| {
            !title.is_empty() && matches!(origin, MessageOrigin::Agent { server: None, .. })
        });
        Ok(Self {
            origin,
            message_id,
            body,
            title,
        })
    }

    /// One trailing marker per delivery, including a user message mixed into
    /// an agent batch. The body is opaque, even if it looks like a marker.
    pub fn prompt(&self) -> String {
        fn attr(out: &mut String, name: &str, value: &str) {
            write!(out, " {name}=\"").unwrap();
            for c in value.chars() {
                match c {
                    '&' => out.push_str("&amp;"),
                    '<' => out.push_str("&lt;"),
                    '>' => out.push_str("&gt;"),
                    '"' => out.push_str("&quot;"),
                    '\'' => out.push_str("&apos;"),
                    _ => out.push(c),
                }
            }
            out.push('"');
        }
        let mut out = format!("{}\n\n<paseo-message", self.body);
        let kind = match self.origin {
            MessageOrigin::Person => "user-message",
            MessageOrigin::Agent { .. } => "agent-message",
        };
        attr(&mut out, "kind", kind);
        attr(&mut out, "message-id", self.message_id);
        if let MessageOrigin::Agent { id, server } = self.origin {
            attr(&mut out, "source-agent-id", id);
            if let Some(server) = server {
                attr(&mut out, "source-server-id", server);
            }
            if let Some(title) = self.title {
                attr(&mut out, "source-agent-title", title);
            }
        }
        write!(out, " length=\"{}\"/>", self.body.encode_utf16().count()).unwrap();
        out
    }

    /// Text projection of the marked delivery. Never write an agent's text as
    /// a user message, even temporarily: subscriptions can see the first row.
    pub fn timeline_item(&self) -> Value {
        let MessageOrigin::Agent { id, server } = self.origin else {
            return json!({"type":"user_message","text":self.body,"clientMessageId":self.message_id});
        };
        let mut sender = json!({"id":id});
        if let Some(server) = server {
            sender["serverId"] = json!(server);
        }
        if let Some(title) = self.title {
            sender["title"] = json!(title);
        }
        json!({
            "type":"tool_call", "name":"agent_message", "status":"completed", "error":null,
            "callId":format!("{CALL_PREFIX}{}",self.message_id),
            "agentMessage":{"event":"message","sender":sender,"text":self.body},
            "detail":{"type":"plain_text","icon":"bot","text":self.body}
        })
    }
}

/// Key for comparing *admitted* rows with client sends. A matching key alone
/// does not prove a replay: the writer must also verify its request fingerprint.
/// Agent notifications use the same callId prefix, not the same receipt.
pub fn delivery_id(item: &Value) -> Option<&str> {
    let id = match item["type"].as_str()? {
        "user_message" => item["clientMessageId"].as_str()?,
        "tool_call" => {
            let message = &item["agentMessage"];
            let sender = &message["sender"];
            identifier(&sender["id"])?;
            if let Some(server) = sender.get("serverId") {
                identifier(server)?;
            }
            if item["name"] != "agent_message"
                || item["status"] != "completed"
                || item.get("error") != Some(&Value::Null)
                || message["event"] != "message"
                || !message["text"].is_string()
                || item["detail"]["type"] != "plain_text"
                || item["detail"]["icon"] != "bot"
                || item["detail"]["text"] != message["text"]
            {
                return None;
            }
            item["callId"].as_str()?.strip_prefix(CALL_PREFIX)?
        }
        _ => return None,
    };
    (!id.is_empty() && id.len() <= 512).then_some(id)
}

/// Read a qualified or local agent receipt from a canonical journal row.
/// Only the writer supplies the fingerprint in the row metadata. Provider
/// events may repeat the same call ID and even the same item verbatim.
/// A caller still has to compare the returned fingerprint with the retry.
pub fn agent_receipt<'a>(
    item: &'a Value,
    metadata: &'a std::collections::BTreeMap<String, Value>,
) -> Option<(&'a str, &'a str)> {
    if item["type"] != "tool_call" {
        return None;
    }
    let fingerprint = metadata.get("messageFingerprint")?.as_str()?;
    if fingerprint.len() != 64 || !fingerprint.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some((delivery_id(item)?, fingerprint))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marked_batch_matches_both_node_releases_and_round_trips_on_the_wire() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../tests/fixtures/host-operator-delivery.json"
        ))
        .unwrap();
        for case in cases {
            let input = &case["input"];
            let source = &input["source"];
            let origin = if source.is_null() {
                MessageOrigin::Person
            } else {
                MessageOrigin::Agent {
                    id: source["agentId"].as_str().unwrap(),
                    server: source["serverId"].as_str(),
                }
            };
            let marked = MarkedDelivery::new(
                origin,
                input["id"].as_str().unwrap(),
                input["text"].as_str().unwrap(),
                source["title"].as_str().or(Some("not local")),
            )
            .unwrap();
            assert_eq!(marked.prompt(), case["prompt"]);
            let item: crate::AgentTimelineItem =
                serde_json::from_value(marked.timeline_item()).unwrap();
            let wire = serde_json::to_value(item).unwrap();
            assert_eq!(wire, case["item"]);
            assert_eq!(delivery_id(&wire), input["id"].as_str());
        }
    }

    #[test]
    fn recovered_senders_do_not_fall_back_to_people() {
        for sender in [
            json!({}),
            json!({"kind":"agent_message"}),
            json!({"kind":"agent_message","agentId":"a","serverId":null}),
            json!({"kind":"agent_message","agentId":" ","serverId":"remote"}),
            json!({"kind":"agent_notification","agentId":"a","event":"finished"}),
            json!({"kind":"user","agentId":"a"}),
            json!({"kind":"user","serverId":"srv"}),
        ] {
            assert!(MarkedDelivery::from_queued(&sender, "m", "text", false).is_err());
        }
        let user = json!({"kind":"user"});
        for (text, mark) in [
            ("normal", false),
            ("<paseo-messages>", false),
            ("<paseo-system_id", false),
            ("<paseo-system", true),
            ("a <paseo-message> b", true),
            ("<paseo-message我", true),
        ] {
            let delivery = MarkedDelivery::from_queued(&user, "m", text, false).unwrap();
            assert_eq!(delivery.is_some(), mark);
            if let Some(delivery) = delivery {
                assert_eq!(delivery.timeline_item()["type"], "user_message");
                assert!(delivery.prompt().contains("kind=\"user-message\""));
            }
        }
    }

    #[test]
    fn receipt_requires_the_complete_agent_projection() {
        let origin = MessageOrigin::Agent {
            id: "a",
            server: Some("srv"),
        };
        let text = "x".repeat(16 * 1024);
        let item = MarkedDelivery::new(origin, "m", &text, None)
            .unwrap()
            .timeline_item();
        assert_eq!(delivery_id(&item), Some("m"));
        let event = json!({"type":"timeline","provider":"pi","turnId":"t","item":item});
        assert_eq!(serde_json::to_vec(&event).unwrap().len(), 33_070);
        for (field, invalid) in [
            ("/detail/text", json!("mismatched")),
            ("/agentMessage/sender/serverId", json!("")),
            ("/agentMessage/sender/id", Value::Null),
            ("/agentMessage/event", json!("finished")),
            ("/callId", json!(CALL_PREFIX)),
            ("/status", json!("running")),
        ] {
            let mut changed = item.clone();
            *changed.pointer_mut(field).unwrap() = invalid;
            assert_eq!(delivery_id(&changed), None, "{field}");
        }
    }

    #[test]
    fn agent_receipt_requires_writer_metadata_even_when_the_item_matches() {
        let origin = MessageOrigin::Agent {
            id: "sender",
            server: Some("manager"),
        };
        let mut item = MarkedDelivery::new(origin, "m", "offline", None)
            .unwrap()
            .timeline_item();
        let fingerprint = "a1".repeat(32);
        item["messageFingerprint"] = json!(fingerprint);
        let mut metadata = std::collections::BTreeMap::new();
        assert_eq!(agent_receipt(&item, &metadata), None);
        for bad in [Value::Null, json!(true), json!(""), json!("x".repeat(64))] {
            metadata.insert("messageFingerprint".into(), bad);
            assert_eq!(agent_receipt(&item, &metadata), None);
        }
        item.as_object_mut().unwrap().remove("messageFingerprint");
        metadata.insert("messageFingerprint".into(), json!(fingerprint));
        assert_eq!(
            agent_receipt(&item, &metadata),
            Some(("m", fingerprint.as_str()))
        );
        item["agentMessage"]["event"] = json!("finished");
        assert_eq!(agent_receipt(&item, &metadata), None);
        let user = json!({"type":"user_message","clientMessageId":"m"});
        assert_eq!(agent_receipt(&user, &metadata), None);
    }

    #[test]
    fn notification_or_provider_tool_is_not_a_receipt() {
        let mut item = json!({"type":"tool_call","status":"completed","name":"agent_finished",
            "callId":"paseo-agent-message:msg", "agentMessage":{"event":"finished","sender":{"id":"src"}}});
        assert_eq!(delivery_id(&item), None);
        item["name"] = json!("agent_message");
        assert_eq!(delivery_id(&item), None);
        item["agentMessage"]["event"] = json!("message");
        item["callId"] = json!("another-tool:msg");
        assert_eq!(delivery_id(&item), None);
        assert_eq!(
            delivery_id(&json!({"type":"user_message","text":"paseo-agent-message:msg"})),
            None
        );
    }
}
