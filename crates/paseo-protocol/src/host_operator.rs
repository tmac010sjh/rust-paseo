//! Connected-host send negotiation, shared by direct and routed callers.
//! Feature bits belong to the destination hello, not the managing daemon.
use serde_json::Value;

pub mod delivery;

/// The sole local management identity, shared by registrations and routed hellos.
pub const OWNER_SOURCE_ID: &str = "owner";

fn identifier(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| valid_identifier(s))
}

fn valid_identifier(s: &str) -> bool {
    !s.is_empty() && s.len() <= 512 && agent_query(s) == s && !s.contains(char::is_control)
}

/// Both releases use JS trim() before *looking up* an agent. In particular,
/// whitespace around a full UUID must never make it eligible for title lookup.
/// A sender, write target or receipt is an exact identity, never a query.
pub fn agent_query(input: &str) -> &str {
    input.trim_matches(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'))
}

/// A selected host must be usable verbatim as a qualified message source.
/// Never trim or coerce an identity before pinning it to a connection.
pub fn server_id(info: &Value) -> Option<&str> {
    identifier(&info["serverId"])
}

/// Only the already authenticated host-link owner can assert this attribution.
/// It scopes qualified sends on this channel and never grants permissions.
pub fn routed_producer(hello: &Value) -> Option<&str> {
    if hello["routed"] != true {
        return None;
    }
    let producer = &hello["producer"];
    identifier(&producer["sourceId"])?;
    server_id(producer)
}

/// Message provenance is attribution, not an authentication credential. The
/// caller must independently check the authenticated session and any route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageOrigin<'a> {
    Person,
    Agent {
        id: &'a str,
        server: Option<&'a str>,
    },
}

impl<'a> MessageOrigin<'a> {
    /// Zod accepts the two optional fields separately. Never silently treat an
    /// incomplete qualified address as a human message.
    pub fn parse(request: &'a Value) -> Result<Self, &'static str> {
        fn field<'a>(request: &'a Value, name: &str) -> Result<Option<&'a str>, &'static str> {
            request
                .get(name)
                .map(|value| identifier(value).ok_or("Invalid message source identifier"))
                .transpose()
        }
        match (
            field(request, "sourceAgentId")?,
            field(request, "sourceAgentServerId")?,
        ) {
            (None, None) => Ok(Self::Person),
            (None, Some(_)) => Err("sourceAgentServerId requires sourceAgentId"),
            (Some(id), server) => Ok(Self::Agent { id, server }),
        }
    }

    /// Mirrors `DaemonClient.sendAgentMessage` / `activeTurnBehaviorForHost`.
    /// Omission lets a 0.18.2 host default to queue and 0.21.0 default to steer.
    pub fn negotiate<'b>(
        self,
        features: &Value,
        requested: Option<&'b str>,
    ) -> Result<Option<&'b str>, &'static str> {
        match self {
            Self::Person => {
                if requested == Some("queue") && features["nonAgentMessageQueue"] != true {
                    return Err(
                        "Update the destination daemon to queue user messages (nonAgentMessageQueue).",
                    );
                }
            }
            Self::Agent { server, .. } => {
                if features["agentMessageProvenance"] != true {
                    return Err(
                        "Update the destination daemon to send messages with agent provenance (agentMessageProvenance).",
                    );
                }
                if server.is_some() && features["agentMessageBatching"] != true {
                    return Err(
                        "Update the destination daemon to use a qualified agent address (agentMessageBatching).",
                    );
                }
                if features["agentActiveTurnBehaviors"] != true {
                    match requested {
                        Some("steer") => {
                            return Err(
                                "Update the destination daemon to steer a running turn from an agent (agentActiveTurnBehaviors).",
                            );
                        }
                        Some("queue") => return Ok(None),
                        _ => {}
                    }
                }
            }
        }
        Ok(requested)
    }
}

/// JSON host channels carry a fresh hello inside a session frame. Never copy
/// inline auth, producer, hostLink, frame codecs or a caller supplied identity.
/// Permission reduction is monotone on each hop.
pub fn channel_hello(
    input: &Value,
    client_id: &str,
    manager: Option<&str>,
) -> Result<Value, &'static str> {
    use serde_json::json;
    if input["type"] != "hello"
        || input["protocolVersion"] != 1
        || !input["clientId"]
            .as_str()
            .is_some_and(|s| !s.is_empty() && s.len() <= 512)
        || !matches!(
            input["clientType"].as_str(),
            Some("mobile" | "browser" | "cli" | "mcp" | "hub")
        )
    {
        return Err("Expected a Paseo client hello");
    }
    let ceiling = ["daemon.read", "workspace.read", "workspace.write"];
    let permissions = match input.get("sessionPermissions") {
        Some(Value::Array(requested)) if requested.iter().all(Value::is_string) => ceiling
            .into_iter()
            .filter(|p| requested.iter().any(|v| v == p))
            .collect(),
        Some(_) => return Err("Invalid permission ceiling"),
        None => ceiling.to_vec(),
    };
    let mut hello = json!({"type":"hello","clientId":client_id,"clientType":input["clientType"],
        "routed":true,"protocolVersion":1,"sessionPermissions":permissions,
        "capabilities":{"selective_agent_timeline":true}});
    // Both Node releases interpret steer as queue for clients predating this
    // capability. Preserve the caller's opt-in, independently of ServerInfo.
    if input["capabilities"]["agent_active_turn_behaviors"] == true {
        hello["capabilities"]["agent_active_turn_behaviors"] = json!(true);
    }
    if let Some(manager) = manager {
        hello["producer"] = json!({"serverId":manager, "sourceId":OWNER_SOURCE_ID});
    }
    Ok(hello)
}

/// This profile accepts only single-response JSON operations, never nested
/// host management, terminal channels or subscriptions on a virtual socket.
pub fn channel_permission(request: &Value) -> Option<&'static str> {
    match request["type"].as_str()? {
        "hosts.list.request" if request["observe"] != true => Some("daemon.read"),
        "fetch_agent_request" | "fetch_agent_timeline_request" | "wait_for_finish_request" => {
            Some("workspace.read")
        }
        "send_agent_message_request" => Some("workspace.write"),
        _ => None,
    }
}

/// Both Node releases resolve short strings as ID prefixes or titles, but
/// a full ID can never fall through to an alias, even when it doesn't exist.
pub fn is_full_agent_id(id: &str) -> bool {
    id.len() == 36 && uuid_shape(id)
}

/// Only a read can resolve a short ID. Never widen a send, wait or receipt
/// comparison to a prefix comparison.
pub fn is_agent_id_prefix(id: &str) -> bool {
    (1..36).contains(&id.len()) && uuid_shape(id)
}

/// Only a read may resolve an alias. An exact UUID cannot be reinterpreted
/// as a title even when the destination has an agent with that title.
pub fn resolves_agent_alias(query: &str, agent: &Value) -> bool {
    !query.trim().is_empty()
        && !is_full_agent_id(query)
        && agent["internal"] != true
        && agent["id"].as_str().is_some_and(|id| {
            is_full_agent_id(id) && (id.starts_with(query) || agent["title"] == query)
        })
}

fn uuid_shape(id: &str) -> bool {
    id.bytes().enumerate().all(|(i, b)| match i {
        8 | 13 | 18 | 23 => b == b'-',
        _ => b.is_ascii_hexdigit(),
    })
}

/// 0.18.2 omits messageId, even for queued sends. 0.21.0 may return the
/// queue's own ID if none was supplied. Never accept a contradictory echo.
pub fn send_receipt_matches(payload: &Value, agent: &str, message: Option<&str>) -> bool {
    payload["agentId"] == agent
        && payload["accepted"].is_boolean()
        && payload.get("messageId").is_none_or(|value| {
            value.as_str().is_some_and(|id| {
                !id.trim().is_empty() && message.is_none_or(|expected| id == expected)
            })
        })
}

/// A waiter may outlive a deleted recipient. A returned snapshot, however,
/// must belong to the exact agent whose send was accepted.
pub fn wait_receipt_matches(payload: &Value, agent: &str) -> bool {
    payload
        .get("final")
        .is_some_and(|snapshot| snapshot.is_null() || snapshot["id"] == agent)
}

/// Retain only the routing keys of an outstanding request, never the prompt,
/// images, auth fields or other potentially large/sensitive request data.
#[derive(Debug)]
pub struct ChannelCall {
    kind: String,
    agent: Option<String>,
    message: Option<String>,
}

impl ChannelCall {
    pub fn parse(request: &Value) -> Result<(&str, Self), &'static str> {
        fn key<'a>(request: &'a Value, name: &str) -> Result<&'a str, &'static str> {
            identifier(&request[name]).ok_or("Missing or invalid host RPC identifier")
        }
        channel_permission(request).ok_or("Unsupported host RPC")?;
        let kind = key(request, "type")?;
        let agent = if kind == "hosts.list.request" {
            None
        } else if kind == "fetch_agent_request" {
            let query = agent_query(request["agentId"].as_str().unwrap_or_default());
            if !valid_identifier(query) {
                return Err("Missing or invalid host RPC identifier");
            }
            Some(query.to_owned())
        } else {
            Some(key(request, "agentId")?.to_owned())
        };
        let message = if kind == "send_agent_message_request" && request.get("messageId").is_some()
        {
            Some(key(request, "messageId")?.to_owned())
        } else {
            None
        };
        Ok((
            key(request, "requestId")?,
            Self {
                kind: kind.to_owned(),
                agent,
                message,
            },
        ))
    }

    /// Caller has already correlated requestId on this specific virtual socket.
    pub fn matches(&self, message: &Value, server: &str) -> bool {
        let payload = &message["payload"];
        if message["type"] == "rpc_error" {
            return payload["requestType"] == self.kind;
        }
        let Some(response) = message["type"]
            .as_str()
            .and_then(|s| s.strip_suffix("response"))
        else {
            return false;
        };
        if self.kind.strip_suffix("request") != Some(response) {
            return false;
        }
        let Some(agent) = self.agent.as_deref() else {
            return payload["directory"]["self"]["serverId"] == server;
        };
        let snapshot = |field: &str| {
            payload
                .get(field)
                .is_some_and(|v| v.is_null() || v["id"] == agent)
        };
        match self.kind.as_str() {
            "wait_for_finish_request" => wait_receipt_matches(payload, agent),
            "fetch_agent_request" => {
                snapshot("agent")
                    || (payload["error"].is_null()
                        && resolves_agent_alias(agent, &payload["agent"]))
            }
            "fetch_agent_timeline_request" => snapshot("agent") && payload["agentId"] == agent,
            "send_agent_message_request" => {
                send_receipt_matches(payload, agent, self.message.as_deref())
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn replies_must_belong_to_the_call_and_host() {
        let request =
            json!({"type":"send_agent_message_request","requestId":"same","agentId":"target"});
        let (id, call) = ChannelCall::parse(&request).unwrap();
        assert_eq!(id, "same");
        let mut response = json!({"type":"send_agent_message_response","payload":{"requestId":id,"agentId":"other","accepted":true}});
        assert!(!call.matches(&response, "server"));
        response["payload"]["agentId"] = json!("target");
        assert!(call.matches(&response, "server"));
        response["type"] = json!("fetch_agent_response");
        assert!(!call.matches(&response, "server"));
        let dir = json!({"type":"hosts.list.request","requestId":"same"});
        let (_, list) = ChannelCall::parse(&dir).unwrap();
        let result = json!({"type":"hosts.list.response","payload":{"directory":{"self":{"serverId":"server"}}}});
        assert!(list.matches(&result, "server"));
        assert!(!list.matches(&result, "wrong"));
        assert!(
            ChannelCall::parse(&json!({"type":"fetch_agent_request","requestId":"same"})).is_err()
        );
    }

    #[test]
    fn only_lookup_can_trim_an_agent_query() {
        let id = "abcd1234-d580-4ac0-9dd1-abcd00001234";
        let padded = format!("\u{feff} {id} \t");
        let mut request = json!({"type":"fetch_agent_request","requestId":"rpc","agentId":padded});
        let (_, call) = ChannelCall::parse(&request).unwrap();
        let mut reply = json!({"type":"fetch_agent_response","payload":{"agent":{"id":id}}});
        assert!(call.matches(&reply, "server"));
        reply["payload"]["agent"] =
            json!({"id":"abcd1234-d580-4ac0-9dd1-abcd00001235","title":padded});
        assert!(!call.matches(&reply, "server"));
        request["type"] = json!("send_agent_message_request");
        assert!(ChannelCall::parse(&request).is_err());
        assert!(!send_receipt_matches(
            &json!({"agentId":padded,"accepted":true}),
            id,
            None
        ));
    }

    #[test]
    fn only_fetch_can_resolve_a_prefix_to_a_visible_uuid() {
        let id = "abcd1234-d580-4ac0-9dd1-abcd00001234";
        let prefix = &id[..12];
        let fetch = json!({"type":"fetch_agent_request","requestId":"f","agentId":prefix});
        let (_, call) = ChannelCall::parse(&fetch).unwrap();
        for (snapshot, valid) in [
            (json!({"id":id}), true),
            (json!({"id":id,"internal":true}), false),
            (
                json!({"id":"abcd1234-d580-4ac0-9dd1-abcd00001234-other"}),
                false,
            ),
            (json!({"id":"ffff1234-d580-4ac0-9dd1-abcd00001234"}), false),
            (Value::Null, true),
        ] {
            let reply = json!({"type":"fetch_agent_response","payload":{"agent":snapshot}});
            assert_eq!(call.matches(&reply, "host"), valid);
        }
        assert!(!send_receipt_matches(
            &json!({"agentId":prefix,"accepted":true}),
            id,
            None
        ));
        assert!(!wait_receipt_matches(&json!({"final":{"id":prefix}}), id));
        for invalid in ["", "abcd-", id, "abcd1234d580", "title"] {
            assert!(!is_agent_id_prefix(invalid));
        }
    }

    #[test]
    fn title_resolution_requires_a_visible_destination_uuid_and_matching_title() {
        let id = "12345678-1111-4000-8000-000000000001";
        let mut request =
            json!({"type":"fetch_agent_request","requestId":"fetch","agentId":"review"});
        let (_, call) = ChannelCall::parse(&request).unwrap();
        for (agent, valid) in [
            (json!({"id":id,"title":"review"}), true),
            (json!({"id":id,"title":"review","internal":true}), false),
            (json!({"id":id,"title":"reviews"}), false),
            (json!({"id":"custom","title":"review"}), false),
        ] {
            let mut reply = json!({"type":"fetch_agent_response","payload":{"agent":agent}});
            assert_eq!(call.matches(&reply, "host"), valid);
            reply["payload"]["error"] = json!("ambiguous");
            assert!(!call.matches(&reply, "host"));
        }
        request["agentId"] = json!(id);
        let (_, exact) = ChannelCall::parse(&request).unwrap();
        let other = json!({"id":"12345678-2222-4000-8000-000000000002","title":id});
        assert!(!exact.matches(
            &json!({"type":"fetch_agent_response","payload":{"agent":other}}),
            "host"
        ));
    }

    #[test]
    fn waiting_for_a_send_never_switches_agent() {
        let request =
            json!({"type":"wait_for_finish_request","requestId":"wait","agentId":"recipient"});
        let (_, call) = ChannelCall::parse(&request).unwrap();
        for (payload, valid) in [
            (json!({"final":{"id":"recipient"}}), true),
            (json!({"final":null}), true),
            (json!({"final":{"id":"recipient-other"}}), false),
            (json!({"final":{}}), false),
            (json!({}), false),
        ] {
            assert_eq!(wait_receipt_matches(&payload, "recipient"), valid);
            let reply = json!({"type":"wait_for_finish_response","payload":payload});
            assert_eq!(call.matches(&reply, "server"), valid);
        }
    }

    #[test]
    fn exact_ids_and_queued_receipts_are_not_interchangeable() {
        let uuid = "Abcdef12-d580-4ac0-9dd1-abcd00001234";
        assert!(is_full_agent_id(uuid));
        for invalid in [
            &uuid[..12],
            "zbcdef12-d580-4ac0-9dd1-abcd00001234",
            "abcdef12_d580-4ac0-9dd1-abcd00001234",
            "abcdef12d5804ac09dd1abcd00001234",
        ] {
            assert!(!is_full_agent_id(invalid));
        }
        let mut request = json!({"type":"send_agent_message_request","requestId":"rpc",
            "messageId":"logical","agentId":uuid});
        let (_, call) = ChannelCall::parse(&request).unwrap();
        let mut reply = json!({"type":"send_agent_message_response","payload":{
            "agentId":uuid,"accepted":true,"deliveryStatus":"queued","requestId":"rpc"}});
        assert!(call.matches(&reply, "server")); // legacy response
        reply["payload"]["messageId"] = json!("logical");
        assert!(call.matches(&reply, "server"));
        for wrong in [json!("rpc"), json!(""), json!(false), Value::Null] {
            reply["payload"]["messageId"] = wrong;
            assert!(!call.matches(&reply, "server"));
        }
        for bad in [json!(""), json!(" padded "), json!(false), Value::Null] {
            request["messageId"] = bad;
            assert!(ChannelCall::parse(&request).is_err());
        }
    }

    #[test]
    fn routed_hello_is_not_an_authority() {
        let input = json!({"type":"hello","clientId":"forged","clientType":"cli","protocolVersion":1,
            "auth":{"kind":"password"},"producer":{"serverId":"evil"},"hostLink":true,
            "sessionPermissions":["daemon.manage","workspace.read","access.manage"],
            "capabilities":{"binary_chunking_v1":true}});
        let hello = channel_hello(&input, "opaque-session", Some("manager")).unwrap();
        assert_eq!(hello["clientId"], "opaque-session");
        assert_eq!(hello["producer"]["serverId"], "manager");
        assert_eq!(hello["producer"]["sourceId"], "owner");
        assert_eq!(routed_producer(&hello), Some("manager"));
        assert_eq!(routed_producer(&input), None);
        assert_eq!(hello["sessionPermissions"], json!(["workspace.read"]));
        for key in ["auth", "hostLink"] {
            assert!(hello.get(key).is_none());
        }
        assert!(channel_hello(&json!({"type":"hello"}), "id", None).is_err());
        for ty in [
            "hosts.route.open.request",
            "hosts.link.open.request",
            "hosts.update.request",
            "terminal_input",
        ] {
            assert!(channel_permission(&json!({"type":ty})).is_none());
        }
    }

    #[test]
    fn routed_active_turn_behavior_is_an_explicit_client_opt_in() {
        let mut client = json!({"type":"hello","clientType":"cli","clientId":"id","protocolVersion":1,
            "capabilities":{"owned_subscriptions":true}});
        for value in [Value::Null, json!(false), json!("true"), json!(true)] {
            client["capabilities"]["agent_active_turn_behaviors"] = value.clone();
            let hello = channel_hello(&client, "route", Some("manager")).unwrap();
            let caps = &hello["capabilities"];
            assert_eq!(caps["agent_active_turn_behaviors"] == true, value == true);
            assert!(caps.get("owned_subscriptions").is_none());
        }
    }

    #[test]
    fn direct_and_routed_hosts_share_an_opaque_identity() {
        for id in [
            json!(null),
            json!(1),
            json!(""),
            json!("  "),
            json!(" srv"),
            json!("srv\n1"),
            json!("x".repeat(513)),
        ] {
            let producer = json!({"serverId":id,"sourceId":"owner"});
            assert_eq!(server_id(&producer), None);
            assert_eq!(
                routed_producer(&json!({"routed":true,"producer":producer})),
                None
            );
        }
        let info = json!({"serverId":"srv_Test-1"});
        assert_eq!(server_id(&info), Some("srv_Test-1"));
    }

    #[test]
    fn malformed_producer_cannot_bind_a_send_to_a_host() {
        let valid = json!({"routed":true,"producer":{"serverId":"host", "sourceId":"owner"}});
        for key in ["sourceId", "serverId"] {
            for bad in [
                Value::Null,
                json!(1),
                json!(""),
                json!(" padded"),
                json!("a".repeat(513)),
            ] {
                let mut hello = valid.clone();
                hello["producer"][key] = bad;
                assert_eq!(routed_producer(&hello), None);
            }
        }
        let mut direct = valid;
        direct["routed"] = json!(false);
        assert_eq!(routed_producer(&direct), None);
    }

    #[test]
    fn origin_is_never_downgraded() {
        for request in [
            json!({"sourceAgentServerId":"a"}),
            json!({"sourceAgentId":" "}),
            json!({"sourceAgentId":"a\n"}),
            json!({"sourceAgentId":null}),
            json!({"sourceAgentId":"a", "sourceAgentServerId":""}),
        ] {
            assert!(MessageOrigin::parse(&request).is_err());
        }
        let request = json!({"type":"send_agent_message_request","requestId":"req","agentId":"dst",
            "text":"request","sourceAgentId":"src","sourceAgentServerId":"manager"});
        let typed: crate::ClientSessionMessage = serde_json::from_value(request.clone()).unwrap();
        let wire = serde_json::to_value(typed).unwrap();
        let origin = MessageOrigin::parse(&wire).unwrap();
        assert_eq!(
            origin,
            MessageOrigin::Agent {
                id: "src",
                server: Some("manager")
            }
        );
        assert!(
            origin
                .negotiate(&json!({"agentMessageProvenance":true}), None)
                .is_err()
        );
        assert_eq!(
            origin.negotiate(
                &json!({"agentMessageProvenance":true,"agentMessageBatching":true}),
                None
            ),
            Ok(None)
        );
    }

    #[test]
    fn send_diagnostics_name_the_first_missing_destination_feature() {
        let origin = MessageOrigin::Agent {
            id: "sender",
            server: Some("manager"),
        };
        let mut features = json!({"connectedHosts":true,"hostMultiplexing":true});
        for key in [
            "agentMessageProvenance",
            "agentMessageBatching",
            "agentActiveTurnBehaviors",
        ] {
            let reason = origin.negotiate(&features, Some("steer")).unwrap_err();
            assert!(reason.contains("destination daemon") && reason.contains(key));
            features[key] = json!(true);
        }
        assert_eq!(
            origin.negotiate(&features, Some("steer")),
            Ok(Some("steer"))
        );
        let reason = MessageOrigin::Person
            .negotiate(&features, Some("queue"))
            .unwrap_err();
        assert!(reason.contains("nonAgentMessageQueue"));
    }

    #[test]
    fn strict_destination_gates_and_host_defaults() {
        let agent = MessageOrigin::Agent {
            id: "a",
            server: None,
        };
        for features in [
            Value::Null,
            json!({"connectedHosts":true,"hostMultiplexing":true}),
            json!({"agentMessageProvenance":false}),
            json!({"agentMessageProvenance":"true"}),
        ] {
            assert!(agent.negotiate(&features, Some("interrupt")).is_err());
            assert!(
                MessageOrigin::Person
                    .negotiate(&features, Some("queue"))
                    .is_err()
            );
            assert_eq!(MessageOrigin::Person.negotiate(&features, None), Ok(None));
        }
        let old = json!({"agentMessageProvenance":true});
        assert!(agent.negotiate(&old, Some("steer")).is_err());
        assert_eq!(agent.negotiate(&old, Some("queue")), Ok(None));
        assert_eq!(
            agent.negotiate(&old, Some("interrupt")),
            Ok(Some("interrupt"))
        );
        let current = json!({"agentMessageProvenance":true,"agentActiveTurnBehaviors":true,"nonAgentMessageQueue":true});
        for behavior in [None, Some("queue"), Some("steer"), Some("interrupt")] {
            for origin in [agent, MessageOrigin::Person] {
                assert_eq!(origin.negotiate(&current, behavior), Ok(behavior));
            }
        }
    }
}
