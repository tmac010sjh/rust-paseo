//! Wire-level negative cases: a failed feature/identity check must not write a mutation.
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[path = "support/cli_binary.rs"]
mod cli_binary;

fn registration(server: &str) -> Value {
    json!({"registrationId":"reg","serverId":server,"label":"box",
        "source":{"id":"owner","key":"first"},"metadata":{},"status":"disabled",
        "enabled":false,"targetDescription":"isolated","lastOnlineAt":null,
        "nextRetryAt":null,"error":null})
}

async fn attempt(
    features: Value,
    source: Option<&str>,
    args: &[&str],
    agent: &str,
) -> (Value, Vec<Value>) {
    attempt_with_reply(features, source, args, Some(agent), json!({})).await
}

async fn attempt_with_reply(
    features: Value,
    source: Option<&str>,
    args: &[&str],
    agent: Option<&str>,
    overrides: Value,
) -> (Value, Vec<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    assert_ne!(address.port(), 6767);
    let agent = agent.map(str::to_owned);
    let server = tokio::spawn(async move {
        let mut ws = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let frame = ws.next().await.unwrap().unwrap();
        let hello: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        assert_eq!(hello["clientType"], "cli");
        assert_eq!(hello["capabilities"]["agent_active_turn_behaviors"], true);
        assert!(hello.get("producer").is_none());
        let mut info = json!({"status":"server_info","version":"0.1.0","features":features});
        if let Some(fields) = overrides["server_info"].as_object() {
            info.as_object_mut().unwrap().extend(fields.clone());
        } else {
            info["serverId"] = json!("dst");
        }
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":info}}).to_string(),
        ))
        .await
        .unwrap();
        let mut requests = Vec::new();
        while let Some(Ok(Message::Text(raw))) = ws.next().await {
            let request = serde_json::from_str::<Value>(&raw).unwrap()["message"].take();
            let (kind, mut payload) = match request["type"].as_str().unwrap() {
                "fetch_agent_request" if agent.is_none() => {
                    ("fetch_agent_response", json!({"agent":null}))
                }
                "fetch_agent_request" => (
                    "fetch_agent_response",
                    json!({"agent":{
                        "id":if request["agentId"]=="src" {"src"} else {agent.as_deref().unwrap()},
                        "provider":"pi","status":"idle","cwd":"/","createdAt":"","updatedAt":""
                    }}),
                ),
                "fetch_agents_request" => (
                    "fetch_agents_response",
                    json!({"entries":[],"pageInfo":{"hasMore":false}}),
                ),
                "send_agent_message_request" => (
                    "send_agent_message_response",
                    json!({"agentId":agent,"accepted":true}),
                ),
                "wait_for_finish_request" => (
                    "wait_for_finish_response",
                    json!({"status":"idle","final":{"id":agent},"error":null,"lastMessage":null}),
                ),
                "hosts.list.request" => (
                    "hosts.list.response",
                    json!({"directory":{"self":{"serverId":"other"},"hosts":[]}}),
                ),
                "hosts.update.request" => {
                    ("hosts.update.response", json!({"host":registration("new")}))
                }
                "hosts.add.request" => ("hosts.add.response", json!({"host":registration("new")})),
                _ => panic!("unexpected RPC"),
            };
            if let Some(fields) = overrides[kind].as_object() {
                payload.as_object_mut().unwrap().extend(fields.clone());
            }
            payload["requestId"] = request["requestId"].clone();
            requests.push(request);
            ws.send(Message::text(
                json!({"type":"session","message":{"type":kind,"payload":payload}}).to_string(),
            ))
            .await
            .unwrap();
        }
        requests
    });
    let dir = tempfile::tempdir().unwrap();
    let mut cli = cli_binary::command();
    cli.env_clear()
        .env("HOME", dir.path())
        .env("PASEO_HOME", dir.path())
        .args(args)
        .args(["--json", "--host", &address.to_string()]);
    if let Some(source) = source {
        cli.env("PASEO_AGENT_ID", source);
    }
    let out = tokio::task::spawn_blocking(move || cli.output().unwrap())
        .await
        .unwrap();
    let data: Value = serde_json::from_slice(if out.status.success() {
        &out.stdout
    } else {
        &out.stderr
    })
    .unwrap();
    let calls = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    (data, calls)
}

#[tokio::test]
async fn host_operator_preflight_is_fail_closed() {
    let send = ["send", "target", "message", "--no-wait"];
    let (err, calls) = attempt(
        json!({"agentMessageProvenance":true}),
        Some("  "),
        &send,
        "target",
    )
    .await;
    assert_eq!(err["error"]["code"], "INVALID_REQUEST");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["type"], "fetch_agent_request");
    let (err, calls) = attempt(json!({"connectedHosts":true}), Some("src"), &send, "target").await;
    assert_eq!(err["error"]["code"], "unsupported_capability");
    let message = err["error"]["message"].as_str().unwrap();
    assert!(message.contains("CLI") && message.contains("destination daemon"));
    assert!(message.contains("agentMessageProvenance"));
    assert!(
        !calls
            .iter()
            .any(|m| m["type"] == "send_agent_message_request")
    );
    let (err, calls) = attempt(
        json!({"agentMessageProvenance":true}),
        None,
        &["host", "ls"],
        "",
    )
    .await;
    assert_eq!(err["error"]["code"], "unsupported_capability");
    let message = err["error"]["message"].as_str().unwrap();
    assert!(message.contains("managing daemon") && message.contains("connectedHosts"));
    assert!(calls.is_empty());
    let (err, _) = attempt(json!({"connectedHosts":true}), None, &["host", "ls"], "").await;
    assert_eq!(err["error"]["code"], "server_id_mismatch");
    let (err, calls) = attempt(
        json!({"agentMessageProvenance":true}),
        Some("other-host"),
        &send,
        "target",
    )
    .await;
    assert_eq!(err["error"]["code"], "permission_denied");
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|m| m["type"] == "fetch_agent_request"));
    let (err, calls) = attempt(
        json!({"agentMessageProvenance":true}),
        Some("src"),
        &send,
        "other",
    )
    .await;
    assert_eq!(err["error"]["code"], "PROTOCOL_ERROR");
    assert_eq!(calls.len(), 1);
}

#[tokio::test]
async fn host_operator_writes_require_an_identified_host_even_with_features() {
    let caps = json!({"agentMessageProvenance":true,"connectedHosts":true});
    let send = ["send", "target", "message", "--no-wait"];
    for info in [
        json!({}),
        json!({"serverId":null}),
        json!({"serverId":" "}),
        json!({"serverId":" dst"}),
    ] {
        let overrides = json!({"server_info":info});
        let (err, calls) = attempt_with_reply(
            caps.clone(),
            Some("src"),
            &send,
            Some("target"),
            overrides.clone(),
        )
        .await;
        assert_eq!(err["error"]["code"], "server_id_mismatch");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["agentId"], "target");
        for args in [
            &["host", "add", "isolated"][..],
            &["host", "update", "reg", "--label", "box"],
        ] {
            let (err, calls) =
                attempt_with_reply(caps.clone(), None, args, None, overrides.clone()).await;
            assert_eq!(err["error"]["code"], "server_id_mismatch");
            assert!(calls.is_empty());
        }
    }
    let missing = json!({"server_info":{}});
    let (err, calls) = attempt_with_reply(
        json!({}),
        Some("src"),
        &send,
        Some("target"),
        missing.clone(),
    )
    .await;
    assert_eq!(err["error"]["code"], "unsupported_capability");
    assert_eq!(calls.len(), 1);
    let (sent, calls) = attempt_with_reply(json!({}), None, &send, Some("target"), missing).await;
    assert_eq!(sent["agentId"], "target");
    assert_eq!(calls.len(), 2);
    assert!(calls[1].get("sourceAgentId").is_none());
}

#[tokio::test]
async fn host_operator_legacy_behavior_never_downgrades_a_sender() {
    for behavior in ["queue", "interrupt", "steer"] {
        let args = [
            "send",
            "target",
            "message",
            "--behavior",
            behavior,
            "--no-wait",
        ];
        let (out, calls) = attempt(
            json!({"agentMessageProvenance":true}),
            Some("src"),
            &args,
            "target",
        )
        .await;
        if behavior == "steer" {
            assert_eq!(out["error"]["code"], "unsupported_capability");
            assert!(
                out["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("agentActiveTurnBehaviors")
            );
            assert_eq!(calls.len(), 1);
            continue;
        }
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[2]["sourceAgentId"], "src");
        assert_eq!(
            calls[2]["activeTurnBehavior"].as_str(),
            (behavior == "interrupt").then_some(behavior)
        );
    }
}

#[tokio::test]
async fn host_operator_no_prefix_fallback_or_receipt_substitution() {
    let id = "1c123abc-d580-4ac0-9dd1-abcd00001234";
    let args = ["send", id, "message", "--no-wait"];
    let (err, calls) = attempt_with_reply(json!({}), None, &args, None, json!({})).await;
    assert_eq!(err["error"]["code"], "AGENT_NOT_FOUND");
    assert_eq!(calls.len(), 1);
    let (err, calls) = attempt(json!({}), None, &args, &format!("{id}-unrelated")).await;
    assert_eq!(err["error"]["code"], "PROTOCOL_ERROR");
    assert_eq!(calls.len(), 1);
    for message in [json!("another-message"), Value::Null] {
        let reply = json!({"send_agent_message_response":{"messageId":message}});
        let (err, calls) = attempt_with_reply(json!({}), None, &args, Some(id), reply).await;
        assert_eq!(err["error"]["code"], "PROTOCOL_ERROR");
        assert_eq!(calls.len(), 2); // uncertain receipt, no automatic resend
    }
}

#[tokio::test]
async fn host_operator_directory_fallback_never_selects_a_hidden_prefix() {
    let args = ["send", "tar", "message", "--no-wait"];
    let entry = |id: &str, internal: bool| {
        json!({"agent":{"id":id,"internal":internal,"provider":"pi","status":"idle",
            "cwd":"/","createdAt":"","updatedAt":""}})
    };
    let hidden = entry("target-hidden", true);
    let visible = entry("target-visible", false);
    for (entries, expected) in [
        (json!([hidden]), Some("AGENT_NOT_FOUND")),
        (json!([hidden, visible]), None),
        (
            json!([visible, entry("target-other", false)]),
            Some("AMBIGUOUS_AGENT_ID"),
        ),
    ] {
        let overrides = json!({"fetch_agent_response":{"agent":null},
            "fetch_agents_response":{"entries":entries}});
        let (out, calls) =
            attempt_with_reply(json!({}), None, &args, Some("target-visible"), overrides).await;
        assert_eq!(calls[0]["type"], "fetch_agent_request");
        assert_eq!(calls[1]["type"], "fetch_agents_request");
        if let Some(code) = expected {
            assert_eq!(out["error"]["code"], code);
            assert_eq!(calls.len(), 2);
        } else {
            assert_eq!(out["agentId"], "target-visible");
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[2]["type"], "send_agent_message_request");
            assert_eq!(calls[2]["agentId"], "target-visible");
        }
    }
}

#[tokio::test]
async fn host_operator_padded_uuid_cannot_select_another_agents_title() {
    let target = "1c123abc-d580-4ac0-9dd1-abcd00001234";
    let other = "1c123abc-d580-4ac0-9dd1-abcd00001235";
    let query = format!(" {target} ");
    let args = ["send", &query, "message", "--no-wait"];
    let reply = json!({"fetch_agent_response":{"agent":{"id":other,"title":query,
        "provider":"pi","status":"idle","cwd":"/","createdAt":"","updatedAt":""}}});
    let (err, calls) = attempt_with_reply(json!({}), None, &args, Some(other), reply).await;
    assert_eq!(err["error"]["code"], "PROTOCOL_ERROR");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["agentId"], target);
    let (sent, calls) = attempt(json!({}), None, &args, target).await;
    assert_eq!(sent["agentId"], target);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["agentId"], target);
}

#[tokio::test]
async fn host_operator_title_can_only_resolve_a_visible_recipient() {
    let uuid = "1c123abc-d580-4ac0-9dd1-abcd00001234";
    for (query, title, internal, valid) in [
        ("review", "review", false, true),
        ("review", "reviews", false, false),
        ("review", "review", true, false),
        ("1c123abc", "review", true, false),
        (
            "1c123abc-d580-4ac0-9dd1-abcd00001235",
            "1c123abc-d580-4ac0-9dd1-abcd00001235",
            false,
            false,
        ),
    ] {
        let snapshot = json!({"id":uuid,"title":title,"internal":internal,
            "provider":"pi","status":"idle","cwd":"/","createdAt":"","updatedAt":""});
        let (out, calls) = attempt_with_reply(
            json!({}),
            None,
            &["send", query, "message", "--no-wait"],
            Some(uuid),
            json!({"fetch_agent_response":{"agent":snapshot}}),
        )
        .await;
        if valid {
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[1]["agentId"], uuid);
            assert_eq!(out["agentId"], uuid);
        } else {
            assert_eq!(out["error"]["code"], "PROTOCOL_ERROR");
            assert_eq!(calls.len(), 1);
        }
    }
}

#[tokio::test]
async fn host_operator_no_wait_displays_prefix_but_requires_exact_receipt() {
    let id = "1c123abc-d580-4ac0-9dd1-abcd00001234";
    for query in ["1c123ab", "1c123abc-d580", id] {
        let args = ["send", query, "message", "--no-wait"];
        let (out, calls) = attempt(json!({}), None, &args, id).await;
        assert_eq!(out["agentId"], query);
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1]["agentId"], id);
        let (bad, calls) = attempt_with_reply(
            json!({}),
            None,
            &args,
            Some(id),
            json!({"send_agent_message_response":{"agentId":"1c123ab"}}),
        )
        .await;
        assert_eq!(bad["error"]["code"], "PROTOCOL_ERROR");
        assert_eq!(calls.len(), 2);
    }
}

#[tokio::test]
async fn host_operator_checks_wait_against_the_resolved_target_without_resending() {
    for (snapshot, valid) in [
        (json!({"id":"target"}), true),
        (json!({"id":"target-other"}), false),
        (Value::Null, true),
    ] {
        let (data, calls) = attempt_with_reply(
            json!({"agentMessageProvenance":true}),
            Some("src"),
            &["send", "tar", "message"],
            Some("target"),
            json!({"wait_for_finish_response":{"final":snapshot}}),
        )
        .await;
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[2]["type"], "send_agent_message_request");
        assert_eq!(calls[2]["agentId"], "target");
        assert_eq!(calls[2]["sourceAgentId"], "src");
        assert_eq!(calls[3]["type"], "wait_for_finish_request");
        assert_eq!(calls[3]["agentId"], "target");
        if valid {
            assert_eq!(data["status"], "completed");
            assert_eq!(data["agentId"], "target");
        } else {
            assert_eq!(data["error"]["code"], "PROTOCOL_ERROR");
        }
    }
}

#[tokio::test]
async fn host_operator_label_update_cannot_replace_a_pinned_destination() {
    let directory = json!({"self":{"serverId":"dst"},"hosts":[registration("pinned")]});
    let (err, calls) = attempt_with_reply(
        json!({"connectedHosts":true}),
        None,
        &["host", "update", "reg", "--label", "renamed"],
        None,
        json!({"hosts.list.response":{"directory":directory}}),
    )
    .await;
    assert_eq!(err["error"]["code"], "server_id_mismatch");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["registrationId"], "reg");
    assert_eq!(calls[1]["patch"], json!({"label":"renamed"}));
}

#[tokio::test]
async fn host_operator_checks_registration_source_even_when_replacing_a_host() {
    let features = json!({"connectedHosts":true});
    let old = registration("pinned");
    let args = [
        "host",
        "update",
        "reg",
        "--connection",
        "isolated",
        "--replace-identity",
    ];
    for (source, valid) in [
        (old["source"].clone(), true),
        (json!({"id":"other","key":"first"}), false),
        (json!({"id":"owner","key":"other"}), false),
        (Value::Null, false),
    ] {
        let mut updated = registration("new");
        updated["source"] = source;
        updated["connection"] = json!("private-field");
        let overrides = json!({
            "hosts.list.response":{"directory":{"self":{"serverId":"dst"},"hosts":[old]}},
            "hosts.update.response":{"host":updated},
        });
        let (data, calls) =
            attempt_with_reply(features.clone(), None, &args, None, overrides).await;
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1]["patch"]["replaceIdentity"], true);
        assert!(data.get("connection").is_none());
        if valid {
            assert_eq!(data["serverId"], "new");
            assert_eq!(data["source"], old["source"]);
        } else {
            assert_eq!(data["error"]["code"], "PROTOCOL_ERROR");
        }
    }
    for hosts in [json!([old, old]), json!([{"registrationId":"reg"}])] {
        let overrides =
            json!({"hosts.list.response":{"directory":{"self":{"serverId":"dst"},"hosts":hosts}}});
        let (data, calls) =
            attempt_with_reply(features.clone(), None, &args, None, overrides).await;
        assert_eq!(data["error"]["code"], "PROTOCOL_ERROR");
        assert_eq!(calls.len(), 1);
    }
}

#[tokio::test]
async fn host_operator_environment_trims_bom_but_cannot_hide_controls() {
    let features = json!({"agentMessageProvenance":true});
    let args = ["send", "target", "message", "--no-wait"];
    let (data, calls) = attempt(features.clone(), Some("\u{feff} src\t"), &args, "target").await;
    assert_eq!(data["agentId"], "target");
    assert_eq!(calls[1]["agentId"], "src");
    assert_eq!(calls[2]["sourceAgentId"], "src");
    for invalid in ["\u{feff} \t", "\u{85}src", "src\u{85}"] {
        let (data, calls) = attempt(features.clone(), Some(invalid), &args, "target").await;
        assert_eq!(data["error"]["code"], "INVALID_REQUEST");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["type"], "fetch_agent_request");
    }
}

#[tokio::test]
async fn host_operator_keeps_source_and_host_default() {
    let send = ["send", "tar", "message", "--no-wait"];
    let features = json!({"agentMessageProvenance":true,"agentActiveTurnBehaviors":true});
    for (source, caps) in [
        (Some(" src "), features),
        (None, json!({})),
        (Some(""), json!({})),
    ] {
        let (data, calls) = attempt(caps, source, &send, "target").await;
        assert_eq!(data["agentId"], "target");
        let request = calls.last().unwrap();
        assert_eq!(request["type"], "send_agent_message_request");
        assert_eq!(request["agentId"], "target");
        assert_eq!(
            request["sourceAgentId"].as_str(),
            source.map(str::trim).filter(|id| !id.is_empty())
        );
        assert!(request.get("activeTurnBehavior").is_none());
        assert!(request.get("sourceAgentServerId").is_none());
    }
}
