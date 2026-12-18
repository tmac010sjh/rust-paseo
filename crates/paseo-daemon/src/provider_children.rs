//! Read persisted provider children without resuming a provider or exposing retired histories.
use serde_json::{Value, json};

use crate::dispatch::{DispatchError, Result, SessionDispatcher, reply, text};

impl SessionDispatcher {
    fn visible_child_parent(&self, parent: &str) -> std::result::Result<(), String> {
        match self.storage().agents.get(parent) {
            None => Err(format!("Agent not found: {parent}")),
            Some(record) if record.extra.get("internal") == Some(&Value::Bool(true)) => {
                Err(format!("Unknown agent '{parent}'"))
            }
            Some(_) => Ok(()),
        }
    }

    pub(crate) async fn list_provider_children(&self, request: &Value) -> Result<Value> {
        let parent = text(request, "parentAgentId")?;
        let mut payload = json!({"requestId":request["requestId"],"parentAgentId":parent,"subagents":[],"error":null});
        match self.visible_child_parent(parent) {
            Err(error) => payload["error"] = json!(error),
            Ok(()) => match self.storage().timelines.children_snapshot(parent).await {
                Ok(children) => payload["subagents"] = json!(children.list()),
                Err(error) => payload["error"] = json!(DispatchError::from(error).message),
            },
        }
        Ok(reply("agent.provider_subagents.list.response", payload))
    }

    pub(crate) async fn fetch_provider_child(&self, request: &Value) -> Result<Value> {
        let parent = text(request, "parentAgentId")?;
        let child = text(request, "subagentId")?;
        let cursor = request.get("cursor");
        let direction = request["direction"]
            .as_str()
            .unwrap_or(if cursor.is_some() { "after" } else { "tail" });
        let mut payload = json!({"requestId":request["requestId"],"parentAgentId":parent,"subagentId":child,
            "provider":null,"direction":direction,"epoch":"","reset":false,"staleCursor":false,"gap":false,
            "window":{"minSeq":0,"maxSeq":0,"nextSeq":0},"hasOlder":false,"hasNewer":false,"rows":[],"error":null});
        let read = async {
            self.visible_child_parent(parent)?;
            self.timeline
                .fetch_child(request)
                .await
                .map_err(|error| error.message.into_owned())
        }
        .await;
        match read {
            Ok(page) => payload.as_object_mut().expect("object").extend(page),
            Err(error) => payload["error"] = json!(error),
        }
        Ok(reply(
            "agent.provider_subagents.timeline.get.response",
            payload,
        ))
    }
}
