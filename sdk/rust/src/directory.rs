use crate::{Error, Event, Gap, Result, wire::Request};
use serde_json::{Value, json};

/// Unfiltered, foreground directory. A cursor is valid only for its original scope.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Directory {
    Workspaces,
    Agents,
}

struct Cursor {
    generation: String,
    seq: u64,
}

pub(crate) struct Watch {
    family: Directory,
    subscription: Option<String>,
    cursor: Option<Cursor>,
}

impl Watch {
    pub fn new(family: Directory) -> Self {
        Self {
            family,
            subscription: None,
            cursor: None,
        }
    }

    pub fn request(&self, features: &Value) -> Result<Request> {
        if features["ownedSubscriptions"] != true {
            return Err(Error::Unsupported);
        }
        let mut request = match self.family {
            Directory::Workspaces => json!({"type":"fetch_workspaces_request","subscribe":{}}),
            // v0.21 requires active (and no filter) for a sequenced agent read.
            // Keep the same scope even when reconnecting without directorySync.
            Directory::Agents => {
                json!({"type":"fetch_agents_request","scope":"active","subscribe":{}})
            }
        };
        if features["directorySync"] == true {
            request["sync"] = match &self.cursor {
                Some(c) => json!({"generation":c.generation,"afterSeq":c.seq}),
                None => json!({}),
            };
        }
        Request::new(request)
    }

    pub fn bind(&mut self, features: &Value, payload: Value) -> Result<Vec<Event>> {
        let id = payload["subscriptionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(Error::Protocol)?;
        let sync = &payload["sync"];
        let changes = sync["mode"] == "changes";
        let next = if features["directorySync"] == true && !sync.is_null() {
            if payload["pageInfo"]["hasMore"] != false || (!changes && sync["mode"] != "snapshot") {
                return Err(Error::Protocol);
            }
            Some(Cursor {
                generation: sync["generation"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or(Error::Protocol)?
                    .to_owned(),
                seq: sync["headSeq"].as_u64().ok_or(Error::Protocol)?,
            })
        } else {
            None
        };
        let mut events = Vec::new();
        if changes {
            // A delta for a different generation is never a replacement snapshot.
            match (&self.cursor, &next) {
                (Some(old), Some(new))
                    if old.generation == new.generation && old.seq <= new.seq => {}
                _ => return Err(Error::Protocol),
            }
        } else if self.subscription.is_some() {
            let gap = if next.is_none() {
                Gap::NoDirectorySync
            } else {
                Gap::Snapshot {
                    reason: sync["reason"].as_str().unwrap_or("snapshot").to_owned(),
                }
            };
            events.push(Event::Gap(gap));
        }
        self.subscription = Some(id.to_owned());
        self.cursor = next;
        events.push(if changes {
            Event::Changes(payload.into())
        } else {
            Event::Snapshot(payload.into())
        });
        Ok(events)
    }

    pub fn route(&mut self, mut message: Value, mut emit: impl FnMut(Event)) {
        let kind = match self.family {
            Directory::Workspaces => "workspace_update",
            Directory::Agents => "agent_update",
        };
        if message["type"] == kind
            && self.subscription.is_some()
            && message["payload"]["subscriptionId"].as_str() == self.subscription.as_deref()
        {
            self.update(message["payload"].take(), emit);
        } else {
            emit(Event::Message(message.into()));
        }
    }

    fn update(&mut self, payload: Value, mut emit: impl FnMut(Event)) {
        if let Some(c) = &mut self.cursor {
            match payload["seq"]
                .as_u64()
                .filter(|_| payload["generation"] == c.generation)
            {
                Some(seq) if seq <= c.seq => return,
                Some(seq) if seq == c.seq + 1 => c.seq = seq,
                // Visibility filtering may skip a sequence. Never checkpoint over
                // an unproven interval: invalidate and request a snapshot next time.
                _ => {
                    self.cursor = None;
                    emit(Event::Gap(Gap::Sequence));
                }
            }
        }
        emit(Event::Update(payload.into()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn never_advance_over_a_gap_or_downgrade() {
        let mut watch = Watch::new(Directory::Agents);
        let caps = json!({"ownedSubscriptions":true,"directorySync":true});
        let legacy = json!({"ownedSubscriptions":true,"directorySync":false});
        assert!(matches!(watch.request(&json!({})), Err(Error::Unsupported)));
        let request = |watch: &Watch, features: &Value| {
            let frame: Value =
                serde_json::from_str(&watch.request(features).unwrap().frame).unwrap();
            frame["message"].clone()
        };
        let mut payload = json!({"subscriptionId":"a","sync":{"generation":"g","headSeq":5,"mode":"snapshot"},"pageInfo":{"hasMore":false}});
        watch.bind(&caps, payload.clone()).unwrap();
        assert_eq!(request(&watch, &caps)["sync"]["afterSeq"], 5);
        let fallback = request(&watch, &legacy);
        assert!(fallback.get("sync").is_none());
        assert_eq!(fallback["scope"], "active");
        let mut events = vec![];
        for seq in [5, 6, 6, 9] {
            watch.update(json!({"seq":seq,"generation":"g"}), |e| events.push(e));
        }
        assert!(matches!(
            &events[..],
            [
                Event::Update(_),
                Event::Gap(Gap::Sequence),
                Event::Update(_)
            ]
        ));
        assert_eq!(request(&watch, &caps)["sync"], json!({}));
        payload["sync"]["mode"] = json!("changes");
        assert!(matches!(watch.bind(&caps, payload), Err(Error::Protocol)));
    }
}
