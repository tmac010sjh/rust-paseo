//! One immutable session envelope per published event. Only the routing token varies.
//!
//! The slot is recorded by serde while it writes the actual `null` token. It is
//! never located by searching JSON, and all escaping remains serde's job.
use std::{cell::Cell, io, ops::Range, sync::Arc};

use serde::{Serialize, Serializer, ser::SerializeMap};
use serde_json::{Map, Value};

#[derive(Debug)]
pub struct StreamCapsule {
    text: String,
    slot: Range<usize>,
    pub(crate) provider_switch: bool,
    pub(crate) rewind: bool,
    pub(crate) retirement_count: usize,
}

/// Encoded once when a subscription is installed, shared by all its agents.
#[derive(Debug)]
pub struct SubscriptionId(String);

impl SubscriptionId {
    pub fn new(id: &str) -> Self {
        Self(serde_json::to_string(id).expect("string serialization is infallible"))
    }
}

#[derive(Clone, Debug)]
pub struct PreparedStream {
    pub capsule: Arc<StreamCapsule>,
    pub subscription: Arc<SubscriptionId>,
}

impl StreamCapsule {
    /// The caller supplies the internal, validated agent_stream reply. No user
    /// Serialize implementation or fallible IO participates: Value has only string
    /// map keys and Vec writes cannot fail. A failure is an invariant violation,
    /// never a recoverable publish error after a durable commit.
    pub fn from_wire(wire: &Value) -> Self {
        let message = wire.as_object().expect("internal stream reply object");
        assert!(matches!(
            wire["type"].as_str(),
            Some("agent_stream" | "agent.timeline.rewind")
        ));
        let payload = wire["payload"]
            .as_object()
            .expect("internal stream payload");
        let position = Cell::new(0);
        let slot = Cell::new(None);
        let mut bytes = Vec::new();
        let view = Envelope {
            kind: "session",
            message: MessageView {
                message,
                payload,
                position: &position,
                slot: &slot,
            },
        };
        serde_json::to_writer(
            TrackingWriter {
                bytes: &mut bytes,
                position: &position,
            },
            &view,
        )
        .expect("trusted JSON Value into Vec is infallible");
        // The sole UTF-8 validation of the shared body. Slot boundaries surround
        // ASCII null; both replacement pieces and serde's string ID are valid UTF-8.
        let text = String::from_utf8(bytes).expect("serde JSON emits UTF-8");
        let (start, end) = slot.get().expect("serde wrote the routing slot");
        assert_eq!(&text[start..end], "null");
        Self {
            text,
            slot: start..end,
            rewind: wire["type"] == "agent.timeline.rewind",
            retirement_count: 0,
            provider_switch: wire["payload"]["event"]["type"] == "timeline"
                && wire["payload"]["event"]["item"]["type"] == "provider_switch",
        }
    }

    pub(crate) fn with_retirement_count(wire: &Value, count: usize) -> Self {
        let mut capsule = Self::from_wire(wire);
        capsule.retirement_count = count;
        capsule
    }

    pub(crate) fn legacy_rewind_view(&self) -> Value {
        let mut wire = (*self.legacy()).clone();
        if self.retirement_count > 0
            && let Some(epoch) = wire["payload"]["epoch"].as_str()
        {
            wire["payload"]["epoch"] = Value::String(format!("{epoch}.r{}", self.retirement_count));
        }
        if self.rewind {
            wire["type"] = Value::String("agent.timeline.replacement".into());
            wire["payload"]
                .as_object_mut()
                .expect("payload")
                .remove("seq");
            wire["payload"]
                .as_object_mut()
                .expect("payload")
                .remove("retireFromSeq");
        }
        wire
    }

    pub fn capacity(&self) -> usize {
        self.text.capacity()
    }

    pub fn encoded_len(&self, subscription: &SubscriptionId) -> Option<usize> {
        substituted_len(self.text.len(), self.slot.len(), subscription.0.len())
    }

    /// Check the final length before allocating any per-subscriber body.
    pub fn render(&self, subscription: &SubscriptionId, maximum: usize) -> Option<String> {
        let size = self.encoded_len(subscription)?;
        if size > maximum {
            return None;
        }
        let mut text = String::with_capacity(size);
        text.push_str(&self.text[..self.slot.start]);
        text.push_str(&subscription.0);
        text.push_str(&self.text[self.slot.end..]);
        Some(text)
    }

    /// Compatibility is deliberately paid only by old consumers. Do not cache a
    /// reconstructed DOM in the broadcast ring. Remove the constructor's token.
    pub fn legacy(&self) -> Arc<Value> {
        let mut envelope: Value = serde_json::from_str(&self.text).expect("internal capsule JSON");
        let mut message = envelope["message"].take();
        message["payload"]
            .as_object_mut()
            .expect("internal payload")
            .remove("subscriptionId");
        Arc::new(message)
    }
}

impl PreparedStream {
    pub fn render(&self, maximum: usize) -> Option<String> {
        self.capsule.render(&self.subscription, maximum)
    }
}

fn substituted_len(total: usize, slot: usize, replacement: usize) -> Option<usize> {
    total.checked_sub(slot)?.checked_add(replacement)
}

#[derive(Serialize)]
struct Envelope<T> {
    #[serde(rename = "type")]
    kind: &'static str,
    message: T,
}
struct MessageView<'a> {
    message: &'a Map<String, Value>,
    payload: &'a Map<String, Value>,
    position: &'a Cell<usize>,
    slot: &'a Cell<Option<(usize, usize)>>,
}
impl Serialize for MessageView<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.message.len()))?;
        for (key, value) in self.message {
            if key == "payload" {
                map.serialize_entry(key, &PayloadView(self))?;
            } else {
                map.serialize_entry(key, value)?;
            }
        }
        map.end()
    }
}
struct PayloadView<'a>(&'a MessageView<'a>);
impl Serialize for PayloadView<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let view = self.0;
        let mut map = serializer.serialize_map(Some(
            view.payload.len() + usize::from(!view.payload.contains_key("subscriptionId")),
        ))?;
        for (key, value) in view.payload {
            if key != "subscriptionId" {
                map.serialize_entry(key, value)?;
            }
        }
        map.serialize_entry(
            "subscriptionId",
            &Slot {
                position: view.position,
                slot: view.slot,
            },
        )?;
        map.end()
    }
}
struct Slot<'a> {
    position: &'a Cell<usize>,
    slot: &'a Cell<Option<(usize, usize)>>,
}
impl Serialize for Slot<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let start = self.position.get();
        let result = serializer.serialize_none()?;
        self.slot.set(Some((start, self.position.get())));
        Ok(result)
    }
}
struct TrackingWriter<'a> {
    bytes: &'a mut Vec<u8>,
    position: &'a Cell<usize>,
}
impl io::Write for TrackingWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.extend_from_slice(bytes);
        self.position.set(self.bytes.len());
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn length_overflow_is_rejected() {
        assert_eq!(substituted_len(3, 4, 1), None);
        assert_eq!(substituted_len(usize::MAX, 4, 5), None);
        assert_eq!(substituted_len(usize::MAX, 4, 4), Some(usize::MAX));
    }
}

#[cfg(test)]
#[path = "rewind_routing_tests.rs"]
mod rewind_routing_tests;
