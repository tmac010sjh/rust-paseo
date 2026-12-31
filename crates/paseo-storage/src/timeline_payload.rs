//! Immutable, process-private overflow for projected item bodies. Offsets never
//! change, so a shared arena can outlive both its writer and newer snapshots.
use std::{
    borrow::Cow,
    fs::File,
    os::unix::fs::{FileExt, PermissionsExt},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::{Result, StorageError};

#[derive(Debug)]
pub(super) struct Arena {
    file: File,
    next: AtomicU64,
}

impl Arena {
    pub(super) fn full(&self) -> bool {
        self.next.load(Ordering::Relaxed) >= 8 * 1024 * 1024
    }

    pub(super) fn new() -> Result<Arc<Self>> {
        let file = tempfile::tempfile()?;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        Ok(Arc::new(Self {
            file,
            next: AtomicU64::new(0),
        }))
    }
}

#[derive(Clone, Debug)]
struct Cold {
    arena: Arc<Arena>,
    offset: u64,
    len: usize,
}

#[derive(Clone, Debug)]
pub(super) struct Payload(Body);

#[derive(Clone, Debug)]
enum Body {
    Json(JsonBody),
    Assistant(Assistant),
}

#[derive(Clone, Debug)]
struct JsonBody {
    // Cold values retain only the fields consulted by the reduction index.
    value: Value,
    cold: Option<Cold>,
}

#[derive(Clone, Debug, Serialize)]
struct Assistant {
    #[serde(rename = "type")]
    kind: &'static str,
    text: String,
    #[serde(rename = "messageId", skip_serializing_if = "Option::is_none")]
    message_id: Option<Value>,
}

impl From<Value> for Payload {
    fn from(mut value: Value) -> Self {
        // Preserve byte order and unknown fields. Only the exact protocol
        // representation can discard its per-row map and repeated keys.
        if let Value::Object(fields) = &mut value
            && fields.get("type").and_then(Value::as_str) == Some("assistant_message")
            && fields.get("text").is_some_and(Value::is_string)
            && (fields.keys().map(String::as_str).eq(["type", "text"])
                || (fields
                    .keys()
                    .map(String::as_str)
                    .eq(["type", "text", "messageId"])
                    && fields["messageId"].is_string()))
            && let Some(Value::String(text)) = fields.shift_remove("text")
        {
            return Self(Body::Assistant(Assistant {
                kind: "assistant_message",
                text,
                message_id: fields.shift_remove("messageId"),
            }));
        }
        Self(Body::Json(JsonBody { value, cold: None }))
    }
}

impl Payload {
    pub(super) fn kind(&self) -> &str {
        match &self.0 {
            Body::Assistant(a) => a.kind,
            Body::Json(b) => b.value["type"].as_str().unwrap_or(""),
        }
    }

    pub(super) fn message_id(&self) -> Option<&Value> {
        match &self.0 {
            Body::Assistant(a) => a.message_id.as_ref(),
            Body::Json(b) => b.value.get("messageId"),
        }
    }

    /// Only tools, plugins and user prompts have indexed action metadata.
    pub(super) fn metadata(&self) -> &Value {
        match &self.0 {
            Body::Json(b) => &b.value,
            Body::Assistant(_) => &Value::Null,
        }
    }

    pub(super) fn load(&self) -> Result<Cow<'_, Value>> {
        match &self.0 {
            Body::Json(b) => b.load(),
            Body::Assistant(a) => Ok(Cow::Owned(serde_json::to_value(a)?)),
        }
    }

    pub(super) fn spill(&mut self, arena: &Arc<Arena>) -> Result<usize> {
        match &mut self.0 {
            Body::Json(b) => b.spill(arena),
            Body::Assistant(a) => {
                let mut b = JsonBody {
                    value: serde_json::to_value(a)?,
                    cold: None,
                };
                let saved = b.spill(arena)?;
                if saved > 0 {
                    self.0 = Body::Json(b);
                }
                Ok(saved)
            }
        }
    }
}

impl JsonBody {
    pub(super) fn load(&self) -> Result<Cow<'_, Value>> {
        let Some(cold) = &self.cold else {
            return Ok(Cow::Borrowed(&self.value));
        };
        let mut bytes = vec![0; cold.len];
        cold.arena.file.read_exact_at(&mut bytes, cold.offset)?;
        Ok(Cow::Owned(serde_json::from_slice(&bytes)?))
    }

    /// Write before replacing the hot value. A failed write leaves it intact;
    /// unused reserved bytes have no references and cannot affect older views.
    pub(super) fn spill(&mut self, arena: &Arc<Arena>) -> Result<usize> {
        if self.cold.is_some() {
            return Ok(0);
        }
        let mut metadata = serde_json::Map::new();
        for key in [
            "type",
            "callId",
            "name",
            "messageId",
            "clientMessageId",
            "pluginId",
            "id",
        ] {
            if let Some(value) = self.value.get(key) {
                metadata.insert(key.into(), value.clone());
            }
        }
        let metadata = Value::Object(metadata);
        let bytes = serde_json::to_vec(&self.value).expect("JSON item");
        let metadata_len = serde_json::to_vec(&metadata).expect("JSON metadata").len();
        // Avoid disk entries that cost more metadata than they save.
        if bytes.len() <= metadata_len + 128 {
            return Ok(0);
        }
        let offset = arena
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |offset| {
                offset.checked_add(bytes.len() as u64)
            })
            .map_err(|_| StorageError::Invalid("projection overflow exceeds file limit"))?;
        arena.file.write_all_at(&bytes, offset)?;
        let saved = bytes.len() - metadata_len;
        self.value = metadata;
        self.cold = Some(Cold {
            arena: arena.clone(),
            offset,
            len: bytes.len(),
        });
        Ok(saved)
    }
}

impl Serialize for Payload {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if let Body::Assistant(a) = &self.0 {
            return a.serialize(serializer);
        }
        self.load()
            .map_err(|_| serde::ser::Error::custom("projection overflow read failed"))?
            .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Payload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Value::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn assistant_projection_keeps_bytes_identity_and_pinned_spill() {
        let arena = Arena::new().unwrap();
        for v in [
            json!({"type":"assistant_message","text":"甲🙂".repeat(300)}),
            json!({"type":"assistant_message","text":"quoted\n".repeat(300),"messageId":""}),
            json!({"type":"assistant_message","text":"xyz".repeat(300),"messageId":"abc"}),
        ] {
            let bytes = serde_json::to_vec(&v).unwrap();
            let mut payload = Payload::from(v.clone());
            assert!(matches!(payload.0, Body::Assistant(_)));
            let pinned = payload.clone();
            assert!(payload.spill(&arena).unwrap() > 0);
            for row in [&payload, &pinned] {
                assert_eq!(row.kind(), "assistant_message");
                assert_eq!(row.message_id(), v.get("messageId"));
                assert_eq!(serde_json::to_vec(row).unwrap(), bytes);
                assert_eq!(row.load().unwrap().as_ref(), &v);
            }
            assert_eq!(payload.spill(&arena).unwrap(), 0);
        }
    }

    #[test]
    fn noncanonical_assistant_values_preserve_fields_and_order() {
        for v in [
            json!({"text":"x","type":"assistant_message"}),
            json!({"type":"assistant_message","text":"x","messageId":null}),
            json!({"type":"assistant_message","text":"x","extra":{"n":1}}),
            json!({"type":"assistant_message","text":42}),
            json!({"type":"reasoning","text":"x"}),
        ] {
            let payload = Payload::from(v.clone());
            assert!(matches!(payload.0, Body::Json(_)));
            assert_eq!(
                serde_json::to_vec(&payload).unwrap(),
                serde_json::to_vec(&v).unwrap()
            );
        }
    }

    #[test]
    fn overflow_write_error_preserves_the_hot_body_and_old_read_version() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("read-only-arena");
        std::fs::write(&path, b"untouched").unwrap();
        let arena = Arc::new(Arena {
            file: File::open(&path).unwrap(),
            next: AtomicU64::new(0),
        });
        let value = json!({"type":"assistant_message","text":"x".repeat(10000)});
        let mut payload = Payload::from(value.clone());
        let old = payload.clone();
        assert!(payload.spill(&arena).is_err());
        assert_eq!(&*payload.load().unwrap(), &value);
        assert_eq!(&*old.load().unwrap(), &value);
        assert_eq!(std::fs::read(&path).unwrap(), b"untouched");
        assert!(matches!(payload.0, Body::Assistant(_)));
    }

    #[test]
    fn anonymous_arena_is_private_and_read_failures_are_errors_not_panics() {
        use std::os::unix::fs::MetadataExt;
        let arena = Arena::new().unwrap();
        let metadata = arena.file.metadata().unwrap();
        assert_eq!(metadata.nlink(), 0);
        assert_eq!(metadata.mode() & 0o777, 0o600);
        let mut payload = Payload::from(json!({"type":"reasoning","text":"secret".repeat(2000)}));
        payload.spill(&arena).unwrap();
        let frozen = payload.clone();
        let hot = frozen.load().unwrap().into_owned();
        assert_eq!(hot["text"].as_str().unwrap().len(), 12000);
        arena.file.set_len(0).unwrap();
        assert!(frozen.load().is_err());
        assert!(serde_json::to_value(&frozen).is_err());
    }
}
