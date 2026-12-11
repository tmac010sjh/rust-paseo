use std::{collections::HashMap, num::NonZeroUsize, time::Duration};

use serde::Serialize;
use serde_json::Value;
use tokio::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ControlMessage {
    Ping,
    Pong,
    Sync {
        #[serde(rename = "connectionIds")]
        connection_ids: Vec<String>,
    },
    Connected {
        #[serde(rename = "connectionId")]
        connection_id: String,
    },
    Disconnected {
        #[serde(rename = "connectionId")]
        connection_id: String,
    },
}

impl ControlMessage {
    pub fn parse(raw: &[u8], max_bytes: usize, max_ids: usize) -> Option<Self> {
        if raw.len() > max_bytes {
            return None;
        }
        let value: Value = serde_json::from_slice(raw).ok()?;
        match value.get("type")?.as_str()? {
            "ping" => Some(Self::Ping),
            "pong" => Some(Self::Pong),
            "sync" => {
                let ids = value.get("connectionIds")?.as_array()?;
                if ids.len() > max_ids {
                    return None;
                }
                Some(Self::Sync {
                    connection_ids: ids
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|id| !id.trim().is_empty() && id.len() <= 1024)
                        .map(str::to_owned)
                        .collect(),
                })
            }
            "connected" | "disconnected" => {
                let id = value.get("connectionId")?.as_str()?.trim();
                if id.is_empty() || id.len() > 1024 {
                    return None;
                }
                let connection_id = id.to_owned();
                if value["type"] == "connected" {
                    Some(Self::Connected { connection_id })
                } else {
                    Some(Self::Disconnected { connection_id })
                }
            }
            _ => None,
        }
    }
}

/// Never reuse a token, including when an ID returns after disconnect.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionToken {
    pub connection_id: String,
    pub generation: u64,
}

impl SessionToken {
    pub fn external_session_key(&self) -> String {
        format!("session:{}", self.connection_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControlAction {
    ReplyPong,
    Open(SessionToken),
    Close(SessionToken),
}

/// Owned exclusively by the control task; no lock and no await in mutations.
pub struct ControlState {
    sessions: HashMap<String, SessionToken>,
    next_generation: u64,
    max_sessions: NonZeroUsize,
}

impl ControlState {
    pub fn new(max_sessions: NonZeroUsize) -> Self {
        Self {
            sessions: HashMap::new(),
            next_generation: 0,
            max_sessions,
        }
    }

    pub fn active_sessions(&self) -> usize {
        self.sessions.len()
    }

    pub fn apply(&mut self, message: ControlMessage) -> Vec<ControlAction> {
        match message {
            ControlMessage::Ping => vec![ControlAction::ReplyPong],
            ControlMessage::Pong => Vec::new(),
            ControlMessage::Sync { connection_ids } => connection_ids
                .into_iter()
                .filter_map(|id| self.open(id))
                .collect(),
            ControlMessage::Connected { connection_id } => {
                self.open(connection_id).into_iter().collect()
            }
            ControlMessage::Disconnected { connection_id } => self
                .sessions
                .remove(&connection_id)
                .map(ControlAction::Close)
                .into_iter()
                .collect(),
        }
    }

    fn open(&mut self, connection_id: String) -> Option<ControlAction> {
        if connection_id.trim().is_empty()
            || connection_id.len() > 1024
            || self.sessions.len() >= self.max_sessions.get()
            || self.sessions.contains_key(&connection_id)
        {
            return None;
        }
        // On exhaustion refuse new sessions instead of accepting stale tokens.
        self.next_generation = self.next_generation.checked_add(1)?;
        let token = SessionToken {
            connection_id,
            generation: self.next_generation,
        };
        self.sessions
            .insert(token.connection_id.clone(), token.clone());
        Some(ControlAction::Open(token))
    }

    pub fn complete(&mut self, token: &SessionToken) {
        if self.sessions.get(&token.connection_id) == Some(token) {
            self.sessions.remove(&token.connection_id);
        }
    }

    pub fn reset(&mut self) -> Vec<ControlAction> {
        self.sessions
            .drain()
            .map(|(_, token)| ControlAction::Close(token))
            .collect()
    }
}

/// Exponential equal jitter: half to all of each capped window. This random
/// stream is for retry spreading only; it must never be used for key material.
pub struct ReconnectBackoff {
    initial: Duration,
    maximum: Duration,
    attempt: u32,
    random_state: u64,
}

impl ReconnectBackoff {
    pub fn new(initial: Duration, maximum: Duration, seed: u64) -> Self {
        assert!(!initial.is_zero() && initial <= maximum);
        Self {
            initial,
            maximum,
            attempt: 0,
            random_state: seed.max(1),
        }
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    pub fn reset(&mut self) {
        self.attempt = 0;
    }

    pub fn next_delay(&mut self) -> Duration {
        let factor = 1u128.checked_shl(self.attempt).unwrap_or(u128::MAX);
        let window_ns = self
            .initial
            .as_nanos()
            .saturating_mul(factor)
            .min(self.maximum.as_nanos());
        let window = duration_from_nanos(window_ns);
        self.attempt = self.attempt.saturating_add(1);
        let random = (u128::from(self.next_random()) << 64) | u128::from(self.next_random());
        let half = window / 2;
        let span = (window - half).as_nanos();
        half + duration_from_nanos(random % (span + 1))
    }

    fn next_random(&mut self) -> u64 {
        self.random_state ^= self.random_state << 13;
        self.random_state ^= self.random_state >> 7;
        self.random_state ^= self.random_state << 17;
        self.random_state
    }
}

fn duration_from_nanos(nanos: u128) -> Duration {
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

pub struct ControlHealth {
    opened: Instant,
    last_seen: Instant,
    ready: bool,
    ready_timeout: Duration,
    stale_timeout: Duration,
}

impl ControlHealth {
    pub fn new(now: Instant, ready_timeout: Duration, stale_timeout: Duration) -> Self {
        Self {
            opened: now,
            last_seen: now,
            ready: false,
            ready_timeout,
            stale_timeout,
        }
    }

    /// Protocol Pong is liveness evidence, but not relay control readiness.
    pub fn observe_transport(&mut self, now: Instant) {
        self.last_seen = now;
    }

    /// Returns true exactly once, so only the first valid message resets retry.
    pub fn observe_control(&mut self, now: Instant) -> bool {
        self.last_seen = now;
        let first = !self.ready;
        self.ready = true;
        first
    }

    pub fn is_ready(&self) -> bool {
        self.ready
    }

    pub fn expired(&self, now: Instant) -> bool {
        (!self.ready && now.saturating_duration_since(self.opened) >= self.ready_timeout)
            || now.saturating_duration_since(self.last_seen) > self.stale_timeout
    }

    pub fn next_deadline(&self) -> Instant {
        let stale = self.last_seen + self.stale_timeout + Duration::from_nanos(1);
        if self.ready {
            stale
        } else {
            stale.min(self.opened + self.ready_timeout)
        }
    }
}
