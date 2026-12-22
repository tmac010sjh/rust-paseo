//! Multi-host federation contract and deterministic, read-only snapshot aggregation.
//!
//! This module contains no transport, credential secrets, persistence, or remote
//! mutation APIs. See `docs/prd/multi-host-federation.md` for the contract.

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    Developer,
    Database,
    Sjc,
    Other,
}

/// Public discovery metadata. `endpoint` is an address only, never a credential.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationNode {
    pub node_id: String,
    pub display_name: String,
    pub role: NodeRole,
    pub labels: BTreeSet<String>,
    pub endpoint: Option<String>,
    pub protocol_version: String,
    pub discovered_at_ms: u64,
    pub expires_at_ms: u64,
}

impl FederationNode {
    pub fn validate(&self) -> Result<(), FederationError> {
        validate_identifier("node_id", &self.node_id)?;
        validate_text("display_name", &self.display_name, 128)?;
        validate_text("protocol_version", &self.protocol_version, 32)?;
        if self.expires_at_ms <= self.discovered_at_ms {
            return Err(FederationError::InvalidExpiry);
        }
        if let Some(endpoint) = &self.endpoint {
            validate_text("endpoint", endpoint, 512)?;
        }
        for label in &self.labels {
            validate_label(label)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteIntent {
    /// Every label must be present on the chosen node.
    pub required_labels: BTreeSet<String>,
    pub preferred_node_id: Option<String>,
}

/// A connected and unexpired node is eligible. Preferred node wins, then node id.
pub fn select_route(
    snapshots: &[FederationNodeSnapshot],
    intent: &RouteIntent,
    now_ms: u64,
) -> Result<Option<String>, FederationError> {
    for label in &intent.required_labels {
        validate_label(label)?;
    }
    if let Some(id) = &intent.preferred_node_id {
        validate_identifier("preferred_node_id", id)?;
    }
    let mut candidates = Vec::new();
    for snapshot in snapshots {
        snapshot.node.validate()?;
        if snapshot.link_state == LinkState::Connected
            && snapshot.node.expires_at_ms > now_ms
            && intent.required_labels.is_subset(&snapshot.node.labels)
        {
            candidates.push(snapshot.node.node_id.as_str());
        }
    }
    candidates.sort_unstable();
    Ok(intent
        .preferred_node_id
        .as_deref()
        .filter(|preferred| candidates.contains(preferred))
        .or_else(|| candidates.first().copied())
        .map(str::to_owned))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkState {
    Connected,
    Degraded,
    Disconnected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Starting,
    Running,
    Waiting,
    Completed,
    Failed,
    Archived,
}

/// Metadata-only Agent record; deliberately has no command or mutation methods.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSummary {
    pub agent_id: String,
    pub node_id: String,
    pub state: AgentState,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineRecord {
    pub event_id: String,
    pub agent_id: String,
    pub node_id: String,
    pub timestamp_ms: u64,
    pub kind: String,
    pub summary: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationNodeSnapshot {
    pub node: FederationNode,
    pub link_state: LinkState,
    pub observed_at_ms: u64,
    pub agents: Vec<AgentSummary>,
    pub timeline: Vec<TimelineRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeFreshness {
    pub node_id: String,
    pub link_state: LinkState,
    pub observed_at_ms: u64,
    pub stale: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentView {
    pub stale: bool,
    #[serde(flatten)]
    pub agent: AgentSummary,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineView {
    pub stale: bool,
    #[serde(flatten)]
    pub event: TimelineRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederatedReadView {
    pub generated_at_ms: u64,
    /// True when any included source is stale or disconnected.
    pub partial: bool,
    pub nodes: Vec<NodeFreshness>,
    pub agents: Vec<AgentView>,
    pub timeline: Vec<TimelineView>,
}

/// Aggregate cached snapshots without contacting nodes or changing remote state.
pub fn aggregate_read_only(
    snapshots: &[FederationNodeSnapshot],
    now_ms: u64,
    max_age_ms: u64,
) -> Result<FederatedReadView, FederationError> {
    let mut seen_nodes = BTreeSet::new();
    let mut nodes = Vec::with_capacity(snapshots.len());
    let mut agents = Vec::new();
    let mut timeline = Vec::new();
    for snapshot in snapshots {
        snapshot.node.validate()?;
        let node_id = &snapshot.node.node_id;
        if !seen_nodes.insert(node_id.clone()) {
            return Err(FederationError::DuplicateNode(node_id.clone()));
        }
        if snapshot.observed_at_ms > now_ms {
            return Err(FederationError::ObservationInFuture(node_id.clone()));
        }
        let stale = snapshot.link_state != LinkState::Connected
            || snapshot.node.expires_at_ms <= now_ms
            || now_ms.saturating_sub(snapshot.observed_at_ms) > max_age_ms;
        nodes.push(NodeFreshness {
            node_id: node_id.clone(),
            link_state: snapshot.link_state,
            observed_at_ms: snapshot.observed_at_ms,
            stale,
        });
        for agent in &snapshot.agents {
            validate_identifier("agent_id", &agent.agent_id)?;
            if agent.node_id != *node_id {
                return Err(FederationError::RecordNodeMismatch {
                    record_id: agent.agent_id.clone(),
                    expected_node_id: node_id.clone(),
                });
            }
            agents.push(AgentView {
                stale,
                agent: agent.clone(),
            });
        }
        for event in &snapshot.timeline {
            validate_identifier("event_id", &event.event_id)?;
            validate_identifier("agent_id", &event.agent_id)?;
            validate_text("timeline kind", &event.kind, 64)?;
            validate_text("timeline summary", &event.summary, 512)?;
            if event.node_id != *node_id {
                return Err(FederationError::RecordNodeMismatch {
                    record_id: event.event_id.clone(),
                    expected_node_id: node_id.clone(),
                });
            }
            timeline.push(TimelineView {
                stale,
                event: event.clone(),
            });
        }
    }
    nodes.sort_by(|left, right| left.node_id.cmp(&right.node_id));
    agents.sort_by(|left, right| {
        (&left.agent.node_id, &left.agent.agent_id)
            .cmp(&(&right.agent.node_id, &right.agent.agent_id))
    });
    timeline.sort_by(|left, right| {
        (
            left.event.timestamp_ms,
            &left.event.node_id,
            &left.event.event_id,
        )
            .cmp(&(
                right.event.timestamp_ms,
                &right.event.node_id,
                &right.event.event_id,
            ))
    });
    let partial = nodes.iter().any(|node| node.stale);
    Ok(FederatedReadView {
        generated_at_ms: now_ms,
        partial,
        nodes,
        agents,
        timeline,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadGrant {
    NodeDiscover,
    AgentRead,
    TimelineRead,
}

/// Capability claims only. Secret material belongs to a transport credential store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationCredentialClaims {
    pub credential_id: String,
    /// The receiving/audience host issues this inbound read-only capability.
    pub issuer_node_id: String,
    pub subject_node_id: String,
    pub audience_node_id: String,
    pub grants: BTreeSet<ReadGrant>,
    pub not_before_ms: u64,
    pub expires_at_ms: u64,
}

impl FederationCredentialClaims {
    pub fn validate(&self, now_ms: u64) -> Result<(), FederationError> {
        validate_identifier("credential_id", &self.credential_id)?;
        validate_identifier("issuer_node_id", &self.issuer_node_id)?;
        validate_identifier("subject_node_id", &self.subject_node_id)?;
        validate_identifier("audience_node_id", &self.audience_node_id)?;
        if self.issuer_node_id != self.audience_node_id
            || self.subject_node_id == self.audience_node_id
        {
            return Err(FederationError::InvalidCredentialDirection);
        }
        if self.grants.is_empty() {
            return Err(FederationError::EmptyGrants);
        }
        if self.expires_at_ms <= self.not_before_ms || now_ms < self.not_before_ms {
            return Err(FederationError::InvalidCredentialWindow);
        }
        if now_ms >= self.expires_at_ms {
            return Err(FederationError::ExpiredCredential);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FederationError {
    InvalidField(&'static str),
    InvalidExpiry,
    InvalidCredentialDirection,
    EmptyGrants,
    InvalidCredentialWindow,
    ExpiredCredential,
    DuplicateNode(String),
    ObservationInFuture(String),
    RecordNodeMismatch {
        record_id: String,
        expected_node_id: String,
    },
}

impl fmt::Display for FederationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidField(field) => write!(f, "invalid federation {field}"),
            Self::InvalidExpiry => f.write_str("invalid federation node expiry"),
            Self::InvalidCredentialDirection => {
                f.write_str("invalid federation credential direction")
            }
            Self::EmptyGrants => f.write_str("federation credential grants must not be empty"),
            Self::InvalidCredentialWindow => f.write_str("invalid federation credential window"),
            Self::ExpiredCredential => f.write_str("federation credential has expired"),
            Self::DuplicateNode(_) => f.write_str("duplicate federation node snapshot"),
            Self::ObservationInFuture(_) => f.write_str("federation observation is in the future"),
            Self::RecordNodeMismatch { .. } => {
                f.write_str("federation record node does not match snapshot")
            }
        }
    }
}

impl std::error::Error for FederationError {}

fn validate_identifier(field: &'static str, value: &str) -> Result<(), FederationError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return Err(FederationError::InvalidField(field));
    }
    Ok(())
}

fn validate_label(value: &str) -> Result<(), FederationError> {
    if value.is_empty()
        || value.len() > 64
        || !value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
        })
    {
        return Err(FederationError::InvalidField("label"));
    }
    Ok(())
}

fn validate_text(field: &'static str, value: &str, max_len: usize) -> Result<(), FederationError> {
    if value.is_empty() || value.len() > max_len || value.chars().any(char::is_control) {
        return Err(FederationError::InvalidField(field));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
