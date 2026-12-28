//! Provider-independent, per-agent state and timeline prototype.

use serde_json::Value;
use std::{collections::hash_map::Entry, sync::Arc};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::sharded::ShardedIndex;
use crate::timeline::{
    Timeline, TimelineCursor, TimelineEntry, TimelineError, TimelineLimits, TimelinePage,
    TimelineSubscription, encoded_size,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentPhase {
    Idle,
    Running,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentSnapshot {
    pub id: String,
    pub provider: String,
    pub cwd: String,
    pub workspace_id: Option<String>,
    pub title: Option<String>,
    pub phase: AgentPhase,
    pub archived: bool,
    pub revision: u64,
}

#[derive(Clone, Debug)]
pub struct NewAgent {
    pub id: String,
    pub provider: String,
    pub cwd: String,
    pub workspace_id: Option<String>,
    pub title: Option<String>,
}

/// Opaque process-generation fence. Tokens cannot be reused on a different Agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunToken {
    identity: Uuid,
    generation: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ManagerError {
    #[error("agent already exists")]
    AlreadyExists,
    #[error("agent not found")]
    NotFound,
    #[error("id, provider and cwd must be nonempty")]
    InvalidAgent,
    #[error("agent is archived")]
    Archived,
    #[error("agent is already running")]
    Busy,
    #[error("stale provider generation")]
    StaleRun,
    #[error("agent generation space exhausted")]
    GenerationExhausted,
    #[error(transparent)]
    Timeline(#[from] TimelineError),
}

struct AgentCell {
    snapshot: AgentSnapshot,
    identity: Uuid,
    generation: u64,
    timeline: Timeline,
}

impl AgentCell {
    fn check_run(&self, token: RunToken) -> Result<(), ManagerError> {
        if self.snapshot.archived {
            return Err(ManagerError::Archived);
        }
        if self.snapshot.phase != AgentPhase::Running
            || token.identity != self.identity
            || token.generation != self.generation
        {
            return Err(ManagerError::StaleRun);
        }
        Ok(())
    }
}

pub struct AgentManager {
    agents: ShardedIndex<String, Arc<Mutex<AgentCell>>>,
    limits: TimelineLimits,
    phases: tokio::sync::watch::Sender<()>,
}

impl Default for AgentManager {
    fn default() -> Self {
        Self::new(32, TimelineLimits::default())
    }
}

impl AgentManager {
    pub fn new(shards: usize, limits: TimelineLimits) -> Self {
        Self {
            agents: ShardedIndex::new(shards),
            limits,
            phases: tokio::sync::watch::channel(()).0,
        }
    }

    pub(crate) fn subscribe_phases(&self) -> tokio::sync::watch::Receiver<()> {
        self.phases.subscribe()
    }

    pub async fn create(&self, new: NewAgent) -> Result<AgentSnapshot, ManagerError> {
        if new.id.is_empty() || new.provider.is_empty() || new.cwd.is_empty() {
            return Err(ManagerError::InvalidAgent);
        }
        let snapshot = AgentSnapshot {
            id: new.id,
            provider: new.provider,
            cwd: new.cwd,
            workspace_id: new.workspace_id,
            title: new.title,
            phase: AgentPhase::Idle,
            archived: false,
            revision: 0,
        };
        let cell = Arc::new(Mutex::new(AgentCell {
            snapshot: snapshot.clone(),
            identity: Uuid::new_v4(),
            generation: 0,
            timeline: Timeline::new(self.limits),
        }));
        let created = self
            .agents
            .write(&snapshot.id, |shard| {
                match shard.entry(snapshot.id.clone()) {
                    Entry::Vacant(entry) => {
                        entry.insert(cell);
                        Ok(snapshot.clone())
                    }
                    Entry::Occupied(_) => Err(ManagerError::AlreadyExists),
                }
            })
            .await?;
        // Storage commits before the live cell is installed. A racing observer
        // that skipped the incomplete pair gets another wakeup here.
        let _ = self.phases.send(());
        Ok(created)
    }

    async fn cell(&self, id: &str) -> Result<Arc<Mutex<AgentCell>>, ManagerError> {
        self.agents
            .read(&id.to_owned(), |value| value.cloned())
            .await
            .ok_or(ManagerError::NotFound)
    }

    pub async fn get(&self, id: &str) -> Result<AgentSnapshot, ManagerError> {
        Ok(self.cell(id).await?.lock().await.snapshot.clone())
    }

    /// Per-shard then per-agent snapshots; no global lock or sort while locked.
    pub async fn list(&self, include_archived: bool) -> Vec<AgentSnapshot> {
        let cells = self.agents.collect(Arc::clone).await;
        let mut snapshots = Vec::with_capacity(cells.len());
        for cell in cells {
            let snapshot = cell.lock().await.snapshot.clone();
            if include_archived || !snapshot.archived {
                snapshots.push(snapshot);
            }
        }
        snapshots.sort_by(|a, b| a.id.cmp(&b.id));
        snapshots
    }

    pub async fn begin_run(&self, id: &str) -> Result<RunToken, ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if cell.snapshot.archived {
            return Err(ManagerError::Archived);
        }
        if cell.snapshot.phase == AgentPhase::Running {
            return Err(ManagerError::Busy);
        }
        cell.generation = cell
            .generation
            .checked_add(1)
            .ok_or(ManagerError::GenerationExhausted)?;
        cell.snapshot.phase = AgentPhase::Running;
        cell.snapshot.revision += 1;
        let _ = self.phases.send(());
        Ok(RunToken {
            identity: cell.identity,
            generation: cell.generation,
        })
    }

    /// Atomically fence a running generation and return its pre-cancel snapshot.
    /// A missing snapshot means there was no active turn to cancel, so callers
    /// must leave the persisted settled lifecycle untouched.
    pub async fn cancel_if_running(&self, id: &str) -> Result<Option<AgentSnapshot>, ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if cell.snapshot.archived || cell.snapshot.phase != AgentPhase::Running {
            return Ok(None);
        }
        let running = cell.snapshot.clone();
        self.mark_idle(&mut cell.snapshot);
        Ok(Some(running))
    }

    fn mark_idle(&self, snapshot: &mut AgentSnapshot) {
        snapshot.phase = AgentPhase::Idle;
        snapshot.revision += 1;
        let _ = self.phases.send(());
    }

    /// This fences provider output only; process cancellation belongs to the adapter.
    pub async fn cancel(&self, id: &str) -> Result<AgentSnapshot, ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if cell.snapshot.phase == AgentPhase::Running {
            self.mark_idle(&mut cell.snapshot);
        }
        Ok(cell.snapshot.clone())
    }

    /// Durable event writers call this inside their per-agent command order.
    pub async fn validate_run(&self, id: &str, token: RunToken) -> Result<(), ManagerError> {
        self.cell(id).await?.lock().await.check_run(token)
    }

    pub async fn finish_run(&self, id: &str, token: RunToken) -> Result<(), ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        cell.check_run(token)?;
        self.mark_idle(&mut cell.snapshot);
        Ok(())
    }

    pub async fn archive(&self, id: &str) -> Result<AgentSnapshot, ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if !cell.snapshot.archived {
            cell.snapshot.archived = true;
            cell.snapshot.phase = AgentPhase::Idle;
            cell.snapshot.revision += 1;
        }
        Ok(cell.snapshot.clone())
    }

    pub async fn unarchive(&self, id: &str) -> Result<AgentSnapshot, ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if cell.snapshot.archived {
            cell.generation = cell
                .generation
                .checked_add(1)
                .ok_or(ManagerError::GenerationExhausted)?;
            cell.snapshot.archived = false;
            cell.snapshot.phase = AgentPhase::Idle;
            cell.snapshot.revision += 1;
        }
        Ok(cell.snapshot.clone())
    }

    /// Restore the provider after durable switch registry repair. A running
    /// generation must be canceled by the lifecycle owner before repair.
    pub(crate) async fn restore_provider(
        &self,
        id: &str,
        provider: &str,
    ) -> Result<(), ManagerError> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if cell.snapshot.phase == AgentPhase::Running {
            return Err(ManagerError::Busy);
        }
        if cell.snapshot.provider != provider {
            cell.generation = cell
                .generation
                .checked_add(1)
                .ok_or(ManagerError::GenerationExhausted)?;
            cell.snapshot.provider = provider.into();
            cell.snapshot.revision += 1;
        }
        Ok(())
    }

    pub async fn remove(&self, id: &str) {
        self.agents
            .write(&id.to_owned(), |shard| {
                shard.remove(id);
            })
            .await;
    }

    /// Persisted/system rows use None; provider output must pass a current token.
    pub async fn append(
        &self,
        id: &str,
        run: Option<RunToken>,
        payload: Value,
    ) -> Result<Arc<TimelineEntry>, ManagerError> {
        let bytes = encoded_size(
            &payload,
            self.limits
                .event_bytes
                .get()
                .min(self.limits.history_bytes.get()),
        )?;
        let cell = self.cell(id).await?;
        let mut cell = cell.lock().await;
        if cell.snapshot.archived {
            return Err(ManagerError::Archived);
        }
        if let Some(token) = run {
            cell.check_run(token)?;
        }
        let entry = cell.timeline.append(payload, bytes)?;
        cell.snapshot.revision += 1;
        Ok(entry)
    }

    pub async fn timeline(
        &self,
        id: &str,
        after: Option<&TimelineCursor>,
    ) -> Result<TimelinePage, ManagerError> {
        Ok(self.cell(id).await?.lock().await.timeline.page(after))
    }

    pub async fn subscribe(
        &self,
        id: &str,
        after: Option<&TimelineCursor>,
    ) -> Result<TimelineSubscription, ManagerError> {
        Ok(self.cell(id).await?.lock().await.timeline.subscribe(after))
    }
}

#[cfg(test)]
#[path = "manager_boundary_tests.rs"]
mod manager_boundary_tests;
