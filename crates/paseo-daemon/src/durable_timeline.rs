//! Per-agent bounded single writers: durable commit precedes head changes and fanout.
use std::{
    collections::{BTreeMap, VecDeque},
    path::Path,
    sync::Arc,
    time::Duration,
};

use paseo_storage::{Storage, TimelineEntry, TimelineRow};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, broadcast, mpsc, oneshot, watch};
use uuid::Uuid;

use crate::{
    dispatch::{DispatchError, Result, now, reply},
    manager::{AgentManager, AgentPhase, ManagerError, RunToken},
    sharded::ShardedIndex,
    stream_capsule::StreamCapsule,
};

const HISTORY: usize = 512;
const HISTORY_BYTES: usize = 1024 * 1024;
const PAGE_BYTES: usize = 40 * 1024;
const TIMELINE_READER_WAIT: Duration = Duration::from_secs(5);
/// Truncation marker appended to every shortened tool payload.
const TRUNC_SUFFIX: &str = "\n...[truncated by rust-paseo]";
/// Bound for plugin appends and compact run/control events. Provider stream output uses the wider budget below.
const EVENT_BYTES: usize = 32 * 1024;
const PROVIDER_EVENT_BYTES: usize = paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES - 32 * 1024;
// Child-Agent events ride the same streamed page envelope as provider events, so
// they share its budget instead of the smaller plugin-append budget. Oversized
// sub-agent tool output is truncated and admitted, never refused: a hard 32 KiB
// child limit killed whole turns (bug-20261216-6fab6f acceptance 1/2).
const CHILD_EVENT_BYTES: usize = PROVIDER_EVENT_BYTES;
// Bounded re-fitting passes: each pass strictly shrinks the encoded event.
const SHAPE_PASSES: usize = 4;
// Keep short bursts warm, but never pin a history file (and spill arenas)
// per agent for the lifetime of the daemon. This is not a run admission limit.
const IDLE_WRITER_CACHE_SIZE: usize = 16;
const IDLE_WRITER_TTL: Duration = Duration::from_secs(2);
const COMMANDS: usize = 64;
// 16 bounded 32 KiB events leave encoding/metadata headroom below the
// storage batch's 1 MiB ceiling, even for escape-heavy payloads.
const COMMIT_ROWS: usize = 16;
pub(crate) const RUN_TEXT_ROWS: usize = COMMIT_ROWS;
pub(crate) const RUN_TEXT_BYTES: usize = EVENT_BYTES / 2;
pub(crate) const LIVE_EVENTS: usize = 128;
fn reader_capacity(cpus: usize) -> usize {
    cpus.saturating_mul(4).clamp(8, 64)
}
const TIMELINE_IDLE_UNLOAD: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct FrozenRow {
    seq: u64,
    row: Arc<RetainedRow>,
    encoded_len: usize,
}

// Reuse the exact bytes already produced for cache accounting. Keep
// receipts, structured values and unknown shapes fully materialized.
enum RetainedRow {
    Assistant(Box<[u8]>),
    Full(TimelineRow),
}

impl RetainedRow {
    fn plain_assistant(row: &TimelineRow) -> bool {
        let entry = &row.entry;
        entry.item["type"] == "assistant_message"
            && entry.item["text"].is_string()
            && entry
                .item
                .as_object()
                .is_some_and(|fields| fields.values().all(Value::is_string))
            && entry.extra.iter().all(|(key, value)| {
                matches!(key.as_str(), "provider" | "turnId" | "providerMessageId")
                    && value.is_string()
            })
    }

    fn read(&self) -> Result<std::borrow::Cow<'_, TimelineRow>> {
        use std::borrow::Cow;
        match self {
            Self::Full(row) => Ok(Cow::Borrowed(row)),
            Self::Assistant(bytes) => serde_json::from_slice(bytes)
                .map(Cow::Owned)
                .map_err(|_| DispatchError::internal("Invalid retained assistant row")),
        }
    }
}

impl FrozenRow {
    fn encode(row: TimelineRow, evicted: Option<Self>) -> Self {
        let seq = row.seq;
        if RetainedRow::plain_assistant(&row) {
            // Only recycle a slot already outside the history window. A pinned
            // snapshot must keep its exact bytes until the last reader exits.
            if let Some(mut slot) = evicted
                && let Some(RetainedRow::Assistant(buffer)) = Arc::get_mut(&mut slot.row)
            {
                let mut bytes = std::mem::take(buffer).into_vec();
                bytes.clear();
                serde_json::to_writer(&mut bytes, &row).expect("JSON row");
                slot.seq = seq;
                slot.encoded_len = bytes.len();
                *buffer = bytes.into_boxed_slice();
                return slot;
            }
            let bytes = serde_json::to_vec(&row).expect("JSON row");
            return Self {
                seq,
                encoded_len: bytes.len(),
                row: Arc::new(RetainedRow::Assistant(bytes.into_boxed_slice())),
            };
        }
        Self {
            seq,
            encoded_len: serde_json::to_vec(&row).expect("JSON row").len(),
            row: Arc::new(RetainedRow::Full(row)),
        }
    }

    fn encoded_len(&self) -> usize {
        self.encoded_len
    }
}

enum Command {
    Publish(Option<RunToken>, Value, oneshot::Sender<Result<Value>>),
    RunText(RunToken, Vec<Value>, oneshot::Sender<Result<()>>),
    Receipt(String, String, oneshot::Sender<Result<bool>>),
    Begin(Vec<(Value, String)>, oneshot::Sender<Result<RunToken>>),
    Finish(RunToken, Value, oneshot::Sender<Result<()>>),
    Cancel(Option<String>, oneshot::Sender<Result<()>>),
    Attention(
        crate::agent_attention::Mutation,
        oneshot::Sender<Result<bool>>,
    ),
    Resume(RunToken, Value, oneshot::Sender<Result<()>>),
    ConfirmPrompt(RunToken, String, String, oneshot::Sender<Result<bool>>),
    Child(RunToken, String, Value, oneshot::Sender<Result<bool>>),
    ChildActivity(oneshot::Sender<Result<Vec<Value>>>),
    Subscribe(Option<Value>, oneshot::Sender<Result<LiveTimeline>>),
    Snapshot(oneshot::Sender<Result<Snapshot>>),
    CanonicalSnapshot(oneshot::Sender<Result<CanonicalSnapshot>>),
    ProviderSwitch(switches::SwitchCommand, oneshot::Sender<Result<Value>>),
    Rewind(retirement::RewindCommand, oneshot::Sender<Result<Value>>),
}

struct State {
    loaded: bool,
    epoch: String,
    head: u64,
    bytes: usize,
    rows: VecDeque<FrozenRow>,
    receipts: runs::ReceiptFilter,
    writer: Option<paseo_storage::TimelineWriter>,
    last_commit: Option<tokio::time::Instant>,
    sender: broadcast::Sender<Arc<StreamCapsule>>,
    #[cfg(test)]
    encoded_capsules: usize,
    #[cfg(test)]
    committed_batches: usize,
    turn_id: Option<String>,
    owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    control: paseo_storage::TimelineControl,
    view: Arc<crate::timeline_projection::Projection>,
    manifest: Option<paseo_storage::TimelineSnapshot>,
    permission_updates: Option<broadcast::Sender<Arc<Value>>>,
    child_updates: Option<broadcast::Sender<Arc<Value>>>,
    running_children: BTreeMap<String, Value>,
    gauge: Option<Arc<crate::lifecycle::metrics::timeline::TimelineGauge>>,
}

impl State {
    fn new(
        owner: Option<crate::lifecycle::execution::ExecutionOwner>,
        gauge: Option<Arc<crate::lifecycle::metrics::timeline::TimelineGauge>>,
    ) -> Self {
        Self {
            loaded: false,
            epoch: Uuid::new_v4().to_string(),
            head: 0,
            bytes: 0,
            rows: VecDeque::new(),
            receipts: runs::ReceiptFilter::default(),
            writer: None,
            last_commit: None,
            sender: broadcast::channel(LIVE_EVENTS).0,
            #[cfg(test)]
            encoded_capsules: 0,
            #[cfg(test)]
            committed_batches: 0,
            turn_id: None,
            owner,
            control: paseo_storage::TimelineControl::default(),
            view: Arc::new(crate::timeline_projection::Projection::new(
                "unknown".into(),
            )),
            manifest: None,
            permission_updates: None,
            child_updates: None,
            running_children: BTreeMap::new(),
            gauge,
        }
    }

    fn refresh_metrics(&self) {
        if let Some(gauge) = &self.gauge {
            gauge.update(
                self.bytes,
                self.view.bytes(),
                self.view.size(),
                self.view.folded_rows(),
                self.sender.len(),
            );
        }
    }

    async fn next_command(
        &mut self,
        commands: &mut mpsc::Receiver<Command>,
        cache: &WriterCache,
        pending: Option<Command>,
    ) -> Option<Command> {
        // Reads must not keep the write descriptors alive indefinitely. A failed
        // commit invalidates both caches even during a turn or a queued burst.
        let write_deadline = self.last_commit.map(|last| last + cache.max_age);
        if (!self.loaded && self.manifest.is_some())
            || (self.writer.is_some()
                && write_deadline.is_none_or(|at| at <= tokio::time::Instant::now()))
        {
            self.unload();
        }
        if pending.is_some() {
            return pending;
        }
        if !self.loaded || !commands.is_empty() {
            return commands.recv().await;
        }
        if self.turn_id.is_some() {
            // In-flight turns reuse the group-commit handle outside the idle
            // budget, but still obey the original last-commit deadline.
            let Some(deadline) = write_deadline else {
                return commands.recv().await;
            };
            if let Ok(command) = tokio::time::timeout_at(deadline, commands.recv()).await {
                return command;
            }
        } else {
            // Snapshot + (JSONL writer + transaction lock). Borrow capacity
            // only during the wait. Never queue a writer behind idle readers.
            let cost = if self.writer.is_some() { 3 } else { 1 };
            let mut ttl = IDLE_WRITER_TTL.min(cache.max_age);
            if let Some(deadline) = write_deadline {
                ttl = ttl.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            }
            if let Ok(_slot) = cache.budget.try_acquire_many(cost)
                && let Ok(command) = tokio::time::timeout(ttl, commands.recv()).await
            {
                return command;
            }
        }
        self.unload();
        commands.recv().await
    }

    fn retain(&mut self, row: TimelineRow) -> Result<()> {
        if row.seq == 0 || row.seq > crate::timeline::MAX_SAFE_SEQUENCE {
            return Err(DispatchError::internal("Invalid timeline sequence"));
        }
        if self.head != 0 && row.seq != self.head + 1 {
            return Err(DispatchError::internal("Non-contiguous timeline history"));
        }
        let evicted = if self.rows.len() == HISTORY {
            let oldest = self.rows.pop_front().expect("full history");
            self.bytes -= oldest.encoded_len();
            Some(oldest)
        } else {
            None
        };
        self.receipts.observe(&row);
        let frozen = FrozenRow::encode(row, evicted);
        self.head = frozen.seq;
        self.bytes += frozen.encoded_len();
        self.rows.push_back(frozen);
        while self.bytes > HISTORY_BYTES {
            self.bytes -= self.rows.pop_front().expect("retained row").encoded_len();
        }
        Ok(())
    }

    fn unload(&mut self) {
        // Even an invalidated projection can still hold its previous manifest.
        // The active sender is intentionally cached, so reaching this path is
        // the only normal way to release the snapshot's pinned JSONL file.
        self.writer = None;
        self.last_commit = None;
        self.control = Default::default();
        self.manifest = None;
        self.view = Arc::new(crate::timeline_projection::Projection::new(
            "unknown".into(),
        ));
        self.rows.clear();
        self.receipts = runs::ReceiptFilter::default();
        self.bytes = 0;
        self.loaded = false;
        self.refresh_metrics();
    }

    async fn canonical_snapshot(&self, storage: &Storage, id: &str) -> Result<CanonicalSnapshot> {
        // A raw read needs a pinned source prefix, not an admitted projection.
        // Preserve the installed writer version when it is already available.
        let manifest = if self.loaded {
            self.manifest.clone().expect("loaded snapshot manifest")
        } else {
            storage
                .timelines
                .snapshot(id)
                .await
                .map_err(crate::timeline_projection::error)?
        };
        Ok(CanonicalSnapshot {
            manifest,
            epoch: self.epoch.clone(),
            rows: if self.loaded {
                self.rows.iter().cloned().collect()
            } else {
                vec![]
            },
        })
    }

    async fn load(&mut self, storage: &Storage, id: &str) -> Result<()> {
        if self.loaded {
            return Ok(());
        }
        let manifest = storage.timelines.snapshot(id).await?;
        let provider = storage
            .agents
            .get(id)
            .map_or_else(|| "unknown".into(), |record| record.provider.clone());
        let snapshot = manifest.clone();
        let (view, rows, receipts) = tokio::task::spawn_blocking(move || {
            let mut view = snapshot.replay(provider)?;
            view.trim_live_assistant_tail(HISTORY);
            let mut page = Page::new("tail", None, HISTORY, HISTORY_BYTES);
            let mut receipts = runs::ReceiptFilter::default();
            snapshot.scan(|row| {
                receipts.observe(row);
                page.push(row)
                    .map(|_| ())
                    .map_err(|_| paseo_storage::StorageError::Invalid("invalid canonical timeline"))
            })?;
            Ok::<_, paseo_storage::StorageError>((
                view,
                page.rows
                    .into_iter()
                    .map(|(row, _, _)| row)
                    .collect::<Vec<_>>(),
                receipts,
            ))
        })
        .await
        .map_err(|_| DispatchError::internal("Timeline reader failed"))?
        .map_err(crate::timeline_projection::error)?;
        let head = manifest.head;
        let control = manifest.control.clone();
        let previous_head = self.head;
        self.head = 0;
        self.bytes = 0;
        self.rows.clear();
        let mut recovered = Vec::new();
        for row in rows {
            if row.seq > previous_head && row.entry.item["type"] == "provider_switch" {
                recovered.push((row.seq, self.marker_wire(id, &row)));
            }
            self.head = row.seq - 1;
            self.retain(row)?;
        }
        self.head = head;
        self.control = control;
        self.receipts = receipts;
        self.view = Arc::new(view);
        self.manifest = Some(manifest);
        self.loaded = true;
        for event in &self.control.retirements {
            if event.seq > previous_head {
                for child in self
                    .manifest
                    .as_ref()
                    .expect("loaded manifest")
                    .children
                    .retired_at(event.seq)
                {
                    self.running_children.remove(child);
                    self.fanout_child(storage, id, &json!({"type":"remove","subagentId":child}));
                }
                recovered.push((
                    event.seq,
                    reply(
                        "agent.timeline.rewind",
                        json!({
                            "agentId":id,"seq":event.seq,"epoch":self.epoch,
                            "retireFromSeq":event.retire_from_seq
                        }),
                    ),
                ));
            }
        }
        // A post-commit error must not strand observers on the previous view.
        // Recovered logical events are delivered once, in committed seq order.
        recovered.sort_by_key(|(seq, _)| *seq);
        for (_, wire) in recovered {
            self.fanout(&wire);
        }
        Ok(())
    }

    async fn append_candidate(
        &self,
        row: TimelineRow,
    ) -> Result<Arc<crate::timeline_projection::Projection>> {
        let view = self.view.clone();
        tokio::task::spawn_blocking(move || {
            let mut candidate = (*view).clone();
            candidate
                .append(&row)
                .map_err(crate::timeline_projection::error)?;
            Ok(Arc::new(candidate))
        })
        .await
        .map_err(|_| DispatchError::internal("Timeline reduction failed"))?
    }

    fn fanout(&mut self, wire: &Value) {
        // Subscribe commands and publish commands are serialized by this writer.
        // A concurrent drop can make this encoding unnecessary, but no new reader
        // can attach between the zero-reader decision and this send.
        if self.sender.receiver_count() != 0 {
            #[cfg(test)]
            {
                self.encoded_capsules += 1;
            }
            let _ = self
                .sender
                .send(Arc::new(StreamCapsule::with_retirement_count(
                    wire,
                    wire["payload"]["seq"]
                        .as_u64()
                        .map_or(self.control.retirements.len(), |seq| {
                            self.control
                                .retirements
                                .partition_point(|event| event.seq <= seq)
                        }),
                )));
        }
    }
}

struct CanonicalSnapshot {
    manifest: paseo_storage::TimelineSnapshot,
    epoch: String,
    rows: Vec<FrozenRow>,
}

struct Snapshot {
    view: Arc<crate::timeline_projection::Projection>,
    manifest: paseo_storage::TimelineSnapshot,
    epoch: String,
    head: u64,
    active_segment_start_seq: u64,
    // Writer diagnostics only. Projected readers pin the view and manifest,
    // never the independent raw history ring needed by canonical reads.
    #[cfg(test)]
    rows: Vec<FrozenRow>,
    #[cfg(test)]
    committed_batches: usize,
    #[cfg(test)]
    retained_capacity: usize,
    #[cfg(test)]
    retained_bytes: usize,
}

#[derive(Clone)]
struct WriterCache {
    budget: Arc<Semaphore>,
    max_age: Duration,
}

// Only active agents pin their writer. A draining generation stays visible
// until the writer has handled all admitted commands and dropped its files.
struct WriterSlot {
    // Monotonic for this writer generation. Only Child can introduce a live
    // child, and history replay never turns a stored child into a live one.
    may_have_children: bool,
    pin: Option<mpsc::Sender<Command>>,
    lifetime: Option<watch::Receiver<()>>,
    stopped: watch::Receiver<()>,
}

pub(crate) struct DurableTimeline {
    storage: Storage,
    manager: Arc<AgentManager>,
    cells: Arc<ShardedIndex<String, WriterSlot>>,
    readers: Arc<Semaphore>,
    cache: WriterCache,
    owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    failure_log: Option<crate::lifecycle::log_worker::LogHandle>,
    permission_updates: broadcast::Sender<Arc<Value>>,
    child_updates: broadcast::Sender<Arc<Value>>,
    diagnostics: std::sync::OnceLock<Arc<crate::lifecycle::metrics::RuntimeMetrics>>,
}

pub(crate) struct LiveTimeline {
    pub(crate) epoch: String,
    pub(crate) current: bool,
    receiver: broadcast::Receiver<Arc<StreamCapsule>>,
}

impl LiveTimeline {
    pub(crate) async fn recv(
        &mut self,
    ) -> std::result::Result<Arc<Value>, broadcast::error::RecvError> {
        self.recv_prepared().await.map(|capsule| capsule.legacy())
    }

    pub(crate) async fn recv_prepared(
        &mut self,
    ) -> std::result::Result<Arc<StreamCapsule>, broadcast::error::RecvError> {
        self.receiver.recv().await
    }
}

impl DurableTimeline {
    #[cfg(test)]
    pub(crate) fn new(storage: Storage, manager: Arc<AgentManager>) -> Self {
        Self::with_owner(storage, manager, None)
    }

    #[cfg(test)]
    pub(crate) fn with_owner(
        storage: Storage,
        manager: Arc<AgentManager>,
        owner: Option<crate::lifecycle::execution::ExecutionOwner>,
    ) -> Self {
        Self::with_owner_and_log(storage, manager, owner, None)
    }

    pub(crate) fn set_metrics(&self, metrics: Arc<crate::lifecycle::metrics::RuntimeMetrics>) {
        let _ = self.diagnostics.set(metrics);
    }

    pub(crate) fn with_owner_and_log(
        storage: Storage,
        manager: Arc<AgentManager>,
        owner: Option<crate::lifecycle::execution::ExecutionOwner>,
        failure_log: Option<crate::lifecycle::log_worker::LogHandle>,
    ) -> Self {
        Self {
            storage,
            manager,
            cells: Arc::new(ShardedIndex::new(32)),
            readers: Arc::new(Semaphore::new(if cfg!(test) {
                2
            } else {
                reader_capacity(std::thread::available_parallelism().map_or(1, usize::from))
            })),
            owner,
            failure_log,
            diagnostics: std::sync::OnceLock::new(),
            permission_updates: broadcast::channel(LIVE_EVENTS).0,
            child_updates: broadcast::channel(LIVE_EVENTS).0,
            cache: WriterCache {
                budget: Arc::new(Semaphore::new(IDLE_WRITER_CACHE_SIZE)),
                max_age: TIMELINE_IDLE_UNLOAD,
            },
        }
    }

    #[cfg(test)]
    fn with_idle_unload(
        storage: Storage,
        manager: Arc<AgentManager>,
        idle_unload: Duration,
    ) -> Self {
        let mut timeline = Self::with_owner(storage, manager, None);
        timeline.cache.max_age = idle_unload;
        timeline
    }

    pub(crate) async fn retire(&self, id: &str) {
        let stopped = self
            .cells
            .write(&id.to_owned(), |shard| {
                let slot = shard.get_mut(id)?;
                slot.lifetime.as_ref()?;
                slot.pin.take();
                Some(slot.stopped.clone())
            })
            .await;
        if let Some(mut stopped) = stopped {
            let _ = stopped.changed().await;
        }
    }

    async fn cell(&self, id: &str) -> Result<mpsc::Sender<Command>> {
        self.cell_for(id, false).await
    }

    async fn cell_for(&self, id: &str, child: bool) -> Result<mpsc::Sender<Command>> {
        let id = id.to_owned();
        loop {
            let access = self
                .cells
                .write(&id, |shard| {
                    let (record, active) = self
                        .storage
                        .agents
                        .subscribe_active(&id)
                        .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
                    if let Some(slot) = shard.get_mut(&id)
                        && slot.stopped.has_changed().is_ok()
                    {
                        if record.archived_at.is_none()
                            && slot
                                .lifetime
                                .as_ref()
                                .zip(active.as_ref())
                                .is_some_and(|(old, new)| old.same_channel(new))
                            && let Some(sender) = &slot.pin
                        {
                            // Publish the need for a barrier before enqueueing, under the
                            // same shard lock as discovery. A rejected send can only cause
                            // an unnecessary barrier, never a missed child.
                            slot.may_have_children |= child;
                            return Ok::<_, DispatchError>(Ok(sender.clone()));
                        }
                        // Never let a new reader re-pin a draining writer. Archived
                        // reads are one-shot, with a stable epoch across requests.
                        slot.pin.take();
                        return Ok(Err(slot.stopped.clone()));
                    }

                    let (tx, rx) = mpsc::channel(COMMANDS);
                    let gauge = self
                        .diagnostics
                        .get()
                        .map(|metrics| metrics.timeline_gauge());
                    let mut state = State::new(self.owner.clone(), gauge);
                    if let Some(archived_at) = &record.archived_at {
                        state.epoch = paseo_storage::request_fingerprint(&json!([
                            id,
                            record.created_at,
                            archived_at
                        ]));
                    }
                    state.permission_updates = Some(self.permission_updates.clone());
                    state.child_updates = Some(self.child_updates.clone());
                    let (done, stopped) = watch::channel(());
                    shard.insert(
                        id.clone(),
                        WriterSlot {
                            may_have_children: child,
                            pin: active.as_ref().map(|_| tx.clone()),
                            lifetime: active.clone(),
                            stopped,
                        },
                    );
                    let writer = run_writer(
                        self.storage.clone(),
                        self.manager.clone(),
                        id.clone(),
                        rx,
                        state,
                        self.failure_log.clone(),
                        self.cache.clone(),
                    );
                    let cells = Arc::downgrade(&self.cells);
                    let key = id.clone();
                    tokio::spawn(async move {
                        tokio::pin!(writer);
                        if let Some(mut active) = active {
                            tokio::select! {
                                () = &mut writer => (),
                                _ = active.changed() => {
                                    if let Some(cells) = cells.upgrade() {
                                        cells.write(&key, |shard| {
                                            if let Some(slot) = shard.get_mut(&key) {
                                                slot.pin.take();
                                            }
                                        }).await;
                                    }
                                    writer.await;
                                }
                            }
                        } else {
                            writer.await;
                        }
                        if let Some(cells) = cells.upgrade() {
                            cells.write(&key, |shard| shard.remove(&key)).await;
                        }
                        drop(done);
                    });
                    Ok(Ok(tx))
                })
                .await?;
            match access {
                Ok(sender) => return Ok(sender),
                Err(mut stopped) => {
                    let _ = stopped.changed().await;
                }
            }
        }
    }

    async fn request<T>(
        &self,
        id: &str,
        make: impl FnOnce(oneshot::Sender<Result<T>>) -> Command,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        let command = make(tx);
        let cell = self
            .cell_for(id, matches!(command, Command::Child(..)))
            .await?;
        cell.try_send(command)
            .map_err(|_| DispatchError::conflict("Agent event queue is full or closed"))?;
        // The writer owns accepted commands even when this caller disconnects.
        rx.await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?
    }

    pub(crate) async fn begin_provider_switch(
        &self,
        id: &str,
        input: paseo_storage::ProviderSwitchInput,
    ) -> Result<paseo_storage::ProviderSwitchIntent> {
        let intent = self
            .request(id, |reply| {
                Command::ProviderSwitch(switches::SwitchCommand::Begin(Box::new(input)), reply)
            })
            .await?;
        serde_json::from_value(intent)
            .map_err(|_| DispatchError::internal("Invalid provider switch intent"))
    }

    pub(crate) async fn commit_provider_switch(
        &self,
        id: &str,
        intent_id: &str,
        marker: Value,
        persistence: Option<Value>,
    ) -> Result<()> {
        self.request(id, |reply| {
            Command::ProviderSwitch(
                switches::SwitchCommand::Commit {
                    intent_id: intent_id.into(),
                    event: marker,
                    target_persistence: Some(persistence),
                },
                reply,
            )
        })
        .await?;
        Ok(())
    }

    pub(crate) async fn reconcile_provider_switch(&self, id: &str) -> Result<()> {
        self.request(id, |reply| {
            Command::ProviderSwitch(switches::SwitchCommand::Recover, reply)
        })
        .await?;
        Ok(())
    }

    /// Caller also holds the Agent lifecycle lock until retry admission.
    pub(crate) async fn empty_provider_switch_segment(&self, id: &str) -> Result<Option<Value>> {
        let marker = self
            .request(id, |reply| {
                Command::ProviderSwitch(switches::SwitchCommand::EmptySegment, reply)
            })
            .await?;
        Ok((!marker.is_null()).then_some(marker))
    }

    fn validate_event(event: Value) -> Result<Value> {
        Self::validate_bounded_event(event, EVENT_BYTES)
    }

    fn validate_bounded_event(event: Value, budget: usize) -> Result<Value> {
        let metadata: Vec<_> = [
            "providerMessageId",
            "providerPromptText",
            "rejected",
            "turnMetrics",
        ]
        .into_iter()
        .filter_map(|key| event.get(key).map(|value| (key, value.clone())))
        .collect();
        let event: paseo_protocol::AgentStreamEvent = serde_json::from_value(event)
            .map_err(|_| DispatchError::invalid("Invalid stream event"))?;
        let mut event = serde_json::to_value(event).expect("protocol event");
        for (key, value) in metadata {
            event[key] = value;
        }
        if serde_json::to_vec(&event).expect("JSON event").len() > budget {
            return Err(DispatchError::invalid("Timeline event exceeds byte limit"));
        }
        Ok(event)
    }

    pub(crate) fn permission_events(&self) -> broadcast::Receiver<Arc<Value>> {
        self.permission_updates.subscribe()
    }

    pub(crate) async fn publish(&self, id: &str, event: Value) -> Result<Value> {
        let event = Self::validate_event(event)?;
        self.request(id, |reply| Command::Publish(None, event, reply))
            .await
    }

    fn truncate_utf8(text: &str, max_bytes: usize) -> String {
        if text.len() <= max_bytes {
            return text.to_owned();
        }
        let keep = max_bytes.saturating_sub(TRUNC_SUFFIX.len());
        let mut end = keep.min(text.len());
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        let mut out = String::with_capacity(end + TRUNC_SUFFIX.len());
        out.push_str(&text[..end]);
        out.push_str(TRUNC_SUFFIX);
        out
    }

    pub(crate) fn encoded_len(value: &Value) -> usize {
        serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
    }

    /// Shrink every string longer than `cap` to `cap` bytes on a UTF-8 boundary.
    /// Walking the whole value covers arbitrary tool detail shapes (including
    /// `unknown` codemode input/output payloads) instead of a fixed key list.
    fn shrink_strings(value: &mut Value, cap: usize, changed: &mut bool) {
        match value {
            Value::String(text) if text.len() > cap => {
                *text = Self::truncate_utf8(text, cap);
                *changed = true;
            }
            Value::Array(items) => items
                .iter_mut()
                .for_each(|item| Self::shrink_strings(item, cap, changed)),
            Value::Object(map) => map
                .values_mut()
                .for_each(|item| Self::shrink_strings(item, cap, changed)),
            _ => {}
        }
    }

    /// Drop array elements past `cap`. Retained elements stay schema-valid, and
    /// a wide array of small values can only be bounded this way.
    fn shrink_arrays(value: &mut Value, cap: usize, changed: &mut bool) {
        match value {
            Value::Array(items) => {
                if items.len() > cap {
                    items.truncate(cap);
                    *changed = true;
                }
                items
                    .iter_mut()
                    .for_each(|item| Self::shrink_arrays(item, cap, changed));
            }
            Value::Object(map) => map
                .values_mut()
                .for_each(|item| Self::shrink_arrays(item, cap, changed)),
            _ => {}
        }
    }

    /// Record structural truncation without changing the output's JSON type.
    /// Tool-call metadata is an open JSON map and survives protocol normalization.
    fn mark_structural_truncation(event: &mut Value) {
        let Some(item) = event.get_mut("item").and_then(Value::as_object_mut) else {
            return;
        };
        let metadata = item.entry("metadata").or_insert_with(|| json!({}));
        if let Some(metadata) = metadata.as_object_mut() {
            metadata.insert(
                "rustPaseoTruncationMarker".into(),
                json!(TRUNC_SUFFIX.trim_start()),
            );
        }
    }

    /// Last resort for pathological payloads: keep the item identity and replace
    /// the unbounded detail with a visible, schema-valid marker.
    fn collapse_tool_detail(event: &mut Value, target: usize) {
        let Some(item) = event.get_mut("item").and_then(Value::as_object_mut) else {
            return;
        };
        if !item.contains_key("detail") {
            return;
        }
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("tool")
            .to_owned();
        item.insert(
            "detail".into(),
            json!({
                "type": "plain_text",
                "label": name,
                "text": "...[truncated by rust-paseo]",
            }),
        );
        let mut changed = false;
        Self::shrink_strings(event, target.min(8 * 1024), &mut changed);
    }

    /// Last resort for a pathological structured tool error: retain the error's
    /// JSON shape while replacing an unbounded object/array with a visible marker.
    fn collapse_tool_error(event: &mut Value) {
        let Some(error) = event
            .get_mut("item")
            .and_then(Value::as_object_mut)
            .and_then(|item| item.get_mut("error"))
        else {
            return;
        };
        let error_bytes = Self::encoded_len(error);
        let replacement = match error {
            Value::String(text) if text.len() > 8 * 1024 => {
                Value::String(Self::truncate_utf8(text, 8 * 1024))
            }
            Value::Array(_) if error_bytes > 8 * 1024 => json!([TRUNC_SUFFIX.trim_start()]),
            Value::Object(_) if error_bytes > 8 * 1024 => {
                json!({"message": TRUNC_SUFFIX.trim_start()})
            }
            _ => return,
        };
        *error = replacement;
    }

    /// Admit an oversized provider/child event by truncating it instead of
    /// failing the turn. A single tool result larger than the channel budget is
    /// shortened on a UTF-8 boundary and stays visible via its marker
    /// (PRD core §5.4, bug-20261216-6fab6f acceptance 1/2).
    pub(crate) fn fit_event(mut event: Value, budget: usize) -> Value {
        if Self::encoded_len(&event) <= budget {
            return event;
        }
        // Leave headroom for metadata the validator re-attaches after fitting.
        let target = budget.saturating_sub(32 * 1024).max(32 * 1024);
        // Start with the gentlest cap: only strings larger than the whole budget
        // must be cut. Later passes halve it when the event is still too big.
        let mut cap = target.max(8 * 1024);
        let mut elements = 1024;
        for _ in 0..SHAPE_PASSES {
            let mut changed = false;
            let mut arrays_truncated = false;
            Self::shrink_strings(&mut event, cap, &mut changed);
            Self::shrink_arrays(&mut event, elements, &mut arrays_truncated);
            changed |= arrays_truncated;
            if Self::encoded_len(&event) <= target {
                if arrays_truncated {
                    Self::mark_structural_truncation(&mut event);
                }
                return event;
            }
            if !changed {
                break;
            }
            cap = (cap / 2).max(1024);
            elements = (elements / 4).max(4);
        }
        Self::collapse_tool_detail(&mut event, target);
        if Self::encoded_len(&event) > target {
            Self::collapse_tool_error(&mut event);
        }
        event
    }
    // An async answer may arrive after the originating run has finished. Its
    // history row has the same size budget as any other provider tool result.
    pub(crate) async fn publish_question_history(&self, id: &str, event: Value) -> Result<Value> {
        let fitted = Self::fit_event(event, PROVIDER_EVENT_BYTES);
        let event = Self::validate_bounded_event(fitted, PROVIDER_EVENT_BYTES)?;
        self.request(id, |reply| Command::Publish(None, event, reply))
            .await
    }

    pub(crate) async fn publish_run_text(
        &self,
        id: &str,
        token: RunToken,
        mut events: Vec<Value>,
    ) -> Result<()> {
        if !(2..=RUN_TEXT_ROWS).contains(&events.len()) {
            return Err(DispatchError::invalid("Invalid text group size"));
        }
        for event in &mut events {
            if event["type"] != "timeline"
                || event["provider"] != "pi"
                || event["item"]["type"] != "assistant_message"
                || event["item"]["text"].as_str().is_none_or(str::is_empty)
                || [
                    "providerMessageId",
                    "providerPromptText",
                    "rejected",
                    "turnMetrics",
                ]
                .iter()
                .any(|key| event.get(*key).is_some())
            {
                return Err(DispatchError::invalid("Non-text event in text group"));
            }
            *event = Self::validate_event(event.take())?;
        }
        self.request(id, |reply| Command::RunText(token, events, reply))
            .await
    }

    pub(crate) async fn publish_run(
        &self,
        id: &str,
        token: RunToken,
        event: Value,
    ) -> Result<Value> {
        let fitted = Self::fit_event(event, PROVIDER_EVENT_BYTES);
        let event = Self::validate_bounded_event(fitted, PROVIDER_EVENT_BYTES)?;
        self.request(id, |reply| Command::Publish(Some(token), event, reply))
            .await
    }

    pub(crate) async fn receipt(&self, id: &str, key: &str, fingerprint: &str) -> Result<bool> {
        self.request(id, |reply| {
            Command::Receipt(key.into(), fingerprint.into(), reply)
        })
        .await
    }

    pub(crate) async fn begin_run(
        &self,
        id: &str,
        event: Value,
        fingerprint: String,
    ) -> Result<RunToken> {
        self.begin_batch(id, vec![(event, fingerprint)]).await
    }

    pub(crate) async fn begin_batch(
        &self,
        id: &str,
        events: Vec<(Value, String)>,
    ) -> Result<RunToken> {
        let events = events
            .into_iter()
            .map(|(event, fingerprint)| {
                // Caller-admitted prompts have a separate, larger byte budget.
                let item = &event["item"];
                let budget = if item["type"] == "user_message"
                    || paseo_protocol::host_operator::delivery::delivery_id(item).is_some()
                {
                    paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES
                } else {
                    EVENT_BYTES
                };
                Ok((Self::validate_bounded_event(event, budget)?, fingerprint))
            })
            .collect::<Result<Vec<_>>>()?;
        if events.is_empty() {
            return Err(DispatchError::invalid("Empty prompt batch"));
        }
        self.request(id, |reply| Command::Begin(events, reply))
            .await
    }

    pub(crate) async fn finish_run(&self, id: &str, token: RunToken, event: Value) -> Result<()> {
        // A pathological provider error string must not fail the turn either; the
        // real cause is preserved, only shortened.
        let fitted = Self::fit_event(event, EVENT_BYTES);
        let event = Self::validate_bounded_event(fitted, EVENT_BYTES)?;
        let cell = self.cell(id).await?;
        let (tx, rx) = oneshot::channel();
        cell.send(Command::Finish(token, event, tx))
            .await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?;
        rx.await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?
    }

    pub(crate) async fn cancel_run(&self, id: &str) -> Result<()> {
        self.cancel_if_turn(id, None).await
    }

    pub(crate) async fn cancel_if_turn(&self, id: &str, expected: Option<String>) -> Result<()> {
        // Control admission waits for space; it never fails just because output
        // commands occupy the bounded queue. No lock is held on a Tokio worker.
        let cell = self.cell(id).await?;
        let (tx, rx) = oneshot::channel();
        cell.send(Command::Cancel(expected, tx))
            .await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?;
        rx.await
            .map_err(|_| DispatchError::internal("Agent event writer stopped"))?
    }

    pub(crate) async fn attention(
        &self,
        id: &str,
        operation: crate::agent_attention::Mutation,
    ) -> Result<bool> {
        self.request(id, |reply| Command::Attention(operation, reply))
            .await
    }

    pub(crate) async fn resume_run(&self, id: &str, token: RunToken, handle: Value) -> Result<()> {
        self.request(id, |reply| Command::Resume(token, handle, reply))
            .await
    }

    /// Internal native identity confirmation. It does not add a public event.
    pub(crate) async fn confirm_prompt(
        &self,
        id: &str,
        token: RunToken,
        turn_id: &str,
        provider_message_id: &str,
    ) -> Result<bool> {
        self.request(id, |reply| {
            Command::ConfirmPrompt(token, turn_id.into(), provider_message_id.into(), reply)
        })
        .await
    }

    pub(crate) async fn subscribe(&self, id: &str, cursor: Option<&Value>) -> Result<LiveTimeline> {
        self.request(id, |reply| Command::Subscribe(cursor.cloned(), reply))
            .await
    }

    /// Queue transient bursts without blocking a writer or a Tokio worker.
    /// The admitted blocking task owns the permit even if its caller goes away.
    async fn acquire_reader(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        match tokio::time::timeout(TIMELINE_READER_WAIT, self.readers.clone().acquire_owned()).await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(DispatchError::internal("Timeline reader pool is closed")),
            Err(_) => Err(DispatchError::conflict(
                "Timeline readers are busy (waited 5s for a reader permit)",
            )),
        }
    }

    pub(crate) async fn fetch(&self, request: &Value, agent: Value) -> Result<Value> {
        let id = request["agentId"]
            .as_str()
            .ok_or_else(|| DispatchError::invalid("Invalid Agent ID"))?;
        let projection = request["projection"].as_str().unwrap_or("projected");
        let whole_turns = request["wholeTurns"] == true;
        if projection == "canonical" && whole_turns {
            return Err(DispatchError::unsupported(
                "Whole-turn paging requires projected history",
            ));
        }
        let (view, manifest, epoch, head, active_segment_start_seq, rows) =
            if projection == "canonical" {
                let snapshot = self.request(id, Command::CanonicalSnapshot).await?;
                let head = snapshot.manifest.head;
                let active = snapshot.manifest.control.active_segment_start_seq;
                (
                    None,
                    snapshot.manifest,
                    snapshot.epoch,
                    head,
                    active,
                    snapshot.rows,
                )
            } else {
                let Snapshot {
                    view,
                    manifest,
                    epoch,
                    head,
                    active_segment_start_seq,
                    ..
                } = self.request(id, Command::Snapshot).await?;
                (
                    Some(view),
                    manifest,
                    epoch,
                    head,
                    active_segment_start_seq,
                    Vec::new(),
                )
            };
        let retirement_count = manifest.control.retirements.len();
        let canonical_retirements = if projection == "canonical" {
            manifest.control.retirements.clone()
        } else {
            vec![]
        };
        let cursor = request.get("cursor");
        let direction = request["direction"]
            .as_str()
            .unwrap_or(if cursor.is_some() { "after" } else { "tail" });
        let seq = cursor.and_then(|value| value["seq"].as_u64());
        let stale = cursor.is_some_and(|value| {
            value["epoch"] != epoch
                || value["retirementCount"]
                    .as_u64()
                    .is_some_and(|count| count != retirement_count as u64)
        });
        let gap = !stale && seq.is_some_and(|value| value > head);
        let reset = stale || gap;
        let cursor_seq = if reset { None } else { seq };
        let actual_direction = if reset { "tail" } else { direction };
        let requested_limit = request["limit"].as_u64().unwrap_or(200);
        let (entries, start, end, has_older, has_newer) = if projection == "projected" {
            // Zero means every matching projected row. The selector enforces
            // the response budget; do not silently change the requested window.
            let limit = usize::try_from(requested_limit).unwrap_or(usize::MAX);
            let permit = self.acquire_reader().await?;
            let direction = actual_direction.to_owned();
            let read_view = view.as_ref().expect("projected read version").clone();
            let selected = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                // A whole turn can extend past the cache even for limit=1.
                // Restore the normal reducer first: post-cursor merges can
                // change earlier rows and must be visible to a before page.
                let rebuilt;
                let read_view = if read_view.needs_replay(&direction, cursor_seq, limit)
                    || (whole_turns && read_view.folded_rows() != 0)
                {
                    rebuilt = manifest.replay(read_view.provider().to_owned())?;
                    &rebuilt
                } else {
                    read_view.as_ref()
                };
                if read_view.needs_replay(&direction, cursor_seq, limit) {
                    return manifest.replay_page(
                        read_view.provider().to_owned(),
                        &direction,
                        cursor_seq,
                        limit,
                        whole_turns,
                        paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES,
                    );
                }
                read_view.select(
                    &direction,
                    cursor_seq,
                    limit,
                    whole_turns,
                    head,
                    paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES,
                )
            })
            .await
            .map_err(|_| DispatchError::internal("Timeline reader failed"))?
            .map_err(crate::timeline_projection::error)?;
            (
                selected.entries,
                selected.start,
                selected.end,
                selected.has_older,
                selected.has_newer,
            )
        } else {
            let limit = requested_limit.clamp(1, 500) as usize;
            let hot_start = rows.first().map_or(head + 1, |row| row.seq);
            let use_hot = actual_direction == "tail" && rows.len() >= limit
                || actual_direction == "after"
                    && cursor_seq.is_some_and(|value| value.saturating_add(1) >= hot_start);
            let entries = if use_hot {
                let mut page = Page::new(actual_direction, cursor_seq, limit, PAGE_BYTES);
                let skip = if actual_direction == "tail" {
                    rows.len().saturating_sub(limit)
                } else {
                    0
                };
                for frozen in rows.iter().skip(skip) {
                    if actual_direction == "after"
                        && cursor_seq.is_some_and(|seq| frozen.seq <= seq)
                    {
                        continue;
                    }
                    if !page.push(frozen.row.read()?.as_ref())? {
                        break;
                    }
                }
                page.entries()
            } else {
                let permit = self.acquire_reader().await?;
                let direction = actual_direction.to_owned();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let mut page = Page::new(&direction, cursor_seq, limit, PAGE_BYTES);
                    let mut selecting = true;
                    manifest
                        .scan(|row| {
                            // Scan must still validate the pinned snapshot, but
                            // a full after page cannot resume at a later small
                            // row and advance its cursor past undelivered rows.
                            if selecting {
                                selecting = page.push(row).map_err(|_| {
                                    paseo_storage::StorageError::Invalid("canonical page invalid")
                                })?;
                            }
                            Ok(())
                        })
                        .map_err(crate::timeline_projection::error)?;
                    Ok::<_, DispatchError>(page.entries())
                })
                .await
                .map_err(|_| DispatchError::internal("Timeline reader failed"))??
            };
            let start = entries.first().and_then(|row| row["seqStart"].as_u64());
            let end = entries.last().and_then(|row| row["seqEnd"].as_u64());
            let has_older =
                start.map_or(cursor_seq.is_some_and(|value| value > 1), |value| value > 1);
            let has_newer = end.map_or(cursor_seq.is_some_and(|value| value < head), |value| {
                value < head
            });
            (entries, start, end, has_older, has_newer)
        };
        let retirement_values = match (start, end) {
            (Some(start), Some(end)) => match &view {
                Some(view) => view.retirement_values(start, end),
                None => canonical_retirements
                    .iter()
                    .filter(|event| event.seq >= start && event.seq <= end)
                    .map(|event| json!({"seq":event.seq,"retireFromSeq":event.retire_from_seq}))
                    .collect(),
            },
            _ => vec![],
        };
        let cursor_value = |seq| json!({"epoch":epoch,"seq":seq});
        let mut response = reply(
            "fetch_agent_timeline_response",
            json!({
                "requestId":request["requestId"],"agentId":id,"agent":agent,
                "direction":direction,"projection":projection,"epoch":epoch,
                "reset":reset,"staleCursor":stale,"gap":gap,
                "window":{"minSeq":if head==0 {0}else{1},"maxSeq":head,"nextSeq":head+1},
                "startCursor":start.map(cursor_value),"endCursor":end.map(cursor_value),
                "hasOlder":has_older,"hasNewer":has_newer,
                "activeSegmentStartSeq":active_segment_start_seq,
                "retirementCount":retirement_count,
                "retirements":retirement_values,
                "entries":entries,"error":null
            }),
        );
        if request["mergeWindow"] == true {
            response["payload"]["mergeWindow"] = json!(true);
        }
        Ok(response)
    }
}

#[path = "durable_commit.rs"]
mod commit;

#[path = "durable_children.rs"]
mod children;
#[path = "durable_claude_rewinds.rs"]
mod claude_rewinds;
pub(crate) use claude_rewinds::configure_claude_fresh;
#[path = "durable_retirement.rs"]
mod retirement;
#[path = "durable_runs.rs"]
mod runs;
#[path = "durable_switches.rs"]
mod switches;

#[cfg(test)]
#[path = "prompt_identity_tests.rs"]
mod prompt_identity_tests;

#[cfg(test)]
#[path = "claude_fork_recovery_tests.rs"]
mod claude_fork_recovery_tests;
#[cfg(test)]
#[path = "claude_recovery_tests.rs"]
mod claude_recovery_tests;

#[cfg(test)]
#[path = "pi_recovery_tests.rs"]
mod pi_recovery_tests;

#[cfg(test)]
#[path = "codex_recovery_tests.rs"]
mod codex_recovery_tests;

#[cfg(test)]
#[path = "child_writer_tests.rs"]
mod child_writer_tests;

#[cfg(test)]
#[path = "durable_retirement_tests.rs"]
mod durable_retirement_tests;

async fn run_writer(
    storage: Storage,
    manager: Arc<AgentManager>,
    id: String,
    mut commands: mpsc::Receiver<Command>,
    mut state: State,
    failure_log: Option<crate::lifecycle::log_worker::LogHandle>,
    cache: WriterCache,
) {
    let mut pending = None;
    while let Some(command) = state
        .next_command(&mut commands, &cache, pending.take())
        .await
    {
        // Raw reads remain available even when projection metadata exceeds its
        // independent budget. A failed append must not prevent the writer
        // from fencing a run and settling its independent registry status.
        // Finish loads the projection only when appending a diagnostic row.
        let loaded = if matches!(
            &command,
            Command::CanonicalSnapshot(_)
                | Command::ChildActivity(_)
                | Command::Finish(..)
                | Command::Cancel(..)
        ) {
            Ok(())
        } else {
            state.load(&storage, &id).await
        };
        // Failure never latches an empty history. Subsequent commands may retry.
        if let Err(error) = loaded {
            match command {
                Command::Publish(_, _, tx)
                | Command::ProviderSwitch(_, tx)
                | Command::Rewind(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Receipt(_, _, tx)
                | Command::Attention(_, tx)
                | Command::ConfirmPrompt(_, _, _, tx)
                | Command::Child(_, _, _, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::ChildActivity(tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Begin(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::RunText(_, _, tx)
                | Command::Finish(_, _, tx)
                | Command::Resume(_, _, tx)
                | Command::Cancel(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Subscribe(_, tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::Snapshot(tx) => {
                    let _ = tx.send(Err(error));
                }
                Command::CanonicalSnapshot(tx) => {
                    let _ = tx.send(Err(error));
                }
            }
            state.refresh_metrics();
            continue;
        }
        match command {
            Command::ChildActivity(tx) => {
                let _ = tx.send(Ok(state.running_children.values().cloned().collect()));
            }
            Command::Child(token, provider, event, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    state.publish_child(&storage, &id, &provider, event).await
                }
                .await;
                let _ = tx.send(result);
            }
            Command::CanonicalSnapshot(tx) => {
                let _ = tx.send(state.canonical_snapshot(&storage, &id).await);
            }
            Command::Rewind(operation, tx) => {
                let result = state.rewind(&storage, &manager, &id, operation).await;
                if result.is_err() {
                    state.loaded = false;
                }
                let _ = tx.send(result);
            }
            Command::Attention(operation, tx) => {
                let _ = tx.send(crate::agent_attention::mutate(&storage, &id, operation).await);
            }
            Command::ProviderSwitch(operation, tx) => {
                let _ = tx.send(state.switch(&storage, &manager, &id, operation).await);
            }
            Command::RunText(token, events, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    // Check the active turn inside the same mailbox ordering as
                    // cancellation, replacement and durable prompt confirmation.
                    let turn = state.turn_id.as_deref().filter(|id| !id.is_empty());
                    if turn.is_none() || events.iter().any(|event| event["turnId"].as_str() != turn)
                    {
                        return Err(DispatchError::conflict("Mismatched Pi text turn"));
                    }
                    let events = events.into_iter().map(|event| (event, None)).collect();
                    for result in state.commit_events(&storage, &id, events, true).await {
                        result?;
                    }
                    Ok(())
                }
                .await;
                let _ = tx.send(result);
            }
            Command::Publish(run, event, tx) if event["type"] == "timeline" => {
                let mut group = vec![(run, event, tx)];
                while group.len() < COMMIT_ROWS {
                    match commands.try_recv() {
                        Ok(Command::Publish(run, event, tx)) if event["type"] == "timeline" => {
                            group.push((run, event, tx));
                        }
                        Ok(barrier) => {
                            pending = Some(barrier);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                let mut events = Vec::with_capacity(group.len());
                let mut responses = Vec::with_capacity(group.len());
                for (run, event, tx) in group {
                    let valid = match run {
                        Some(token) => manager
                            .validate_run(&id, token)
                            .await
                            .map_err(runs::manager_error),
                        None => Ok(()),
                    };
                    if valid.is_ok() {
                        events.push((event, None));
                    }
                    responses.push((tx, valid));
                }
                let mut results = state.publish_batch(&storage, &id, events).await.into_iter();
                for (tx, valid) in responses {
                    let result =
                        valid.and_then(|()| results.next().expect("admitted publish result"));
                    let _ = tx.send(result);
                }
            }
            Command::Publish(run, event, tx) => {
                let result = async {
                    if let Some(token) = run {
                        manager
                            .validate_run(&id, token)
                            .await
                            .map_err(runs::manager_error)?;
                    }
                    state.publish(&storage, &id, event, None).await
                }
                .await;
                let _ = tx.send(result);
            }
            Command::Receipt(key, fingerprint, tx) => {
                let _ = tx.send(state.receipt(&storage, &id, key, fingerprint).await);
            }
            Command::Begin(events, tx) => {
                let _ = tx.send(state.begin_run(&storage, &manager, &id, events).await);
            }
            Command::Finish(token, event, tx) => {
                let _ = tx.send(
                    state
                        .finish_run(&storage, &manager, &id, token, event, failure_log.as_ref())
                        .await,
                );
            }
            Command::Cancel(expected, tx) => {
                // Compare inside the writer, not before enqueue: a delayed
                // abandoned launch must never cancel its replacement.
                let result = if expected.is_some() && state.turn_id != expected {
                    Ok(())
                } else {
                    state.cancel_run(&storage, &manager, &id).await
                };
                let _ = tx.send(result);
            }
            Command::Resume(token, handle, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    claude_rewinds::persist_resume(&storage, &id, handle).await?;
                    Ok(())
                }
                .await;
                let _ = tx.send(result);
            }
            Command::ConfirmPrompt(token, turn_id, prompt_id, tx) => {
                let result = async {
                    manager
                        .validate_run(&id, token)
                        .await
                        .map_err(runs::manager_error)?;
                    if state.turn_id.as_deref() != Some(&turn_id) {
                        return Err(DispatchError::conflict(
                            "Submitted prompt turn is no longer current",
                        ));
                    }
                    let confirmed = storage
                        .timelines
                        .confirm_submitted_prompt(&id, &turn_id, &prompt_id, state.head)
                        .await;
                    // An atomic rename may have committed even if fsync reported
                    // failure. Never leave the writer on an older identity map.
                    state.loaded = false;
                    let confirmed = confirmed?;
                    state.load(&storage, &id).await?;
                    Ok(confirmed)
                }
                .await;
                let _ = tx.send(result);
            }
            Command::Subscribe(cursor, tx) => {
                let receiver = state.sender.subscribe();
                let current = cursor.as_ref().is_some_and(|value| {
                    value["epoch"] == state.epoch
                        && value["seq"].as_u64() == Some(state.head)
                        && value["retirementCount"]
                            .as_u64()
                            .is_none_or(|count| count == state.control.retirements.len() as u64)
                });
                let _ = tx.send(Ok(LiveTimeline {
                    epoch: state.epoch.clone(),
                    current,
                    receiver,
                }));
            }
            Command::Snapshot(tx) => {
                let _ = tx.send(Ok(Snapshot {
                    view: state.view.clone(),
                    manifest: state.manifest.clone().expect("loaded snapshot manifest"),
                    epoch: state.epoch.clone(),
                    head: state.head,
                    active_segment_start_seq: state.control.active_segment_start_seq,
                    #[cfg(test)]
                    rows: state.rows.iter().cloned().collect(),
                    #[cfg(test)]
                    committed_batches: state.committed_batches,
                    #[cfg(test)]
                    retained_capacity: state.rows.capacity(),
                    #[cfg(test)]
                    retained_bytes: state.bytes,
                }));
            }
        }
        state.refresh_metrics();
    }
}

pub(crate) fn canonical(row: &TimelineRow) -> Result<Value> {
    let mut value = json!({
        "provider":row.entry.extra.get("provider").cloned().unwrap_or(json!("unknown")),
        "item":row.entry.item,"timestamp":row.entry.timestamp,"seqStart":row.seq,
        "seqEnd":row.seq,"sourceSeqRanges":[{"startSeq":row.seq,"endSeq":row.seq}],"collapsed":[]
    });
    for field in ["turnId", "turnMetrics"] {
        if let Some(item) = row.entry.extra.get(field) {
            if field == "turnId" && (item.is_null() || item.as_str() == Some("")) {
                continue;
            }
            value[field] = item.clone();
        }
    }
    let parsed: paseo_protocol::AgentTimelineEntry = serde_json::from_value(value)
        .map_err(|_| DispatchError::internal("Invalid persisted timeline event"))?;
    Ok(serde_json::to_value(parsed).expect("protocol row"))
}

/// A bounded sliding page, including when scanning arbitrarily long histories.
struct Page<'a> {
    direction: &'a str,
    cursor: Option<u64>,
    limit: usize,
    budget: usize,
    bytes: usize,
    rows: VecDeque<(TimelineRow, Value, usize)>,
}
impl<'a> Page<'a> {
    fn new(direction: &'a str, cursor: Option<u64>, limit: usize, budget: usize) -> Self {
        Self {
            direction,
            cursor,
            limit,
            budget,
            bytes: 0,
            rows: VecDeque::new(),
        }
    }
    fn push(&mut self, row: &TimelineRow) -> Result<bool> {
        if self.direction == "before" && self.cursor.is_some_and(|value| row.seq >= value) {
            return Ok(false);
        }
        if self.direction == "after" && self.cursor.is_some_and(|value| row.seq <= value) {
            return Ok(true);
        }
        let entry = canonical(row)?;
        let size = serde_json::to_vec(&entry).expect("JSON row").len();
        // Large prompts and provider outputs need one page of their own,
        // including on cold replay. Surrounding rows retain the sliding budget.
        if size > paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES {
            return Err(DispatchError::internal(
                "Timeline row exceeds response budget",
            ));
        }
        if self.direction == "after"
            && (self.rows.len() >= self.limit
                || (!self.rows.is_empty() && self.bytes + size > self.budget))
        {
            return Ok(false);
        }
        self.rows.push_back((row.clone(), entry, size));
        self.bytes += size;
        while self.rows.len() > self.limit || (self.rows.len() > 1 && self.bytes > self.budget) {
            self.bytes -= self.rows.pop_front().expect("row").2;
        }
        Ok(true)
    }
    fn entries(self) -> Vec<Value> {
        self.rows.into_iter().map(|(_, value, _)| value).collect()
    }
}

fn scan_history(
    path: &Path,
    head: u64,
    mut visit: impl FnMut(&TimelineRow) -> Result<bool>,
) -> Result<()> {
    if head == 0 {
        return Ok(());
    }
    let snapshot = paseo_storage::TimelineSnapshot::open(path)
        .map_err(|_| DispatchError::internal("Timeline read failed"))?;
    let mut active = true;
    let mut failure = None;
    snapshot
        .scan(|row| {
            if active && row.seq <= head {
                match visit(row) {
                    Ok(keep) => active = keep,
                    Err(error) => {
                        failure = Some(error);
                        active = false;
                    }
                }
            }
            Ok(())
        })
        .map_err(|_| DispatchError::internal("Invalid timeline history"))?;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
#[path = "durable_switches_tests.rs"]
mod switch_tests;

#[cfg(test)]
#[path = "durable_timeline_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "timeline_reader_tests.rs"]
mod reader_tests;

#[cfg(test)]
#[path = "durable_timeline_bench.rs"]
mod bench;
