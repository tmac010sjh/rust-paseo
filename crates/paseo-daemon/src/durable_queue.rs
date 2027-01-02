//! Durable per-agent queue. Disk commits precede publication; no global mutation lock.
use crate::{
    dispatch::{DispatchError, Result},
    sharded::ShardedIndex,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::{Mutex, OwnedMutexGuard, broadcast};

pub(crate) const MAX_DEPTH: usize = 16;
const MAX_TOMBSTONES: usize = 5000;
const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct QueuedTurn {
    pub id: String,
    pub seq: u64,
    pub enqueued_at: String,
    pub text: String,
    pub message_id: Option<String>,
    pub images: Vec<Value>,
    pub fingerprint: String,
    pub sender: Value,
    pub held: bool,
    pub dispatching: bool,
    #[serde(default)]
    pub urgent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_switch: Option<paseo_protocol::QueuedProviderSwitch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_mode: Option<String>,
}

pub(crate) struct QueueReceipt {
    pub fingerprint: String,
    pub dispatching: bool,
}

impl QueuedTurn {
    pub fn payload(&self) -> Value {
        let mut payload = json!({"id":self.id,"seq":self.seq,"enqueuedAt":self.enqueued_at,
            "text":self.text,"sender":self.sender,"held":self.held,
            "state":if self.dispatching {"dispatching"} else {"queued"}});
        if let Some(switch) = &self.provider_switch {
            payload["providerSwitch"] =
                serde_json::to_value(switch).expect("typed provider switch");
        }
        if !self.images.is_empty() {
            payload["attachments"] = json!(self.images.iter().map(|image| json!({"type":"uploaded_file","role":"image",
                "id":image["id"],"fileName":image["fileName"],"mimeType":image["mimeType"],"size":image["size"],"path":image["path"]})).collect::<Vec<_>>());
        }
        payload
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Saved {
    next_seq: u64,
    items: VecDeque<QueuedTurn>,
}
impl Default for Saved {
    fn default() -> Self {
        Self {
            next_seq: 1,
            items: VecDeque::new(),
        }
    }
}
struct Versions {
    epoch: String,
    head: u64,
    expired: u64,
    items: BTreeMap<String, (u64, Value)>,
    tombstones: VecDeque<(String, u64)>,
    meta: (u64, Value),
}
impl Versions {
    fn new(saved: &Saved) -> Self {
        let mut versions = Self {
            epoch: uuid::Uuid::new_v4().to_string(),
            head: 0,
            expired: 0,
            items: BTreeMap::new(),
            tombstones: VecDeque::new(),
            meta: (0, Value::Null),
        };
        versions.apply(saved);
        versions
    }
    fn apply(&mut self, saved: &Saved) {
        for item in &saved.items {
            let value = item.payload();
            if self
                .items
                .get(&item.id)
                .is_none_or(|(_, old)| old != &value)
            {
                self.head += 1;
                self.items.insert(item.id.clone(), (self.head, value));
                self.tombstones.retain(|(id, _)| id != &item.id);
            }
        }
        let meta = json!({"held":!saved.items.is_empty() && saved.items.iter().all(|i| i.held)});
        if self.meta.1 != meta {
            self.head += 1;
            self.meta = (self.head, meta);
        }
        let removed = self
            .items
            .keys()
            .filter(|id| !saved.items.iter().any(|i| &i.id == *id))
            .cloned()
            .collect::<Vec<_>>();
        // Node removes in insertion order, i.e. the previous value's version order.
        let mut removed = removed
            .into_iter()
            .map(|id| (self.items[&id].0, id))
            .collect::<Vec<_>>();
        removed.sort();
        for (_, id) in removed {
            self.items.remove(&id);
            self.head += 1;
            self.tombstones.push_back((id, self.head));
        }
        while self.tombstones.len() > MAX_TOMBSTONES {
            self.expired = self.expired.max(self.tombstones.pop_front().unwrap().1);
        }
    }
    fn values(&self, after: u64) -> Vec<Value> {
        let mut values = self
            .items
            .values()
            .filter(|(seq, _)| *seq > after)
            .collect::<Vec<_>>();
        values.sort_by_key(|(seq, _)| *seq);
        values
            .into_iter()
            .map(|(seq, value)| json!({"seq":seq,"value":value}))
            .collect()
    }
    fn delta(&self, after: u64) -> Value {
        let mut delta = json!({"upserts":self.values(after),"removals":self.tombstones.iter().filter(|(_,seq)|*seq>after).map(|(id,seq)|json!({"id":id,"seq":seq})).collect::<Vec<_>>()});
        if self.meta.0 > after {
            delta["meta"] = self.meta.1.clone();
        }
        delta
    }
    fn read(&self, cursor: &Value) -> Value {
        let reason = if cursor.is_null() {
            Some("no_cursor")
        } else if cursor["epoch"] != self.epoch {
            Some("epoch_changed")
        } else if cursor["afterSeq"]
            .as_u64()
            .is_none_or(|seq| seq < self.expired || seq > self.head)
        {
            Some("cursor_expired")
        } else {
            None
        };
        if let Some(reason) = reason {
            json!({"sync":{"mode":"snapshot","epoch":self.epoch,"headSeq":self.head,"reason":reason},
                "snapshot":{"items":self.values(0),"meta":self.meta.1},"error":null})
        } else {
            json!({"sync":{"mode":"changes","epoch":self.epoch,"headSeq":self.head},"delta":self.delta(cursor["afterSeq"].as_u64().unwrap()),"error":null})
        }
    }
}
#[derive(Default)]
struct Cell {
    loaded: bool,
    saved: Saved,
    versions: Option<Versions>,
    changes: Option<broadcast::Sender<Value>>,
}
pub(crate) struct DurableQueue {
    root: PathBuf,
    cells: ShardedIndex<String, Arc<Mutex<Cell>>>,
}
impl DurableQueue {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            cells: ShardedIndex::new(32),
        }
    }
    pub async fn subscribe(&self, id: &str) -> Result<broadcast::Receiver<Value>> {
        let cell = self.cell(id).await?;
        // Empty queues also participate in cancellation and archive. Only
        // allocate the notification ring when a client asks to observe it.
        Ok(cell
            .lock()
            .await
            .changes
            .get_or_insert_with(|| broadcast::channel(64).0)
            .subscribe())
    }
    fn path(&self, id: &str) -> PathBuf {
        self.root.join(format!(
            "{}.json",
            paseo_storage::request_fingerprint(&json!(id))
        ))
    }
    async fn cell(&self, id: &str) -> Result<Arc<Mutex<Cell>>> {
        let cell = self
            .cells
            .write(&id.to_owned(), |map| {
                map.entry(id.to_owned())
                    .or_insert_with(|| Arc::new(Mutex::new(Cell::default())))
                    .clone()
            })
            .await;
        let mut state = cell.lock().await;
        if !state.loaded {
            let path = self.path(id);
            state.saved = tokio::task::spawn_blocking(move || -> Result<Saved> {
                match std::fs::metadata(&path) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Saved::default()),
                    Err(_) => Err(DispatchError::internal("Queue read failed")),
                    Ok(m) if m.len() > MAX_FILE_BYTES => {
                        Err(DispatchError::internal("Queue file exceeds limit"))
                    }
                    Ok(_) => serde_json::from_slice::<Saved>(
                        &std::fs::read(path)
                            .map_err(|_| DispatchError::internal("Queue read failed"))?,
                    )
                    .map_err(|_| DispatchError::internal("Invalid queue data")),
                }
            })
            .await
            .map_err(|_| DispatchError::internal("Queue reader stopped"))??;
            if state.saved.items.len() > MAX_DEPTH
                || state.saved.next_seq == 0
                || state
                    .saved
                    .items
                    .iter()
                    .any(|i| i.id.is_empty() || i.seq >= state.saved.next_seq)
            {
                return Err(DispatchError::internal("Invalid queue data"));
            }
            state.loaded = true;
        }
        drop(state);
        Ok(cell)
    }
    async fn commit(&self, id: &str, mut cell: OwnedMutexGuard<Cell>, saved: Saved) -> Result<()> {
        let path = self.path(id);
        let changes = cell.changes.clone();
        // This owner survives a cancelled RPC. Both the lock and publication
        // stay owned until the atomic write has completed.
        tokio::spawn(async move {
            cell.saved = tokio::task::spawn_blocking(move || -> Result<Saved> {
                // Match write_json_atomic exactly, including the final newline.
                // Never acknowledge a file that cell() cannot reload on restart.
                let mut bytes = serde_json::to_vec_pretty(&saved)
                    .map_err(|_| DispatchError::internal("Queue persistence failed"))?;
                bytes.push(b'\n');
                if bytes.len() as u64 > MAX_FILE_BYTES {
                    return Err(DispatchError::conflict("Queue file exceeds limit"));
                }
                paseo_storage::write_file_atomic(&path, &bytes)
                    .map_err(|_| DispatchError::internal("Queue persistence failed"))?;
                Ok(saved)
            }).await.map_err(|_| DispatchError::internal("Queue writer stopped"))??;
            let Cell {ref saved,ref mut versions,..}=*cell;
            if let Some(versions)=versions.as_mut() {
                let prev=versions.head;versions.apply(saved);
                if prev != versions.head && let Some(changes) = changes {let _=changes.send(json!({"epoch":versions.epoch,"prevSeq":prev,"seq":versions.head,"event":versions.delta(prev)}));}
            }
            Ok(())
        }).await.map_err(|_|DispatchError::internal("Queue commit owner stopped"))?
    }
    pub async fn list(&self, id: &str) -> Result<Vec<QueuedTurn>> {
        let cell = self.cell(id).await?;
        Ok(cell.lock().await.saved.items.iter().cloned().collect())
    }
    /// Look up one committed receipt without copying prompts or attachments.
    /// The receipt stays valid when the turn is held or released.
    pub async fn receipt(&self, id: &str, key: &str) -> Result<Option<QueueReceipt>> {
        let cell = self.cell(id).await?;
        let cell = cell.lock().await;
        Ok(cell
            .saved
            .items
            .iter()
            .find(|item| item.message_id.as_deref() == Some(key))
            .map(|item| QueueReceipt {
                fingerprint: item.fingerprint.clone(),
                dispatching: item.dispatching,
            }))
    }
    pub async fn enqueue(&self, id: &str, mut turn: QueuedTurn) -> Result<()> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        if next.items.len() >= MAX_DEPTH {
            return Err(DispatchError::conflict("Agent message queue is full"));
        }
        if next.items.iter().any(|i| i.id == turn.id) {
            return Err(DispatchError::conflict("Queue ID already exists"));
        }
        turn.seq = next.next_seq;
        next.next_seq = next
            .next_seq
            .checked_add(1)
            .ok_or_else(|| DispatchError::internal("Queue sequence exhausted"))?;
        next.items.push_back(turn);
        self.commit(id, cell, next).await
    }
    pub async fn sync(&self, id: &str, cursor: &Value) -> Result<Value> {
        let cell = self.cell(id).await?;
        let mut cell = cell.lock_owned().await;
        if cell.versions.is_none() {
            cell.versions = Some(Versions::new(&cell.saved));
        }
        Ok(cell.versions.as_ref().unwrap().read(cursor))
    }
    pub async fn withdraw(&self, id: &str, key: &str) -> Result<Value> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        let Some(index) = next.items.iter().position(|i| i.id == key) else {
            return Ok(json!({"withdrawn":false,"item":null,"reason":"not_found","error":null}));
        };
        if next.items[index].dispatching {
            return Ok(
                json!({"withdrawn":false,"item":null,"reason":"already_dispatching","error":null}),
            );
        }
        let item = next.items.remove(index).unwrap().payload();
        self.commit(id, cell, next).await?;
        Ok(json!({"withdrawn":true,"item":item,"reason":null,"error":null}))
    }
    pub async fn promote(
        &self,
        id: &str,
        key: &str,
    ) -> Result<std::result::Result<Vec<String>, &'static str>> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        let Some(index) = next.items.iter().position(|i| i.id == key) else {
            return Ok(Err("not_found"));
        };
        if next.items[index].dispatching {
            return Ok(Err("already_dispatching"));
        }
        let mut ids = Vec::new();
        for item in next.items.iter_mut().take(index + 1) {
            if !item.dispatching {
                item.held = false;
                item.urgent = true;
                ids.push(item.id.clone());
            }
        }
        self.commit(id, cell, next).await?;
        Ok(Ok(ids))
    }
    /// Gate the real queue mutex in stop fault tests without changing disk behavior.
    #[cfg(test)]
    pub(crate) async fn stall_for_test(&self, id: &str) -> Result<impl Send + 'static> {
        Ok(self.cell(id).await?.lock_owned().await)
    }

    pub async fn hold(&self, id: &str, held: bool) -> Result<()> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        for item in &mut next.items {
            item.held = held;
            if held {
                item.urgent = false;
            }
        }
        if !next.items.is_empty() {
            self.commit(id, cell, next).await?;
        }
        Ok(())
    }
    pub async fn claim_batch(&self, id: &str, through: Option<&str>) -> Result<Vec<QueuedTurn>> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        let mut batch = Vec::new();
        let mut mode: Option<&str> = None;
        for item in &mut next.items {
            if item.held || item.dispatching {
                break;
            }
            // Released v0.21 delivery dispatchGroups: switches and human
            // commands travel alone. Agent slash text is ordinary message text.
            let alone = item.provider_switch.is_some()
                || (item.sender["kind"] == "user" && is_command(&item.text));
            let next_mode = item.session_mode.as_deref();
            let conflicting_mode = next_mode.is_some() && mode != next_mode;
            if !batch.is_empty() && (alone || conflicting_mode) {
                break;
            }
            mode = mode.or(next_mode);
            item.dispatching = true;
            batch.push(item.clone());
            if alone || through == Some(item.id.as_str()) {
                break;
            }
        }
        if !batch.is_empty() {
            self.commit(id, cell, next).await?;
        }
        Ok(batch)
    }
    #[cfg(test)]
    pub async fn claim(&self, id: &str) -> Result<Option<QueuedTurn>> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        let Some(item) = next.items.front_mut() else {
            return Ok(None);
        };
        if item.held || item.dispatching {
            return Ok(None);
        }
        item.dispatching = true;
        let item = item.clone();
        self.commit(id, cell, next).await?;
        Ok(Some(item))
    }
    pub async fn complete(&self, id: &str, key: &str) -> Result<()> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        next.items.retain(|i| i.id != key);
        self.commit(id, cell, next).await
    }
    pub async fn retry(&self, id: &str, key: &str) -> Result<()> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        if let Some(item) = next.items.iter_mut().find(|i| i.id == key) {
            item.dispatching = false;
            item.held = true;
            item.urgent = false;
            self.commit(id, cell, next).await?;
        }
        Ok(())
    }
    pub async fn clear(&self, id: &str) -> Result<()> {
        let cell = self.cell(id).await?;
        let cell = cell.lock_owned().await;
        let mut next = cell.saved.clone();
        next.items.clear();
        self.commit(id, cell, next).await
    }
}

pub(crate) fn is_command(text: &str) -> bool {
    text.trim_start()
        .strip_prefix('/')
        .and_then(|s| s.split_whitespace().next())
        .is_some_and(|s| !s.is_empty() && !s.contains('/'))
}

#[cfg(test)]
#[path = "durable_queue_tests.rs"]
mod tests;
