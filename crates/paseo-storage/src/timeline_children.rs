//! Immutable provider child descriptors/history, committed by the parent's control rename.
use std::{
    collections::{BTreeMap, HashSet},
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{Result, StorageError, TimelineControl, TimelineRow, TimelineStore};

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_CHILDREN: usize = 1024;
const MAX_ROWS: usize = 8192;

#[cfg(test)]
#[path = "timeline_children_tests.rs"]
mod tests;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelineChildrenRef {
    pub generation: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Child {
    id: String,
    epoch: String,
    descriptor: Option<Value>,
    retired: bool,
    rows: Vec<TimelineRow>,
}

/// A frozen bundle. Child IDs are data only and never become filesystem paths.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelineChildren {
    generation: u64,
    parent_agent_id: String,
    children: Vec<Child>,
    retired_by: BTreeMap<u64, Vec<String>>,
}

fn invalid() -> StorageError {
    StorageError::Invalid("invalid provider child history")
}
fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 1024 && !id.contains('\0')
}
fn string(value: &Value) -> Result<&str> {
    value.as_str().filter(|s| valid_id(s)).ok_or_else(invalid)
}
fn timestamp(event: &Value) -> Result<String> {
    if let Some(value) = event.get("timestamp").filter(|v| !v.is_null()) {
        return string(value).map(str::to_owned);
    }
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| invalid())?;
    let seconds = elapsed.as_secs() as libc::time_t;
    let mut utc = std::mem::MaybeUninit::<libc::tm>::uninit();
    // gmtime_r writes only to this task's stack, with no shared timezone buffer.
    if unsafe { libc::gmtime_r(&seconds, utc.as_mut_ptr()) }.is_null() {
        return Err(invalid());
    }
    let utc = unsafe { utc.assume_init() };
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        utc.tm_year + 1900,
        utc.tm_mon + 1,
        utc.tm_mday,
        utc.tm_hour,
        utc.tm_min,
        utc.tm_sec,
        elapsed.subsec_millis()
    ))
}
fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
pub(super) fn validate_reference(reference: &TimelineChildrenRef) -> Result<()> {
    if reference.generation == 0
        || reference.sha256.len() != 64
        || !reference
            .sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid());
    }
    Ok(())
}
fn filename(path: &Path, reference: &TimelineChildrenRef) -> Result<std::path::PathBuf> {
    validate_reference(reference)?;
    Ok(path.with_extension(format!(
        "children.{}.{}.json",
        reference.generation, reference.sha256
    )))
}
fn read_regular(path: &Path) -> Result<Vec<u8>> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES as u64 {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_BYTES {
        return Err(invalid());
    }
    Ok(bytes)
}

impl TimelineChildren {
    /// Listed descriptors, oldest first; equal creation times keep observation order.
    pub fn list(&self) -> Vec<Value> {
        let mut listed: Vec<_> = self
            .children
            .iter()
            .filter(|c| !c.retired)
            .filter_map(|c| c.descriptor.clone())
            .collect();
        listed.sort_by(|a, b| a["createdAt"].as_str().cmp(&b["createdAt"].as_str()));
        listed
    }
    pub fn get(&self, id: &str) -> Option<Value> {
        self.children
            .iter()
            .find(|c| c.id == id && !c.retired)
            .and_then(|c| c.descriptor.clone())
    }
    pub fn retired_at(&self, seq: u64) -> &[String] {
        self.retired_by
            .get(&seq)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
    pub fn is_retired(&self, id: &str) -> bool {
        self.children.iter().any(|c| c.id == id && c.retired)
    }
    /// Retired child history remains available to readers holding its identity.
    pub fn rows(&self, id: &str) -> Option<&[TimelineRow]> {
        self.children
            .iter()
            .find(|c| c.id == id)
            .map(|c| c.rows.as_slice())
    }
    /// A bounded projection for public paging; callers run reduction/selection
    /// on a blocking worker and materialize only the selected page.
    pub fn projection(&self, id: &str) -> Result<Option<crate::timeline_reduce::Projection>> {
        let Some(rows) = self.rows(id) else {
            return Ok(None);
        };
        let mut projection = crate::timeline_reduce::Projection::new("unknown".into());
        for row in rows {
            projection.append(row)?;
        }
        Ok(Some(projection))
    }
    /// Public projected history uses the same reduction kernel as the parent.
    pub fn projected_rows(&self, id: &str) -> Result<Option<Vec<Value>>> {
        self.projection(id)?.map(|view| view.rows()).transpose()
    }
    pub fn epoch(&self, id: &str) -> Option<&str> {
        self.children
            .iter()
            .find(|c| c.id == id)
            .map(|c| c.epoch.as_str())
    }
    fn ensure(&mut self, id: &str) -> Result<&mut Child> {
        let index = match self.children.iter().position(|c| c.id == id) {
            Some(index) => index,
            None => {
                if self.children.len() >= MAX_CHILDREN {
                    return Err(invalid());
                }
                let mut random = [0u8; 16];
                getrandom::fill(&mut random).map_err(|_| invalid())?;
                self.children.push(Child {
                    id: id.to_owned(),
                    epoch: digest(&random),
                    descriptor: None,
                    retired: false,
                    rows: Vec::new(),
                });
                self.children.len() - 1
            }
        };
        Ok(&mut self.children[index])
    }
    fn apply(&mut self, parent: &str, provider: &str, event: &Value) -> Result<Option<Value>> {
        let id = string(&event["id"])?;
        if self.is_retired(id) {
            return Ok(None);
        }
        match event["type"].as_str() {
            Some("remove") => {
                self.children.retain(|c| c.id != id);
                Ok(Some(
                    json!({"type":"remove","parentAgentId":parent,"subagentId":id}),
                ))
            }
            Some("timeline") => {
                let timestamp = timestamp(event)?;
                let item: paseo_protocol::AgentTimelineItem =
                    serde_json::from_value(event["item"].clone())?;
                let child = self.ensure(id)?;
                let row = TimelineRow {
                    seq: child.rows.len() as u64 + 1,
                    entry: crate::TimelineEntry {
                        timestamp: timestamp.to_owned(),
                        item: serde_json::to_value(item)?,
                        extra: BTreeMap::from([("provider".into(), json!(provider))]),
                    },
                };
                crate::timeline::row_bytes(&row)?;
                // The complete batch is reduced and budget-checked once in
                // prepare(), before the control commit; do not replay its prefix
                // for every timeline item in a provider history import.
                let update = json!({"type":"timeline","parentAgentId":parent,"subagentId":id,
                    "provider":provider,"row":row,"epoch":child.epoch});
                child.rows.push(row);
                Ok(Some(update))
            }
            Some("upsert") => {
                let timestamp = timestamp(event)?;
                let child = self.ensure(id)?;
                let previous = child.descriptor.as_ref();
                let mut descriptor = json!({"id":id,"parentAgentId":parent,"provider":provider,
                    "status":event.get("status").filter(|s| !s.is_null()).or_else(|| previous.map(|p| &p["status"])).cloned().unwrap_or(json!("running")),
                    "createdAt":previous.map(|p| p["createdAt"].clone()).unwrap_or(json!(timestamp)),"updatedAt":timestamp});
                for key in [
                    "title",
                    "description",
                    "toolCallId",
                    "cwd",
                    "subtitle",
                    "parentSubagentId",
                ] {
                    descriptor[key] = event
                        .get(key)
                        .cloned()
                        .or_else(|| previous.and_then(|p| p.get(key)).cloned())
                        .unwrap_or(Value::Null);
                }
                // Use the released wire schema, retaining all explicit nullable fields.
                let _: paseo_protocol::ProviderSubagentDescriptor =
                    serde_json::from_value(descriptor.clone())?;
                child.descriptor = Some(descriptor.clone());
                Ok(Some(json!({"type":"upsert","subagent":descriptor})))
            }
            _ => Err(invalid()),
        }
    }

    pub(super) fn retire(&mut self, seq: u64, tools: &[(String, Option<String>)]) -> Vec<String> {
        let listed: Vec<_> = self
            .children
            .iter()
            .filter(|c| !c.retired)
            .filter_map(|c| c.descriptor.as_ref())
            .collect();
        let mut retired = Vec::<String>::new();
        for child in &listed {
            if let Some(call) = child["toolCallId"].as_str()
                && tools.iter().any(|(id, provider)| {
                    id == call && provider.as_deref().is_none_or(|p| child["provider"] == p)
                })
            {
                retired.push(
                    child["id"]
                        .as_str()
                        .expect("validated descriptor")
                        .to_owned(),
                );
            }
        }
        let mut held: HashSet<_> = retired.iter().cloned().collect();
        let mut grew = !retired.is_empty();
        while grew {
            grew = false;
            for child in &listed {
                let id = child["id"].as_str().expect("validated descriptor");
                if !held.contains(id)
                    && child["parentSubagentId"]
                        .as_str()
                        .is_some_and(|p| held.contains(p))
                {
                    held.insert(id.to_owned());
                    retired.push(id.to_owned());
                    grew = true;
                }
            }
        }
        for child in &mut self.children {
            if held.contains(&child.id) {
                child.retired = true;
            }
        }
        if !retired.is_empty() {
            self.retired_by.insert(seq, retired.clone());
        }
        retired
    }
    fn validate(&self, parent: &str) -> Result<()> {
        if self.parent_agent_id != parent
            || self.children.len() > MAX_CHILDREN
            || self.children.iter().map(|c| c.rows.len()).sum::<usize>() > MAX_ROWS
        {
            return Err(invalid());
        }
        let retired: HashSet<_> = self
            .children
            .iter()
            .filter(|c| c.retired)
            .map(|c| c.id.as_str())
            .collect();
        let mut witnessed = HashSet::new();
        for (seq, ids) in &self.retired_by {
            if *seq == 0 || *seq > 9_007_199_254_740_991 || ids.is_empty() {
                return Err(invalid());
            }
            for id in ids {
                if !retired.contains(id.as_str()) || !witnessed.insert(id.as_str()) {
                    return Err(invalid());
                }
            }
        }
        if retired != witnessed {
            return Err(invalid());
        }
        let mut ids = HashSet::new();
        for child in &self.children {
            if !valid_id(&child.id) || !valid_id(&child.epoch) || !ids.insert(&child.id) {
                return Err(invalid());
            }
            if let Some(descriptor) = &child.descriptor {
                let _: paseo_protocol::ProviderSubagentDescriptor =
                    serde_json::from_value(descriptor.clone())?;
                if descriptor["id"] != child.id || descriptor["parentAgentId"] != parent {
                    return Err(invalid());
                }
            }
            let mut projection = crate::timeline_reduce::Projection::new("unknown".into());
            for row in &child.rows {
                crate::timeline::row_bytes(row)?;
                projection.append(row)?;
            }
        }
        Ok(())
    }
}

pub(super) fn load(
    path: &Path,
    control: &TimelineControl,
    parent: &str,
) -> Result<Arc<TimelineChildren>> {
    let Some(reference) = &control.children else {
        return Ok(Arc::new(TimelineChildren {
            parent_agent_id: parent.to_owned(),
            ..Default::default()
        }));
    };
    let bytes = read_regular(&filename(path, reference)?)?;
    if digest(&bytes) != reference.sha256 {
        return Err(invalid());
    }
    let children: TimelineChildren = serde_json::from_slice(&bytes)?;
    if children.generation != reference.generation || reference.generation > control.generation {
        return Err(invalid());
    }
    children.validate(parent)?;
    if children
        .retired_by
        .keys()
        .any(|seq| !control.retirements.iter().any(|r| r.seq == *seq))
    {
        return Err(invalid());
    }
    Ok(Arc::new(children))
}

pub(super) fn prepare(
    path: &Path,
    generation: u64,
    parent: &str,
    children: &mut TimelineChildren,
) -> Result<TimelineChildrenRef> {
    children.generation = generation;
    children.validate(parent)?;
    let bytes = serde_json::to_vec(children)?;
    if bytes.len() > MAX_BYTES {
        return Err(invalid());
    }
    let reference = TimelineChildrenRef {
        generation,
        sha256: digest(&bytes),
    };
    let target = filename(path, &reference)?;
    let parent_dir = path.parent().ok_or_else(invalid)?;
    #[cfg(test)]
    let fault =
        std::fs::read_to_string(path.with_extension("children.atomic-fault")).unwrap_or_default();
    #[cfg(test)]
    if fault == "before-temp" {
        return Err(std::io::Error::other("injected child pre-temp failure").into());
    }
    let mut temp = tempfile::Builder::new()
        .prefix(".paseo-children-")
        .make_in(parent_dir, crate::atomic::create_private_file)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    #[cfg(test)]
    if fault == "before-rename" {
        return Err(std::io::Error::other("injected child pre-rename failure").into());
    }
    match temp.persist_noclobber(&target) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if read_regular(&target)? != bytes {
                return Err(invalid());
            }
        }
        Err(error) => return Err(error.error.into()),
    }
    #[cfg(test)]
    if fault == "after-rename" {
        return Err(std::io::Error::other("injected child post-rename failure").into());
    }
    File::open(parent_dir)?.sync_all()?;
    Ok(reference)
}

impl TimelineStore {
    pub async fn children_snapshot(&self, parent: &str) -> Result<Arc<TimelineChildren>> {
        let id = parent.to_owned();
        self.read_control(parent, move |path, control| load(path, &control, &id))
            .await
    }
    pub async fn apply_child(
        &self,
        parent: &str,
        provider: &str,
        event: Value,
    ) -> Result<Option<Value>> {
        let mut result = self
            .apply_children(parent, vec![(provider.to_owned(), event)], false)
            .await?;
        Ok(result.pop())
    }
    /// History never replaces a child already held when the batch is admitted.
    pub async fn apply_child_history(
        &self,
        parent: &str,
        events: Vec<(String, Value)>,
    ) -> Result<Vec<Value>> {
        self.apply_children(parent, events, true).await
    }
    async fn apply_children(
        &self,
        parent: &str,
        events: Vec<(String, Value)>,
        history: bool,
    ) -> Result<Vec<Value>> {
        if events.len() > MAX_ROWS {
            return Err(invalid());
        }
        let id = parent.to_owned();
        self.control_operation(parent, move |path, mut control| {
            if serde_json::to_vec(&events)?.len() > MAX_BYTES {
                return Err(invalid());
            }
            let original = load(path, &control.head, &id)?;
            let held: HashSet<_> = original.children.iter().map(|c| c.id.clone()).collect();
            let mut candidate = (*original).clone();
            let mut updates = Vec::new();
            for (provider, event) in events {
                if !valid_id(&provider) {
                    return Err(invalid());
                }
                let child_id = string(&event["id"])?;
                if history && held.contains(child_id) {
                    continue;
                }
                if let Some(update) = candidate.apply(&id, &provider, &event)? {
                    updates.push(update);
                }
            }
            if !updates.is_empty() {
                if control.head.claude_rewind_redo.is_some() {
                    return Err(StorageError::TimelineRewindPending);
                }
                control.head.children = Some(prepare(
                    path,
                    control.head.generation.checked_add(1).ok_or_else(invalid)?,
                    &id,
                    &mut candidate,
                )?);
                crate::timeline_control::preflight_retirement(&control)?;
                crate::timeline_control::save(path, &mut control)?;
            }
            Ok(updates)
        })
        .await
    }
}
