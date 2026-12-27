//! Bounded, offline Claude transcript preparation (compat PRD §44).
//!
//! This does not rebind a running query. The lifecycle owner must stop the source
//! query, persist the new handle and cut, then resume the prepared conversation.
//! Unsupported fold records are rejected rather than discarded.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ffi::CString,
    fs::File,
    io::{BufRead, BufReader, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::OpenOptionsExt,
    },
    path::PathBuf,
    sync::Arc,
};

use serde_json::{Value, json};
use uuid::Uuid;

use crate::contract::{ConversationRewindCut, ProviderKind, ResumeHandle, SessionSpec};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TranscriptError {
    #[error("Claude transcript is unavailable or invalid")]
    Invalid,
    #[error("Claude transcript exceeds its read budget")]
    Budget,
    #[error("Claude transcript requires unsupported native metadata")]
    Unsupported,
    #[error("Claude rewind target was not found")]
    Target,
}
type Result<T> = std::result::Result<T, TranscriptError>;

#[derive(Debug, Clone, Copy)]
pub struct TranscriptLimits {
    pub file_bytes: usize,
    pub line_bytes: usize,
    pub entries: usize,
}
impl Default for TranscriptLimits {
    fn default() -> Self {
        Self {
            file_bytes: 16 * 1024 * 1024,
            line_bytes: 1024 * 1024,
            entries: 8192,
        }
    }
}
impl TranscriptLimits {
    fn validate(self) -> Result<Self> {
        let max = Self::default();
        if self.file_bytes == 0
            || self.line_bytes == 0
            || self.entries == 0
            || self.file_bytes > max.file_bytes
            || self.line_bytes > max.line_bytes
            || self.entries > max.entries
        {
            return Err(TranscriptError::Budget);
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeAnchor {
    pub user_message_id: String,
    pub assistant_message_id: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeRewindPlan {
    Fresh,
    Fork {
        message_id: String,
        cut: ConversationRewindCut,
    },
}

/// Pure counterpart of the released session's resolveConversationRewindTarget.
/// `steer_parent` comes only from a matching queued_command transcript attachment.
pub fn plan_rewind(
    anchors: &[ClaudeAnchor],
    target: &str,
    steer_parent: Option<&str>,
) -> Result<ClaudeRewindPlan> {
    let Some(index) = anchors.iter().position(|a| a.user_message_id == target) else {
        return steer_parent
            .filter(|id| !id.is_empty())
            .map(|id| ClaudeRewindPlan::Fork {
                message_id: id.into(),
                cut: ConversationRewindCut::AtTarget {},
            })
            .ok_or(TranscriptError::Target);
    };
    for previous in (0..index).rev() {
        let anchor = &anchors[previous];
        if let Some(id) = anchor
            .assistant_message_id
            .as_deref()
            .filter(|id| !id.is_empty())
        {
            return Ok(ClaudeRewindPlan::Fork {
                message_id: id.into(),
                cut: if previous == index - 1 {
                    ConversationRewindCut::AtTarget {}
                } else {
                    ConversationRewindCut::After {
                        retained_message_id: Some(anchor.user_message_id.clone()),
                    }
                },
            });
        }
    }
    Ok(ClaudeRewindPlan::Fresh)
}

/// Trusted host-selected project directory. No directory discovery or user paths.
#[derive(Debug, Clone)]
pub struct ClaudeTranscriptStore {
    directory: Arc<File>,
    cwd: PathBuf,
    limits: TranscriptLimits,
}
impl ClaudeTranscriptStore {
    /// Open a project folder once; later reads/writes are relative to this pinned
    /// directory FD, so renames or symlink replacement cannot redirect them.
    pub async fn open(directory: PathBuf, cwd: PathBuf, limits: TranscriptLimits) -> Result<Self> {
        tokio::task::spawn_blocking(move || {
            let limits = limits.validate()?;
            if !directory.is_absolute() || !cwd.is_absolute() {
                return Err(TranscriptError::Invalid);
            }
            let directory = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(directory)
                .map_err(|_| TranscriptError::Invalid)?;
            Ok(Self {
                directory: Arc::new(directory),
                cwd,
                limits,
            })
        })
        .await
        .map_err(|_| TranscriptError::Invalid)?
    }

    pub async fn read(&self, session_id: String) -> Result<ClaudeTranscript> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.read_sync(&session_id))
            .await
            .map_err(|_| TranscriptError::Invalid)?
    }

    /// Probe only the exact UUID in this pinned trusted directory. Missing is a
    /// reserved fresh identity; an existing target must contain a validated
    /// main-chain message before a fresh identity may be resumed.
    pub async fn has_transcript(&self, session_id: String) -> Result<bool> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            valid_uuid(&session_id)?;
            let name = CString::new(format!("{session_id}.jsonl")).expect("UUID filename");
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            let result = unsafe {
                libc::fstatat(
                    store.directory.as_raw_fd(),
                    name.as_ptr(),
                    stat.as_mut_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
            if result < 0 {
                return if std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound {
                    Ok(false)
                } else {
                    Err(TranscriptError::Invalid)
                };
            }
            let transcript = store.read_sync(&session_id)?;
            // The SDK-compatible reader ignores malformed JSON and unknown
            // records. Its successful return alone does not prove that the CLI
            // can resume this fresh identity after a partial file creation.
            let resumable = transcript.entries.iter().any(|entry| {
                let kind = entry["type"].as_str().unwrap_or("");
                matches!(kind, "user" | "assistant")
                    && entry["sessionId"] == session_id
                    && entry["isSidechain"] != true
                    && entry["parentToolUseID"].is_null()
                    && entry["parent_tool_use_id"].is_null()
                    && entry["message"]["role"] == kind
                    && (entry["message"]["content"].is_string()
                        || entry["message"]["content"].is_array())
            });
            if !resumable {
                return Err(TranscriptError::Invalid);
            }
            Ok(true)
        })
        .await
        .map_err(|_| TranscriptError::Invalid)?
    }

    fn read_sync(&self, session_id: &str) -> Result<ClaudeTranscript> {
        valid_uuid(session_id)?;
        let file = open_relative(
            &self.directory,
            &format!("{session_id}.jsonl"),
            libc::O_RDONLY,
        )?;
        let metadata = file.metadata().map_err(|_| TranscriptError::Invalid)?;
        if !metadata.is_file() {
            return Err(TranscriptError::Invalid);
        }
        if metadata.len() > self.limits.file_bytes as u64 {
            return Err(TranscriptError::Budget);
        }
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        let mut total = 0usize;
        let mut entries = Vec::new();
        let mut title = None;
        let mut ai_title = None;
        let mut metadata = crate::claude_metadata::Metadata::default();
        let mut records = 0usize;
        let mut prompts = crate::claude_history::PromptIndex::default();
        loop {
            line.clear();
            let n = (&mut reader)
                .take(self.limits.line_bytes as u64 + 1)
                .read_until(b'\n', &mut line)
                .map_err(|_| TranscriptError::Invalid)?;
            if n == 0 {
                break;
            }
            total = total.checked_add(n).ok_or(TranscriptError::Budget)?;
            if n > self.limits.line_bytes || total > self.limits.file_bytes {
                return Err(TranscriptError::Budget);
            }
            // The released SDK ignores malformed JSON and records with no type.
            let entry = match serde_json::from_slice::<Value>(&line) {
                Ok(value) => value,
                Err(error) if error.to_string().starts_with("recursion limit exceeded") => {
                    return Err(TranscriptError::Budget);
                }
                Err(_) => continue,
            };
            let Some(kind) = entry.get("type").and_then(Value::as_str) else {
                continue;
            };
            records += 1;
            if records > self.limits.entries {
                return Err(TranscriptError::Budget);
            }
            if let Some(value) = entry["customTitle"].as_str().filter(|s| !s.is_empty()) {
                title = Some(value.to_owned());
            }
            if let Some(value) = entry["aiTitle"].as_str().filter(|s| !s.is_empty()) {
                ai_title = Some(value.to_owned());
            }
            prompts.observe(&entry)?;
            metadata.observe(&entry, session_id, self.limits)?;
            if !matches!(
                kind,
                "user" | "assistant" | "attachment" | "system" | "progress"
            ) {
                continue;
            }
            if entry["uuid"].as_str().is_none() {
                continue;
            }
            if entries.len() >= self.limits.entries {
                return Err(TranscriptError::Budget);
            }
            validate_entry(&entry, session_id)?;
            entries.push(entry);
        }
        Ok(ClaudeTranscript {
            store: self.clone(),
            session_id: session_id.into(),
            entries,
            title: title.or(ai_title),
            metadata,
            prompt_ids: prompts.finish(),
        })
    }
}

/// Check a host-selected config/cwd's exact target, without directory discovery.
/// Only absence returns false; all existing targets must contain recoverable
/// main-chain message evidence in the fully bounded reader.
pub async fn claude_transcript_exists(
    config: PathBuf,
    cwd: PathBuf,
    session_id: String,
) -> Result<bool> {
    valid_uuid(&session_id)?;
    if !config.is_absolute() || !cwd.is_absolute() {
        return Err(TranscriptError::Invalid);
    }
    let project_cwd = cwd.clone();
    let directory = tokio::task::spawn_blocking(move || {
        let canonical = std::fs::canonicalize(&project_cwd).unwrap_or(project_cwd);
        let directory = config
            .join("projects")
            .join(crate::claude_native::encode_project(
                &canonical.to_string_lossy(),
            ));
        match std::fs::symlink_metadata(&directory) {
            Ok(_) => Ok(Some(directory)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(TranscriptError::Invalid),
        }
    })
    .await
    .map_err(|_| TranscriptError::Invalid)??;
    let Some(directory) = directory else {
        return Ok(false);
    };
    ClaudeTranscriptStore::open(directory, cwd, TranscriptLimits::default())
        .await?
        .has_transcript(session_id)
        .await
}

/// Complete bounded source snapshot. Debug deliberately excludes transcript data.
pub struct ClaudeTranscript {
    store: ClaudeTranscriptStore,
    session_id: String,
    entries: Vec<Value>,
    title: Option<String>,
    metadata: crate::claude_metadata::Metadata,
    prompt_ids: Vec<String>,
}
impl std::fmt::Debug for ClaudeTranscript {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaudeTranscript")
            .field("entries", &self.entries.len())
            .finish_non_exhaustive()
    }
}
impl ClaudeTranscript {
    /// Live and disk anchors deliberately exclude sidechains and synthetic/tool
    /// result user rows, just as the released session's prompt tracking does.
    pub fn anchors(&self) -> Vec<ClaudeAnchor> {
        let mut anchors: Vec<ClaudeAnchor> = Vec::new();
        let mut seen = HashSet::new();
        for entry in &self.entries {
            if entry["isSidechain"] == true
                || entry["parent_tool_use_id"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
            {
                continue;
            }
            let id = entry["uuid"].as_str().expect("validated ID");
            if entry["type"] == "user" && !synthetic_user(entry) && seen.insert(id) {
                anchors.push(ClaudeAnchor {
                    user_message_id: id.into(),
                    assistant_message_id: None,
                });
            } else if entry["type"] == "assistant"
                && let Some(anchor) = anchors.last_mut()
            {
                anchor.assistant_message_id = Some(id.into());
            }
        }
        anchors
    }

    /// Complete replay IDs for recovery, independent of fork-planning anchors.
    /// Computed by the bounded reader in its blocking task; never returns bodies.
    pub fn provider_prompt_ids(&self) -> &[String] {
        &self.prompt_ids
    }

    pub fn plan(&self, target: &str) -> Result<ClaudeRewindPlan> {
        let parent = self.entries.iter().find_map(|entry| {
            (entry["type"] == "attachment"
                && entry["attachment"]["type"] == "queued_command"
                && entry["attachment"]["source_uuid"] == target)
                .then(|| entry["parentUuid"].as_str())
                .flatten()
        });
        plan_rewind(&self.anchors(), target, parent)
    }

    /// Prepare a fork at an actual native entry (inclusive). This is the SDK fork
    /// primitive, separate from the session's before-prompt rewind planner.
    pub async fn fork(self, target: Option<String>) -> Result<PreparedClaudeTranscript> {
        tokio::task::spawn_blocking(move || self.fork_sync(target.as_deref()))
            .await
            .map_err(|_| TranscriptError::Invalid)?
    }

    pub async fn rewind(
        self,
        target: String,
    ) -> Result<(PreparedClaudeTranscript, ConversationRewindCut)> {
        let plan = self.plan(&target)?;
        match plan {
            ClaudeRewindPlan::Fresh => {
                let prepared = PreparedClaudeTranscript::fresh(self.store, self.session_id);
                Ok((
                    prepared,
                    ConversationRewindCut::After {
                        retained_message_id: None,
                    },
                ))
            }
            ClaudeRewindPlan::Fork { message_id, cut } => {
                Ok((self.fork(Some(message_id)).await?, cut))
            }
        }
    }

    fn fork_sync(self, target: Option<&str>) -> Result<PreparedClaudeTranscript> {
        let mut entries: Vec<_> = self
            .entries
            .into_iter()
            .filter(|e| e["isSidechain"] != true)
            .collect();
        if let Some(target) = target.filter(|id| !id.is_empty()) {
            let index = entries
                .iter()
                .position(|e| e["uuid"] == target)
                .or_else(|| {
                    entries
                        .iter()
                        .position(|e| e["attachment"]["source_uuid"] == target)
                })
                .ok_or(TranscriptError::Target)?;
            let cut = entries[index]["uuid"]
                .as_str()
                .expect("validated ID")
                .to_owned();
            entries.truncate(index + 1);
            // The SDK drops an unfinished ordinary compaction after the last
            // conversation message, but keeps durationMs=0 self-anchored micro
            // boundaries. Only a targeted fork applies this tail selection.
            let last_message = entries
                .iter()
                .rposition(|e| e["type"] == "user" || e["type"] == "assistant");
            if let Some(index) = entries.iter().enumerate().find_map(|(i, e)| {
                (last_message.is_none_or(|last| i > last) && ordinary_boundary(e)).then_some(i)
            }) {
                let boundary = &entries[index];
                let prefix = &entries[..index];
                let retained = (compact_anchor(boundary) != boundary["uuid"].as_str())
                    .then(|| {
                        prefix.iter().rposition(|e| {
                            compact_references(boundary)
                                .chain(boundary.get("logicalParentUuid"))
                                .any(|id| id == &e["uuid"])
                        })
                    })
                    .flatten();
                let anchor = prefix
                    .iter()
                    .rev()
                    .find(|e| e["type"] == "system" && e["subtype"] == "compact_boundary")
                    .filter(|e| {
                        ordinary_boundary(e)
                            && retained.is_some_and(|i| {
                                compact_references(e).any(|id| id == &prefix[i]["uuid"])
                            })
                    })
                    .and_then(compact_anchor)
                    .and_then(|id| prefix.iter().rposition(|e| e["uuid"] == id));
                let end = retained
                    .into_iter()
                    .chain(anchor)
                    .max()
                    .map_or(index, |i| i + 1);
                if entries[..end].iter().any(|e| e["type"] != "progress") {
                    entries.truncate(end);
                }
            }
            // SDK DUe clears preserved state that points at the cut itself.
            for entry in &mut entries {
                if ordinary_boundary(entry)
                    && compact_anchor(entry) == Some(cut.as_str())
                    && let Some(metadata) = entry
                        .get_mut("compactMetadata")
                        .and_then(Value::as_object_mut)
                {
                    for field in ["preservedMessages", "preservedSegment", "postTokens"] {
                        metadata.remove(field);
                    }
                }
            }
            crate::claude_topology::prune(&mut entries)?;
        }
        let mut uuids = HashMap::new();
        let mut by_id = HashMap::new();
        for (i, entry) in entries.iter().enumerate() {
            let id = entry["uuid"].as_str().expect("validated");
            if by_id.insert(id, i).is_some() {
                return Err(TranscriptError::Unsupported);
            }
            uuids.insert(id, Uuid::new_v4().to_string());
        }
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let fork_id = Uuid::new_v4().to_string();
        let mut output = Vec::new();
        if let Some(suppression) = self.metadata.suppression(&fork_id, &now) {
            output.push(suppression);
        }
        let mut rebind = ClaudePromptRebind::new(self.session_id.clone());
        for entry in &entries {
            if entry["type"] == "progress" {
                continue;
            }
            let id = entry["uuid"].as_str().expect("validated");
            let mut row = entry.clone();
            let object = row.as_object_mut().expect("object");
            let mut parent = entry["parentUuid"].as_str();
            let mut visited = HashSet::new();
            let retained_parent = loop {
                let Some(id) = parent else {
                    break None;
                };
                let Some(index) = by_id.get(id) else {
                    break None;
                };
                let prior = &entries[*index];
                if !visited.insert(id) {
                    return Err(TranscriptError::Unsupported);
                }
                if prior["type"] != "progress" {
                    break uuids.get(id).cloned();
                }
                parent = prior["parentUuid"].as_str();
            };
            if let Some(logical) = object.get("logicalParentUuid").and_then(Value::as_str) {
                object.insert("logicalParentUuid".into(), json!(uuids.get(logical)));
            }
            if entry["type"] == "system"
                && let Some(metadata) = object
                    .get_mut("compactMetadata")
                    .and_then(Value::as_object_mut)
            {
                metadata.remove("runningTurnSends");
                let remap = |value: &mut Value| {
                    if let Some(mapped) = value.as_str().and_then(|id| {
                        uuids
                            .get(id)
                            .filter(|_| entries[by_id[id]]["type"] != "progress")
                    }) {
                        *value = json!(mapped);
                    }
                };
                for (field, keys) in [
                    ("preservedMessages", ["anchorUuid", "uuids", "allUuids"]),
                    ("preservedSegment", ["headUuid", "anchorUuid", "tailUuid"]),
                ] {
                    if let Some(preserved) = metadata.get_mut(field).and_then(Value::as_object_mut)
                    {
                        for key in keys {
                            if let Some(value) = preserved.get_mut(key) {
                                if let Some(ids) = value.as_array_mut() {
                                    ids.iter_mut().for_each(remap);
                                } else {
                                    remap(value);
                                }
                            }
                        }
                    }
                }
            }
            if entry["attachment"]["type"] == "deferred_tools_record"
                && let Some(names) = entry["attachment"]["nameOnlyAnnouncements"].as_array()
            {
                object.get_mut("attachment").expect("attachment")["nameOnlyAnnouncements"] = json!(
                    names
                        .iter()
                        .filter_map(|v| uuids.get(v.as_str()?))
                        .collect::<Vec<_>>()
                );
            }
            if let Some(source) = entry["attachment"]["source_uuid"]
                .as_str()
                .and_then(|id| uuids.get(id))
            {
                object.get_mut("attachment").expect("attachment")["source_uuid"] = json!(source);
            }
            if entry["type"] == "assistant" {
                let request_session = entry["requestSessionId"]
                    .as_str()
                    .or_else(|| entry["forkedFrom"]["sessionId"].as_str())
                    .or_else(|| entry["sessionId"].as_str());
                if let Some(id) = request_session {
                    object.insert("requestSessionId".into(), json!(id));
                }
            } else {
                object.remove("requestSessionId");
            }
            for field in [
                "teamName",
                "agentName",
                "sessionKind",
                "slug",
                "sourceToolAssistantUUID",
                "summarizedTurnPromptUuids",
                "droppedPromptUuids",
                "sentAsUuid",
                "turnAttributionKey",
            ] {
                object.remove(field);
            }
            if entry["type"] == "system" && entry["subtype"] == "model_refusal_fallback" {
                object.insert("neutralizedByFork".into(), json!(true));
            }
            object.insert("uuid".into(), json!(uuids[id]));
            object.insert("parentUuid".into(), json!(retained_parent));
            object.insert("sessionId".into(), json!(fork_id));
            object.insert("isSidechain".into(), json!(false));
            object.insert(
                "forkedFrom".into(),
                json!({"sessionId":self.session_id,"messageUuid":id}),
            );
            rebind.observe(entry, &row)?;
            output.push(row);
        }
        let Some(last) = output
            .last_mut()
            .filter(|row| row.get("forkedFrom").is_some())
        else {
            return Err(TranscriptError::Target);
        };
        last["timestamp"] = json!(now);
        let title = self
            .title
            .or_else(|| output.iter().find_map(first_prompt_text))
            .unwrap_or_else(|| "Forked session".into());
        self.metadata
            .append(&mut output, &fork_id, &self.session_id, &now);
        output.push(json!({"type":"custom-title","sessionId":fork_id,"customTitle":format!("{title} (fork)"),"uuid":Uuid::new_v4().to_string(),"timestamp":now}));
        rebind.validate(&output)?;
        PreparedClaudeTranscript::create_with_id(self.store, fork_id, &output, rebind)
    }
}

/// Evidence from this prepared file only, not ancestral aliases or receipt IDs.
/// The durable lifecycle owner must atomically bind it with the target handle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaudePromptRebind {
    source_session_id: String,
    replay_prompt_ids: Vec<String>,
    prompt_id_map: BTreeMap<String, String>,
    bytes: usize,
}
impl ClaudePromptRebind {
    fn new(source_session_id: String) -> Self {
        Self {
            source_session_id,
            replay_prompt_ids: Vec::new(),
            prompt_id_map: BTreeMap::new(),
            bytes: 0,
        }
    }
    fn observe(&mut self, source: &Value, target: &Value) -> Result<()> {
        // Extract each side with the same released converter contract as a full
        // replay. UUID fields alone include synthetic and non-prompt records.
        let prompt = |entry: &Value| -> Result<Option<String>> {
            let mut index = crate::claude_history::PromptIndex::default();
            index.observe(entry)?;
            Ok(index.finish().pop())
        };
        let (source, target) = match (prompt(source)?, prompt(target)?) {
            (Some(source), Some(target)) => (source, target),
            (None, None) => return Ok(()),
            _ => return Err(TranscriptError::Unsupported),
        };
        if let Some(previous) = self.prompt_id_map.get(&source) {
            if previous != &target {
                return Err(TranscriptError::Unsupported);
            }
        } else {
            self.bytes = self
                .bytes
                .checked_add(source.len())
                .and_then(|bytes| bytes.checked_add(target.len()))
                .ok_or(TranscriptError::Budget)?;
            if self.prompt_id_map.len() >= TranscriptLimits::default().entries
                || self.bytes > 4 * 1024 * 1024
            {
                return Err(TranscriptError::Budget);
            }
            self.prompt_id_map.insert(source, target.clone());
        }
        if self.replay_prompt_ids.last() != Some(&target) {
            self.replay_prompt_ids.push(target);
        }
        Ok(())
    }
    fn validate(&self, entries: &[Value]) -> Result<()> {
        let mut replay = crate::claude_history::PromptIndex::default();
        for entry in entries {
            replay.observe(entry)?;
        }
        let targets: HashSet<_> = self.prompt_id_map.values().collect();
        if replay.finish() != self.replay_prompt_ids || targets.len() != self.prompt_id_map.len() {
            return Err(TranscriptError::Unsupported);
        }
        Ok(())
    }
    pub fn source_session_id(&self) -> &str {
        &self.source_session_id
    }
    pub fn replay_prompt_ids(&self) -> &[String] {
        &self.replay_prompt_ids
    }
    pub fn prompt_id_map(&self) -> &BTreeMap<String, String> {
        &self.prompt_id_map
    }
}

/// A fully synced fork file, or a fresh identity with no file yet. Owned fork
/// files are removed on drop until the lifecycle owner explicitly commits them.
/// Dropping a cancelled spawn_blocking result removes its private fork too.
#[derive(Debug)]
pub struct PreparedClaudeTranscript {
    directory: Arc<File>,
    name: CString,
    persistence: ResumeHandle,
    prompt_rebind: ClaudePromptRebind,
    fresh: bool,
    committed: bool,
}
impl PreparedClaudeTranscript {
    fn fresh(store: ClaudeTranscriptStore, source_session_id: String) -> Self {
        let id = Uuid::new_v4().to_string();
        Self {
            directory: store.directory,
            name: CString::new(format!("{id}.jsonl")).expect("UUID filename"),
            persistence: ResumeHandle {
                provider: ProviderKind::Claude,
                native_id: id,
                cwd: store.cwd,
            },
            prompt_rebind: ClaudePromptRebind::new(source_session_id),
            fresh: true,
            committed: false,
        }
    }
    fn create_with_id(
        store: ClaudeTranscriptStore,
        id: String,
        entries: &[Value],
        prompt_rebind: ClaudePromptRebind,
    ) -> Result<Self> {
        if entries.len() > store.limits.entries {
            return Err(TranscriptError::Budget);
        }
        let name = format!("{id}.jsonl");
        let mut file = open_relative(
            &store.directory,
            &name,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        )?;
        let prepared = Self {
            directory: store.directory,
            name: CString::new(name).expect("UUID filename"),
            persistence: ResumeHandle {
                provider: ProviderKind::Claude,
                native_id: id,
                cwd: store.cwd,
            },
            prompt_rebind,
            fresh: false,
            committed: false,
        };
        let mut total = 0usize;
        for entry in entries {
            let bytes = serde_json::to_vec(entry).map_err(|_| TranscriptError::Invalid)?;
            total = total
                .checked_add(bytes.len() + 1)
                .ok_or(TranscriptError::Budget)?;
            // Remapped UUIDs and metadata count against independent output bounds.
            if bytes.len() + 1 > store.limits.line_bytes || total > store.limits.file_bytes {
                return Err(TranscriptError::Budget);
            }
            file.write_all(&bytes)
                .and_then(|_| file.write_all(b"\n"))
                .map_err(|_| TranscriptError::Invalid)?;
        }
        file.sync_all()
            .and_then(|_| prepared.directory.sync_all())
            .map_err(|_| TranscriptError::Invalid)?;
        Ok(prepared)
    }
    pub fn persistence(&self) -> &ResumeHandle {
        &self.persistence
    }
    pub fn prompt_rebind(&self) -> &ClaudePromptRebind {
        &self.prompt_rebind
    }
    /// Bind a clean host-selected launch spec without committing this fork. The
    /// owner retains cleanup responsibility until its durable commit boundary.
    pub fn bind(&self, spec: &mut SessionSpec) -> Result<()> {
        if spec.provider != ProviderKind::Claude
            || spec.cwd != self.persistence.cwd
            || spec.resume.is_some()
            || spec.fresh_session_id.is_some()
            || spec.validate().is_err()
        {
            return Err(TranscriptError::Invalid);
        }
        if self.fresh {
            spec.fresh_session_id = Some(self.persistence.native_id.clone());
        } else {
            spec.resume = Some(self.persistence.clone());
        }
        Ok(())
    }
    /// Fresh identities must be started with --session-id, never --resume.
    pub fn is_fresh(&self) -> bool {
        self.fresh
    }
    /// Call only under the owning Agent's lifecycle lock, at its persistence boundary.
    pub fn commit(mut self) -> ResumeHandle {
        self.committed = true;
        self.persistence.clone()
    }
}
impl Drop for PreparedClaudeTranscript {
    fn drop(&mut self) {
        if !self.committed && !self.fresh {
            // Unlink only our newly created UUID file in the pinned directory.
            unsafe {
                libc::unlinkat(self.directory.as_raw_fd(), self.name.as_ptr(), 0);
            }
        }
    }
}

fn valid_uuid(id: &str) -> Result<()> {
    if Uuid::parse_str(id)
        .ok()
        .is_some_and(|uuid| uuid.to_string() == id)
    {
        Ok(())
    } else {
        Err(TranscriptError::Invalid)
    }
}
fn open_relative(directory: &File, name: &str, flags: i32) -> Result<File> {
    let name = CString::new(name).map_err(|_| TranscriptError::Invalid)?;
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
            0o600,
        )
    };
    if fd < 0 {
        Err(TranscriptError::Invalid)
    } else {
        // SAFETY: openat returned a new owned FD; no other File owns it.
        Ok(unsafe { File::from_raw_fd(fd) })
    }
}
fn validate_entry(entry: &Value, source: &str) -> Result<()> {
    for field in ["uuid", "parentUuid", "logicalParentUuid"] {
        if let Some(value) = entry.get(field).filter(|v| !v.is_null())
            && !value
                .as_str()
                .is_some_and(|id| !id.is_empty() && id.len() <= 1024)
        {
            return Err(TranscriptError::Invalid);
        }
    }
    if entry.get("sessionId").is_some_and(|id| id != source) {
        return Err(TranscriptError::Invalid);
    }
    if entry.get("fold").is_some()
        || (entry.get("compactMetadata").is_some()
            && !(entry["type"] == "system" && entry["subtype"] == "compact_boundary"))
    {
        return Err(TranscriptError::Unsupported);
    }
    Ok(())
}
fn compact_anchor(entry: &Value) -> Option<&str> {
    let metadata = &entry["compactMetadata"];
    metadata
        .get("preservedMessages")
        .filter(|v| !v.is_null())
        .unwrap_or(&metadata["preservedSegment"])["anchorUuid"]
        .as_str()
}
pub(super) fn compact_references(entry: &Value) -> impl Iterator<Item = &Value> {
    entry["compactMetadata"]["preservedMessages"]["uuids"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(
            ["headUuid", "tailUuid"]
                .into_iter()
                .filter_map(|key| entry["compactMetadata"]["preservedSegment"].get(key)),
        )
}
fn ordinary_boundary(entry: &Value) -> bool {
    entry["type"] == "system"
        && entry["subtype"] == "compact_boundary"
        && !(entry["compactMetadata"]["durationMs"].as_f64() == Some(0.0)
            && compact_anchor(entry) == entry["uuid"].as_str())
}
fn synthetic_user(entry: &Value) -> bool {
    entry["isSynthetic"] == true
        || entry["isMeta"] == true
        || entry["noCommandRan"] == true
        || entry
            .get("toolUseResult")
            .is_some_and(|v| !v.is_null() && v != &json!(false))
        || entry["message"]["content"]
            .as_array()
            .is_some_and(|content| content.iter().any(|block| block["type"] == "tool_result"))
}
fn first_prompt_text(entry: &Value) -> Option<String> {
    if entry["type"] != "user" || synthetic_user(entry) {
        return None;
    }
    let content = &entry["message"]["content"];
    content.as_str().map(str::to_owned).or_else(|| {
        content.as_array()?.iter().find_map(|block| {
            (block["type"] == "text")
                .then(|| block["text"].as_str().map(str::to_owned))
                .flatten()
        })
    })
}

#[cfg(test)]
#[path = "claude_transcript_tests.rs"]
mod disk_tests;
