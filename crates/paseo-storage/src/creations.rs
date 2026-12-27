use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions, ReadDir},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedMutexGuard, oneshot};

use crate::{
    Result, StorageError, blocking, index::KeyedLocks, read_optional, remove_optional,
    write_json_atomic,
};

/// Byte-compatible Node creation receipt. Preserve snapshot extension fields.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CreationRecord {
    pub fingerprint: String,
    pub snapshot: Value,
    pub in_flight: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl CreationRecord {
    fn validate(&self) -> Result<()> {
        crate::no_reserved_fields(&self.extra, &["fingerprint", "snapshot", "inFlight"])?;
        if self.fingerprint.is_empty() || !self.snapshot.is_object() {
            return Err(StorageError::Invalid("invalid creation receipt"));
        }
        let snapshot = &self.snapshot;
        if !matches!(
            snapshot.get("kind").and_then(Value::as_str),
            Some("workspace" | "agent")
        ) || !snapshot.get("idempotencyKey").is_some_and(Value::is_string)
            || snapshot.get("revision").and_then(Value::as_u64).is_none()
            || !matches!(
                snapshot.get("phase").and_then(Value::as_str),
                Some(
                    "accepted"
                        | "workspace_ready"
                        | "agent_ready"
                        | "prompt_started"
                        | "completed"
                        | "failed"
                )
            )
            || ["workspaceId", "agentId", "error"].iter().any(|key| {
                !snapshot
                    .get(*key)
                    .is_some_and(|value| value.is_null() || value.is_string())
            })
            || snapshot
                .get("outcomeUnknown")
                .is_some_and(|value| !value.is_boolean())
        {
            return Err(StorageError::Invalid("invalid creation snapshot"));
        }
        if !matches!(
            self.in_flight.as_deref(),
            None | Some("workspace" | "agent" | "prompt")
        ) {
            return Err(StorageError::Invalid("invalid creation stage"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct TtlPolicy {
    pub completed_ttl: Duration,
    pub abandoned_ttl: Duration,
    pub orphan_claim_ttl: Duration,
    /// Upper bound on directory entries inspected per tick, including unknown files.
    pub scan_budget: usize,
}

impl Default for TtlPolicy {
    fn default() -> Self {
        Self {
            completed_ttl: Duration::from_secs(24 * 3600),
            abandoned_ttl: Duration::from_secs(7 * 24 * 3600),
            orphan_claim_ttl: Duration::from_secs(7 * 24 * 3600),
            scan_budget: 256,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct CleanupReport {
    pub scanned: usize,
    pub removed_receipts: usize,
    pub removed_claims: usize,
    pub removed_lease_files: usize,
    pub skipped_active: usize,
    pub skipped_in_flight: usize,
    pub errors: usize,
    pub cycle_complete: bool,
}

#[derive(Default)]
struct Cursor {
    entries: Option<ReadDir>,
    leases: bool,
}

struct Inner {
    directory: PathBuf,
    admission: KeyedLocks,
    cursor: Mutex<Cursor>,
}

/// Share clones within a daemon. Short cross-process commits use 64 persistent
/// stripe locks; per-request execution leases are removed with expired receipts.
/// Thus lock bookkeeping does not retain one file per historical request forever.
#[derive(Clone)]
pub struct CreationStore {
    inner: Arc<Inner>,
}

struct LeaseHold {
    _local: OwnedMutexGuard<()>,
    _file: File,
}

/// Own this lease through resource provisioning and prompt submission. Replays
/// must inspect the existing snapshot/inFlight before executing side effects.
/// A non-null persisted inFlight after restart means an uncertain outcome, just
/// as in Node: reconcile it rather than reissuing an irreversible operation.
pub struct CreationLease {
    inner: Arc<Inner>,
    identity: String,
    fingerprint: String,
    hold: Arc<LeaseHold>,
}

impl CreationStore {
    pub fn new(directory: impl AsRef<Path>) -> Self {
        Self {
            inner: Arc::new(Inner {
                directory: directory.as_ref().to_path_buf(),
                admission: KeyedLocks::default(),
                cursor: Mutex::new(Cursor::default()),
            }),
        }
    }

    /// Singleflight across sockets, tasks, and independently opened Rust stores.
    /// `snapshot` supplies initial resource IDs; standard identity fields are set
    /// here. An existing receipt is never replaced by a new request's IDs.
    pub async fn begin(
        &self,
        kind: &str,
        key: &str,
        fingerprint: String,
        mut snapshot: Value,
    ) -> Result<CreationLease> {
        validate_kind(kind)?;
        if !snapshot.is_object() {
            return Err(StorageError::Invalid("creation snapshot must be an object"));
        }
        snapshot["kind"] = json!(kind);
        snapshot["idempotencyKey"] = json!(key);
        snapshot
            .as_object_mut()
            .unwrap()
            .entry("phase")
            .or_insert(json!("accepted"));
        snapshot
            .as_object_mut()
            .unwrap()
            .entry("revision")
            .or_insert(json!(0));
        snapshot
            .as_object_mut()
            .unwrap()
            .entry("error")
            .or_insert(Value::Null);
        snapshot
            .as_object_mut()
            .unwrap()
            .entry("workspaceId")
            .or_insert(Value::Null);
        snapshot
            .as_object_mut()
            .unwrap()
            .entry("agentId")
            .or_insert(Value::Null);
        let identity = creation_identity(kind, key);
        let local = self.inner.admission.get(&identity).lock_owned().await;
        loop {
            let inner = self.inner.clone();
            let identity_for_work = identity.clone();
            let fingerprint_for_work = fingerprint.clone();
            let initial = snapshot.clone();
            let file = blocking(move || {
                let _stripe = stripe_lock(&inner, &identity_for_work, false)?.unwrap();
                let Some(lease) = try_lease(&inner, &identity_for_work, true)? else {
                    return Ok(None);
                };
                if let Some(record) = read_record(&inner, &identity_for_work)? {
                    if record.fingerprint != fingerprint_for_work {
                        return Err(StorageError::RequestConflict);
                    }
                } else {
                    let record = CreationRecord {
                        fingerprint: fingerprint_for_work,
                        snapshot: initial,
                        in_flight: None,
                        extra: BTreeMap::new(),
                    };
                    record.validate()?;
                    write_json_atomic(&receipt_path(&inner, &identity_for_work), &record)?;
                }
                Ok(Some(lease))
            })
            .await?;
            if let Some(file) = file {
                return Ok(CreationLease {
                    inner: self.inner.clone(),
                    identity,
                    fingerprint,
                    hold: Arc::new(LeaseHold {
                        _local: local,
                        _file: file,
                    }),
                });
            }
            // Do not block a Tokio worker or retain an opened stale inode while
            // waiting. Cleanup removes lease files only under the same stripe.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub async fn read(&self, kind: &str, key: &str) -> Result<Option<CreationRecord>> {
        validate_kind(kind)?;
        let inner = self.inner.clone();
        let identity = creation_identity(kind, key);
        blocking(move || read_record(&inner, &identity)).await
    }

    pub async fn cleanup(&self, policy: TtlPolicy) -> Result<CleanupReport> {
        self.cleanup_at(policy, SystemTime::now()).await
    }

    /// Explicit clock is useful for deterministic TTL tests and administrative sweeps.
    pub async fn cleanup_at(&self, policy: TtlPolicy, now: SystemTime) -> Result<CleanupReport> {
        let inner = self.inner.clone();
        blocking(move || sweep(&inner, &policy, now)).await
    }

    pub fn start_cleanup(&self, policy: TtlPolicy, interval: Duration) -> Result<CleanupHandle> {
        if interval.is_zero() || policy.scan_budget == 0 {
            return Err(StorageError::Invalid(
                "cleanup interval and scan budget must be positive",
            ));
        }
        let (stop, mut stopped) = oneshot::channel();
        let report = Arc::new(Mutex::new(CleanupReport::default()));
        let latest = report.clone();
        let store = self.clone();
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval(interval);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => break,
                    _ = timer.tick() => {
                        let result = store.cleanup(policy.clone()).await.unwrap_or_else(|_| CleanupReport { errors: 1, ..Default::default() });
                        *latest.lock().unwrap_or_else(|e| e.into_inner()) = result;
                    }
                }
            }
        });
        Ok(CleanupHandle {
            stop: Some(stop),
            task: Some(task),
            report,
        })
    }
}

impl CreationLease {
    pub fn identity(&self) -> &str {
        &self.identity
    }

    pub async fn read(&self) -> Result<CreationRecord> {
        let inner = self.inner.clone();
        let identity = self.identity.clone();
        let hold = self.hold.clone();
        blocking(move || {
            let _hold = hold;
            read_record(&inner, &identity)?
                .ok_or(StorageError::Invalid("leased receipt is missing"))
        })
        .await
    }

    pub async fn save(&self, record: CreationRecord) -> Result<()> {
        record.validate()?;
        if record.fingerprint != self.fingerprint {
            return Err(StorageError::RequestConflict);
        }
        let kind = record
            .snapshot
            .get("kind")
            .and_then(Value::as_str)
            .ok_or(StorageError::Invalid("creation kind required"))?;
        let key = record
            .snapshot
            .get("idempotencyKey")
            .and_then(Value::as_str)
            .ok_or(StorageError::Invalid("idempotency key required"))?;
        if creation_identity(kind, key) != self.identity {
            return Err(StorageError::RequestConflict);
        }
        let inner = self.inner.clone();
        let identity = self.identity.clone();
        let hold = self.hold.clone();
        blocking(move || {
            let _hold = hold;
            let _stripe = stripe_lock(&inner, &identity, false)?.unwrap();
            write_json_atomic(&receipt_path(&inner, &identity), &record)
        })
        .await
    }

    /// Returns true for a new claim, false for a same-owner replay. Check external
    /// resource existence before calling; an existing claim by this owner wins.
    pub async fn claim(
        &self,
        kind: &str,
        resource_id: &str,
        resource_exists: bool,
    ) -> Result<bool> {
        validate_kind(kind)?;
        let resource = resource_identity(kind, resource_id);
        let inner = self.inner.clone();
        let identity = self.identity.clone();
        let hold = self.hold.clone();
        blocking(move || {
            let _hold = hold;
            let _stripe = stripe_lock(&inner, &resource, false)?.unwrap();
            let path = inner.directory.join(format!("{resource}.claim"));
            if let Some(owner) = read_optional(&path)? {
                if owner != identity.as_bytes() {
                    return Err(StorageError::ResourceConflict);
                }
                return Ok(false);
            }
            if resource_exists {
                return Err(StorageError::ResourceConflict);
            }
            // Publish complete owner text atomically and without replacing a
            // competing Node/Rust claim; create_new alone exposes partial text.
            let mut temp = tempfile::Builder::new()
                .prefix(".paseo-claim-")
                .suffix(".tmp")
                .make_in(&inner.directory, crate::atomic::create_private_file)?;
            temp.write_all(identity.as_bytes())?;
            temp.as_file().sync_all()?;
            match temp.persist_noclobber(&path) {
                Ok(_) => Ok(true),
                Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
                    if read_optional(&path)?.as_deref() == Some(identity.as_bytes()) {
                        Ok(false)
                    } else {
                        Err(StorageError::ResourceConflict)
                    }
                }
                Err(error) => Err(error.error.into()),
            }
        })
        .await
    }
}

pub struct CleanupHandle {
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    report: Arc<Mutex<CleanupReport>>,
}

impl CleanupHandle {
    pub fn last_report(&self) -> CleanupReport {
        self.report
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            task.await?;
        }
        Ok(())
    }
}

impl Drop for CleanupHandle {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

fn validate_kind(kind: &str) -> Result<()> {
    if !matches!(kind, "agent" | "workspace") {
        return Err(StorageError::Invalid(
            "creation kind must be agent or workspace",
        ));
    }
    Ok(())
}

fn receipt_path(inner: &Inner, identity: &str) -> PathBuf {
    inner.directory.join(format!("{identity}.json"))
}
fn lease_path(inner: &Inner, identity: &str) -> PathBuf {
    inner.directory.join(".leases").join(identity)
}

fn read_record(inner: &Inner, identity: &str) -> Result<Option<CreationRecord>> {
    read_optional(&receipt_path(inner, identity))?
        .map(|bytes| {
            let record: CreationRecord = serde_json::from_slice(&bytes)?;
            record.validate()?;
            Ok(record)
        })
        .transpose()
}

fn private_open(path: &Path, create: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(true)
        .create(create)
        .truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn stripe_lock(inner: &Inner, identity: &str, nonblocking: bool) -> Result<Option<File>> {
    let directory = inner.directory.join(".locks");
    fs::create_dir_all(&directory)?;
    let stripe = u8::from_str_radix(&identity[..2], 16).unwrap() % 64;
    let file = private_open(&directory.join(format!("{stripe:02x}")), true)?;
    if nonblocking {
        if !try_lock(&file)? {
            return Ok(None);
        }
    } else {
        FileExt::lock_exclusive(&file)?;
    }
    Ok(Some(file))
}

fn try_lock(file: &File) -> Result<bool> {
    match FileExt::try_lock_exclusive(file) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn try_lease(inner: &Inner, identity: &str, create: bool) -> Result<Option<File>> {
    if create {
        fs::create_dir_all(inner.directory.join(".leases"))?;
    }
    let file = match private_open(&lease_path(inner, identity), create) {
        Ok(file) => file,
        Err(error) if !create && error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !try_lock(&file)? {
        return Ok(None);
    }
    Ok(Some(file))
}

fn is_identity(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn sweep(inner: &Inner, policy: &TtlPolicy, now: SystemTime) -> Result<CleanupReport> {
    let mut report = CleanupReport::default();
    let mut cursor = match inner.cursor.try_lock() {
        Ok(cursor) => cursor,
        Err(std::sync::TryLockError::WouldBlock) => return Ok(report),
        Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
    };
    while report.scanned < policy.scan_budget {
        if cursor.entries.is_none() {
            let directory = if cursor.leases {
                inner.directory.join(".leases")
            } else {
                inner.directory.clone()
            };
            cursor.entries = match fs::read_dir(directory) {
                Ok(entries) => Some(entries),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    if cursor.leases {
                        cursor.leases = false;
                        report.cycle_complete = true;
                        break;
                    }
                    cursor.leases = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
        }
        let Some(entry) = cursor.entries.as_mut().unwrap().next() else {
            cursor.entries = None;
            if cursor.leases {
                cursor.leases = false;
                report.cycle_complete = true;
                break;
            }
            cursor.leases = true;
            continue;
        };
        report.scanned += 1;
        let result = entry
            .map_err(StorageError::from)
            .and_then(|entry| clean_entry(inner, entry, cursor.leases, policy, now, &mut report));
        if result.is_err() {
            report.errors += 1;
        }
    }
    Ok(report)
}

fn clean_entry(
    inner: &Inner,
    entry: fs::DirEntry,
    leases: bool,
    policy: &TtlPolicy,
    now: SystemTime,
    report: &mut CleanupReport,
) -> Result<()> {
    if !entry.file_type()?.is_file() {
        return Ok(());
    } // never follow symlinks
    let name = entry.file_name();
    let Some(name) = name.to_str() else {
        return Ok(());
    };
    let (identity, extension) = if leases {
        (name, "lease")
    } else if let Some(id) = name.strip_suffix(".json") {
        (id, "json")
    } else if let Some(id) = name.strip_suffix(".claim") {
        (id, "claim")
    } else {
        return Ok(());
    };
    if !is_identity(identity) {
        return Ok(());
    }
    let Some(_stripe) = stripe_lock(inner, identity, true)? else {
        report.skipped_active += 1;
        return Ok(());
    };
    // Re-stat under the lock so a fresh replacement cannot inherit an old age.
    let metadata = match fs::symlink_metadata(entry.path()) {
        Ok(metadata) if metadata.is_file() => metadata,
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let Ok(age) = now.duration_since(metadata.modified()?) else {
        return Ok(());
    };
    match extension {
        "json" => {
            let lease_exists = lease_path(inner, identity).exists();
            let lease = try_lease(inner, identity, false)?;
            if lease_exists && lease.is_none() {
                report.skipped_active += 1;
                return Ok(());
            }
            let ttl = match read_record(inner, identity) {
                Ok(Some(record)) => {
                    if record.in_flight.is_some()
                        || record.snapshot.get("outcomeUnknown") == Some(&Value::Bool(true))
                    {
                        report.skipped_in_flight += 1;
                        return Ok(());
                    }
                    match record.snapshot.get("phase").and_then(Value::as_str) {
                        Some("completed" | "failed") => policy.completed_ttl,
                        _ => policy.abandoned_ttl,
                    }
                }
                Ok(None) => return Ok(()),
                Err(StorageError::Json(_) | StorageError::Invalid(_)) => policy.abandoned_ttl,
                Err(error) => return Err(error),
            };
            if age >= ttl {
                remove_optional(&entry.path())?;
                report.removed_receipts += 1;
                if lease.is_some() {
                    remove_optional(&lease_path(inner, identity))?;
                    report.removed_lease_files += 1;
                }
            }
        }
        "claim" => {
            if age < policy.orphan_claim_ttl {
                return Ok(());
            }
            let Some(bytes) = read_optional(&entry.path())? else {
                return Ok(());
            };
            let owner = std::str::from_utf8(&bytes).unwrap_or("");
            if is_identity(owner) && receipt_path(inner, owner).try_exists()? {
                return Ok(());
            }
            remove_optional(&entry.path())?;
            report.removed_claims += 1;
        }
        "lease" => {
            if age < policy.abandoned_ttl || receipt_path(inner, identity).try_exists()? {
                return Ok(());
            }
            let Some(_lease) = try_lease(inner, identity, false)? else {
                report.skipped_active += 1;
                return Ok(());
            };
            remove_optional(&entry.path())?;
            report.removed_lease_files += 1;
        }
        _ => unreachable!(),
    }
    Ok(())
}

pub fn creation_identity(kind: &str, key: &str) -> String {
    request_fingerprint(&json!([kind, key]))
}
pub fn resource_identity(kind: &str, id: &str) -> String {
    request_fingerprint(&json!([kind, id]))
}

/// Node's digest(JSON.stringify(input, sorted-object replacer)), including ICU
/// localeCompare key ordering, JS numeric property enumeration and number format.
/// Uses the default Unicode collation (the Node baseline's en-US ordering).
pub fn request_fingerprint(value: &Value) -> String {
    let mut bytes = Vec::new();
    canonical_json(value, &mut bytes);
    let digest = Sha256::digest(&bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn canonical_json(value: &Value, output: &mut Vec<u8>) {
    match value {
        Value::Object(map) => {
            let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
                .expect("compiled ICU collation data");
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|left, right| match (js_index(left), js_index(right)) {
                (Some(a), Some(b)) => a.cmp(&b),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => collator.compare(left, right),
            });
            output.push(b'{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    output.push(b',');
                }
                serde_json::to_writer(&mut *output, key).expect("serializing JSON string");
                output.push(b':');
                canonical_json(&map[key], output);
            }
            output.push(b'}');
        }
        Value::Array(values) => {
            output.push(b'[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(b',');
                }
                canonical_json(value, output);
            }
            output.push(b']');
        }
        Value::Number(number) => {
            let number = number.as_f64().expect("finite JSON number");
            if number == 0.0 {
                output.push(b'0');
            } else {
                output.extend_from_slice(ryu_js::Buffer::new().format(number).as_bytes());
            }
        }
        _ => serde_json::to_writer(output, value).expect("serializing JSON value"),
    }
}

fn js_index(key: &str) -> Option<u32> {
    let value = key.parse::<u32>().ok()?;
    if value == u32::MAX || value.to_string() != key {
        None
    } else {
        Some(value)
    }
}

#[cfg(test)]
#[path = "creation_recovery_tests.rs"]
mod boundary_tests;
