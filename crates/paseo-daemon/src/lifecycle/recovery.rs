//! Pure recovery planning. Persistence and signal execution are separate adapters.

use super::pid::ProcessIdentity;
use serde::{Deserialize, Serialize};

pub const INTERRUPTED_ERROR: &str = "Daemon interrupted before the session completed";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSnapshot {
    pub id: String,
    pub last_status: String,
    pub owner_execution: Option<String>,
}

/// Apply only if persisted owner and status still equal the expected fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryPatch {
    pub id: String,
    pub expected_owner_execution: String,
    pub expected_last_status: String,
    pub last_status: String,
    pub last_error: String,
}

pub fn plan_session_recovery(
    old_execution: &str,
    sessions: &[SessionSnapshot],
) -> Vec<RecoveryPatch> {
    if old_execution.is_empty() {
        return Vec::new();
    }
    sessions
        .iter()
        .filter(|session| {
            session.last_status == "running"
                && session.owner_execution.as_deref() == Some(old_execution)
        })
        .map(|session| RecoveryPatch {
            id: session.id.clone(),
            expected_owner_execution: old_execution.to_owned(),
            expected_last_status: "running".into(),
            last_status: "error".into(),
            last_error: INTERRUPTED_ERROR.into(),
        })
        .collect()
}

/// `recorded` must come from this home's provider/PTY ownership journal;
/// `observed` must be freshly read from /proc for that exact PID, never scanned.
/// This only authorizes a future cleanup; it sends no signal and must be rechecked
/// immediately before any TERM/KILL. A PGID must never target the daemon's group.
pub fn may_reap(recorded: &ProcessIdentity, observed: &ProcessIdentity, daemon_uid: u32) -> bool {
    // SAFETY: getpgrp has no arguments or pointers and does not modify process state.
    let daemon_process_group = unsafe { libc::getpgrp() } as u32;
    recorded.pid > 1
        && recorded.pid <= i32::MAX as u32
        && recorded.pid != std::process::id()
        && recorded.uid == daemon_uid
        && recorded.process_group == recorded.pid
        && recorded.process_group != daemon_process_group
        && !recorded.boot_id.is_empty()
        && recorded
            .start_ticks
            .parse::<u64>()
            .is_ok_and(|ticks| ticks > 0)
        && recorded == observed
}
