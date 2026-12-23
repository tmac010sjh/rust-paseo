//! Immutable native identity versions. A control reference is the only commit
//! point; unreferenced files left by an interrupted prepare are never discovered.
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Result, StorageError, TimelineControl, TimelineRow};

const MAX_BYTES: u64 = 4 * 1024 * 1024;
const MAX_IDENTITIES: usize = 8192;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelinePromptIdentityRef {
    pub generation: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Overlay {
    pub(super) source_fingerprint: String,
    pub(super) original_message_id: String,
    pub(super) provider_message_id: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Identities {
    pub(super) generation: u64,
    pub(super) session: Option<crate::TimelineClaudeSession>,
    pub(super) active_segment_start_seq: u64,
    pub(super) rewind_commit: Option<crate::TimelineClaudeRewindRedo>,
    pub(super) bindings: crate::timeline_prompts::Bindings,
    pub(super) overlays: BTreeMap<u64, Overlay>,
}

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) fn validate_reference(reference: &TimelinePromptIdentityRef) -> Result<()> {
    if reference.generation == 0
        || reference.sha256.len() != 64
        || !reference
            .sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(StorageError::Invalid("invalid prompt identity reference"));
    }
    Ok(())
}

fn filename(path: &Path, reference: &TimelinePromptIdentityRef) -> Result<PathBuf> {
    validate_reference(reference)?;
    Ok(path.with_extension(format!(
        "prompts.{}.{}.json",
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
    if !metadata.is_file() || metadata.len() > MAX_BYTES {
        return Err(StorageError::Invalid(
            "invalid prompt identity generation file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(StorageError::Invalid(
            "prompt identity generation exceeds budget",
        ));
    }
    Ok(bytes)
}

pub(super) fn load(path: &Path, control: &TimelineControl) -> Result<Arc<Identities>> {
    let Some(reference) = &control.prompt_identity else {
        return Ok(Arc::new(Identities {
            bindings: (*crate::timeline_prompts::load(path)?).clone(),
            ..Identities::default()
        }));
    };
    let bytes = read_regular(&filename(path, reference)?)?;
    if digest(&bytes) != reference.sha256 {
        return Err(StorageError::Invalid(
            "prompt identity generation digest mismatch",
        ));
    }
    let identities: Identities = serde_json::from_slice(&bytes)?;
    if identities.generation != reference.generation {
        return Err(StorageError::Invalid("prompt identity generation mismatch"));
    }
    validate(&identities)?;
    if control.claude_rewind_redo.as_ref().is_some_and(|redo| {
        identities.session.as_ref() != Some(&redo.target)
            || identities.rewind_commit.as_ref() != Some(redo)
            || identities.active_segment_start_seq != control.active_segment_start_seq
    }) {
        return Err(StorageError::Invalid(
            "prompt identity session differs from redo",
        ));
    }
    Ok(Arc::new(identities))
}

fn validate(identities: &Identities) -> Result<()> {
    if identities
        .session
        .as_ref()
        .is_none_or(|session| !crate::timeline_claude_rewind::session_valid(session))
    {
        return Err(StorageError::Invalid("missing prompt identity session"));
    }
    crate::timeline_prompts::validate_bindings(&identities.bindings)?;
    if identities.overlays.len() > MAX_IDENTITIES
        || identities.overlays.iter().any(|(seq, overlay)| {
            *seq == 0
                || *seq > 9_007_199_254_740_991
                || !crate::timeline_prompts::valid_id(&overlay.original_message_id)
                || !crate::timeline_prompts::valid_id(&overlay.provider_message_id)
                || overlay.source_fingerprint.len() != 64
                || !overlay
                    .source_fingerprint
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
        })
    {
        return Err(StorageError::Invalid("invalid prompt identity overlays"));
    }
    Ok(())
}

/// Called after the original receipt binding was validated, with raw fingerprint
/// evidence kept separate. Imported prompts need no synthetic turn/receipt ID.
pub(super) fn apply(
    identities: &Identities,
    raw: &TimelineRow,
    row: &mut TimelineRow,
) -> Result<bool> {
    let Some(overlay) = identities.overlays.get(&row.seq) else {
        return Ok(false);
    };
    let original = row
        .entry
        .extra
        .get("providerMessageId")
        .and_then(|id| id.as_str())
        .or_else(|| row.entry.item["messageId"].as_str());
    if row.entry.item["type"] != "user_message"
        || (row.entry.item.get("clientMessageId").is_some()
            && !row.entry.extra.contains_key("providerMessageId"))
        || original != Some(&overlay.original_message_id)
        || crate::request_fingerprint(&serde_json::to_value(raw)?) != overlay.source_fingerprint
    {
        return Err(StorageError::Invalid("prompt overlay source mismatch"));
    }
    row.entry.extra.insert(
        "providerMessageId".into(),
        serde_json::json!(overlay.provider_message_id),
    );
    Ok(true)
}

/// Persist once, sync inode/directory, then let the caller publish its reference
/// by the control rename. Existing generations are never replaced, even if bad.
pub(super) fn prepare(
    path: &Path,
    generation: u64,
    identities: &mut Identities,
) -> Result<TimelinePromptIdentityRef> {
    identities.generation = generation;
    validate(identities)?;
    let bytes = serde_json::to_vec(identities)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(StorageError::Invalid(
            "prompt identity generation exceeds budget",
        ));
    }
    let reference = TimelinePromptIdentityRef {
        generation,
        sha256: digest(&bytes),
    };
    let target = filename(path, &reference)?;
    let parent = target.parent().unwrap();
    #[cfg(test)]
    let fault =
        std::fs::read_to_string(path.with_extension("identity.atomic-fault")).unwrap_or_default();
    #[cfg(test)]
    if fault == "before-temp" {
        return Err(std::io::Error::other("injected identity pre-temp failure").into());
    }
    let mut temporary = tempfile::Builder::new()
        .prefix(".paseo-identities-")
        .make_in(parent, crate::atomic::create_private_file)?;
    temporary.write_all(&bytes)?;
    temporary.as_file().sync_all()?;
    #[cfg(test)]
    if fault == "before-rename" {
        return Err(std::io::Error::other("injected identity pre-rename failure").into());
    }
    match temporary.persist_noclobber(&target) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if read_regular(&target)? != bytes {
                return Err(StorageError::Invalid(
                    "prompt identity generation already exists",
                ));
            }
        }
        Err(error) => return Err(error.error.into()),
    }
    #[cfg(test)]
    if fault == "after-rename" {
        return Err(std::io::Error::other("injected identity post-rename failure").into());
    }
    File::open(parent)?.sync_all()?;
    Ok(reference)
}
