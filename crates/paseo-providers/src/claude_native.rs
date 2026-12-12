//! Trusted Claude file effects for the native actor (compat PRD §50).
use crate::{
    claude_transcript::{ClaudeTranscriptStore, TranscriptLimits},
    contract::{NativePromptHistory, PromptHistoryFailure, PromptHistoryResult, SessionSpec},
};
use std::path::{Path, PathBuf};

pub(crate) async fn read_history(spec: SessionSpec, session_id: String) -> PromptHistoryResult {
    // Never resolve the host's HOME or inherit a config root implicitly. A
    // session without a host-selected root cannot provide recovery evidence.
    let config = spec
        .env
        .get("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .or_else(|| {
            spec.env
                .get("HOME")
                .map(|home| Path::new(home).join(".claude"))
        })
        .filter(|path| path.is_absolute())
        .ok_or(PromptHistoryFailure::Unavailable)?;
    let cwd = spec.cwd;
    let project_cwd = cwd.clone();
    let directory = tokio::task::spawn_blocking(move || {
        let cwd = std::fs::canonicalize(&project_cwd).unwrap_or(project_cwd);
        config
            .join("projects")
            .join(encode_project(&cwd.to_string_lossy()))
    })
    .await
    .map_err(|_| PromptHistoryFailure::Unavailable)?;
    let store = ClaudeTranscriptStore::open(directory, cwd, TranscriptLimits::default())
        .await
        .map_err(|_| PromptHistoryFailure::Unavailable)?;
    let transcript = store
        .read(session_id)
        .await
        .map_err(|_| PromptHistoryFailure::Unavailable)?;
    Ok(NativePromptHistory {
        prompts: vec![],
        replay_prompt_ids: transcript.provider_prompt_ids().to_vec(),
    })
}

// Released project-dir.js: UTF-16 replacement, 200-unit cap and signed i32
// Java-style hash, rendered as abs(hash).toString(36). No cross-project scan.
pub(crate) fn encode_project(cwd: &str) -> String {
    let mut encoded = String::new();
    let mut hash = 0i32;
    let mut units = 0;
    for unit in cwd.encode_utf16() {
        hash = hash.wrapping_mul(31).wrapping_add(i32::from(unit));
        if units < 200 {
            encoded.push(if unit <= 0x7f && (unit as u8).is_ascii_alphanumeric() {
                unit as u8 as char
            } else {
                '-'
            });
        }
        units += 1;
    }
    if units > 200 {
        let mut number = hash.unsigned_abs();
        let mut suffix = Vec::new();
        loop {
            suffix.push(b"0123456789abcdefghijklmnopqrstuvwxyz"[(number % 36) as usize] as char);
            number /= 36;
            if number == 0 {
                break;
            }
        }
        encoded.push('-');
        encoded.extend(suffix.into_iter().rev());
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn released_utf16_project_encoding_and_signed_hash() {
        assert_eq!(encode_project("/tmp/a.b_中😀"), "-tmp-a-b----");
        assert_eq!(
            encode_project(&format!("/{}", "a".repeat(199))),
            format!("-{}", "a".repeat(199))
        );
        // Expected suffixes are independently calculated by project-dir.js.
        assert_eq!(
            encode_project(&format!("/{}", "a".repeat(200))),
            format!("-{}-b6ymvl", "a".repeat(199))
        );
        assert_eq!(
            encode_project(&format!("/{}", "😀".repeat(101))),
            format!("{}-csymf6", "-".repeat(200))
        );
    }
}
