use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::{GitService, Result, args, normalize_worktree};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StashEntry {
    /// The `n` in `stash@{n}` at read time, before filtering.
    pub index: usize,
    /// Git's complete commit subject, not the reflog message.
    pub message: String,
    /// Text after the first Paseo marker, if nonempty.
    pub branch: Option<String>,
    pub is_paseo: bool,
}

impl GitService {
    /// List newest first. Only `Some(false)` includes non-Paseo stashes.
    pub async fn list_stashes(
        &self,
        cwd: impl AsRef<Path>,
        paseo_only: Option<bool>,
    ) -> Result<Vec<StashEntry>> {
        // Linked worktrees share refs/stash. A push in any tree renumbers all
        // selectors, so do not serve a previous tree-local TTL snapshot.
        let root = normalize_worktree(cwd.as_ref()).await?;
        let stdout = self
            .inner
            .runner
            .run(
                &root,
                "stash list",
                args(&["stash", "list", "--format=%gd%x00%s"]),
            )
            .await?;
        Ok(String::from_utf8_lossy(&stdout)
            .trim_matches(js_whitespace)
            .split('\n')
            .filter_map(|line| parse_entry(line, paseo_only.unwrap_or(true)))
            .collect())
    }
}

// ECMAScript String.trim includes BOM but excludes NEXT LINE, unlike Rust.
fn js_whitespace(c: char) -> bool {
    c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')
}

fn parse_entry(line: &str, paseo_only: bool) -> Option<StashEntry> {
    let (selector, message) = line.split_once('\0')?;
    let (_, number) = selector.rsplit_once("@{")?;
    let index = number.strip_suffix('}')?.parse().ok()?;
    let suffix = message
        .split_once("paseo-auto-stash:")
        .map(|(_, s)| s.trim_matches(js_whitespace));
    let is_paseo = suffix.is_some();
    if paseo_only && !is_paseo {
        return None;
    }
    Some(StashEntry {
        index,
        message: message.to_owned(),
        branch: suffix.filter(|s| !s.is_empty()).map(str::to_owned),
        is_paseo,
    })
}
