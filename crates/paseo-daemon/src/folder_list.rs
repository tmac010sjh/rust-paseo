//! Read-only, single-level workspace listings. No file contents or cached snapshots.
use std::{
    fs::Metadata,
    io,
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::{TryStreamExt, stream};
use serde::Serialize;
use tokio::fs;

use crate::{
    discovery_query::trim,
    dispatch::{DispatchError, Result},
    persistent_directory::PersistentDirectory,
};

const MAX_IN_FLIGHT: usize = 8;
const MAX_SCANNED: usize = 4096;
const MAX_NAME_PATH_BYTES: usize = 1024 * 1024;
const OUTSIDE: &str = "Access outside of workspace is not allowed";
const PROTECTED: &str = "Access to Paseo daemon state is not allowed";

#[derive(Debug, Serialize)]
pub struct DirectoryListing {
    pub path: String,
    pub entries: Vec<Entry>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub name: String,
    pub path: String,
    pub kind: EntryKind,
    pub size: u64,
    pub modified_at: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EntryKind {
    File,
    Directory,
}

fn too_large() -> DispatchError {
    DispatchError::coded("RESULT_TOO_LARGE", "Directory listing is too large")
}

fn node_mtime_millis(time: SystemTime) -> i64 {
    let millis = match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => {
            duration.as_secs() as f64 * 1000.0 + duration.subsec_nanos() as f64 / 1_000_000.0
        }
        Err(error) => {
            let duration = error.duration();
            -(duration.as_secs() as f64 * 1000.0 + duration.subsec_nanos() as f64 / 1_000_000.0)
        }
    };
    (millis + 0.5).floor() as i64
}

fn denied(message: &'static str) -> DispatchError {
    DispatchError::coded("ACCESS_DENIED", message)
}

// Keep the failure class, never the OS's absolute path or error text.
fn io_error(error: io::Error) -> DispatchError {
    match error.kind() {
        io::ErrorKind::NotFound => DispatchError::not_found("ENOENT: no such file or directory"),
        io::ErrorKind::NotADirectory => DispatchError::not_found("ENOTDIR: not a directory"),
        io::ErrorKind::PermissionDenied => denied("Permission denied"),
        _ if error.raw_os_error() == Some(libc::ELOOP) => {
            DispatchError::not_found("ELOOP: too many symbolic links encountered")
        }
        _ => DispatchError::internal("Directory listing failed"),
    }
}

// Node path.resolve collapses dot segments *before* looking up any links.
fn resolve(base: &Path, value: &str) -> Result<PathBuf> {
    let value = trim(value);
    if value.len() > 4096 || value.contains('\0') {
        return Err(DispatchError::invalid("Invalid directory path"));
    }
    let path = if value == "~" || value.starts_with("~/") {
        std::env::home_dir()
            .ok_or_else(|| DispatchError::invalid("Home directory unavailable"))?
            .join(value.strip_prefix("~/").unwrap_or(""))
    } else {
        base.join(value)
    };
    let mut normalized = PathBuf::new();
    for part in std::path::absolute(path).map_err(io_error)?.components() {
        match part {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            _ => normalized.push(part.as_os_str()),
        }
    }
    Ok(normalized)
}

struct Scope<'a> {
    root: PathBuf,
    protected: &'a (dyn Fn(&Path) -> bool + Sync),
}

impl Scope<'_> {
    async fn inspect(&self, path: &Path) -> Result<(PathBuf, Metadata)> {
        let resolved = fs::canonicalize(path).await.map_err(io_error)?;
        if !resolved.starts_with(&self.root) {
            return Err(denied(OUTSIDE));
        }
        if (self.protected)(&resolved) {
            return Err(denied(PROTECTED));
        }
        // We already resolved links. Do not follow a replacement link that
        // appeared at the checked filename while policy was being evaluated.
        let metadata = fs::symlink_metadata(&resolved).await.map_err(io_error)?;
        if metadata.is_symlink() {
            return Err(DispatchError::not_found("Directory entry changed"));
        }
        Ok((resolved, metadata))
    }

    async fn child(&self, directory: &str, item: fs::DirEntry) -> Result<Option<Entry>> {
        let Ok(name) = item.file_name().into_string() else {
            // A lossy replacement could identify a different file.
            return Ok(None);
        };
        let metadata = match self.inspect(&item.path()).await {
            Ok((_, metadata)) => metadata,
            Err(e) if matches!(e.code, "NOT_FOUND" | "ACCESS_DENIED") => return Ok(None),
            Err(e) => return Err(e),
        };
        let modified = node_mtime_millis(metadata.modified().map_err(io_error)?);
        let modified = DateTime::<Utc>::from_timestamp_millis(modified)
            .ok_or_else(|| DispatchError::internal("Directory listing failed"))?;
        Ok(Some(Entry {
            path: if directory == "." {
                name.clone()
            } else {
                format!("{directory}/{name}")
            },
            name,
            kind: if metadata.is_dir() {
                EntryKind::Directory
            } else {
                EntryKind::File
            },
            size: metadata.len(),
            modified_at: modified.to_rfc3339_opts(SecondsFormat::Millis, true),
        }))
    }
}

/// The caller authorizes the workspace and supplies its daemon-state policy.
/// The policy receives canonical paths for both the request and its children.
pub async fn list_directory(
    cwd: &str,
    path: Option<&str>,
    reaches_daemon_state: impl Fn(&Path) -> bool + Sync,
) -> Result<DirectoryListing> {
    if trim(cwd).is_empty() {
        return Err(DispatchError::invalid("cwd is required"));
    }
    let workspace = resolve(Path::new(""), cwd)?;
    let requested = resolve(&workspace, path.unwrap_or("."))?;
    let relative = requested
        .strip_prefix(&workspace)
        .map_err(|_| denied(OUTSIDE))?;
    let cwd = workspace
        .to_str()
        .ok_or_else(|| DispatchError::invalid("Invalid cwd"))?;
    let scope = Scope {
        root: PersistentDirectory::canonical_directory(cwd).await?,
        protected: &reaches_daemon_state,
    };
    let (resolved, metadata) = scope.inspect(&scope.root.join(relative)).await?;
    if !metadata.is_dir() {
        return Err(DispatchError::invalid("Requested path is not a directory"));
    }
    let path = if relative.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        relative
            .to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/")
    };

    // Count raw dirents, including filtered ones. Backpressure stops readdir
    // while the metadata window is full; cancellation drops the whole stream.
    let reader = fs::read_dir(resolved).await.map_err(io_error)?;
    let children = stream::try_unfold((reader, 0), |(mut reader, seen)| async move {
        let Some(item) = reader.next_entry().await.map_err(io_error)? else {
            return Ok(None);
        };
        if seen == MAX_SCANNED {
            return Err(too_large());
        }
        Ok(Some((item, (reader, seen + 1))))
    })
    .map_ok(|item| scope.child(&path, item))
    .try_buffer_unordered(MAX_IN_FLIGHT);
    let mut entries = Vec::new();
    let mut remaining = MAX_NAME_PATH_BYTES;
    {
        tokio::pin!(children);
        while let Some(child) = children.try_next().await? {
            if let Some(entry) = child {
                remaining = remaining
                    .checked_sub(entry.path.len() + entry.name.len())
                    .ok_or_else(too_large)?;
                entries.push(entry);
            }
        }
    }

    // A large set of equal mtimes can require thousands of ICU comparisons.
    if entries.len() > 256 {
        tokio::task::spawn_blocking(move || sorted(path, entries))
            .await
            .map_err(|_| DispatchError::internal("Directory ordering failed"))
    } else {
        Ok(sorted(path, entries))
    }
}

fn sorted(path: String, mut entries: Vec<Entry>) -> DirectoryListing {
    let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
        .expect("compiled ICU collation data");
    // ISO UTC strings use fixed millisecond precision, including for ties.
    entries.sort_unstable_by(|a, b| {
        b.modified_at
            .cmp(&a.modified_at)
            .then_with(|| collator.compare(&a.name, &b.name))
            .then_with(|| a.name.cmp(&b.name))
    });
    DirectoryListing { path, entries }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::{fs, time::SystemTime};
    use tempfile::tempdir;

    // Offline vectors captured with v0.21.0 listDirectoryEntries in a temp Git repo.
    // See docs/prd/rp-9t-folder-list.md. No Node, network or production home required.
    const FIXED: &str = "2025-01-02T03:04:05.125Z";
    const NEWER: &str = "2025-01-02T03:04:05.375Z";

    fn stamp(path: &Path, time: &str) {
        let time = SystemTime::from(time.parse::<DateTime<Utc>>().unwrap());
        fs::File::open(path).unwrap().set_modified(time).unwrap();
    }

    fn write(path: &Path, text: &str) {
        fs::write(path, text).unwrap();
        stamp(path, FIXED);
    }

    fn stamp_nanos(path: &Path, seconds: u64, nanos: u32) {
        let time = UNIX_EPOCH + std::time::Duration::new(seconds, nanos);
        fs::File::open(path).unwrap().set_modified(time).unwrap();
    }

    #[tokio::test]
    async fn modified_at_matches_node_float_rounding_and_sort_order() {
        let home = tempdir().unwrap();
        let root = home.path();
        let cases = [
            (
                "whole",
                (0, 0),
                (0, 125_000_000),
                vec![
                    ("b", "2023-11-14T22:13:20.125Z"),
                    ("a", "2023-11-14T22:13:20.000Z"),
                ],
            ),
            (
                "split",
                (0, 250_000),
                (0, 750_000),
                vec![
                    ("b", "2023-11-14T22:13:20.001Z"),
                    ("a", "2023-11-14T22:13:20.000Z"),
                ],
            ),
            (
                "tie",
                (0, 750_000),
                (0, 1_250_000),
                vec![
                    ("a", "2023-11-14T22:13:20.001Z"),
                    ("b", "2023-11-14T22:13:20.001Z"),
                ],
            ),
            (
                "adjacent",
                (0, 499_877),
                (0, 499_878),
                vec![
                    ("b", "2023-11-14T22:13:20.001Z"),
                    ("a", "2023-11-14T22:13:20.000Z"),
                ],
            ),
            (
                "carry",
                (0, 999_250_000),
                (0, 999_750_000),
                vec![
                    ("b", "2023-11-14T22:13:21.000Z"),
                    ("a", "2023-11-14T22:13:20.999Z"),
                ],
            ),
        ];
        for (directory, (a_seconds, a_nanos), (b_seconds, b_nanos), expected) in cases {
            let dir = root.join(directory);
            fs::create_dir(&dir).unwrap();
            for name in ["a", "b"] {
                fs::write(dir.join(name), "").unwrap();
            }
            stamp_nanos(&dir.join("a"), 1_700_000_000 + a_seconds, a_nanos);
            stamp_nanos(&dir.join("b"), 1_700_000_000 + b_seconds, b_nanos);

            let listing = list(root, directory).await.unwrap();
            let actual: Vec<_> = listing["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    (
                        entry["name"].as_str().unwrap(),
                        entry["modifiedAt"].as_str().unwrap(),
                    )
                })
                .collect();
            assert_eq!(actual, expected, "mtime boundary: {directory}");
        }

        let negative = root.join("negative");
        fs::create_dir(&negative).unwrap();
        fs::write(negative.join("half"), "").unwrap();
        fs::File::open(negative.join("half"))
            .unwrap()
            .set_modified(UNIX_EPOCH - std::time::Duration::from_nanos(500_000))
            .unwrap();
        let listing = list(root, "negative").await.unwrap();
        assert_eq!(
            listing["entries"][0]["modifiedAt"],
            "1970-01-01T00:00:00.000Z"
        );
    }

    const ORACLE: &str = "PASEO_FOLDER_LIST_ORACLE";

    fn repository(home: &Path) -> PathBuf {
        let root = home.join("repo");
        if std::env::var_os(ORACLE).is_some() {
            let status = std::process::Command::new("git")
                .env_clear()
                .env("PATH", std::env::var_os("PATH").unwrap())
                .env("HOME", home)
                .current_dir(home)
                .args(["init", "-q", "--template=", "repo"])
                .status()
                .unwrap();
            assert!(status.success());
        }
        root
    }

    async fn list(root: &Path, path: &str) -> Result<Value> {
        let result = list_directory(root.to_str().unwrap(), Some(path), |_| false)
            .await
            .map(|dir| serde_json::to_value(dir).unwrap());
        if let Some(service) = std::env::var_os(ORACLE) {
            // Opt-in: run the upstream function against the very same tree,
            // before the next delete/recreate step. Never compare absolute paths.
            let home = root.parent().unwrap();
            let output = tokio::process::Command::new("node")
                .env_clear()
                .env("PATH", std::env::var_os("PATH").unwrap())
                .env("HOME", home)
                .env("PASEO_HOME", home.join("daemon"))
                .env("LANG", "en_US.UTF-8")
                .current_dir(root)
                .kill_on_drop(true)
                .args(["--input-type=module", "-e", r#"
                    const { listDirectoryEntries } = await import(process.argv[1]);
                    const result = await listDirectoryEntries({root: process.cwd(), relativePath: process.argv[2]})
                        .catch(e => e.code ?? e.message);
                    console.log(JSON.stringify(result));
                "#, "--"])
                .arg(service).arg(path).output();
            let output = tokio::time::timeout(std::time::Duration::from_secs(10), output)
                .await
                .unwrap()
                .unwrap();
            assert!(output.status.success(), "Node oracle failed");
            let expected: Value = serde_json::from_slice(&output.stdout).unwrap();
            match &result {
                Ok(directory) => assert_eq!(directory, &expected),
                Err(e) => assert_eq!(e.message.split(':').next().unwrap(), expected),
            }
            eprintln!("v0.21 same-tree directory comparison passed");
        }
        result
    }

    #[tokio::test]
    async fn node_same_basename_hidden_unicode_and_millisecond_order() {
        let home = tempdir().unwrap();
        let root = repository(home.path());
        let left = root.join("left/same");
        fs::create_dir_all(left.join("目录")).unwrap();
        stamp(&left.join("目录"), FIXED);
        for (name, text) in [
            (".hidden", "h"),
            ("中.txt", "中文"),
            ("阿.txt", "ab"),
            ("一.txt", "123"),
            ("a", "a"),
            ("A", "AA"),
            ("new", "12345"),
        ] {
            write(&left.join(name), text);
        }
        stamp(&left.join("new"), NEWER);
        fs::create_dir_all(root.join("right/same")).unwrap();
        write(&root.join("right/same/only"), "right");
        let dir_size = fs::metadata(left.join("目录")).unwrap().len();
        let expected = json!({"path":"left/same", "entries":[
            {"name":"new","path":"left/same/new","kind":"file","size":5,"modifiedAt":NEWER},
            {"name":".hidden","path":"left/same/.hidden","kind":"file","size":1,"modifiedAt":FIXED},
            {"name":"a","path":"left/same/a","kind":"file","size":1,"modifiedAt":FIXED},
            {"name":"A","path":"left/same/A","kind":"file","size":2,"modifiedAt":FIXED},
            {"name":"一.txt","path":"left/same/一.txt","kind":"file","size":3,"modifiedAt":FIXED},
            {"name":"中.txt","path":"left/same/中.txt","kind":"file","size":6,"modifiedAt":FIXED},
            {"name":"目录","path":"left/same/目录","kind":"directory","size":dir_size,"modifiedAt":FIXED},
            {"name":"阿.txt","path":"left/same/阿.txt","kind":"file","size":2,"modifiedAt":FIXED}
        ]});
        let (a, b) = tokio::join!(
            list(&root, " ./left/not-here/../same// "),
            list(&root, "right/same")
        );
        assert_eq!(a.unwrap(), expected);
        assert_eq!(
            b.unwrap(),
            json!({"path":"right/same", "entries":[
                {"name":"only","path":"right/same/only","kind":"file","size":5,"modifiedAt":FIXED}
            ]})
        );
        assert_eq!(list(&root, left.to_str().unwrap()).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn node_empty_delete_recreate_and_not_directory() {
        let home = tempdir().unwrap();
        let root = &repository(home.path());
        let dir = root.join("right/same");
        fs::create_dir_all(&dir).unwrap();
        fs::create_dir(root.join("empty")).unwrap();
        assert_eq!(
            list(root, "empty").await.unwrap(),
            json!({"path":"empty", "entries":[]})
        );
        write(&dir.join("only"), "right");
        assert_eq!(
            list(root, "right/same").await.unwrap()["entries"][0]["name"],
            "only"
        );
        fs::remove_dir_all(&dir).unwrap();
        let error = list(root, "right/same").await.unwrap_err();
        assert_eq!(error.code, "NOT_FOUND");
        assert_eq!(error.message, "ENOENT: no such file or directory");
        fs::create_dir(&dir).unwrap();
        assert_eq!(
            list(root, "right/same").await.unwrap(),
            json!({"path":"right/same", "entries":[]})
        );
        write(&dir.join("rebuilt"), "OK");
        assert_eq!(
            list(root, "right/same").await.unwrap(),
            json!({"path":"right/same", "entries":[
                {"name":"rebuilt","path":"right/same/rebuilt","kind":"file","size":2,"modifiedAt":FIXED}
            ]})
        );
        let error = list(root, "right/same/rebuilt").await.unwrap_err();
        assert_eq!(error.code, "INVALID_REQUEST");
        assert_eq!(error.message, "Requested path is not a directory");
        let error = list(root, "right/same/rebuilt/child").await.unwrap_err();
        assert_eq!(error.message, "ENOTDIR: not a directory");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn node_links_keep_visible_paths_and_skip_only_unavailable_children() {
        use std::os::unix::fs::symlink;
        let home = tempdir().unwrap();
        let root = repository(home.path());
        let target = root.join("left/same");
        let links = root.join("links");
        fs::create_dir_all(&target).unwrap();
        fs::create_dir(&links).unwrap();
        fs::create_dir(home.path().join("repo-other")).unwrap();
        write(&target.join("中.txt"), "中文");
        stamp(&target, FIXED);
        for (name, dest) in [
            ("alias", "../left/same"),
            ("file", "../left/same/中.txt"),
            ("outside", "../../repo-other"),
            ("broken", "not-here"),
            ("cycle", "cycle"),
        ] {
            symlink(dest, links.join(name)).unwrap();
        }
        let size = fs::metadata(&target).unwrap().len();
        assert_eq!(
            list(&root, "links").await.unwrap(),
            json!({"path":"links","entries":[
                {"name":"alias","path":"links/alias","kind":"directory","size":size,"modifiedAt":FIXED},
                {"name":"file","path":"links/file","kind":"file","size":6,"modifiedAt":FIXED}
            ]})
        );
        assert_eq!(
            list(&root, "links/alias").await.unwrap(),
            json!({"path":"links/alias","entries":[
                {"name":"中.txt","path":"links/alias/中.txt","kind":"file","size":6,"modifiedAt":FIXED}
            ]})
        );
        for request in ["links/outside", "../repo-other", "../missing"] {
            assert_eq!(list(&root, request).await.unwrap_err().message, OUTSIDE);
        }
        assert_eq!(
            list(&root, "links/cycle").await.unwrap_err().code,
            "NOT_FOUND"
        );
    }

    #[tokio::test]
    async fn root_and_children_share_the_callers_daemon_state_policy() {
        let home = tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        let state = root.join("state");
        fs::create_dir(&state).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&state, root.join("alias")).unwrap();
        write(&root.join(".visible"), "x");
        let denied = |path: &Path| path.starts_with(&state);
        let cwd = root.to_str().unwrap();
        let listing = list_directory(cwd, None, denied).await.unwrap();
        assert_eq!(
            serde_json::to_value(listing).unwrap(),
            json!({"path":".","entries":[
                {"name":".visible","path":".visible","kind":"file","size":1,"modifiedAt":FIXED}
            ]})
        );
        assert_eq!(
            list_directory(cwd, Some("state"), denied)
                .await
                .unwrap_err()
                .message,
            PROTECTED
        );
        #[cfg(unix)]
        assert_eq!(
            list_directory(cwd, Some("alias"), denied)
                .await
                .unwrap_err()
                .message,
            PROTECTED
        );
        assert_eq!(
            list_directory(" \u{feff}", None, denied)
                .await
                .unwrap_err()
                .message,
            "cwd is required"
        );
        assert_eq!(
            list_directory(cwd, Some("bad\0path"), denied)
                .await
                .unwrap_err()
                .code,
            "INVALID_REQUEST"
        );
    }

    #[tokio::test]
    async fn raw_scan_and_path_budgets_fail_instead_of_returning_partial_results() {
        let home = tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        let raw = root.join("raw");
        fs::create_dir(&raw).unwrap();
        let source = root.join("source");
        write(&source, "");
        for n in 0..=MAX_SCANNED {
            fs::hard_link(&source, raw.join(n.to_string())).unwrap();
        }
        // Even entries filtered from the result consume scan budget.
        let error = list_directory(root.to_str().unwrap(), Some("raw"), |path| path != raw)
            .await
            .unwrap_err();
        assert_eq!(error.code, "RESULT_TOO_LARGE");
        fs::remove_file(raw.join(MAX_SCANNED.to_string())).unwrap();
        let cwd = root.to_str().unwrap();
        let full = list_directory(cwd, Some("raw"), |_| false).await.unwrap();
        assert_eq!(full.entries.len(), MAX_SCANNED);
        assert!(
            full.entries
                .windows(2)
                .all(|pair| pair[0].name < pair[1].name)
        );

        let deep = (0..10)
            .map(|_| "d".repeat(200))
            .collect::<Vec<_>>()
            .join("/");
        let dir = root.join(&deep);
        fs::create_dir_all(&dir).unwrap();
        for n in 0..=MAX_NAME_PATH_BYTES / deep.len() {
            fs::hard_link(&source, dir.join(n.to_string())).unwrap();
        }
        assert_eq!(
            list_directory(cwd, Some(&deep), |_| false)
                .await
                .unwrap_err()
                .code,
            "RESULT_TOO_LARGE"
        );
    }
}

#[cfg(test)]
#[path = "listing_boundary_tests.rs"]
mod listing_boundary_tests;
