//! RP-10K: compare the Git-layer list with real registrations, not an RPC mock.
mod common;

use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use chrono::DateTime;
use paseo_git::{GitError, GitService, GitServiceOptions, ManagedWorktree};
use serde_json::json;
use sha2::{Digest, Sha256};

const V1: &str = r#"{"version":1,"baseRefName":"main"}"#;
const V2: &str = r#"{"version":2,"baseRefName":"main","runtime":{"worktreePort":4321},"firstAgentBranchAutoName":{"status":"pending","placeholderBranchName":"topic"}}"#;

fn git(cwd: &Path, args: &[&str]) -> String {
    let out = common::git_at(cwd, cwd, args);
    String::from_utf8(out.stdout)
        .unwrap()
        .trim_end_matches('\n')
        .to_owned()
}

fn init(main: &Path) {
    fs::create_dir_all(main).unwrap();
    git(main, &["init", "--template=", "-b", "main"]);
    git(main, &["config", "user.name", "Fixture"]);
    git(main, &["config", "user.email", "fixture@example.invalid"]);
    git(main, &["commit", "--allow-empty", "-m", "initial"]);
    assert!(git(main, &["remote"]).is_empty());
}

fn add(main: &Path, branch: &str, path: &Path) {
    git(
        main,
        &[
            "worktree",
            "add",
            "-b",
            branch,
            path.to_str().unwrap(),
            "main",
        ],
    );
}

fn marker(path: &Path) -> PathBuf {
    let admin = PathBuf::from(git(path, &["rev-parse", "--absolute-git-dir"]));
    fs::create_dir_all(admin.join("paseo")).unwrap();
    admin.join("paseo/worktree.json")
}

// Independent fixture equivalent of v0.21 deriveShortAlphanumericHash: convert
// all thirteen digits by repeated division, then take the leading eight.
fn root(main: &Path, home: &Path) -> PathBuf {
    let digest = Sha256::digest(main.canonicalize().unwrap().to_str().unwrap().as_bytes());
    let mut n = digest[..8]
        .iter()
        .fold(0u64, |n, &byte| n * 256 + u64::from(byte));
    let mut digits = [b'0'; 13];
    for digit in digits.iter_mut().rev() {
        *digit = b"0123456789abcdefghijklmnopqrstuvwxyz"[(n % 36) as usize];
        n /= 36;
    }
    home.join("worktrees")
        .join(std::str::from_utf8(&digits[..8]).unwrap())
}

// Same roles and overlapping branch names as scripts/sdk_managed/fixture.mjs.
fn project(base: &Path, home: &Path, label: &str) -> [PathBuf; 5] {
    let main = base.join(label).join("project");
    init(&main);
    let root = root(&main, home);
    let plain = root.with_file_name(format!(
        "{}-sibling",
        root.file_name().unwrap().to_str().unwrap()
    ));
    let trees = [
        main,
        plain,
        root.join("仅根 空格\n树"),
        base.join(label).join("external"),
        root.join("nested/both"),
    ];
    for (branch, tree) in ["main", "plain", "rootOnly", "metadata", "both"]
        .into_iter()
        .zip(&trees)
    {
        if branch != "main" {
            add(&trees[0], branch, tree);
        }
        fs::create_dir_all(tree.join("src/deep")).unwrap();
        let owner = format!("{label}.{branch}");
        fs::write(tree.join("src/deep/owner"), &owner).unwrap();
        git(tree, &["add", "src/deep/owner"]);
        git(tree, &["commit", "-m", &owner]);
        fs::write(tree.join("dirty"), "untracked").unwrap();
    }
    fs::write(marker(&trees[0]), V1).unwrap(); // Main cannot qualify via metadata.
    fs::write(marker(&trees[3]), V1).unwrap();
    fs::write(marker(&trees[4]), V2).unwrap();
    fs::create_dir(root.join("not-registered")).unwrap();
    trees
}

// Include registration files, index, refs, markers, home and dirty checkouts.
fn snapshot(base: &Path) -> BTreeMap<PathBuf, (SystemTime, Vec<u8>)> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(base).unwrap() {
        let path = entry.unwrap().path();
        let bytes = if path.is_dir() {
            files.extend(snapshot(&path));
            Vec::new()
        } else {
            fs::read(&path).unwrap()
        };
        files.insert(
            path.clone(),
            (fs::metadata(&path).unwrap().modified().unwrap(), bytes),
        );
    }
    files
}

fn check(rows: &[ManagedWorktree], expected: &[PathBuf]) {
    assert_eq!(rows.len(), expected.len(), "{rows:?}");
    for path in expected {
        let row = rows.iter().find(|row| row.worktree_path == *path).unwrap();
        let created = DateTime::parse_from_rfc3339(&row.created_at).unwrap();
        assert_eq!(row.created_at.len(), 24);
        assert!(row.created_at.ends_with('Z') && created.timestamp() > 0);
        if let Ok(birth) = path.metadata().unwrap().created() {
            assert_eq!(
                created.timestamp_millis(),
                birth
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as i64
            );
        }
        let branch = git(path, &["branch", "--show-current"]);
        assert_eq!(
            serde_json::to_value(row).unwrap(),
            json!({
                "worktreePath": path,
                "createdAt": row.created_at,
                "branchName": (!branch.is_empty()).then_some(branch),
                "head": git(path, &["rev-parse", "HEAD"]),
            })
        );
    }
}

fn service() -> GitService {
    GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        max_concurrency: 1,
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_named_branches_are_scoped_by_registration_and_project_without_writes() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let home = base.join("isolated home");
    let a = project(&base, &home, "A");
    let b = project(&base, &home, "B");
    let heads: HashSet<_> = a
        .iter()
        .chain(&b)
        .map(|p| git(p, &["rev-parse", "HEAD"]))
        .collect();
    assert_eq!(heads.len(), 10);
    let before = snapshot(&base);
    let service = service();
    for (left, right) in a.iter().zip(&b) {
        let (one, two) = tokio::try_join!(
            service.list_managed_worktrees(left.join("src/deep"), &home),
            service.list_managed_worktrees(right.join("src/deep"), &home),
        )
        .unwrap();
        check(&one, &a[2..]);
        check(&two, &b[2..]);
    }
    // The same repository with a different (missing) home has only marked trees.
    let other = service
        .list_managed_worktrees(&a[0], base.join("other"))
        .await
        .unwrap();
    check(&other, &a[3..]);
    assert_eq!(service.metrics().peak_commands, 1);
    assert_eq!(service.metrics().active_commands, 0);
    assert_eq!(snapshot(&base), before);
}

#[tokio::test]
async fn first_read_after_external_marker_head_and_registration_changes_is_fresh() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let home = base.join("home");
    let main = base.join("project");
    let path = base.join("external");
    init(&main);
    add(&main, "topic/one", &path);
    let metadata = marker(&path);
    // Relative gitdir indirection is relative to the checkout, not the caller.
    fs::write(
        path.join(".git"),
        "gitdir: ../project/.git/worktrees/external\n",
    )
    .unwrap();
    let service = service();
    let read = || service.list_managed_worktrees(&main, &home);
    assert!(read().await.unwrap().is_empty());
    fs::write(&metadata, V1).unwrap();
    let first = read().await.unwrap();
    check(&first, std::slice::from_ref(&path));
    fs::write(
        &metadata,
        r#"{"version":2,"baseRefName":"main","runtime":{"worktreePort":0}}"#,
    )
    .unwrap();
    assert!(read().await.unwrap().is_empty());
    fs::write(&metadata, V2).unwrap();
    check(&read().await.unwrap(), std::slice::from_ref(&path));
    fs::remove_file(&metadata).unwrap();
    assert!(read().await.unwrap().is_empty());
    fs::write(&metadata, V2).unwrap();
    git(&path, &["commit", "--allow-empty", "-m", "new tip"]);
    git(&path, &["switch", "--detach"]);
    let detached = read().await.unwrap();
    check(&detached, std::slice::from_ref(&path));
    assert_ne!(detached[0].head, first[0].head);
    assert_eq!(service.list_worktrees(&main).await.unwrap().len(), 2);
    git(&main, &["worktree", "remove", path.to_str().unwrap()]);
    assert!(read().await.unwrap().is_empty());
    assert!(!home.exists());
}

#[tokio::test]
async fn invalid_or_oversize_markers_only_exclude_metadata_dependent_entries() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let home = base.join("home");
    let main = base.join("project");
    let external = base.join("external");
    init(&main);
    let inside = root(&main, &home).join("inside");
    add(&main, "inside", &inside);
    add(&main, "outside", &external);
    fs::write(marker(&inside), "not json").unwrap();
    let metadata = marker(&external);
    let service = service();
    let read = || service.list_managed_worktrees(&inside, &home);
    let invalid = [
        "{",
        r#"{"version":3,"baseRefName":"main"}"#,
        r#"{"version":2,"baseRefName":""}"#,
        r#"{"version":1,"baseRefName":"main","baseRef":null}"#,
        r#"{"version":1,"baseRefName":"main","changeRequestLookupTarget":{"headRef":"x","changeRequestNumber":0}}"#,
        r#"{"version":2,"baseRefName":"main","untrustedSource":{}}"#,
        r#"{"version":2,"baseRefName":"main","firstAgentBranchAutoName":{"placeholderBranchName":"x","status":"attempted"}}"#,
    ];
    for content in invalid {
        fs::write(&metadata, content).unwrap();
        let rows = read().await.unwrap();
        assert_eq!(rows.len(), 1, "{content}");
        assert_eq!(rows[0].worktree_path, inside);
    }
    let mut padded = V2.as_bytes().to_vec();
    padded.resize(64 * 1024, b' ');
    fs::write(&metadata, &padded).unwrap();
    check(&read().await.unwrap(), &[inside.clone(), external]);
    padded.push(b' ');
    fs::write(&metadata, padded).unwrap();
    check(&read().await.unwrap(), std::slice::from_ref(&inside));
    fs::remove_file(&metadata).unwrap();
    fs::create_dir(&metadata).unwrap();
    check(&read().await.unwrap(), std::slice::from_ref(&inside));
}

#[tokio::test]
async fn root_membership_tracks_registrations_even_with_a_warm_checkout_list() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let home = base.join("home");
    let main = base.join("project");
    init(&main);
    let inside = root(&main, &home).join("inside");
    let service = service();
    let read = || service.list_managed_worktrees(&main, &home);
    assert!(read().await.unwrap().is_empty());
    add(&main, "inside", &inside);
    check(&read().await.unwrap(), std::slice::from_ref(&inside));
    #[cfg(unix)]
    {
        let alias = base.join("alias");
        std::os::unix::fs::symlink(&home, &alias).unwrap();
        let rows = service.list_managed_worktrees(&main, alias).await.unwrap();
        check(&rows, std::slice::from_ref(&inside));
    }
    assert_eq!(service.list_worktrees(&main).await.unwrap().len(), 2);
    // Deleting the directory isn't deregistration. Only Git owns the registry.
    fs::remove_dir_all(&inside).unwrap();
    let stale = read().await.unwrap();
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].worktree_path, inside);
    assert_eq!(stale[0].created_at, "1970-01-01T00:00:00.000Z");
    git(&main, &["worktree", "prune", "--expire=now"]);
    assert!(read().await.unwrap().is_empty());
}

#[tokio::test]
async fn invalid_inputs_and_truncated_registrations_never_look_like_empty_lists() {
    let repo = common::Repo::new();
    let home = repo.destination("home");
    let limit = repo
        .git(["worktree", "list", "--porcelain", "-z"])
        .stdout
        .len();
    let bounded = GitService::new(GitServiceOptions {
        max_output_bytes: limit - 1,
        ..Default::default()
    })
    .unwrap();
    assert!(matches!(
        bounded.list_managed_worktrees(&repo.path, "").await,
        Err(GitError::InvalidInput(_))
    ));
    assert!(matches!(
        bounded
            .list_managed_worktrees(repo.temp.path(), &home)
            .await,
        Err(GitError::NotWorkingTree(_))
    ));
    assert_eq!(
        bounded.list_managed_worktrees(&repo.path, &home).await,
        Err(GitError::OutputLimit {
            operation: "worktrees"
        })
    );
    assert_eq!(bounded.metrics().active_commands, 0);
    assert!(!home.exists());
}

// The upstream fixture needs the host's pinned v0.21 installation. Use its
// original session projection as an oracle, without launching either daemon.
#[tokio::test]
#[ignore = "manual RP-10K: requires Node and the local v0.21 SDK fixture"]
async fn upstream_fixture() {
    let temp = tempfile::Builder::new()
        .prefix("rp-10d-managed-")
        .rand_bytes(6)
        .tempdir_in("/tmp")
        .unwrap();
    let base = temp.path();
    let home = base.join("daemon");
    fs::create_dir(&home).unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/sdk_managed/fixture.mjs");
    let output = std::process::Command::new("/usr/bin/timeout")
        .args([
            "50s",
            "node",
            "--input-type=module",
            "-e",
            r#"
            import { pathToFileURL } from 'node:url';
            const { fixture } = await import(pathToFileURL(process.argv[1]));
            const { checks, verifyGit } = await fixture();
            await verifyGit();
            console.log(JSON.stringify(checks.filter(c => c.api === 'managed')
                .map(({input, rows}) => [input.repoRoot ?? input.cwd, rows])));
        "#,
        ])
        .arg(fixture)
        .current_dir(base)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("LANG", "C.UTF-8")
        .env("HOME", base)
        .env("PASEO_HOME", &home)
        .env("TMPDIR", base)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_CEILING_DIRECTORIES", base)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let cases: Vec<(PathBuf, Vec<ManagedWorktree>)> =
        serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(cases.len(), 16);
    let before = snapshot(base);
    let service = service();
    for (cwd, mut expected) in cases {
        let mut rows = service.list_managed_worktrees(cwd, &home).await.unwrap();
        assert_eq!(expected.len(), 3);
        for list in [&mut rows, &mut expected] {
            list.sort_by(|a, b| a.worktree_path.cmp(&b.worktree_path));
        }
        assert_eq!(rows, expected);
    }
    assert_eq!(snapshot(base), before);
}

#[cfg(unix)]
#[tokio::test]
async fn bare_repository_deduplicates_aliased_checkouts_and_refreshes_after_restore() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let original = temp.path().join("original");
    let bare = temp.path().join("remote.git");
    init(&original);
    git(&original, &["clone", "--bare", ".", bare.to_str().unwrap()]);
    let base = git(&original, &["rev-parse", "HEAD"]);
    let managed = root(&bare, &home);
    let first = managed.join("first");
    let second = managed.join("second");
    add(&bare, "alpha", &first);
    add(&bare, "beta", &second);
    for (path, name) in [(&first, "alpha"), (&second, "beta")] {
        fs::write(path.join("untracked"), name).unwrap();
    }
    let service = GitService::default();
    let list = || service.list_managed_worktrees(&first, &home);
    let rows = list().await.unwrap();
    assert_eq!(rows.len(), 2);
    for (path, branch) in [(&first, "alpha"), (&second, "beta")] {
        let row = rows.iter().find(|r| r.worktree_path == *path).unwrap();
        assert_eq!(row.branch_name.as_deref(), Some(branch));
        assert_eq!(row.head.as_deref(), Some(base.as_str()));
    }

    // Git still lists both registrations while the two paths resolve to the
    // same physical checkout. Only the canonical path should be shown once.
    let parked = temp.path().join("parked");
    fs::rename(&second, &parked).unwrap();
    std::os::unix::fs::symlink(&first, &second).unwrap();
    let porcelain = git(&bare, &["worktree", "list", "--porcelain"]);
    assert_eq!(porcelain.matches("worktree ").count(), 3);
    let aliased = list().await.unwrap();
    assert_eq!(aliased.len(), 1);
    assert_eq!(aliased[0].worktree_path, first);
    assert_eq!(aliased[0].head.as_deref(), Some(base.as_str()));
    assert_eq!(fs::read_link(&second).unwrap(), first);
    fs::remove_file(&second).unwrap();
    fs::rename(&parked, &second).unwrap();

    let restored = list().await.unwrap();
    assert_eq!(restored.len(), 2);
    for (path, name) in [(&first, "alpha"), (&second, "beta")] {
        let row = restored.iter().find(|r| r.worktree_path == *path).unwrap();
        assert_eq!(row.branch_name.as_deref(), Some(name));
        assert_eq!(git(path, &["branch", "--show-current"]), name);
        assert_eq!(git(path, &["rev-parse", "HEAD"]), base);
        assert_eq!(fs::read_to_string(path.join("untracked")).unwrap(), name);
        assert_eq!(git(path, &["status", "--porcelain"]), "?? untracked");
    }
    assert_eq!(service.metrics().active_commands, 0);
}
