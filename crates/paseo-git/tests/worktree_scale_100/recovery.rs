use super::{COUNT, GitService, Repo, Tree, common::git_at_unchecked, git_at};
use std::{
    fs,
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

pub fn assert_no_locks(root: &Path) {
    for entry in fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        assert!(
            name != "locked" && !name.to_string_lossy().ends_with(".lock"),
            "{:?}",
            entry.path()
        );
        if entry.file_type().unwrap().is_dir() {
            assert_no_locks(&entry.path());
        }
    }
}

pub async fn interrupted_index(
    repo: &Repo,
    git: &GitService,
    target: &Tree,
    sibling: &Tree,
) -> i32 {
    let metadata = git.probe(&target.path).await.unwrap();
    assert_eq!(
        metadata.git_dir.parent().unwrap(),
        repo.path.join(".git/worktrees")
    );
    let lock = metadata.git_dir.join("index.lock");
    assert!(!lock.try_exists().unwrap());
    // Keep stdin open so real Git holds the index lock until we kill and reap it.
    let mut child = Command::new(repo.destination("isolated-git"))
        .args(["update-index", "-z", "--index-info"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .current_dir(&target.path)
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(10), async {
        while !lock.is_file() {
            assert!(child.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("index writer did not take the lock");
    let owned = fs::symlink_metadata(&lock).unwrap();
    assert!(owned.is_file());
    child.start_kill().unwrap();
    assert_eq!(child.wait().await.unwrap().signal(), Some(libc::SIGKILL));
    let checkout = ["checkout", "HEAD", "--", "tracked.txt"];
    let blocked = git_at_unchecked(&target.path, repo.temp.path(), checkout);
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("index.lock"));
    git_at(&sibling.path, repo.temp.path(), checkout);
    sibling.check(git, false).await;
    // The only writer in this disposable tree has exited. Never clear a foreign lock.
    let leftover = fs::symlink_metadata(&lock).unwrap();
    assert_eq!((leftover.dev(), leftover.ino()), (owned.dev(), owned.ino()));
    fs::remove_file(lock).unwrap();
    git_at(&target.path, repo.temp.path(), checkout);
    target.check(git, false).await;
    assert_no_locks(repo.temp.path());
    blocked.status.code().unwrap()
}

pub async fn missing_tree(repo: &Repo, git: &GitService, tree: &Tree, protected: &Tree) {
    let admin = git.probe(&tree.path).await.unwrap().git_dir.clone();
    assert_eq!(tree.path.parent().unwrap(), repo.destination("trees"));
    // A second absent checkout represents an offline volume. Its registration
    // must survive the same prune that reclaims the unprotected directory.
    let path = protected.path.to_str().unwrap();
    let offline = repo.destination("offline");
    repo.git(["worktree", "lock", "--reason", "offline", path]);
    fs::rename(&protected.path, &offline).unwrap();
    // Simulate interruption between deleting a clean checkout and unregistering it.
    tree.check(git, false).await;
    fs::remove_dir_all(&tree.path).unwrap();
    assert!(admin.is_dir());
    let rows = git.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(rows.len(), COUNT + 1);
    for row in rows.iter() {
        assert_eq!(row.prunable.is_some(), row.path == tree.path);
        assert_eq!(
            row.locked.as_deref(),
            (row.path == protected.path).then_some("offline")
        );
    }
    repo.git(["worktree", "prune", "--expire=now"]);
    assert!(!admin.try_exists().unwrap());
    let rows = git.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(rows.len(), COUNT);
    assert!(!rows.iter().any(|row| row.path == tree.path));
    let kept = rows.iter().find(|row| row.path == protected.path).unwrap();
    assert_eq!(kept.locked.as_deref(), Some("offline"));
    assert_eq!(kept.head.as_ref(), Some(&protected.tip));
    fs::rename(offline, &protected.path).unwrap();
    repo.git(["worktree", "unlock", path]);
    git.invalidate(&protected.path).await.unwrap();
    protected.check(git, false).await;
    tree.create(git, &repo.path, true).await;
    tree.check(git, false).await;
    assert_no_locks(repo.temp.path());
}
