//! RP-14B: external changes to a sibling's flags must reach both warm lists.
mod common;

use common::{Repo, git_at};
use paseo_git::{GitService, GitServiceOptions, Worktree};
use std::{fs, path::Path, time::Duration};

// A bare "locked" field has an empty reason, distinct from an absent field.
fn flag<'a>(row: &'a str, name: &str) -> Option<&'a str> {
    row.split('\0').find_map(|field| {
        let (key, reason) = field.split_once(' ').unwrap_or((field, ""));
        (key == name).then_some(reason)
    })
}

fn compare_git(repo: &Repo, cwd: &Path, trees: &[Worktree], phase: &str) {
    let output = git_at(
        cwd,
        repo.temp.path(),
        ["worktree", "list", "--porcelain", "-z"],
    );
    let text = String::from_utf8(output.stdout).unwrap();
    let expected: Vec<_> = text
        .split_terminator("\0\0")
        .map(|row| {
            let path = row
                .split_once('\0')
                .unwrap()
                .0
                .strip_prefix("worktree ")
                .unwrap();
            (Path::new(path), flag(row, "locked"), flag(row, "prunable"))
        })
        .collect();
    let actual: Vec<_> = trees
        .iter()
        .map(|t| (t.path.as_path(), t.locked.as_deref(), t.prunable.as_deref()))
        .collect();
    assert_eq!(actual, expected, "{phase} from {cwd:?}");
}

#[tokio::test]
async fn first_reads_follow_external_locks_and_missing_worktree_from_both_roots() {
    let repo = Repo::new();
    let observer = repo.destination("observer");
    let target = repo.destination("关联 树\ntarget");
    let away = repo.destination("temporarily moved");
    let path = target.to_str().unwrap();
    repo.git(["worktree", "add", "--detach", observer.to_str().unwrap()]);
    repo.git(["worktree", "add", "-b", "topic", path]);
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        ..Default::default()
    })
    .unwrap();

    let check = async |phase: &str, locked: Option<&str>, prunable: bool| {
        for cwd in [&repo.path, &observer] {
            let trees = service.list_worktrees(cwd).await.unwrap();
            compare_git(&repo, cwd, &trees, phase);
            assert_eq!(trees.len(), 3, "{phase} from {cwd:?}");
            let row = trees
                .iter()
                .find(|t| t.path == target)
                .expect("registered target");
            assert_eq!(row.locked.as_deref(), locked, "{phase} from {cwd:?}");
            assert_eq!(row.prunable.is_some(), prunable, "{phase} from {cwd:?}");
        }
    };

    check("initial", None, false).await;
    let before = service.metrics();
    check("warm", None, false).await;
    let warm = service.metrics();
    assert_eq!(warm.cache_hits - before.cache_hits, 2);
    assert_eq!(warm.git_commands, before.git_commands);

    let reason = "保留 工作区\nreview A";
    repo.git(["worktree", "lock", "--reason", reason, path]);
    check("locked", Some(reason), false).await;

    // Neither reader sees the intervening unlock. Only the reason differs.
    let replacement = "保留 工作区\nreview B";
    repo.git(["worktree", "unlock", path]);
    repo.git(["worktree", "lock", "--reason", replacement, path]);
    check("lock reason changed", Some(replacement), false).await;
    repo.git(["worktree", "unlock", path]);
    check("unlocked", None, false).await;

    // Leave Git's registration pointing at the original, now missing path.
    fs::rename(&target, &away).unwrap();
    assert!(!target.try_exists().unwrap());
    check("missing", None, true).await;
    fs::rename(&away, &target).unwrap();
    check("restored", None, false).await;

    // A lock protects even a missing directory until Git unlocks it.
    repo.git(["worktree", "lock", path]);
    check("locked without reason", Some(""), false).await;
    fs::rename(&target, &away).unwrap();
    check("missing but locked", Some(""), false).await;
    repo.git(["worktree", "unlock", path]);
    check("unlocked while missing", None, true).await;
    fs::rename(&away, &target).unwrap();
    check("restored after unlock", None, false).await;
}
