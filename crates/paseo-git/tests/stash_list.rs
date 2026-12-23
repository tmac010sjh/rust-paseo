mod common;

use std::{fs, path::Path, time::Duration};

use common::{Repo, git_at};
use paseo_git::{GitError, GitService, GitServiceOptions, StashEntry};
use serde_json::json;

fn push(repo: &Repo, tree: &Path, message: &str) {
    fs::write(tree.join("tracked.txt"), message).unwrap();
    git_at(tree, repo.temp.path(), ["stash", "push", "-m", message]);
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    stack: String,
    status_with_head: Vec<u8>,
    index: Vec<u8>,
    tracked: Vec<u8>,
    untracked: Vec<u8>,
}

fn snapshot(repo: &Repo, tree: &Path) -> Snapshot {
    let git = |args: &[&str]| git_at(tree, repo.temp.path(), args).stdout;
    let index = String::from_utf8(git(&["rev-parse", "--git-path", "index"])).unwrap();
    Snapshot {
        // Full selectors and object IDs, with NUL rather than newline record boundaries.
        stack: String::from_utf8(git(&["stash", "list", "-z", "--format=%gD%x00%H%x00%s"]))
            .unwrap(),
        status_with_head: git(&[
            "--no-optional-locks",
            "status",
            "--porcelain=v2",
            "--branch",
            "-z",
        ]),
        index: fs::read(tree.join(index.strip_suffix('\n').unwrap())).unwrap(),
        tracked: fs::read(tree.join("tracked.txt")).unwrap(),
        untracked: fs::read(tree.join("sub/未跟踪.txt")).unwrap(),
    }
}

// Fixture labels in stack order: None = ordinary, Some("") = Paseo with no branch.
// Git supplies the exact subject (including its own branch prefix and folding).
fn expected_entries(stack: &str, labels: &[Option<&str>]) -> Vec<StashEntry> {
    let mut fields = stack.split_terminator('\0');
    let mut entries = Vec::new();
    for (index, label) in labels.iter().enumerate() {
        assert_eq!(fields.next().unwrap(), format!("refs/stash@{{{index}}}"));
        assert!(!fields.next().unwrap().is_empty()); // object ID
        entries.push(StashEntry {
            index,
            message: fields.next().unwrap().to_owned(),
            branch: label.filter(|name| !name.is_empty()).map(str::to_owned),
            is_paseo: label.is_some(),
        });
    }
    assert_eq!(fields.next(), None, "unexpected extra stash");
    entries
}

async fn check_pair(service: &GitService, repo: &Repo, trees: [&Path; 2], labels: &[Option<&str>]) {
    let before = trees.map(|tree| snapshot(repo, tree));
    assert_eq!(before[0].stack, before[1].stack);
    let mut expected = expected_entries(&before[0].stack, labels);
    for tree in trees {
        let all = service.list_stashes(tree, Some(false)).await.unwrap();
        assert_eq!(all, expected);
    }
    expected.retain(|entry| entry.is_paseo);
    for tree in trees {
        let (default, explicit) = tokio::try_join!(
            service.list_stashes(tree, None),
            service.list_stashes(tree.join("sub"), Some(true)),
        )
        .unwrap();
        assert_eq!(default, expected);
        assert_eq!(explicit, expected);
    }
    assert_eq!(trees.map(|tree| snapshot(repo, tree)), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_stack_preserves_original_indices_and_both_dirty_worktrees() {
    let repo = Repo::new();
    let linked = repo.destination("关联 树\t2");
    repo.git(["worktree", "add", "-b", "topic", linked.to_str().unwrap()]);
    let trees = [repo.path.as_path(), linked.as_path()];
    for tree in trees {
        fs::create_dir(tree.join("sub")).unwrap();
        fs::write(tree.join("sub/未跟踪.txt"), b"local\0bytes").unwrap();
    }
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        max_concurrency: 1,
        ..Default::default()
    })
    .unwrap();
    check_pair(&service, &repo, trees, &[]).await;

    // JS trim preserves NEXT LINE even at the very end of Git's output.
    let special = "\u{85}功能/空 格:🚀\t@{9} | %s\u{85}";
    let repeated = "linked/β paseo-auto-stash: end";
    push(
        &repo,
        &repo.path,
        &format!("prefix: paseo-auto-stash:\u{feff}\t {special}"),
    );
    push(
        &repo,
        &linked,
        "ordinary\tPaseo-auto-stash:manual\nsecond line\n\npaseo-auto-stash:body",
    );
    push(&repo, &repo.path, "paseo-auto-stash:");
    push(
        &repo,
        &linked,
        &format!("desc paseo-auto-stash: {repeated}\u{feff}"),
    );
    push(&repo, &repo.path, "manual top: @{10}");
    let mut labels = vec![None, Some(repeated), Some(""), None, Some(special)];
    check_pair(&service, &repo, trees, &labels).await; // filtered indices 1, 2, 4

    // Shift the oldest entry to a two-digit index without invalidating either tree.
    for _ in 0..3 {
        for tree in [&linked, &repo.path] {
            push(&repo, tree, "duplicate");
            labels.insert(0, None);
        }
    }
    for (i, tree) in trees.iter().enumerate() {
        fs::write(tree.join("tracked.txt"), format!("staged {i}")).unwrap();
        git_at(tree, repo.temp.path(), ["add", "--", "tracked.txt"]);
        fs::write(tree.join("tracked.txt"), format!("unstaged {i}")).unwrap();
    }
    check_pair(&service, &repo, trees, &labels).await; // 7, 8, 10
    git_at(&linked, repo.temp.path(), ["stash", "drop", "stash@{0}"]);
    check_pair(&service, &repo, trees, &labels[1..]).await; // 6, 7, 9
    assert_eq!(service.metrics().peak_commands, 1);
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn output_budget_applies_before_filtering_and_never_returns_a_partial_list() {
    let repo = Repo::new();
    push(&repo, &repo.path, "ordinary");
    push(&repo, &repo.path, "paseo-auto-stash:");
    let bytes = repo
        .git(["stash", "list", "--format=%gd%x00%s"])
        .stdout
        .len();
    let bounded = |max_output_bytes| {
        GitService::new(GitServiceOptions {
            max_output_bytes,
            ..Default::default()
        })
        .unwrap()
    };
    let entries = bounded(bytes).list_stashes(&repo.path, None).await.unwrap();
    assert_eq!(
        serde_json::to_value(entries).unwrap(),
        json!([{
            "index": 0, "message": "On main: paseo-auto-stash:", "branch": null, "isPaseo": true
        }])
    );
    let short = bounded(bytes - 1);
    assert_eq!(
        short.list_stashes(&repo.path, None).await,
        Err(GitError::OutputLimit {
            operation: "stash list"
        })
    );
    assert_eq!(short.metrics().active_commands, 0);
}

#[tokio::test]
async fn invalid_repository_is_not_an_empty_stack() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join(".git"), "invalid gitfile\n").unwrap();
    assert!(matches!(
        GitService::default().list_stashes(temp.path(), None).await,
        Err(GitError::CommandFailed {
            operation: "stash list",
            ..
        })
    ));
}
