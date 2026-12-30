//! The path added by Git may belong to another checkout by the time we read it.
#![cfg(target_os = "linux")]

mod common;

use common::{Repo, git_at, script};
use paseo_git::{GitError, GitService, GitServiceOptions, WorktreeCheckout};
use std::{fs, time::Duration};

#[tokio::test]
async fn moved_checkout_is_missing_from_the_requested_path() {
    handover(new_branch(), false).await;
}

#[tokio::test]
async fn replacement_does_not_satisfy_a_new_branch_request() {
    handover(new_branch(), true).await;
}

#[tokio::test]
async fn replacement_does_not_satisfy_an_existing_branch_request() {
    handover(
        WorktreeCheckout::ExistingBranch {
            name: "topic/a".into(),
        },
        true,
    )
    .await;
}

#[tokio::test]
async fn replacement_does_not_satisfy_a_detached_request() {
    handover(
        WorktreeCheckout::Detached {
            revision: Some("HEAD".into()),
        },
        true,
    )
    .await;
}

fn new_branch() -> WorktreeCheckout {
    WorktreeCheckout::NewBranch {
        name: "topic/a".into(),
        start_point: None,
    }
}

async fn handover(checkout: WorktreeCheckout, reuse: bool) {
    let repo = Repo::new();
    let dest = repo.destination("requested");
    let moved = repo.destination("moved");
    let detached = matches!(checkout, WorktreeCheckout::Detached { .. });
    if matches!(checkout, WorktreeCheckout::ExistingBranch { .. }) {
        repo.git(["branch", "topic/a"]);
    }
    if reuse {
        fs::write(repo.destination("reuse"), b"").unwrap();
    }
    // Serialize the interleaving without relying on the host scheduler. Every
    // command runs Git, including the competing writer's move, add and stage.
    let launcher = script(
        &repo,
        "add-and-move",
        r#"set -eu
/usr/bin/git "$@"
case " $* " in
    *" worktree add "*)
        if test ! -d ../moved; then
            /usr/bin/git worktree move ../requested ../moved
            printf 'preserve\n' > ../moved/note
            if test -f ../reuse; then
                /usr/bin/git worktree add -b other ../requested HEAD
                printf 'staged\n' > ../requested/tracked.txt
                /usr/bin/git -C ../requested add tracked.txt
                printf 'working\n' > ../requested/tracked.txt
            fi
        fi ;;
esac"#,
    );
    let service = GitService::new(GitServiceOptions {
        git_program: launcher,
        cache_ttl: Duration::from_secs(120),
        ..Default::default()
    })
    .unwrap();
    let main = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(main.len(), 1);
    let original = fs::read(repo.path.join("tracked.txt")).unwrap();
    let tip = repo.git(["rev-parse", "HEAD"]).stdout;
    let result = service.create_worktree(&repo.path, &dest, checkout).await;
    let trees = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(trees.len(), 2 + usize::from(reuse));
    assert_eq!(trees[0], main[0]);
    let kept = trees.iter().find(|t| t.path == moved).unwrap();
    assert_eq!(kept.head, main[0].head);
    assert_eq!(kept.detached, detached);
    assert_eq!(
        kept.branch.as_deref(),
        (!detached).then_some("refs/heads/topic/a")
    );
    let verify_files = || {
        let at = |path, args: &[&str]| git_at(path, repo.temp.path(), args).stdout;
        assert_eq!(at(&moved, &["rev-parse", "HEAD"]), tip);
        assert_eq!(at(&moved, &["show", ":tracked.txt"]), original);
        assert_eq!(fs::read(moved.join("tracked.txt")).unwrap(), original);
        assert_eq!(fs::read(moved.join("note")).unwrap(), b"preserve\n");
        assert_eq!(at(&moved, &["status", "--porcelain"]), b"?? note\n");
        if !detached {
            assert_eq!(repo.git(["rev-parse", "refs/heads/topic/a"]).stdout, tip);
        }
        assert_eq!(dest.try_exists().unwrap(), reuse);
        if reuse {
            assert_eq!(at(&dest, &["symbolic-ref", "HEAD"]), b"refs/heads/other\n");
            assert_eq!(at(&dest, &["rev-parse", "HEAD"]), tip);
            assert_eq!(at(&dest, &["show", ":tracked.txt"]), b"staged\n");
            assert_eq!(fs::read(dest.join("tracked.txt")).unwrap(), b"working\n");
            assert_eq!(at(&dest, &["status", "--porcelain"]), b"MM tracked.txt\n");
        }
        assert_eq!(repo.git(["status", "--porcelain"]).stdout, b"");
    };
    verify_files();
    if reuse {
        let other = trees.iter().find(|t| t.path == dest).unwrap();
        assert_eq!(other.branch.as_deref(), Some("refs/heads/other"));
        assert_eq!(other.head, main[0].head);
        assert_eq!(result, Err(GitError::Conflict));
    } else {
        assert_eq!(
            result,
            Err(GitError::Parse {
                operation: "worktree add",
                message: "created worktree missing from registry".into()
            })
        );
    }
    let retry = repo.destination("retry");
    let created = service
        .create_worktree(
            &repo.path,
            &retry,
            WorktreeCheckout::Detached { revision: None },
        )
        .await
        .unwrap();
    assert!(created.detached && created.branch.is_none());
    assert_eq!(created.path, retry);
    assert_eq!(created.head, main[0].head);
    assert_eq!(fs::read(retry.join("tracked.txt")).unwrap(), original);
    let after = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(after.len(), trees.len() + 1);
    assert!(after.contains(&created) && trees.iter().all(|t| after.contains(t)));
    verify_files();
    assert_eq!(service.metrics().active_commands, 0);
}
