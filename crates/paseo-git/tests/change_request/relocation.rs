//! A competing writer may move or switch an unpublished checkout before verification.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt};

#[tokio::test]
async fn moved_pr_keeps_its_checked_out_branch() {
    check_handover(Handover::Move).await;
}

#[tokio::test]
async fn moved_pr_cleanup_preserves_a_new_checkout_at_the_original_path() {
    check_handover(Handover::MoveAndReuse).await;
}

#[tokio::test]
async fn switched_pr_cleanup_preserves_the_other_writers_index_and_files() {
    check_handover(Handover::Switch).await;
}

enum Handover {
    Move,
    MoveAndReuse,
    Switch,
}

async fn check_handover(action: Handover) {
    let was_moved = !matches!(action, Handover::Switch);
    let reuse = !matches!(action, Handover::Move);
    let f = Fixture::new();
    let original = f.dest("pr");
    let moved = f.dest("moved");
    let base = git(&f.repo, &["rev-parse", "HEAD"]);
    let launcher = f.dest("move-after-add");
    let change = match action {
        Handover::Move => ":",
        Handover::MoveAndReuse => "/usr/bin/git worktree add -b replacement ../pr HEAD",
        Handover::Switch => "/usr/bin/git -C ../pr switch -c replacement HEAD^",
    };
    fs::write(
        &launcher,
        format!(
            r#"#!/bin/sh
set -eu
/usr/bin/git "$@"
case " $* " in
    *" worktree add "*)
        if test ! -e ../completed; then
            if test {was_moved} = true; then
                /usr/bin/git worktree move ../pr ../moved
                printf 'preserve\n' > ../moved/note
            fi
            {change}
            if test -d ../pr; then
                printf 'staged\n' > ../pr/content
                /usr/bin/git -C ../pr add content
                printf 'working\n' > ../pr/content
                printf 'private\n' > ../pr/note
            fi
            touch ../completed
        fi
        ;;
esac
"#
        ),
    )
    .unwrap();
    fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700)).unwrap();
    let service = GitService::new(GitServiceOptions {
        git_program: launcher,
        cache_ttl: Duration::from_secs(600),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 1);
    let result = service
        .create_change_request_worktree(&f.repo, &original, f.request(None, false))
        .await;
    f.assert_no_staging();
    assert_eq!(service.metrics().active_commands, 0);
    assert!(f.dest("completed").is_file());
    let ref_present = !git(&f.repo, &["branch", "--list", "pr-42"]).is_empty();
    let original_present = original.try_exists().unwrap();
    assert_eq!(
        (result, ref_present, original_present),
        (Err(GitError::RollbackFailed), true, reuse)
    );
    let check_trees = || {
        assert_eq!(git(&f.repo, &["rev-parse", "HEAD"]), base);
        assert_eq!(git(&f.repo, &["status", "--porcelain"]), "");
        assert_eq!(git(&f.repo, &["rev-parse", "refs/heads/pr-42"]), f.head);
        if was_moved {
            assert_eq!(fs::read(moved.join("note")).unwrap(), b"preserve\n");
            assert_eq!(fs::read(moved.join("content")).unwrap(), b"PR head\n");
            assert_eq!(git(&moved, &["rev-parse", "HEAD"]), f.head);
            assert_eq!(git(&moved, &["branch", "--show-current"]), "pr-42");
            assert_eq!(git(&moved, &["status", "--porcelain"]), "?? note");
        }
        if reuse {
            assert_eq!(git(&original, &["rev-parse", "HEAD"]), base);
            assert_eq!(git(&original, &["branch", "--show-current"]), "replacement");
            assert_eq!(git(&original, &["show", ":content"]), "staged");
            assert_eq!(fs::read(original.join("content")).unwrap(), b"working\n");
            assert_eq!(fs::read(original.join("note")).unwrap(), b"private\n");
            assert_eq!(
                git(&original, &["status", "--porcelain"]),
                "MM content\n?? note"
            );
        }
    };
    check_trees();
    let trees = service.list_worktrees(&f.repo).await.unwrap();
    assert_eq!(trees.len(), 1 + usize::from(was_moved) + usize::from(reuse));
    assert_eq!(
        trees.iter().any(|t| t.path == moved
            && t.head.as_ref() == Some(&f.head)
            && t.branch.as_deref() == Some("refs/heads/pr-42")),
        was_moved
    );
    assert_eq!(
        trees.iter().any(|t| t.path == original
            && t.head.as_ref() == Some(&base)
            && t.branch.as_deref() == Some("refs/heads/replacement")),
        reuse
    );
    let retry = service
        .create_change_request_worktree(&f.repo, f.dest("retry"), f.request(None, true))
        .await
        .unwrap();
    assert_eq!(retry.branch.as_deref(), Some("refs/heads/pr-42-1"));
    assert_eq!(retry.head.as_ref(), Some(&f.head));
    assert_eq!(fs::read(retry.path.join("content")).unwrap(), b"PR head\n");
    service
        .rollback_worktree(&f.repo, retry, true)
        .await
        .unwrap();
    assert!(!f.dest("retry").try_exists().unwrap());
    assert_eq!(git(&f.repo, &["branch", "--list", "pr-42-1"]), "");
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap(), trees);
    check_trees();
    f.assert_no_staging();
    assert_eq!(service.metrics().active_commands, 0);
}
