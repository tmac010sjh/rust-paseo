//! Advance a second writer inside the interval between two real Git commands.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt};

fn with_writer(f: &Fixture, before: &str, after: &str) -> GitService {
    let program = f.dest("git-with-late-writer");
    fs::write(
        &program,
        format!(
            r#"#!/bin/sh
set -eu
if test -e ../done; then exec /usr/bin/git "$@"; fi
{before}
/usr/bin/git "$@"
{after}
"#
        ),
    )
    .unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
    GitService::new(GitServiceOptions {
        git_program: program,
        cache_ttl: Duration::from_secs(600),
        ..Default::default()
    })
    .unwrap()
}

async fn verify_retry(f: &Fixture, service: &GitService) {
    f.assert_no_staging();
    assert!(f.dest("done").is_file());
    assert_eq!(service.metrics().active_commands, 0);
    assert_eq!(git(&f.repo, &["rev-parse", "pr-42"]), f.head);
    let before = service.list_worktrees(&f.repo).await.unwrap();
    let retry = service
        .create_change_request_worktree(&f.repo, f.dest("retry"), f.request(None, true))
        .await
        .unwrap();
    assert_eq!(retry.branch.as_deref(), Some("refs/heads/pr-42-1"));
    assert_eq!(fs::read(retry.path.join("content")).unwrap(), b"PR head\n");
    service
        .rollback_worktree(&f.repo, retry, true)
        .await
        .unwrap();
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap(), before);
    assert!(!f.dest("retry").try_exists().unwrap());
    assert_eq!(git(&f.repo, &["branch", "--list", "pr-42-1"]), "");
    assert_eq!(git(&f.repo, &["rev-parse", "pr-42"]), f.head);
    assert_eq!(git(&f.repo, &["status", "--porcelain"]), "");
    assert_eq!(fs::read(f.repo.join("content")).unwrap(), b"base\n");
    f.assert_no_staging();
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn unregistered_nonempty_destination_is_never_recursively_deleted() {
    let f = Fixture::new();
    let service = with_writer(
        &f,
        r#"case " $* " in
    *" worktree add "*) printf keep > ../pr/note; touch ../done ;;
esac"#,
        "",
    );
    let before = service.list_worktrees(&f.repo).await.unwrap();
    assert_eq!(
        service
            .create_change_request_worktree(&f.repo, f.dest("pr"), f.request(None, false))
            .await,
        Err(GitError::RollbackFailed)
    );
    assert_eq!(fs::read(f.dest("pr/note")).unwrap(), b"keep");
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap(), before);
    verify_retry(&f, &service).await;
    assert_eq!(fs::read_dir(f.dest("pr")).unwrap().count(), 1);
    assert_eq!(fs::read(f.dest("pr/note")).unwrap(), b"keep");
}

#[tokio::test]
async fn dirty_switch_after_the_last_list_prevents_removal() {
    let f = Fixture::new();
    let service = with_writer(
        &f,
        r#"case " $* " in
    *" worktree remove "*)
        /usr/bin/git -C ../pr switch -c other HEAD^
        printf stage > ../pr/content
        /usr/bin/git -C ../pr add content
        printf edit > ../pr/content
        printf keep > ../pr/note
        touch ../done ;;
esac"#,
        r#"case " $* " in
    *" worktree add "*) /usr/bin/git -C ../pr switch --detach ;;
esac"#,
    );
    let pr = f.dest("pr");
    assert_eq!(
        service
            .create_change_request_worktree(&f.repo, &pr, f.request(None, false))
            .await,
        Err(GitError::RollbackFailed)
    );
    let check = || {
        assert_eq!(git(&pr, &["branch", "--show-current"]), "other");
        assert_eq!(
            git(&pr, &["rev-parse", "HEAD"]),
            git(&f.repo, &["rev-parse", "HEAD"])
        );
        assert_eq!(git(&pr, &["status", "--porcelain"]), "MM content\n?? note");
        assert_eq!(git(&pr, &["show", ":content"]), "stage");
        assert_eq!(fs::read(pr.join("content")).unwrap(), b"edit");
        assert_eq!(fs::read(pr.join("note")).unwrap(), b"keep");
    };
    check();
    verify_retry(&f, &service).await;
    check();
}

#[tokio::test]
async fn a_clean_worktree_with_a_different_tip_still_belongs_to_the_writer() {
    let f = Fixture::new();
    let service = with_writer(
        &f,
        "",
        r#"case " $* " in
    *" worktree add "*)
        /usr/bin/git -C ../pr -c user.name=Fixture -c user.email=fixture@example.invalid \
            -c core.hooksPath=/dev/null commit --allow-empty -m advanced
        touch ../done ;;
esac"#,
    );
    let pr = f.dest("pr");
    let base = git(&f.repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        service
            .create_change_request_worktree(&f.repo, &pr, f.request(None, false))
            .await,
        Err(GitError::RollbackFailed)
    );
    assert!(f.dest("done").is_file());
    let tip = git(&f.repo, &["rev-parse", "refs/heads/pr-42"]);
    assert_ne!(tip, f.head);
    assert_eq!(git(&pr, &["rev-parse", "HEAD^"]), f.head);
    assert_eq!(git(&pr, &["rev-parse", "HEAD"]), tip);
    assert_eq!(git(&pr, &["branch", "--show-current"]), "pr-42");
    assert_eq!(git(&pr, &["status", "--porcelain"]), "");
    assert_eq!(git(&pr, &["show", ":content"]), "PR head");
    assert_eq!(fs::read(pr.join("content")).unwrap(), b"PR head\n");
    assert_eq!(git(&f.repo, &["rev-parse", "HEAD"]), base);
    let trees = service.list_worktrees(&f.repo).await.unwrap();
    assert_eq!(trees.len(), 2);
    assert!(
        trees
            .iter()
            .any(|t| t.path == pr && t.head.as_ref() == Some(&tip))
    );
    f.assert_no_staging();
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn a_new_detached_commit_must_keep_its_only_checkout() {
    let f = Fixture::new();
    let service = with_writer(
        &f,
        "",
        r#"case " $* " in
    *" worktree add "*)
        /usr/bin/git -C ../pr switch --detach
        echo 'new owner' > ../pr/note
        /usr/bin/git -C ../pr add note
        /usr/bin/git -C ../pr -c user.name=Fixture -c user.email=fixture@example.invalid -c core.hooksPath=/dev/null commit -m 'detached work'
        /usr/bin/git -C ../pr rev-parse HEAD > ../done ;;
esac"#,
    );
    let pr = f.dest("pr");
    let result = service
        .create_change_request_worktree(&f.repo, &pr, f.request(None, false))
        .await;
    let tip = fs::read_to_string(f.dest("done"))
        .unwrap()
        .trim()
        .to_owned();
    assert_ne!(tip, f.head);
    assert_eq!(git(&f.repo, &["rev-parse", &format!("{tip}^")]), f.head);
    assert_eq!(result, Err(GitError::RollbackFailed));
    let trees = service.list_worktrees(&f.repo).await.unwrap();
    assert_eq!(trees.len(), 2);
    let recovered = trees.iter().find(|t| t.path == pr).unwrap();
    assert!(recovered.detached && recovered.branch.is_none());
    assert_eq!(recovered.head.as_ref(), Some(&tip));
    verify_retry(&f, &service).await;
    assert_eq!(git(&pr, &["rev-parse", "HEAD"]), tip);
    assert_eq!(git(&pr, &["branch", "--show-current"]), "");
    assert_eq!(git(&pr, &["status", "--porcelain"]), "");
    assert_eq!(git(&pr, &["show", ":note"]), "new owner");
    assert_eq!(fs::read(pr.join("note")).unwrap(), b"new owner\n");
}

#[tokio::test]
async fn same_commit_checked_out_elsewhere_blocks_branch_deletion_at_each_rollback() {
    let claim = r#"/usr/bin/git worktree add -- ../claimed pr-42
        printf keep > ../claimed/note
        touch ../done"#;
    for (action, public, occupied) in [
        (format!(r#"*" worktree remove "*) {claim} ;;"#), true, false),
        (
            format!(
                r#"*" worktree add "*) /usr/bin/git -C ../pr switch --detach ;;
                   *" worktree remove "*) {claim} ;;"#
            ),
            false,
            false,
        ),
        (
            format!(r#"*" update-ref refs/heads/pr-42 "*) mkdir ../pr; {claim} ;;"#),
            false,
            true,
        ),
    ] {
        let f = Fixture::new();
        let service = with_writer(&f, "", &format!(r#"case " $* " in {action} esac"#));
        let result = service
            .create_change_request_worktree(&f.repo, f.dest("pr"), f.request(None, false))
            .await;
        if public {
            assert_eq!(
                service
                    .rollback_worktree(&f.repo, result.unwrap(), true)
                    .await,
                Err(GitError::RollbackFailed)
            );
        } else {
            assert_eq!(result, Err(GitError::RollbackFailed));
        }
        assert_eq!(f.dest("pr").try_exists().unwrap(), occupied);
        let path = f.dest("claimed");
        let trees = service.list_worktrees(&f.repo).await.unwrap();
        assert_eq!(trees.len(), 2);
        let claimed = trees.iter().find(|tree| tree.path == path).unwrap();
        assert_eq!(claimed.branch.as_deref(), Some("refs/heads/pr-42"));
        assert_eq!(claimed.head.as_ref(), Some(&f.head));
        verify_retry(&f, &service).await;
        assert_eq!(git(&path, &["rev-parse", "HEAD"]), f.head);
        assert_eq!(git(&path, &["status", "--porcelain"]), "?? note");
        assert_eq!(fs::read(path.join("note")).unwrap(), b"keep");
    }
}

#[tokio::test]
async fn replaced_ancestry_cannot_authorize_removal_of_a_detached_sibling() {
    let f = Fixture::new();
    let service = with_writer(
        &f,
        "",
        r#"case " $* " in
    *" worktree add "*)
        /usr/bin/git -C ../pr switch --detach HEAD^
        printf 'sibling\n' > ../pr/content
        /usr/bin/git -C ../pr -c user.name=Fixture -c user.email=fixture@example.invalid \
            -c core.hooksPath=/dev/null commit -am sibling
        tip=$(/usr/bin/git -C ../pr rev-parse HEAD)
        /usr/bin/git replace --graft pr-42 "$tip"
        echo "$tip" > ../done ;;
esac"#,
    );
    let pr = f.dest("pr");
    let result = service
        .create_change_request_worktree(&f.repo, &pr, f.request(None, false))
        .await;
    let tip = fs::read_to_string(f.dest("done"))
        .unwrap()
        .trim()
        .to_owned();
    assert_ne!(tip, f.head);
    // An ordinary ancestry query sees the other writer's commit as the
    // fetched commit's parent. The stored graph has two distinct children.
    assert_eq!(git(&f.repo, &["merge-base", &tip, &f.head]), tip);
    let base = git(&f.repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        git(
            &f.repo,
            &["--no-replace-objects", "merge-base", &tip, &f.head]
        ),
        base
    );
    assert_ne!(base, tip);
    assert_eq!(result, Err(GitError::RollbackFailed));
    let trees = service.list_worktrees(&f.repo).await.unwrap();
    assert_eq!(trees.len(), 2);
    let tree = trees.iter().find(|t| t.path == pr).unwrap();
    assert!(tree.detached && tree.branch.is_none());
    assert_eq!(tree.head.as_ref(), Some(&tip));
    verify_retry(&f, &service).await;
    assert_eq!(git(&pr, &["rev-parse", "HEAD"]), tip);
    assert_eq!(git(&pr, &["status", "--porcelain"]), "");
    assert_eq!(git(&pr, &["show", ":content"]), "sibling");
    assert_eq!(fs::read(pr.join("content")).unwrap(), b"sibling\n");
    assert_eq!(git(&f.repo, &["replace", "-l"]), f.head);
}
