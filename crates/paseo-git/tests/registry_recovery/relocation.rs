use super::*;

fn with_writer(repo: &Repo, action: &str) -> GitService {
    let script = format!(
        r#"set -eu
/usr/bin/git "$@"
{action}"#
    );
    GitService::new(GitServiceOptions {
        git_program: common::script(repo, "git-with-writer", &script),
        error_ttl: Duration::from_secs(600),
        cache_ttl: Duration::from_secs(600),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn disappearing_git_directory_invalidates_the_probe_until_recovery() {
    let repo = Repo::new();
    let head = oid(&repo, "HEAD");
    let service = with_writer(
        &repo,
        r#"case " $* " in
    *" --absolute-git-dir "*)
        if test ! -e ../moved; then
            mv .git ../admin
            touch ../moved
        fi
        ;;
esac"#,
    );
    let failure = service.probe(&repo.path).await.unwrap_err();
    assert!(matches!(
        failure,
        GitError::Io {
            operation: "probe git directory",
            ..
        }
    ));
    let admin = repo.destination("admin");
    let dotgit = repo.path.join(".git");
    assert!(!dotgit.try_exists().unwrap());
    assert_eq!(
        fs::read(admin.join("HEAD")).unwrap(),
        b"ref: refs/heads/main
"
    );
    assert_eq!(
        fs::read(repo.path.join("tracked.txt")).unwrap(),
        b"one
two
three
"
    );
    fs::rename(admin, &dotgit).unwrap();
    assert_eq!(service.probe(&repo.path).await.unwrap_err(), failure);
    service.invalidate(&repo.path).await.unwrap();
    let info = service.probe(&repo.path).await.unwrap();
    assert_eq!(info.git_dir, dotgit);
    assert_eq!(info.common_dir, info.git_dir);
    assert_eq!(oid(&repo, "HEAD"), head);
    assert!(repo.git(["status", "--porcelain"]).stdout.is_empty());
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn moved_checkout_is_not_published_at_the_old_path_or_archived_by_a_stale_request() {
    let repo = Repo::new();
    let head = oid(&repo, "HEAD");
    let service = with_writer(
        &repo,
        r#"case " $* " in
    *" worktree add "*)
        if test ! -e ../moved; then
            /usr/bin/git worktree move ../slot ../moved
            printf 'other writer
' > ../moved/note
        fi
        ;;
esac"#,
    );
    let slot = repo.destination("slot");
    let moved = repo.destination("moved");
    let main = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(main.len(), 1);
    let checkout = WorktreeCheckout::NewBranch {
        name: "topic".into(),
        start_point: None,
    };
    assert_eq!(
        service.create_worktree(&repo.path, &slot, checkout).await,
        Err(GitError::Parse {
            operation: "worktree add",
            message: "created worktree missing from registry".into()
        })
    );
    assert!(!slot.try_exists().unwrap());
    assert!(matches!(
        service.archive_worktree(&repo.path, &slot).await,
        Err(GitError::Io {
            operation: "archive path",
            ..
        })
    ));
    let trees = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(trees.len(), 2);
    let linked = trees.iter().find(|t| t.path == moved).unwrap();
    assert_eq!(linked.branch.as_deref(), Some("refs/heads/topic"));
    assert_eq!(linked.head.as_ref(), Some(&head));
    assert_eq!(
        git_at(&moved, repo.temp.path(), ["status", "--porcelain"]).stdout,
        b"?? note
"
    );
    let detached = WorktreeCheckout::Detached {
        revision: Some(head.clone()),
    };
    let retry = service
        .create_worktree(&repo.path, &slot, detached)
        .await
        .unwrap();
    assert!(retry.detached);
    assert_eq!(retry.head.as_ref(), Some(&head));
    assert_eq!(service.current_branch(&slot).await.unwrap(), None);
    assert_eq!(
        fs::read(slot.join("tracked.txt")).unwrap(),
        b"one
two
three
"
    );
    assert!(!slot.join("note").try_exists().unwrap());
    service.archive_worktree(&repo.path, &slot).await.unwrap();
    assert!(!slot.try_exists().unwrap());
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap(), trees);
    assert_eq!(
        fs::read(moved.join("note")).unwrap(),
        b"other writer
"
    );
    assert_eq!(oid(&repo, "topic"), head);
    assert_eq!(oid(&repo, "HEAD"), head);
    assert!(repo.git(["status", "--porcelain"]).stdout.is_empty());
    assert_eq!(service.metrics().active_commands, 0);
}
