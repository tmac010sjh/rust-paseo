//! Rollback is allowed only for an unchanged linked checkout.
mod common;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{GitError, GitService, GitServiceOptions, WorktreeCheckout};
use std::{fs, path::Path, time::Duration};

#[tokio::test]
async fn rejects_main_and_dirty_checkout_then_reuses_the_path_without_dropping_its_ref() {
    let repo = Repo::new();
    let home = repo.temp.path();
    let path = repo.destination("unpublished checkout");
    let reference = "refs/heads/unpublished";
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(120),
        ..Default::default()
    })
    .unwrap();
    let main_tip = repo.git(["rev-parse", "HEAD"]).stdout;
    let original = fs::read(repo.path.join("tracked.txt")).unwrap();
    let listed = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(listed.len(), 1);
    let main = listed[0].clone();
    assert_eq!(main.path, repo.path);
    assert_eq!(main.branch.as_deref(), Some("refs/heads/main"));
    assert_eq!(
        service
            .rollback_worktree(&repo.path, main.clone(), true)
            .await,
        Err(GitError::RollbackFailed)
    );
    let tree = service
        .create_worktree(
            &repo.path,
            &path,
            WorktreeCheckout::NewBranch {
                name: "unpublished".into(),
                start_point: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(tree.branch.as_deref(), Some(reference));
    assert_eq!(tree.head, main.head);
    assert_eq!(
        service.list_worktrees(&repo.path).await.unwrap().as_slice(),
        [main.clone(), tree.clone()]
    );
    let git = |args: &[&str]| git_at(&path, home, args).stdout;
    let tracked = path.join("tracked.txt");
    fs::write(
        &tracked, b"staged
",
    )
    .unwrap();
    git(&["add", "--", "tracked.txt"]);
    fs::write(
        &tracked,
        b"unstaged
",
    )
    .unwrap();
    assert_eq!(
        service
            .rollback_worktree(&repo.path, tree.clone(), false)
            .await,
        Err(GitError::RollbackFailed)
    );
    let refused = git_at_unchecked(
        &repo.path,
        home,
        ["worktree", "remove", "--", path.to_str().unwrap()],
    );
    assert_eq!(refused.status.code(), Some(128));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("modified or untracked"));
    let status = service.status(&path).await.unwrap();
    assert_eq!(status.entries.len(), 1);
    let entry = &status.entries[0];
    assert_eq!(entry.path, Path::new("tracked.txt"));
    assert_eq!((entry.index_status, entry.worktree_status), ('M', 'M'));
    assert_eq!(
        git(&["show", ":tracked.txt"]),
        b"staged
"
    );
    assert_eq!(
        fs::read(&tracked).unwrap(),
        b"unstaged
"
    );
    assert_eq!(git(&["rev-parse", "HEAD"]), main_tip);
    assert_eq!(repo.git(["rev-parse", reference]).stdout, main_tip);
    assert_eq!(
        service.list_worktrees(&repo.path).await.unwrap().as_slice(),
        [main.clone(), tree.clone()]
    );

    git(&[
        "restore",
        "--source=HEAD",
        "--staged",
        "--worktree",
        "--",
        "tracked.txt",
    ]);
    assert_eq!(fs::read(&tracked).unwrap(), original);
    service
        .rollback_worktree(&repo.path, tree.clone(), false)
        .await
        .unwrap();
    assert!(!path.try_exists().unwrap());
    assert_eq!(repo.git(["rev-parse", reference]).stdout, main_tip);
    assert_eq!(
        service.list_worktrees(&repo.path).await.unwrap().as_slice(),
        [main]
    );

    let reused = service
        .create_worktree(
            &repo.path,
            &path,
            WorktreeCheckout::ExistingBranch {
                name: "unpublished".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(reused, tree);
    assert_eq!(git(&["show", ":tracked.txt"]), original);
    assert_eq!(fs::read(&tracked).unwrap(), original);
    assert_eq!(git(&["status", "--porcelain"]), b"");
    assert_eq!(repo.git(["rev-parse", "HEAD"]).stdout, main_tip);
    assert_eq!(fs::read(repo.path.join("tracked.txt")).unwrap(), original);
    assert_eq!(repo.git(["status", "--porcelain"]).stdout, b"");
    assert_eq!(service.metrics().active_commands, 0);
}
