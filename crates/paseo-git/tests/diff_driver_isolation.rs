//! RP-17Q: respect per-worktree diff attributes without executing diff drivers.
#![cfg(unix)]

mod common;
#[path = "diff_driver_isolation/drivers.rs"]
mod drivers;
#[path = "diff_driver_isolation/oracle.rs"]
mod oracle;

use common::{Repo, git_at};
use drivers::{
    Change,
    Driver::{Command, External, Textconv},
};
use paseo_git::{DiffSummary, DiffTarget, GitService, GitServiceOptions, Status};
use std::{fs, path::Path, sync::Arc, time::Duration};

const ATTRS: &str = ".gitattributes";
const RULES: &str = "*.data diff=inspect\n*.bin diff=preview\n";
const PREVIEW_RULES: &str = "*.data diff=preview\n*.bin diff=preview\n";
const PLAIN: &str = "普通 文本.txt";
const SHARED: &str = "shared file.data";
const BINARY: &str = "new binary.bin";

fn repository() -> Repo {
    let repo = Repo::unborn();
    repo.git(["config", "--local", "core.attributesFile", "/dev/null"]);
    repo.write(ATTRS, RULES);
    repo.write(PLAIN, "one\ntwo\n");
    repo.write(SHARED, "one\ntwo\n");
    repo.git(["add", "--", ATTRS, PLAIN, SHARED]);
    repo.git(["commit", "-m", "baseline"]);
    drivers::install(&repo);
    repo
}

fn edit(repo: &Repo, root: &Path) {
    fs::write(root.join(PLAIN), "one\ntwo\nthird\n").unwrap();
    fs::write(root.join(SHARED), "one\nstaged\nextra\n").unwrap();
    fs::write(root.join(BINARY), b"\0staged").unwrap();
    git_at(root, repo.temp.path(), ["add", "--", PLAIN, SHARED, BINARY]);
    fs::write(root.join(PLAIN), "one\nthird\n").unwrap();
    fs::write(root.join(SHARED), "one\nstaged\nextra\nlocal\n").unwrap();
    fs::write(root.join(BINARY), b"\0local edit").unwrap();
}

fn cached_service() -> GitService {
    GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        ..Default::default()
    })
    .unwrap()
}

#[derive(Debug, PartialEq, Eq)]
struct Views {
    status: Arc<Status>,
    index: Arc<DiffSummary>,
    working: Arc<DiffSummary>,
    head: Arc<DiffSummary>,
}

impl Views {
    fn assert_cached(&self, previous: &Self) {
        assert!(Arc::ptr_eq(&self.status, &previous.status));
        assert!(Arc::ptr_eq(&self.index, &previous.index));
        assert!(Arc::ptr_eq(&self.working, &previous.working));
        assert!(Arc::ptr_eq(&self.head, &previous.head));
    }

    fn assert_shared_binary(&self, binary: bool) {
        for view in [&self.index, &self.working, &self.head] {
            let entry = view
                .files
                .iter()
                .find(|e| e.path == Path::new(SHARED))
                .unwrap();
            assert_eq!(entry.is_binary(), binary, "{entry:?}");
        }
    }
}

async fn check(repo: &Repo, service: &GitService, root: &Path) -> Views {
    let before = oracle::contents(root);
    let expected = oracle::views(root);
    drivers::assert_silent(repo);
    let (status, index, working, head) = tokio::join!(
        service.status(root),
        service.diff_summary(root, DiffTarget::Index),
        service.diff_summary(root, DiffTarget::WorkingTree),
        service.diff_summary(root, DiffTarget::Head),
    );
    drivers::assert_silent(repo);
    assert_eq!(
        oracle::contents(root),
        before,
        "index or files changed in {root:?}"
    );
    let actual = Views {
        status: status.unwrap(),
        index: index.unwrap(),
        working: working.unwrap(),
        head: head.unwrap(),
    };
    assert_eq!(actual, expected, "native Git views in {root:?}");
    actual
}

#[tokio::test]
async fn repository_external_named_command_and_textconv_stay_idle_for_all_views() {
    let repo = repository();
    let root = &repo.path;
    edit(&repo, root);
    drivers::positive(&repo, root, PLAIN, External);
    drivers::positive(&repo, root, SHARED, Command);
    drivers::positive(&repo, root, BINARY, Textconv(Change::Added));

    let service = GitService::new(GitServiceOptions {
        git_program: drivers::recording_git(&repo),
        cache_ttl: Duration::from_secs(300),
        ..Default::default()
    })
    .unwrap();
    let cold = check(&repo, &service, root).await;
    drivers::assert_flags(&repo);
    cold.assert_shared_binary(false);
    for view in [&cold.index, &cold.working, &cold.head] {
        assert_eq!(view.files.len(), 3);
        assert_eq!(view.binary_files, 1);
    }
    check(&repo, &service, root).await.assert_cached(&cold);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attributes_and_invalidation_are_local_to_each_worktree() {
    let repo = repository();
    let main = &repo.path;
    let linked = repo.destination("linked tree");
    repo.git([
        "worktree",
        "add",
        "-b",
        "linked",
        linked.to_str().unwrap(),
        "HEAD",
    ]);
    fs::write(linked.join(ATTRS), PREVIEW_RULES).unwrap();
    edit(&repo, main);
    edit(&repo, &linked);
    drivers::positive(&repo, main, SHARED, Command);
    drivers::positive(&repo, &linked, SHARED, Textconv(Change::Modified));

    let service = cached_service();
    let check_both = || async {
        tokio::join!(
            check(&repo, &service, main),
            check(&repo, &service, &linked)
        )
    };
    let (original, preview) = check_both().await;
    original.assert_shared_binary(false);
    preview.assert_shared_binary(true);

    // Only the linked attributes change. Both copies of the payload stay identical.
    fs::write(linked.join(ATTRS), RULES).unwrap();
    drivers::positive(&repo, &linked, SHARED, Command);
    service.invalidate(&linked).await.unwrap();
    let (cached, restored) = check_both().await;
    cached.assert_cached(&original);
    restored.assert_shared_binary(false);
    assert_ne!(restored.status, preview.status);

    // Now change the main index and verify isolation in the opposite direction.
    repo.git(["add", "--", SHARED]);
    service.invalidate(main).await.unwrap();
    let (restaged, neighbor) = check_both().await;
    neighbor.assert_cached(&restored);
    assert_ne!(restaged.index, original.index);
    assert_ne!(restaged.working, original.working);
    assert_eq!(restaged.head, original.head);
}

#[tokio::test]
async fn missing_attributes_fall_back_to_index_then_repository_after_invalidation() {
    let repo = repository();
    let root = &repo.path;
    edit(&repo, root);
    repo.write(ATTRS, PREVIEW_RULES);
    repo.git(["add", "--", ATTRS]);
    repo.write(ATTRS, RULES);

    let service = cached_service();
    oracle::assert_drivers(root, "inspect", "preview");
    drivers::positive(&repo, root, SHARED, Command);
    check(&repo, &service, root)
        .await
        .assert_shared_binary(false);

    // An empty attributes file masks the index. A missing one falls back to it.
    repo.write(ATTRS, "");
    let empty = oracle::contents(root);
    oracle::assert_drivers(root, "unspecified", "preview");
    drivers::positive(&repo, root, SHARED, External);
    service.invalidate(root).await.unwrap();
    check(&repo, &service, root)
        .await
        .assert_shared_binary(false);

    fs::remove_file(root.join(ATTRS)).unwrap();
    assert_ne!(oracle::contents(root), empty);
    oracle::assert_drivers(root, "preview", "preview");
    drivers::positive(&repo, root, SHARED, Textconv(Change::Modified));
    service.invalidate(root).await.unwrap();
    check(&repo, &service, root)
        .await
        .assert_shared_binary(true);

    repo.git(["add", "-u", "--", ATTRS]);
    oracle::assert_drivers(root, "unspecified", "unspecified");
    drivers::positive(&repo, root, SHARED, External);
    service.invalidate(root).await.unwrap();
    check(&repo, &service, root)
        .await
        .assert_shared_binary(false);
}

#[tokio::test]
async fn textconv_stays_disabled_for_unstaged_and_staged_deletions() {
    let repo = repository();
    let root = &repo.path;
    repo.write(ATTRS, PREVIEW_RULES);
    repo.write(SHARED, "staged edit\n");
    repo.git(["add", "--", ATTRS, SHARED]);
    fs::remove_file(root.join(SHARED)).unwrap();

    let service = cached_service();
    drivers::positive(&repo, root, SHARED, Textconv(Change::Deleted));
    check(&repo, &service, root)
        .await
        .assert_shared_binary(true);

    repo.git(["add", "-u", "--", SHARED]);
    drivers::positive(&repo, root, SHARED, Textconv(Change::Deleted));
    service.invalidate(root).await.unwrap();
    let staged = check(&repo, &service, root).await;
    assert!(staged.working.files.is_empty());
    assert_eq!(staged.index.binary_files, 1);
    assert_eq!(staged.index, staged.head);
}
