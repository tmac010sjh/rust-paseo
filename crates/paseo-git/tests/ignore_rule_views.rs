//! RP-17O: ignore precedence and explicit invalidation across linked trees.
mod common;
#[path = "ignore_rule_views/fixture.rs"]
mod fixture;
#[path = "ignore_rule_views/oracle.rs"]
mod oracle;

use common::git_at_unchecked;
use fixture::{Fixture, TRACKED};
use paseo_git::{DiffTarget, GitError, GitServiceOptions};
use std::{fs, io::Write, time::Duration};

const ROOT: &str = "keep.log";
const NESTED: &str = "nested/keep.log";
const OTHER: &str = "nested/草稿 一\t二\n三.log";
const NOTES: &str = "notes.txt";
const ALL: &[&str] = &[ROOT, NESTED, OTHER, NOTES];
const EXCLUDES: &str = "*.log\n!notes.txt\n";
const INFO: &str = "!keep.log\nnotes.txt\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_excludes_change_visibility_in_both_trees_without_changing_diffs() {
    let fixture = Fixture::new(Default::default());
    fixture.populate(ALL);
    let baseline = fixture.refresh_both("no rules", ALL).await;
    baseline[0].assert_xy(TRACKED, "MM");
    baseline[1].assert_xy(TRACKED, ".M");
    assert_eq!(
        (
            baseline[0].working.additions,
            baseline[0].index.additions,
            baseline[0].head.additions
        ),
        (2, 1, 3)
    );

    // Each step changes at least one path in each tree. The tracked log
    // continues to appear even when every untracked log is hidden.
    for (step, file, rules, visible) in [
        (
            "add core.excludesFile",
            &fixture.excludes,
            Some(EXCLUDES),
            &[NOTES][..],
        ),
        (
            "override from info/exclude",
            &fixture.info,
            Some(INFO),
            &[ROOT, NESTED],
        ),
        (
            "rewrite info/exclude",
            &fixture.info,
            Some("!*.log\n/nested/keep.log\n"),
            &[ROOT, OTHER, NOTES],
        ),
        (
            "rewrite core.excludesFile",
            &fixture.excludes,
            Some("*.log\n*.txt\n"),
            &[ROOT, OTHER],
        ),
        ("remove info/exclude", &fixture.info, None, &[]),
        ("remove core.excludesFile", &fixture.excludes, None, ALL),
    ] {
        match rules {
            Some(text) => fs::write(file, text).unwrap(),
            None => fs::remove_file(file).unwrap(),
        }
        let views = fixture.refresh_both(step, visible).await;
        for (actual, before) in views.iter().zip(&baseline) {
            assert_eq!(actual.working, before.working, "{step}");
            assert_eq!(actual.index, before.index, "{step}");
            assert_eq!(actual.head, before.head, "{step}");
        }
    }
}

#[tokio::test]
async fn private_root_and_nested_rules_override_each_other_only_in_the_edited_tree() {
    let fixture = Fixture::new(Default::default());
    fixture.populate(ALL);
    fs::write(&fixture.excludes, EXCLUDES).unwrap();
    fs::write(&fixture.info, INFO).unwrap();
    let [initial, sibling] = fixture.refresh_both("shared rules", &[ROOT, NESTED]).await;
    let root = fixture.left.join(".gitignore");
    let nested = fixture.left.join("nested/.gitignore");

    fs::write(&root, "*.log\n!notes.txt\n").unwrap();
    let edited = fixture
        .refresh_left("root overrides info", &[NOTES], &sibling)
        .await;
    edited.assert_xy(".gitignore", ".M");
    edited.assert_xy(TRACKED, "MM");
    assert_eq!(edited.index, initial.index);

    fixture.stage_left(".gitignore");
    let staged = fixture.refresh_left("stage root", &[NOTES], &sibling).await;
    staged.assert_xy(".gitignore", "M.");
    assert_eq!(staged.working, initial.working);
    assert_eq!(staged.head, edited.head);

    fs::write(&nested, "!keep.log\n").unwrap();
    let negated = fixture
        .refresh_left("nested exception", &[NESTED, NOTES], &sibling)
        .await;
    negated.assert_xy("nested/.gitignore", ".M");

    fs::write(&nested, "!*.log\nkeep.log\n").unwrap();
    fixture
        .refresh_left("last nested match wins", &[OTHER, NOTES], &sibling)
        .await;

    fs::write(&root, "!*.log\n/notes.txt\n").unwrap();
    let rewritten = fixture
        .refresh_left("rewrite staged root", &[ROOT, OTHER], &sibling)
        .await;
    rewritten.assert_xy(".gitignore", "MM");
    assert_eq!(rewritten.index, staged.index);

    fs::remove_file(nested).unwrap();
    let inherited = fixture
        .refresh_left("remove nested", &[ROOT, NESTED, OTHER], &sibling)
        .await;
    inherited.assert_xy("nested/.gitignore", ".D");

    fs::remove_file(root).unwrap();
    let restored = fixture
        .refresh_left("fall back to info", &[ROOT, NESTED], &sibling)
        .await;
    restored.assert_xy(".gitignore", "MD");
    assert_eq!(restored.index, staged.index);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_add_respects_an_existing_lock_and_refreshes_the_actual_index() {
    let fixture = Fixture::new(Default::default());
    fixture.populate(&[ROOT]);
    let [_, sibling] = fixture.refresh_both("before private edit", &[ROOT]).await;
    let left = &fixture.left;
    let home = left.parent().unwrap();
    let repo = fixture.service.probe(left).await.unwrap();
    assert!(repo.is_linked_worktree);
    assert_eq!(
        repo.git_dir.parent().unwrap(),
        repo.common_dir.join("worktrees")
    );

    let rules = left.join(".gitignore");
    fs::write(&rules, "*.log\n").unwrap();
    let pending = fixture.refresh_left("unstaged rule", &[], &sibling).await;
    let index = repo.git_dir.join("index");
    let original = fs::read(&index).unwrap();
    // Only the holder may remove this lock, including on panic.
    let mut lock = tempfile::Builder::new()
        .prefix("index.lock")
        .rand_bytes(0)
        .tempfile_in(&repo.git_dir)
        .unwrap();
    lock.write_all(b"held").unwrap();
    let blocked = git_at_unchecked(left, home, ["add", "--", ".gitignore"]);
    assert_eq!(blocked.status.code(), Some(128));
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("index.lock"));
    let unchanged = fixture
        .refresh_left("add blocked by lock", &[], &sibling)
        .await;
    assert_eq!(unchanged, pending);
    assert_eq!(fs::read(index).unwrap(), original);
    assert_eq!(fs::read(lock.path()).unwrap(), b"held");
    lock.close().unwrap();

    // Git can stage the rule even though it rejects the ignored path.
    let rejected = git_at_unchecked(left, home, ["add", "--", ".gitignore", ROOT]);
    assert_eq!(rejected.status.code(), Some(1));
    let reason = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        reason.contains("ignored") && reason.contains(ROOT),
        "{reason}"
    );
    let lock_path = repo.git_dir.join("index.lock");
    assert!(!lock_path.try_exists().unwrap());
    let partial = fixture
        .refresh_left("ignored path rejected", &[], &sibling)
        .await;
    match oracle::rule_after_rejection(left, ROOT).as_str() {
        "" => assert_eq!(partial, pending),
        "*.log\n" => partial.assert_xy(".gitignore", "M."),
        unexpected => panic!("unexpected staged rule: {unexpected:?}"),
    }

    fs::write(rules, "*.log\n!keep.log\n").unwrap();
    fixture.stage_left(".gitignore");
    assert!(!lock_path.try_exists().unwrap());
    let retry = fixture.refresh_left("retry add", &[ROOT], &sibling).await;
    retry.assert_xy(".gitignore", "M.");
}

#[tokio::test]
async fn unignoring_too_many_paths_drains_failed_reads_and_releases_the_fixture() {
    let fixture = Fixture::new(GitServiceOptions {
        max_concurrency: 1,
        max_output_bytes: 512,
        error_ttl: Duration::from_secs(300),
        ..Default::default()
    });
    let home = fixture.left.parent().unwrap().to_owned();
    let rules = fixture.left.join(".gitignore");
    fs::write(&rules, "*.tmp\n").unwrap();
    for i in 0..64 {
        fs::write(fixture.left.join(format!("new file {i}.tmp")), "").unwrap();
    }
    let [before, sibling] = fixture.refresh_both("hidden paths", &[]).await;
    fs::remove_file(&rules).unwrap();
    let error = fixture
        .after_left_change("expose paths", &sibling)
        .await
        .unwrap_err();
    assert_eq!(
        error,
        GitError::OutputLimit {
            operation: "status"
        }
    );
    let before_diffs = fixture.service.metrics().git_commands;
    for target in [DiffTarget::WorkingTree, DiffTarget::Index, DiffTarget::Head] {
        let diff = fixture
            .service
            .diff_summary(&fixture.left, target)
            .await
            .unwrap();
        assert_eq!(*diff, oracle::diff(&fixture.left, target));
    }
    assert_eq!(fixture.service.metrics().git_commands, before_diffs);
    fs::write(rules, "*.tmp\n").unwrap();
    assert_eq!(fixture.refresh_left("retry", &[], &sibling).await, before);
    drop(fixture);
    assert!(!home.try_exists().unwrap());
}
