//! RP-8P: a path can outlive both its linked worktree and its repository.
#[path = "path_reuse/oracle.rs"]
mod oracle;

use oracle::{Report, check, missing, native, read};
use paseo_git::{GitService, GitServiceOptions, WorktreeCheckout};
use std::{fs, path::Path, time::Duration};
use tokio::time::{Instant, timeout};

const COMMAND_LIMIT: Duration = Duration::from_secs(10);

// All working directories are siblings under one disposable HOME. Use an
// async command here so both the per-command and whole-matrix deadlines apply.
async fn run(cwd: &Path, args: &[&str]) -> std::process::Output {
    let mut cmd = tokio::process::Command::new(GitServiceOptions::default().git_program);
    cmd.current_dir(cwd)
        .env_clear()
        .env("HOME", cwd.parent().unwrap())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .args([
            "--no-pager",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=Path Reuse",
            "-c",
            "user.email=reuse@example.invalid",
        ])
        .args(args)
        .kill_on_drop(true);
    timeout(COMMAND_LIMIT, cmd.output())
        .await
        .unwrap_or_else(|_| panic!("git timeout: {cwd:?} {args:?}"))
        .unwrap()
}

async fn git(cwd: &Path, args: &[&str]) -> String {
    let out = run(cwd, args).await;
    assert!(
        out.status.success(),
        "{cwd:?} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

async fn commit(path: &Path, content: &str) {
    fs::write(path.join("base.txt"), format!("{content}\n")).unwrap();
    git(path, &["add", "--all"]).await;
    git(path, &["commit", "-m", content]).await;
}

async fn init(path: &Path, branch: &str) {
    fs::create_dir(path).unwrap();
    git(path, &["init", "-b", branch]).await;
    commit(path, branch).await;
}

// An AM file and an untracked file; the index must not contain the edits.
async fn mark(path: &Path, branch: &str, lines: usize) {
    let name = format!("z-{branch}.txt");
    let staged = format!("{branch}\n").repeat(lines);
    fs::write(path.join(&name), &staged).unwrap();
    git(path, &["add", "--", &name]).await;
    fs::write(path.join(name), staged + &"extra\n".repeat(lines + 1)).unwrap();
    fs::write(path.join(format!("loose-{branch}")), "untracked").unwrap();
}

async fn exercise(home: &Path, count: usize, limit: Duration) {
    let service = GitService::new(GitServiceOptions {
        cache_ttl: limit * 2,
        error_ttl: limit * 2,
        max_cache_entries: 8192,
        command_timeout: COMMAND_LIMIT,
        ..GitServiceOptions::default()
    })
    .unwrap();
    let main = home.join("main");
    let side = home.join("side");
    init(&main, "main").await;
    let slots: Vec<_> = (0..count).map(|i| home.join(format!("slot {i}"))).collect();
    for (i, path) in slots.iter().enumerate() {
        git(
            &main,
            &[
                "worktree",
                "add",
                "-b",
                &format!("old-{i}"),
                path.to_str().unwrap(),
            ],
        )
        .await;
    }
    git(
        &main,
        &["worktree", "add", "-b", "side", side.to_str().unwrap()],
    )
    .await;
    mark(&side, "side", 1).await;
    commit(&main, "new base").await;

    let mut original = Report::new("A:original");
    let mut rebuilt = Report::new("B:rebuilt");
    let mut unnotified = Report::new("C:before-notify (observation only)");
    let mut independent = Report::new("C:after-notify");
    let mut control = Report::new("side");
    let baseline = native(&side, "side", 1, &main).await;
    check(&service, &side, &baseline, &[], &mut control).await;

    // All slots exist together. Prime each one immediately before archive:
    // a previous service write may have invalidated every registered root.
    for (i, path) in slots.iter().enumerate() {
        let a = native(path, &format!("old-{i}"), 0, &main).await;
        check(&service, path, &a, &[("side", &baseline)], &mut original).await;
        service.archive_worktree(&main, path).await.unwrap();
        missing(&main, path, &service).await;

        let branch = format!("new-{i}");
        service
            .create_worktree(
                &main,
                path,
                WorktreeCheckout::NewBranch {
                    name: branch.clone(),
                    start_point: Some("main".into()),
                },
            )
            .await
            .unwrap();
        // No service reads or explicit invalidation between add and this edit.
        mark(path, &branch, 2).await;
        let b = native(path, &branch, 2, &main).await;
        assert_ne!(a["head"], b["head"]);
        check(
            &service,
            path,
            &b,
            &[("A", &a), ("side", &baseline)],
            &mut rebuilt,
        )
        .await;
        let side_now = native(&side, "side", 1, &main).await;
        assert_eq!(side_now, baseline, "side changed after rebuild {i}");
        check(&service, &side, &side_now, &[("B", &b)], &mut control).await;

        // No service write here: keep B's dirty cache live across the entire
        // external replacement. Never force a removal or reuse a dirty tree.
        commit(path, "retire").await;
        assert!(
            git(path, &["status", "--porcelain=v1", "-z"])
                .await
                .is_empty()
        );
        git(&main, &["worktree", "remove", "--", path.to_str().unwrap()]).await;
        assert!(!path.try_exists().unwrap());
        let branch = format!("independent-{i}");
        init(path, &branch).await;
        mark(path, &branch, 3).await;
        let c = native(path, &branch, 3, path).await;
        assert_ne!(a["head"], c["head"]);
        assert_ne!(b["head"], c["head"]);
        let history = [("A", &a), ("B", &b), ("side", &baseline)];
        unnotified.compare(path, &c, &read(&service, path).await.unwrap(), &history);
        service.invalidate(path).await.unwrap();
        check(&service, path, &c, &history, &mut independent).await;
        let side_now = native(&side, "side", 1, &main).await;
        assert_eq!(side_now, baseline, "side changed after replacement {i}");
        // Unlike archive/add, this notification concerns only the reused path.
        let before = service.metrics();
        check(&service, &side, &side_now, &[("C", &c)], &mut control).await;
        let after = service.metrics();
        assert_eq!(
            after.read_loads, before.read_loads,
            "side evicted by {path:?}"
        );
        assert_eq!(
            after.path_resolutions, before.path_resolutions,
            "side resolution evicted by {path:?}"
        );
    }
    for report in [original, rebuilt, unnotified, independent, control] {
        println!("{report:?}");
    }
    let metrics = service.metrics();
    println!("slots={count} missing={count} {metrics:?}");
    assert_eq!(metrics.active_commands, 0);
    assert_eq!(metrics.peak_commands, 1);
}

async fn matrix(count: usize, seconds: u64) {
    let temp = tempfile::Builder::new()
        .prefix("paseo-path-reuse-")
        .tempdir()
        .unwrap();
    let home = temp.path().canonicalize().unwrap();
    let limit = Duration::from_secs(seconds);
    let start = Instant::now();
    let result = timeout(limit, exercise(&home, count, limit)).await;
    temp.close().unwrap();
    assert!(!home.try_exists().unwrap());
    println!("elapsed={:?} temp_removed=true", start.elapsed());
    result.expect("path reuse matrix deadline exceeded");
}

#[tokio::test]
async fn path_reuse_small() {
    matrix(4, 60).await;
}

#[tokio::test]
#[ignore = "manual RP-8P: serial replacement of 100 linked worktrees"]
async fn path_reuse_hundred() {
    matrix(100, 300).await;
}
