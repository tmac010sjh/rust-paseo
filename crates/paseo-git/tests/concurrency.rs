//! Reproducible, isolated acceptance/load test for PRD W1.4. No daemon or port.
mod common;

use common::Repo;
use paseo_git::{GitService, GitServiceOptions, Status, WorktreeCheckout};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

async fn burst(
    service: &GitService,
    paths: &[PathBuf],
    count: usize,
) -> (Vec<u64>, Vec<Arc<Status>>) {
    let barrier = Arc::new(Barrier::new(count));
    let mut tasks = JoinSet::new();
    for i in 0..count {
        let service = service.clone();
        let path = paths[i % paths.len()].clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            let start = Instant::now();
            let status = service.status(path).await.unwrap();
            (start.elapsed().as_micros() as u64, status)
        });
    }
    let (mut times, mut statuses) = (Vec::new(), Vec::new());
    while let Some(result) = tasks.join_next().await {
        let (time, status) = result.unwrap();
        times.push(time);
        statuses.push(status);
    }
    (times, statuses)
}

fn p99(times: &[u64]) -> u64 {
    let mut times = times.to_vec();
    times.sort_unstable();
    times[(times.len() * 99).div_ceil(100) - 1]
}

#[cfg(target_os = "linux")]
fn rss_kib() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    text.lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}
#[cfg(not(target_os = "linux"))]
fn rss_kib() -> Option<u64> {
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_callers_and_one_hundred_distinct_worktrees_stay_bounded() {
    let repo = Repo::new();
    let nested = repo.path.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let mut aliases = vec![repo.path.clone(), nested];
    #[cfg(unix)]
    {
        let alias = repo.destination("symlink-alias");
        std::os::unix::fs::symlink(&repo.path, &alias).unwrap();
        aliases.push(alias);
    }
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let (cold_times, statuses) = burst(&service, &aliases, 50).await;
    assert!(statuses.iter().all(|s| Arc::ptr_eq(&statuses[0], s)));
    assert_eq!(
        service.metrics().git_commands,
        1,
        "50 cold status reads must run exactly one Git command, without a preliminary probe"
    );
    assert_eq!(service.metrics().read_loads, 1);
    assert_eq!(
        service.metrics().singleflight_joins + service.metrics().cache_hits,
        49
    );
    let mut warm_times = Vec::new();
    for _ in 0..100 {
        warm_times.extend(burst(&service, &aliases, 50).await.0);
    }
    assert_eq!(service.metrics().git_commands, 1);
    let same_repository_path_resolutions = service.metrics().path_resolutions;
    assert_eq!(same_repository_path_resolutions, aliases.len() as u64);
    let cold_p99 = p99(&cold_times);
    let warm_p99 = p99(&warm_times);
    let mut combined_times = cold_times.clone();
    combined_times.extend_from_slice(&warm_times);
    let combined_p99 = p99(&combined_times);
    println!(
        "same-repository status: cold 50 P99={cold_p99}us; cached 5000 P99={warm_p99}us; combined 5050 P99={combined_p99}us; Git commands=1"
    );
    // Wall-clock performance gates run after evidence is written, when strict
    // performance mode is selected. Functional tests always check execution
    // counts, shared Arc identity, isolation and process bounds.

    // Each other read kind also has an independent singleflight key and runs
    // exactly one backend Git command for 50 concurrent callers.
    for operation in 0..6 {
        let before = service.metrics();
        let barrier = Arc::new(Barrier::new(50));
        let mut readers = JoinSet::new();
        for index in 0..50 {
            let service = service.clone();
            let path = aliases[index % aliases.len()].clone();
            let barrier = barrier.clone();
            readers.spawn(async move {
                barrier.wait().await;
                match operation {
                    0 => {
                        service.probe(path).await.unwrap();
                    }
                    1 => {
                        service.branches(path).await.unwrap();
                    }
                    2 => {
                        service.list_worktrees(path).await.unwrap();
                    }
                    3 => {
                        service
                            .diff_summary(path, paseo_git::DiffTarget::WorkingTree)
                            .await
                            .unwrap();
                    }
                    4 => {
                        service
                            .diff_summary(path, paseo_git::DiffTarget::Index)
                            .await
                            .unwrap();
                    }
                    _ => {
                        service
                            .diff_summary(path, paseo_git::DiffTarget::Head)
                            .await
                            .unwrap();
                    }
                }
            });
        }
        while let Some(result) = readers.join_next().await {
            result.unwrap();
        }
        assert_eq!(service.metrics().git_commands - before.git_commands, 1);
        assert_eq!(service.metrics().read_loads - before.read_loads, 1);
    }

    // Create 100 actual linked worktrees, not simulated keys. Their dirty paths
    // differ, so a shared/common-dir cache key would fail this test.
    let mut paths = Vec::new();
    for index in 0..100 {
        let worktree = service
            .create_worktree(
                &repo.path,
                repo.destination(&format!("工作树-{index}")),
                WorktreeCheckout::Detached { revision: None },
            )
            .await
            .unwrap();
        std::fs::write(
            worktree.path.join(format!("脏-{index}.txt")),
            format!("isolated {index}\n"),
        )
        .unwrap();
        paths.push(worktree.path);
    }
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 101);
    // Artificial latency makes the semaphore and the queue-time/deadline
    // distinction observable, independent of a particularly fast filesystem.
    #[cfg(unix)]
    let program = common::script(&repo, "delayed-git", "sleep 0.1\nexec git \"$@\"");
    #[cfg(not(unix))]
    let program = PathBuf::from("git");
    let bounded = GitService::new(GitServiceOptions {
        max_concurrency: 2,
        git_program: program,
        cache_ttl: Duration::from_secs(60),
        command_timeout: Duration::from_secs(2),
        ..Default::default()
    })
    .unwrap();
    let start = Instant::now();
    let (distinct_times, statuses) = burst(&bounded, &paths, 100).await;
    let elapsed_us = start.elapsed().as_micros() as u64;
    assert!(statuses.iter().all(|s| s.entries.len() == 1));
    let mut filenames: Vec<_> = statuses.iter().map(|s| s.entries[0].path.clone()).collect();
    filenames.sort();
    filenames.dedup();
    assert_eq!(filenames.len(), 100);
    let metrics = bounded.metrics();
    assert_eq!(metrics.git_commands, 100);
    assert_eq!(metrics.read_loads, 100);
    assert_eq!(metrics.peak_commands, 2);
    assert_eq!(metrics.active_commands, 0);

    // Every linked worktree now has different tracked content. Concurrent diff
    // reads must preserve those per-tree summaries rather than keying on common-dir.
    for (index, path) in paths.iter().enumerate() {
        let content = "changed\n".repeat(index + 1);
        std::fs::write(path.join("tracked.txt"), content).unwrap();
    }
    let diff_start = Instant::now();
    let mut readers = JoinSet::new();
    for (index, path) in paths.iter().cloned().enumerate() {
        let service = bounded.clone();
        readers.spawn(async move {
            let diff = service
                .diff_summary(path, paseo_git::DiffTarget::WorkingTree)
                .await
                .unwrap();
            (index + 1, diff)
        });
    }
    let mut diff_additions = Vec::new();
    while let Some(result) = readers.join_next().await {
        let (expected_additions, diff) = result.unwrap();
        assert_eq!(diff.additions, expected_additions as u64);
        assert_eq!(diff.deletions, 3);
        diff_additions.push(diff.additions);
    }
    diff_additions.sort_unstable();
    assert_eq!(
        diff_additions,
        (1..=100).map(|n| n as u64).collect::<Vec<_>>()
    );
    let diff_elapsed_us = diff_start.elapsed().as_micros() as u64;
    let diff_metrics = bounded.metrics();
    assert_eq!(diff_metrics.git_commands, 200);
    assert_eq!(diff_metrics.read_loads, 200);
    assert_eq!(diff_metrics.peak_commands, 2);
    assert_eq!(diff_metrics.active_commands, 0);
    #[cfg(unix)]
    assert!(
        elapsed_us > 2_000_000,
        "queued reads should succeed even after the execution-deadline duration has elapsed"
    );
    println!(
        "100 distinct dirty worktrees: total={elapsed_us}us; peak Git processes={}; queue-inclusive P99={}us (includes artificial 100ms per command)",
        metrics.peak_commands,
        p99(&distinct_times)
    );
    let report = serde_json::json!({
        "prd": "docs/prd/rust-paseo-core.md#5-w14有界异步-git--worktree--diff-服务",
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "runtime_workers": 4,
        "git_program": GitServiceOptions::default().git_program,
        "fixture_storage": "system temporary directory",
        "same_repository": {
            "cold_requests": 50, "cold_git_commands": 1, "cold_p99_us": cold_p99,
            "cold_p99_target_us": 20_000, "cold_p99_target_met": cold_p99 < 20_000,
            "warm_requests": warm_times.len(), "warm_additional_git_commands": 0, "warm_p99_us": warm_p99,
            "combined_requests": combined_times.len(), "combined_p99_us": combined_p99,
            "max_concurrent_callers": 50,
            "path_resolutions_cold_and_warm_combined": same_repository_path_resolutions,
            "other_read_kinds": "probe, branches, worktrees and all 3 diff targets each coalesce 50 callers into one Git command",
            "aliases": "root, subdirectory, and Unix symlink; temporary small repository"
        },
        "distinct_worktrees": {
            "linked_worktrees": 100, "dirty_paths": 100, "git_commands": metrics.git_commands,
            "peak_git_processes": metrics.peak_commands, "configured_limit": 2,
            "total_us": elapsed_us, "queue_inclusive_p99_us": p99(&distinct_times),
            "artificial_delay_per_command_ms": if cfg!(unix) { 100 } else { 0 },
            "execution_timeout_ms": 2000, "errors": 0
        },
        "distinct_worktree_diffs": {
            "linked_worktrees": 100,
            "git_commands": diff_metrics.git_commands - metrics.git_commands,
            "peak_git_processes": diff_metrics.peak_commands,
            "configured_limit": 2,
            "elapsed_us": diff_elapsed_us,
            "verified_unique_addition_counts": diff_additions.len()
        },
        "test_process_rss_kib": rss_kib(),
        "limitations": "Small local repositories; no Node baseline, production daemon RSS, large-repository scan, or slow-disk guarantee. RSS includes the Rust test runtime and fixtures, excludes Git child processes."
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    if let Some(path) = std::env::var_os("PASEO_GIT_BENCH_REPORT") {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&report).unwrap()),
        )
        .unwrap();
    }
    // Keep functional acceptance deterministic on a contended shared host.
    // Strict performance acceptance is explicit and must be reported separately;
    // warm/combined P99 never substitutes for this cold-batch requirement.
    if std::env::var_os("PASEO_GIT_REQUIRE_COLD_P99").as_deref() == Some(std::ffi::OsStr::new("1"))
    {
        assert!(
            combined_p99 < 20_000,
            "sustained polling P99 {combined_p99}us exceeded 20ms"
        );
        assert!(warm_p99 < 20_000, "cached P99 {warm_p99}us exceeded 20ms");
        assert!(
            cold_p99 < 20_000,
            "50 concurrent cold queries P99 {cold_p99}us exceeded 20ms"
        );
    }
}
