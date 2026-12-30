use super::*;
use paseo_git::{GitService, GitServiceOptions};
use std::{os::unix::fs::PermissionsExt, path::Path};
use tokio::{process::Command, time::timeout};

async fn git(cwd: &Path, args: &[&str]) {
    let output = Command::new("/usr/bin/git")
        .current_dir(cwd)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args(args)
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
}
async fn until(mut predicate: impl FnMut() -> bool) {
    timeout(Duration::from_secs(10), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn service(program: Option<std::path::PathBuf>) -> GitService {
    tokio::task::spawn_blocking(move || {
        GitService::new(GitServiceOptions {
            git_program: program.unwrap_or_else(|| "/usr/bin/git".into()),
            ..Default::default()
        })
        .unwrap()
    })
    .await
    .unwrap()
}
async fn setup() -> (tempfile::TempDir, JsonRegistry, std::path::PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let repo = home.path().join("repo");
    tokio::fs::create_dir(&repo).await.unwrap();
    git(&repo, &["init", "-q", "-b", "main"]).await;
    let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    registry.upsert(json!({"workspaceId":"a","cwd":repo,"kind":"local_checkout","branch":"old","archivedAt":null})).await.unwrap();
    (home, registry, repo)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_demand_alias_sharing_archive_and_reentry_retire_facts_and_reads() {
    let (_home, registry, repo) = setup().await;
    let sub = repo.join("sub");
    tokio::fs::create_dir(&sub).await.unwrap();
    registry
        .upsert(
            json!({"workspaceId":"b","cwd":sub,"kind":"worktree","branch":"old","archivedAt":null}),
        )
        .await
        .unwrap();
    let execution = GitExecution::new(service(None).await);
    let pipeline = CheckoutPipeline::new(execution.clone(), registry.clone());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        execution.service().metrics().git_commands,
        0,
        "idle pipeline cannot read Git"
    );
    let first = pipeline.observe();
    let second = pipeline.observe();
    until(|| {
        pipeline.latest(repo.to_str().unwrap()).is_some()
            && pipeline.latest(sub.to_str().unwrap()).is_some()
    })
    .await;
    assert_eq!(pipeline.0.state.lock().unwrap().roots.len(), 1);
    let old_fence = pipeline
        .0
        .state
        .lock()
        .unwrap()
        .roots
        .values()
        .next()
        .unwrap()
        .payload
        .as_ref()
        .unwrap()
        .fence
        .clone();
    let old_id = pipeline
        .0
        .state
        .lock()
        .unwrap()
        .roots
        .values()
        .next()
        .unwrap()
        .id;
    drop(first);
    assert!(old_fence.is_current(), "peer still owns demand");
    until(|| {
        registry.get("a").unwrap()["branch"] == "main"
            && registry.get("b").unwrap()["branch"] == "main"
    })
    .await;
    registry.remove("a").await.unwrap();
    until(|| {
        !pipeline
            .0
            .state
            .lock()
            .unwrap()
            .targets
            .contains_key(repo.to_str().unwrap())
    })
    .await;
    assert_eq!(
        pipeline.0.state.lock().unwrap().roots.len(),
        1,
        "remaining alias keeps root"
    );
    registry
        .update("b", |r| {
            r["archivedAt"] = json!("archived");
            Ok(())
        })
        .await
        .unwrap();
    until(|| pipeline.0.state.lock().unwrap().roots.is_empty()).await;
    assert!(!old_fence.is_current());
    // Archiving the last alias must interrupt a sleeping poll even when
    // another observer is keeping the pipeline alive.
    timeout(
        Duration::from_secs(2),
        until(|| pipeline.0.jobs.available_permits() == TARGET_LIMIT),
    )
    .await
    .unwrap();
    drop(second);
    let commands = execution.service().metrics().git_commands;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(execution.service().metrics().git_commands, commands);
    registry
        .update("b", |r| {
            r["archivedAt"] = Value::Null;
            Ok(())
        })
        .await
        .unwrap();
    let _third = pipeline.observe();
    until(|| pipeline.latest(sub.to_str().unwrap()).is_some()).await;
    assert_ne!(
        pipeline
            .0
            .state
            .lock()
            .unwrap()
            .roots
            .values()
            .next()
            .unwrap()
            .id,
        old_id
    );
    pipeline.shutdown();
    assert!(pipeline.latest(sub.to_str().unwrap()).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_status_backoff_stops_storm_and_invalidation_wakes_promptly() {
    let (_home, registry, repo) = setup().await;
    tokio::fs::create_dir(repo.join("nested")).await.unwrap();
    // A warm cache must not hide a regression in the polling cadence.
    let git_service = tokio::task::spawn_blocking(|| {
        GitService::new(GitServiceOptions {
            cache_ttl: Duration::ZERO,
            ..Default::default()
        })
        .unwrap()
    })
    .await
    .unwrap();
    let execution = GitExecution::new(git_service);
    let pipeline = CheckoutPipeline::new(execution.clone(), registry);
    let _demand = pipeline.observe();

    until(|| pipeline.latest(repo.to_str().unwrap()).is_some()).await;
    let baseline = execution.service().metrics().git_commands;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        execution.service().metrics().git_commands,
        baseline,
        "unchanged checkout facts must not poll Git every 500ms"
    );

    // With no cache the first fallback runs rev-parse and status. An
    // unchanged result must postpone the next pair beyond another 5s.
    until(|| execution.service().metrics().git_commands >= baseline + 2).await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(
        execution.service().metrics().git_commands,
        baseline + 2,
        "an unchanged sample must increase the polling interval"
    );

    // A nested edit outside the nonrecursive watch must still appear on
    // the next fallback even after the polling interval has grown.
    tokio::fs::write(repo.join("nested/untracked"), "external edit")
        .await
        .unwrap();
    until(|| {
        pipeline
            .latest(repo.to_str().unwrap())
            .is_some_and(|fact| fact["isDirty"] == true)
    })
    .await;

    let started = std::time::Instant::now();
    git(&repo, &["symbolic-ref", "HEAD", "refs/heads/updated"]).await;
    execution.service().invalidate(&repo).await.unwrap();
    execution.invalidate_diffs(std::slice::from_ref(&repo));
    until(|| {
        pipeline
            .latest(repo.to_str().unwrap())
            .is_some_and(|fact| fact["currentBranch"] == "updated")
    })
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "git invalidation should wake the status worker promptly"
    );
    pipeline.shutdown();
}

async fn setup_repos(count: usize) -> (tempfile::TempDir, JsonRegistry, Vec<std::path::PathBuf>) {
    let (home, registry, repo) = setup().await;
    let mut repos = vec![repo];
    for i in 1..count {
        let cwd = home.path().join(format!("repo-{i}"));
        tokio::fs::create_dir(&cwd).await.unwrap();
        git(&cwd, &["init", "-q", "-b", "main"]).await;
        registry
            .upsert(json!({"workspaceId":i.to_string(), "cwd":cwd,
                "kind":"local_checkout", "branch":"main", "archivedAt":null}))
            .await
            .unwrap();
        repos.push(cwd);
    }
    (home, registry, repos)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_status_leaves_git_capacity_for_foreground_requests() {
    let (home, registry, repos) = setup_repos(4).await;
    // Make concurrent reads overlap even for tiny repositories. All commands
    // still run the system Git and must produce real checkout facts.
    let program = home.path().join("slow-status");
    tokio::fs::write(
        &program,
        "#!/bin/sh\nfor arg do [ \"$arg\" = status ] && sleep 0.25; done\nexec /usr/bin/git \"$@\"\n",
    )
    .await
    .unwrap();
    tokio::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let git = service(Some(program)).await;
    // Warm discovery serially so it cannot contribute to the status peak.
    for repo in &repos {
        git.probe(repo).await.unwrap();
    }
    let pipeline = CheckoutPipeline::new(GitExecution::new(git.clone()), registry);
    let _demand = pipeline.observe();
    until(|| {
        repos.iter().all(|p| {
            pipeline
                .latest(p.to_str().unwrap())
                .is_some_and(|fact| fact["currentBranch"] == "main")
        })
    })
    .await;
    assert!(git.metrics().peak_commands <= 2, "{:?}", git.metrics());
    pipeline.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_workspaces_keep_git_starts_below_fifteen_per_second() {
    use std::{collections::VecDeque, time::Instant};

    let (_home, registry, repos) = setup_repos(30).await;
    let repo = &repos[0];
    initial_commit(repo).await;
    let execution = GitExecution::new(service(None).await);
    let pipeline = CheckoutPipeline::new(execution.clone(), registry);
    let _demand = pipeline.observe();
    until(|| {
        repos
            .iter()
            .all(|p| pipeline.latest(p.to_str().unwrap()).is_some())
    })
    .await;

    // Exclude discovery. Count successful process starts (both rev-parse
    // and status) in a sliding second, so a synchronized burst cannot hide
    // behind an otherwise low average over the whole backoff interval.
    let start = Instant::now();
    let baseline = execution.service().metrics().git_commands;
    let mut total = 0;
    let mut peak = 0;
    let mut recent = VecDeque::new();
    while start.elapsed() < Duration::from_secs(12) {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let count = execution.service().metrics().git_commands - baseline;
        let now = Instant::now();
        recent.extend((total..count).map(|_| now));
        total = count;
        while recent
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(1))
        {
            recent.pop_front();
        }
        peak = peak.max(recent.len());
    }
    eprintln!(
        "30 workspaces: {total} git starts in {:?}, peak {peak}/s",
        start.elapsed()
    );
    assert!(
        peak < 15,
        "background Git burst: {peak} starts in one second"
    );
    assert!(
        (30..=60).contains(&total),
        "expected one fallback sweep, got {total} starts"
    );

    let started = Instant::now();
    let request = json!({"type":"checkout.rename_branch.request", "cwd":repo,
        "requestId":"rename", "branch":"updated"});
    let response = crate::git_mutations::route(&execution, &request)
        .await
        .unwrap();
    assert_eq!(response["payload"]["success"], true, "{response}");
    until(|| {
        pipeline
            .latest(repo.to_str().unwrap())
            .is_some_and(|v| v["currentBranch"] == "updated")
    })
    .await;
    eprintln!("rename to published status: {:?}", started.elapsed());
    assert!(started.elapsed() < Duration::from_secs(2));
    pipeline.shutdown();
}

async fn initial_commit(repo: &Path) {
    git(
        repo,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "base",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_sampled_during_rename_cannot_be_the_first_checkout_fact() {
    let (home, registry, repo) = setup().await;
    initial_commit(&repo).await;
    // Hold an admitted rename while the real status command samples main. A
    // write can take several ref transactions, none of which is a publish fence.
    let program = home.path().join("git-barrier");
    let entered = home.path().join("entered");
    let sampled = home.path().join("sampled");
    let release = home.path().join("release");
    let script = format!(
        r#"#!/usr/bin/python3
import os, pathlib, subprocess, sys, time
args = sys.argv[1:]
if 'branch' in args and '-m' in args:
    pathlib.Path({entered:?}).touch()
    deadline = time.monotonic() + 8
    while not pathlib.Path({release:?}).exists() and time.monotonic() < deadline:
        time.sleep(0.01)
if 'status' in args:
    subprocess.run(['/usr/bin/git', *args], check=True)
    pathlib.Path({sampled:?}).touch()
else:
    os.execv('/usr/bin/git', ['git', *args])
"#
    );
    tokio::fs::write(&program, script).await.unwrap();
    tokio::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let execution = GitExecution::with_program(service(Some(program.clone())).await, program);
    let pipeline = CheckoutPipeline::new(execution.clone(), registry.clone());
    let mut changes = pipeline.subscribe();
    let request = json!({"type":"checkout.rename_branch.request", "cwd":repo,
        "requestId":"rename", "branch":"owned"});
    let rename =
        tokio::spawn(async move { crate::git_mutations::route(&execution, &request).await });
    until(|| entered.exists()).await;
    let _demand = pipeline.observe();
    until(|| sampled.exists()).await;
    let early = timeout(Duration::from_millis(300), changes.recv()).await;
    let before = registry.get("a").unwrap()["branch"].clone();
    tokio::fs::write(&release, "go").await.unwrap();
    let response = rename.await.unwrap().unwrap();
    assert_eq!(response["payload"]["success"], true, "{response}");
    assert!(
        early.is_err(),
        "an in-flight rename published a checkout fact"
    );
    assert_eq!(before, "old");
    // The invalidation arrives while the old sample is waiting on the
    // mutation lock. A lost wake would only recover on the 5s fallback.
    timeout(Duration::from_secs(2), changes.recv())
        .await
        .expect("rename must wake the in-flight reader before the next poll")
        .expect("checkout updates must stay subscribed");
    assert_eq!(
        pipeline.latest(repo.to_str().unwrap()).unwrap()["currentBranch"],
        "owned"
    );
    until(|| registry.get("a").unwrap()["branch"] == "owned").await;
    pipeline.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mutation_epoch_fences_captured_read_before_async_notification_and_new_fact_recovers() {
    let (home, registry, repo) = setup().await;
    let program = home.path().join("git-wrapper");
    let entered = home.path().join("entered");
    let release = home.path().join("release");
    let script = format!(
        r#"#!/usr/bin/python3
import pathlib, subprocess, sys, time
out = subprocess.run(['/usr/bin/git', *sys.argv[1:]], capture_output=True)
if 'status' in sys.argv[1:] and not pathlib.Path({entered:?}).exists():
    pathlib.Path({entered:?}).touch()
    deadline = time.monotonic() + 10
    while not pathlib.Path({release:?}).exists() and time.monotonic() < deadline:
        time.sleep(0.01)
sys.stdout.buffer.write(out.stdout)
sys.stderr.buffer.write(out.stderr)
sys.exit(out.returncode)
"#
    );
    tokio::fs::write(&program, script).await.unwrap();
    tokio::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let execution = GitExecution::new(service(Some(program)).await);
    let pipeline = CheckoutPipeline::new(execution.clone(), registry.clone());
    let _demand = pipeline.observe();
    // The wrapper has already captured main, and holds its real subprocess slot.
    timeout(Duration::from_secs(10), async {
        while tokio::fs::metadata(&entered).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let old_fact = BranchPatchFence::from_epoch(execution.fact_epoch());
    git(&repo, &["symbolic-ref", "HEAD", "refs/heads/new"]).await;
    execution.service().invalidate(&repo).await.unwrap();
    // Advance the synchronous mutation epoch without dispatching the async wake.
    execution
        .fact_epoch()
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    assert!(!old_fact.is_current());
    tokio::fs::write(&release, "go").await.unwrap();
    until(|| pipeline.latest(repo.to_str().unwrap()).is_some()).await;
    assert_eq!(
        pipeline.latest(repo.to_str().unwrap()).unwrap()["currentBranch"],
        "new"
    );
    until(|| registry.get("a").unwrap()["branch"] == "new").await;
    pipeline.shutdown();
}

#[path = "checkout_drain_tests.rs"]
mod checkout_drain_tests;

#[path = "checkout_discovery_tests.rs"]
mod checkout_discovery_tests;

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_edit_wakes_only_its_root_and_releases_watches() {
    let (_home, registry, repos) = setup_repos(2).await;
    let git_service = service(None).await;
    let pipeline = CheckoutPipeline::new(GitExecution::new(git_service.clone()), registry);
    let demand = pipeline.observe();
    until(|| {
        repos
            .iter()
            .all(|path| pipeline.latest(path.to_str().unwrap()).is_some())
    })
    .await;
    let watchers = pipeline.0.state.lock().unwrap().watches.clone();
    assert!(watchers.active());
    let baseline = git_service.metrics().git_commands;
    for i in 0..10 {
        tokio::fs::write(repos[0].join("new"), i.to_string())
            .await
            .unwrap();
    }
    timeout(
        Duration::from_secs(4),
        until(|| {
            pipeline
                .latest(repos[0].to_str().unwrap())
                .is_some_and(|v| v["isDirty"] == true)
        }),
    )
    .await
    .expect("an external edit must arrive before the periodic poll");
    assert_eq!(git_service.metrics().git_commands - baseline, 2);
    assert_eq!(
        pipeline.latest(repos[1].to_str().unwrap()).unwrap()["isDirty"],
        false
    );
    drop(demand);
    until(|| pipeline.0.jobs.available_permits() == TARGET_LIMIT).await;
    assert!(!pipeline.0.state.lock().unwrap().watches.active());
    pipeline.shutdown();
}
