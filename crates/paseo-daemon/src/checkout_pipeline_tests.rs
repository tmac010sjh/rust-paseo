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
    drop(second);
    until(|| pipeline.0.jobs.available_permits() == TARGET_LIMIT).await;
    let commands = execution.service().metrics().git_commands;
    tokio::time::sleep(POLL + POLL).await;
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
async fn status_sampled_during_rename_cannot_be_the_first_checkout_fact() {
    let (home, registry, repo) = setup().await;
    git(
        &repo,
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
    until(|| pipeline.latest(repo.to_str().unwrap()).is_some()).await;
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
