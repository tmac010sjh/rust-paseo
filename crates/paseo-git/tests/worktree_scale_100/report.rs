use super::{COUNT, GitService, GitServiceOptions, Repo, Tree};
use serde_json::{Value, json};
use std::{
    fs,
    panic::{self, AssertUnwindSafe},
    path::PathBuf,
    sync::Arc,
    time::Instant,
};
use tokio::{runtime::Builder, sync::Barrier, task::JoinSet};

const NATIVE_WORKERS: usize = 4;

pub struct Report {
    start: Instant,
    current: (&'static str, Instant),
    phases: Vec<Value>,
    failures: usize,
    pub temp_root: Option<PathBuf>,
    pub service: Option<(GitService, GitServiceOptions)>,
    pub git_version: Option<String>,
    pub locked_checkout_exit: Option<i32>,
    pub completed_recycles: usize,
}

impl Report {
    // Publish the observed counts even if a check fails. Resume the original
    // panic so that a failed run never turns into a successful cargo test.
    pub fn run(test: impl AsyncFnOnce(&mut Report)) {
        let runtime = Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let start = Instant::now();
        let mut report = Self {
            start,
            current: ("setup", start),
            phases: vec![],
            failures: 0,
            temp_root: None,
            service: None,
            git_version: None,
            locked_checkout_exit: None,
            completed_recycles: 0,
        };
        let result = panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(test(&mut report))));
        if result.is_err() && report.failures == 0 {
            // A single assertion outside the joined batches failed.
            report.record(0, 1);
        }
        report.finish();
        if let Err(err) = result {
            panic::resume_unwind(err);
        }
    }

    pub fn begin(&mut self, name: &'static str) {
        self.current = (name, Instant::now());
    }

    pub fn passed(&mut self, n: usize) {
        self.record(n, 0);
    }

    fn record(&mut self, passed: usize, failed: usize) {
        let (phase, start) = self.current;
        self.failures += failed;
        self.phases.push(json!({
            "phase": phase, "elapsed_us": start.elapsed().as_micros(),
            "passed": passed, "failed": failed
        }));
    }

    fn end_batch(&mut self, passed: usize, total: usize) {
        self.record(passed, total - passed);
        assert_eq!(passed, total, "{} batch", self.current.0);
    }

    pub async fn batch<F: Future<Output = ()> + Send + 'static>(
        &mut self,
        name: &'static str,
        git: &GitService,
        repo: &Repo,
        trees: &[Tree],
        op: impl Fn(Tree, GitService, PathBuf) -> F,
    ) {
        self.begin(name);
        let mut tasks = JoinSet::new();
        let gate = Arc::new(Barrier::new(trees.len()));
        for tree in trees {
            let gate = gate.clone();
            let job = op(tree.clone(), git.clone(), repo.path.clone());
            tasks.spawn(async move {
                gate.wait().await;
                job.await;
            });
        }
        let mut passed = 0;
        while let Some(result) = tasks.join_next().await {
            passed += usize::from(result.is_ok());
        }
        self.end_batch(passed, trees.len());
    }

    // External Git mutations do not use the service semaphore. Bound them separately.
    pub fn native(
        &mut self,
        name: &'static str,
        repo: &Repo,
        trees: &[Tree],
        op: fn(&Repo, &Tree),
    ) {
        self.begin(name);
        let mut passed = 0;
        for chunk in trees.chunks(NATIVE_WORKERS) {
            std::thread::scope(|scope| {
                let jobs: Vec<_> = chunk
                    .iter()
                    .map(|tree| scope.spawn(move || op(repo, tree)))
                    .collect();
                for job in jobs {
                    passed += usize::from(job.join().is_ok());
                }
            });
        }
        self.end_batch(passed, trees.len());
    }

    fn finish(self) {
        #[cfg(target_os = "linux")]
        let peak = fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find_map(|s| s.strip_prefix("VmHWM:"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        #[cfg(not(target_os = "linux"))]
        let peak = None::<u64>;
        let service = self.service.map(|(git, options)| {
            let metrics = git.metrics();
            json!({
                "commands": metrics.git_commands, "peak": metrics.peak_commands,
                "limit": options.max_concurrency, "active_at_end": metrics.active_commands,
                "max_cache_entries": options.max_cache_entries
            })
        });
        let removed = self
            .temp_root
            .and_then(|path| path.try_exists().ok())
            .map(|exists| !exists);
        let data = json!({
            "task": "rp-16a-worktree-scale-100", "linked_worktrees": COUNT,
            "elapsed_us": self.start.elapsed().as_micros(), "phases": self.phases,
            "passed": self.failures == 0,
            "unexpected_failures": self.failures, "temp_root_removed": removed,
            "verified_clean_recycles": self.completed_recycles,
            "expected_locked_checkout_exit_code": self.locked_checkout_exit,
            "git_version": self.git_version,
            "service_git": service,
            "native_worker_limit":NATIVE_WORKERS, "test_process_peak_rss_kib_excluding_children":peak,
            "os":std::env::consts::OS, "arch":std::env::consts::ARCH, "debug_assertions":cfg!(debug_assertions)
        });
        let report = serde_json::to_string_pretty(&data).unwrap() + "\n";
        print!("{report}");
        if let Some(path) = std::env::var_os("PASEO_GIT_WORKTREE_SCALE_REPORT") {
            fs::write(path, report).unwrap();
        }
    }
}
