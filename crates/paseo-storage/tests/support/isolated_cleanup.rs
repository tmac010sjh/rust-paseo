/// A fork in a parallel test can retain a file lock
/// until exec. Keep the whole fixture, including publication, in one process
/// with no unrelated forks so a nonblocking sweep sees only intentional locks.
#[must_use]
pub(crate) fn run_cleanup_in_child(test: &str) -> bool {
    const CHILD: &str = "PASEO_TEST_ISOLATED_CLEANUP";
    if std::env::var(CHILD).as_deref() == Ok(test) {
        return false;
    }
    let root = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env_clear()
        .env(CHILD, test)
        .env("HOME", root.path())
        .env("TMPDIR", root.path())
        .current_dir(root.path())
        .output()
        .unwrap();
    assert!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("test result: ok. 1 passed;"),
        "{test}: {output:?}"
    );
    true
}
