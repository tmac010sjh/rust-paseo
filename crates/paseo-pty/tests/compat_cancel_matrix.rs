//! Keep all rows in one isolated test process so the FD and child baselines
//! never include unrelated tests. Only the PTY jobs run in other processes.

#[cfg(not(target_os = "linux"))]
#[test]
#[ignore = "paseo-pty requires Linux devpts, procfs and pidfd_open"]
fn compat_cancel_matrix() {}

#[cfg(target_os = "linux")]
#[path = "compat_cancel_matrix/audit.rs"]
mod audit;
#[cfg(target_os = "linux")]
#[path = "compat_cancel_matrix/cases.rs"]
mod cases;

#[cfg(target_os = "linux")]
#[test]
fn compat_cancel_matrix() {
    use std::io::{self, Write};

    // Write directly to stderr so a runtime skip survives libtest capture.
    if let Some(reason) = audit::unavailable() {
        writeln!(io::stderr(), "PTY_MATRIX SKIP all missing={reason}").unwrap();
        return;
    }

    let runtime = cases::runtime();
    cases::run(&runtime, cases::stdio_resize_eof());
    cases::run(&runtime, cases::ctrl_c());
    cases::run(&runtime, cases::shutdown_during_create());

    if let Some(reason) = audit::missing_tree_tool() {
        writeln!(io::stderr(), "PTY_MATRIX SKIP tree missing={reason}").unwrap();
        return;
    }
    cases::run(&runtime, cases::tree_exit(false));
    cases::run(&runtime, cases::tree_exit(true));
    cases::run(&runtime, cases::cancel_close());
    cases::run(&runtime, cases::cancel_spawn());
    cases::run(&runtime, cases::cancel_create_and_shutdown());
    cases::runtime_drop(&runtime);
}
