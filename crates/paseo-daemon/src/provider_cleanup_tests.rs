//! Group reaping must be both bounded and scoped to the owned PGID.
use super::*;
use std::{
    os::unix::process::CommandExt,
    process::{Child, Command as Process, Stdio},
};

fn gated_child() -> Child {
    Process::new("/bin/cat")
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .process_group(0)
        .spawn()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn group_reaping_times_out_on_live_members_then_collects_only_the_exited_group() {
    let mut target = gated_child();
    let pgid = target.id() as i32;
    let mut other = gated_child();
    let start = tokio::time::Instant::now();
    timeout(Duration::from_secs(3), reap_pi_group(pgid))
        .await
        .unwrap();
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert!(target.try_wait().unwrap().is_none());
    assert!(other.try_wait().unwrap().is_none());
    drop(target.stdin.take());
    // Wait for a real exit without collecting the status that belongs to the reaper.
    let mut status = std::mem::MaybeUninit::<libc::siginfo_t>::uninit();
    let observed = unsafe {
        libc::waitid(
            libc::P_PID,
            target.id(),
            status.as_mut_ptr(),
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    assert_eq!(observed, 0);
    let retry = tokio::time::Instant::now();
    reap_pi_group(pgid).await;
    assert_eq!(retry.elapsed(), Duration::ZERO);
    assert_eq!(
        target.try_wait().unwrap_err().raw_os_error(),
        Some(libc::ECHILD)
    );
    assert!(other.try_wait().unwrap().is_none());
    drop(other.stdin.take());
    assert!(other.wait().unwrap().success());
}
