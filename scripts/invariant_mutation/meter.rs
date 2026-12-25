//! Built only in the scratch workspace. Fork from a small process: direct
//! wait4 from the Python driver can charge its pre-exec RSS to tiny tests.
use std::{env, mem::MaybeUninit, process::Command, time::Instant};

fn main() {
    let mut args = env::args_os().skip(1);
    let mut command = Command::new(args.next().unwrap());
    let start = Instant::now();
    let status = command.args(args).status().unwrap();
    let micros = start.elapsed().as_micros();
    let mut usage = MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes the entire output on success. There is
    // exactly one reaped child in this fresh process (no compiler or driver).
    let rss = unsafe {
        assert_eq!(
            libc::getrusage(libc::RUSAGE_CHILDREN, usage.as_mut_ptr()),
            0
        );
        usage.assume_init().ru_maxrss
    };
    let code = status.code().unwrap_or(125);
    println!("RP12J {code} {micros} {rss}");
    std::process::exit(code);
}
