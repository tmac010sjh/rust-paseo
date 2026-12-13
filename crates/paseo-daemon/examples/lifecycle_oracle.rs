//! Isolated stdio probe for scripts/lifecycle_oracle.mjs, NOT a daemon entry point.
//! Always requires --home; does not bind sockets, spawn providers or install signals.

#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use paseo_daemon::lifecycle::{
        log::{LifecycleEvent, LogLevel, LogRecord, RotationPolicy},
        pid::PidLock,
    };
    use serde_json::json;
    use std::io::{self, BufRead, Write};

    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 2 || args[0] != "--home" {
        return Err("usage: lifecycle_oracle --home <isolated-directory>".into());
    }
    let home = std::path::Path::new(&args[1]);
    let guard = match PidLock::acquire(home, None) {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("{}", json!({"errorKind": format!("{:?}", error.kind())}));
            std::process::exit(2);
        }
    };
    let policy = RotationPolicy::default();
    let record = LogRecord::new(
        1000,
        LogLevel::Info,
        "oracle-fixture-host",
        LifecycleEvent::Started,
    );
    println!(
        "{}",
        json!({
            "lock": guard.info(),
            "rotation": {"maxBytes": policy.max_bytes, "maxFiles": policy.archives},
            "logRecord": serde_json::from_slice::<serde_json::Value>(&record.json_line()?)?,
        })
    );
    io::stdout().flush()?;
    // EOF/newline releases normally; SIGKILL deliberately leaves a crash fixture.
    let mut input = String::new();
    io::stdin().lock().read_line(&mut input)?;
    drop(guard);
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("The lifecycle pre-research probe currently requires Linux /proc");
    std::process::exit(2);
}
