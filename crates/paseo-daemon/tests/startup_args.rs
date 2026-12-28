//! Parse errors must precede opening a listener, acquiring the PID lock or touching a home.
use std::time::Duration;
use tokio::{process::Command, time::timeout};

#[tokio::test]
async fn invalid_arguments_return_the_public_error_without_initializing_the_home() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    for (args, message) in [
        (&["--listen"][..], "missing argument value"),
        (&["--unknown", "local"], "unknown argument"),
        (&["--listen", "bad"], "invalid listen address"),
        (&["--mcp-listen", "bad"], "invalid MCP listen address"),
        (&["--worker-threads", "many"], "invalid worker count"),
        (&["--worker-threads", "257"], "worker count must be 1..256"),
        (
            &["--unix-socket", "relative"],
            "home and socket paths must be absolute",
        ),
    ] {
        let output = timeout(
            Duration::from_secs(5),
            Command::new(env!("CARGO_BIN_EXE_paseo-daemon"))
                .current_dir(root.path())
                .env("HOME", root.path())
                .env("PASEO_HOME", &home)
                .env("PASEO_MAX_PROVIDER_STARTUPS", "256")
                .env("PASEO_PROVIDER_STARTUP_TIMEOUT_SECS", "300")
                .arg("--home")
                .arg(&home)
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            format!("paseo-daemon: {message}\n").as_bytes()
        );
        assert!(!home.exists());
        assert!(!root.path().join("relative").exists());
    }
}
