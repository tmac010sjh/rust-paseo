//! A real interactive shell, separate CLI processes and a private foreground daemon.
use super::*;

fn start(f: &Fixture) -> std::process::Child {
    let mut daemon = f
        .command(&[
            "daemon",
            "start",
            "--foreground",
            "--listen",
            "127.0.0.1:0",
            "--json",
        ])
        .env("SHELL", "/bin/sh")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(daemon.stdout.take().unwrap().take(16384));
    let mut document = String::new();
    let ready: Value = loop {
        assert!(
            reader.read_line(&mut document).unwrap() > 0,
            "daemon exited before readiness"
        );
        if let Ok(ready) = serde_json::from_str(&document) {
            break ready;
        }
    };
    assert_eq!(ready["pid"], daemon.id());
    let addr: std::net::SocketAddr = ready["listen"].as_str().unwrap().parse().unwrap();
    assert!(addr.ip().is_loopback() && !matches!(addr.port(), 0 | 6767));
    daemon
}

#[test]
fn terminal_pty_and_script_policy_across_cli_invocations() {
    let f = Fixture::new();
    let cwd = tempfile::tempdir().unwrap();
    let mut daemon = start(&f);
    let run = |args: &[&str]| {
        f.command(args)
            .current_dir(cwd.path())
            .arg("--json")
            .output()
            .unwrap()
    };
    let invoke = |args: &[&str]| success(run(args));

    let first = invoke(&["terminal", "create", "--name", "shared"]);
    let id = first["id"].as_str().unwrap();
    let workspace = first["workspaceId"].as_str().unwrap();
    assert_eq!(first["cwd"], cwd.path().to_str().unwrap());
    let identity = f.home().join("cli-client-id");
    let client = std::fs::read(&identity).unwrap();
    assert_eq!(
        std::fs::metadata(&identity).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(invoke(&["terminal", "ls"]), json!([first]));
    assert_eq!(invoke(&["script", "ls"]), json!([]));
    failed(
        run(&["script", "start", "unapproved", "--workspace", workspace]),
        "DAEMON_UPDATE_REQUIRED",
    );

    let second = invoke(&[
        "terminal",
        "create",
        "--workspace",
        workspace,
        "--name",
        "shared",
    ]);
    let other = second["id"].as_str().unwrap();
    assert_ne!(id, other);
    failed(run(&["terminal", "kill", "shared"]), "TERMINAL_NOT_FOUND");
    assert_eq!(
        invoke(&["terminal", "ls", "--workspace", workspace])
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // The expected line cannot appear in the echo of the typed command.
    let command = "printf '\\nPTY-%s\\n' $((17*23))";
    let prefix = (8..=id.len())
        .find(|&n| !other.starts_with(&id[..n]))
        .unwrap();
    let sent = invoke(&["terminal", "send-keys", &id[..prefix], command, "Enter"]);
    assert_eq!(sent["terminalId"], id);
    assert_eq!(sent["keysSent"], command.len() + 1);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let capture = invoke(&["terminal", "capture", id, "--scrollback"]);
        assert_eq!(capture["terminalId"], id);
        if capture["lines"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s.as_str().unwrap().trim() == "PTY-391")
        {
            break;
        }
        assert!(Instant::now() < deadline, "no shell result in capture");
        std::thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(invoke(&["terminal", "kill", id])["success"], true);
    assert_eq!(invoke(&["terminal", "kill", "shared"])["terminalId"], other);
    assert_eq!(invoke(&["terminal", "ls", "--all"]), json!([]));
    assert_eq!(std::fs::read(identity).unwrap(), client);
    let stopped = f.invoke(&["daemon", "stop", "--timeout", "10", "--json"]);
    assert_eq!(stopped["forced"], false);
    assert!(daemon.wait().unwrap().success());
    assert!(read_pid_lock(f.home()).unwrap().is_none());

    // Only the private host grant can activate a configured service. The
    // process is a real non-listening executable and never uses a tunnel.
    let grant = f.home().join("workspace-services.json");
    std::fs::write(&grant, json!([{"workspaceId": workspace, "cwd": cwd.path(), "scriptName": "idle", "argv":["/usr/bin/sleep", "60"]}]).to_string()).unwrap();
    std::fs::set_permissions(grant, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(
        cwd.path().join("paseo.json"),
        json!({"scripts": {
            "idle": {"type":"service", "command":"/usr/bin/sleep 60"},
            "unapproved": {"type":"service", "command":"/usr/bin/sleep 60"}
        }})
        .to_string(),
    )
    .unwrap();
    let mut daemon = start(&f);
    let scripts = invoke(&["script", "ls", "--workspace", workspace]);
    assert_eq!(scripts.as_array().unwrap().len(), 1);
    assert_eq!(scripts[0]["scriptName"], "idle");
    failed(
        run(&["script", "start", "unapproved"]),
        "WORKSPACE_SCRIPT_START_FAILED",
    );
    let active = invoke(&["script", "start", "idle"]);
    assert_eq!(active["lifecycle"], "running");
    assert!(active["terminalId"].is_string());
    let stopped = invoke(&["script", "stop", "idle", "--workspace", workspace]);
    assert_eq!(stopped["lifecycle"], "stopped");
    assert_eq!(invoke(&["terminal", "ls", "--all"]), json!([]));
    f.invoke(&["daemon", "stop", "--timeout", "10", "--json"]);
    assert!(daemon.wait().unwrap().success());
    assert!(read_pid_lock(f.home()).unwrap().is_none());
}
