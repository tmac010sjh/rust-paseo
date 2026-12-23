//! A guardian must not hold the provider's event stream open after an EOF.
use super::*;

#[test]
fn pi_watchdog_reports_supervised_eof_and_observes_tools_on_recovery() {
    let f = Fixture::new();
    std::fs::write(
        f.home().join("bin/pi"),
        include_bytes!("../fixtures/watchdog_pi.py"),
    )
    .unwrap();
    let started = f.invoke(&[
        "daemon",
        "start",
        "--listen",
        "127.0.0.1:0",
        "--timeout",
        "10",
        "--json",
    ]);
    let address: std::net::SocketAddr = started["listen"].as_str().unwrap().parse().unwrap();
    assert!(address.ip().is_loopback() && !matches!(address.port(), 0 | 6767));
    let created = f.invoke(&[
        "run",
        "stream-cut",
        "--provider",
        "pi",
        "--cwd",
        f.home().to_str().unwrap(),
        "--no-wait",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    // The peer acknowledged the prompt, closed stdout and will sleep for 30 s.
    let deadline = Instant::now() + Duration::from_secs(5);
    let inspected = loop {
        let inspected = f.invoke(&["inspect", id, "--json"]);
        if inspected["Status"] == "error" {
            break inspected;
        }
        assert!(Instant::now() < deadline, "guardian concealed provider EOF");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(inspected["Id"], id);
    assert_eq!(
        inspected["LastError"],
        "[PROVIDER_EXITED] Provider process exited before completing the turn"
    );
    let persisted: Value =
        serde_json::from_slice(&std::fs::read(agent_path(f.home(), id)).unwrap()).unwrap();
    assert_eq!(persisted["lastStatus"], "error");
    assert_eq!(persisted["lastError"], inspected["LastError"]);
    let deadline = Instant::now() + Duration::from_secs(5);
    while std::fs::read_dir(f.home().join("daemon-processes"))
        .unwrap()
        .next()
        .is_some()
    {
        assert!(Instant::now() < deadline, "guardian was not reaped");
        std::thread::sleep(Duration::from_millis(20));
    }

    assert_eq!(
        f.invoke(&["send", id, "tools", "--json"])["status"],
        "completed"
    );
    assert_eq!(
        std::fs::read_to_string(f.home().join("tool-ran")).unwrap(),
        "watchdog-ok"
    );
    let raw = f.invoke(&["logs", id, "--json"]);
    assert!(
        raw["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| { item["callId"] == "local-printf" && item["status"] == "completed" })
    );
    let logs = || {
        let output = f.command(&["logs", id, "--tail", "18"]).output().unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    let text = logs();
    let current = text.rsplit_once("[User] tools").unwrap().1;
    assert!(current.contains("[Shell] printf watchdog-ok"));

    // A previous round's tool is not evidence of progress on a new prompt.
    f.invoke(&["send", id, "thinking", "--no-wait", "--json"]);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let text = logs();
        if text.contains("[Thought] considering the solution") {
            let current = text.rsplit_once("[User] thinking").unwrap().1;
            assert!(current.contains("[Thought] considering the solution"));
            assert!(!current.contains("[Shell]"));
            break;
        }
        assert!(Instant::now() < deadline, "missing reasoning event");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(f.invoke(&["inspect", id, "--json"])["Status"], "running");
    f.invoke(&["stop", id, "--json"]);
}
