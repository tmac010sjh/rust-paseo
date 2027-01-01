use clap::CommandFactory;
use paseo_cli::{args::*, model::*, output::*, read_prompt, target::*};
use serde_json::{Value, json};
use std::{path::Path, process::Command as Process};

fn parse(argv: &[&str]) -> Cli {
    Cli::try_parse_from(std::iter::once("rust-paseo").chain(argv.iter().copied())).unwrap()
}
fn corpus() -> Value {
    serde_json::from_str(include_str!("fixtures/contracts.json")).unwrap()
}
fn agents() -> Vec<AgentSnapshot> {
    serde_json::from_value(corpus()["agents"].clone()).unwrap()
}

#[test]
fn clap_contract_is_consistent() {
    Cli::command().debug_assert();
}

#[test]
fn supervisor_create_preserves_prompt_model_and_repeated_labels() {
    let cli = parse(&[
        "run",
        "--provider",
        "pi",
        "--model",
        "xc/gpt-6.1-sol",
        "--thinking",
        "max",
        "--title",
        "[并行开发] fixture",
        "--cwd",
        "/fixture/worktree",
        "--no-wait",
        "--json",
        "--label",
        "key=a=b",
        "--label",
        "key=last",
        "--env",
        "EMPTY=",
        "task\n<<<PROGRESS_JSON>>>",
    ]);
    assert_eq!(cli.global.effective_format(), Format::Json);
    let Command::Run(args) = cli.command else {
        panic!()
    };
    assert!(args.no_wait);
    assert_eq!(args.model.as_deref(), Some("xc/gpt-6.1-sol"));
    assert_eq!(args.thinking.as_deref(), Some("max"));
    assert_eq!(
        args.label,
        [("key".into(), "a=b".into()), ("key".into(), "last".into())]
    );
    assert_eq!(args.env, [("EMPTY".into(), "".into())]);
    assert_eq!(args.prompt, "task\n<<<PROGRESS_JSON>>>");
}

#[test]
fn supervisor_and_gc_argument_matrix() {
    let commands: &[&[&str]] = &[
        &["ls", "-g", "--json"],
        &["logs", "fixture", "--tail", "18"],
        &["logs", "fixture", "--json", "--tail", "12"],
        &["logs", "fixture", "--json", "--tail", "200"],
        &["logs", "fixture", "--json", "--tail", "0"],
        &[
            "logs",
            "fixture",
            "--follow",
            "--filter",
            "tools",
            "--since",
            "2026-12-08T00:00:00Z",
        ],
        &["inspect", "fixture", "--json"],
        &[
            "send",
            "fixture",
            "--prompt-file",
            "/fixture/prompt.txt",
            "--no-wait",
            "--json",
        ],
        &["stop", "fixture"],
        &["stop", "--all"],
        &["stop", "--cwd", "/fixture/worktree"],
        &["archive", "fixture"],
        &["archive", "fixture", "--force"],
        &["workspace", "ls", "--json"],
        &["workspace", "ls", "--background"],
        &["workspace", "archive", "wks-fixture"],
        &["project", "ls", "--json"],
        &["project", "delete", "prj-fixture"],
        &["status", "--json"],
        &["daemon", "status", "--json"],
        &[
            "daemon",
            "start",
            "--home",
            "/fixture/home",
            "--foreground",
            "--listen",
            "127.0.0.1:0",
        ],
        &[
            "daemon",
            "stop",
            "--timeout",
            "0.5",
            "--force",
            "--keep-terminals",
            "--kill-timeout",
            "2",
        ],
        &[
            "import",
            "session-fixture",
            "--provider",
            "pi",
            "--cwd",
            "/fixture/worktree",
            "--label",
            "scope=test",
        ],
        &["host", "ls", "--json"],
        &[
            "host",
            "add",
            "unix:///fixture/socket",
            "--label",
            "fixture",
            "--meta",
            "scope=test",
        ],
        &[
            "host",
            "update",
            "registration-fixture",
            "--connection",
            "127.0.0.1:0",
            "--replace-identity",
            "--remove-meta",
            "scope",
        ],
        &["host", "inspect", "registration-fixture"],
        &["host", "enable", "registration-fixture"],
        &["host", "disable", "registration-fixture"],
        &["host", "rm", "registration-fixture"],
    ];
    for argv in commands {
        parse(argv);
    }
}

#[test]
fn globals_work_before_between_and_after_commands() {
    for argv in [
        vec!["--home", "/fixture/home", "--json", "workspace", "ls"],
        vec!["workspace", "--home", "/fixture/home", "ls", "--json"],
        vec!["workspace", "ls", "--home", "/fixture/home", "--json"],
    ] {
        let cli = parse(&argv);
        assert!(cli.global.json);
        assert!(
            cli.global
                .home
                .iter()
                .all(|p| p == Path::new("/fixture/home"))
        );
    }
    let cli = parse(&["--format", "yaml", "inspect", "fixture", "--json"]);
    assert_eq!(cli.global.effective_format(), Format::Json);
    assert_eq!(parse(&["ls", "-o", "cli"]).global.format, Format::Table);
}

#[test]
fn aliases_and_agent_namespace_match() {
    for flag in ["--no-wait", "-d", "--background", "--detach"] {
        let Command::Run(args) = parse(&["agent", "run", flag, "--name", "fixture", "task"])
            .command
            .normalized()
        else {
            panic!()
        };
        assert!(args.no_wait);
        assert_eq!(args.title.as_deref(), Some("fixture"));
    }
    for (command, extra) in [
        ("inspect", vec![]),
        ("logs", vec!["--tail", "200"]),
        ("send", vec!["task", "--no-wait"]),
        ("archive", vec![]),
        ("stop", vec![]),
    ] {
        let mut argv = vec!["agent", command, "fixture"];
        argv.extend(extra);
        assert!(!matches!(
            parse(&argv).command.normalized(),
            Command::Agent { .. }
        ));
    }
}

#[test]
fn invalid_arguments_are_rejected() {
    for argv in [
        vec!["logs", "fixture", "--tail", "-1"],
        vec!["logs", "fixture", "--tail", "12oops"],
        vec!["logs", "fixture", "--tail", "18446744073709551616"],
        vec!["ls", "--format", "csv"],
        vec!["send", "fixture"],
        vec!["send", "fixture", "task", "--prompt", "second"],
        vec![
            "send",
            "fixture",
            "--prompt",
            "task",
            "--prompt-file",
            "file",
        ],
        vec!["send", "fixture", "task", "--behavior", "discard"],
        vec!["stop"],
        vec!["archive"],
        vec!["run", "--label", "missing-equals", "task"],
        vec!["run", "--env", "=empty-key", "task"],
        vec![
            "run",
            "--workspace",
            "wks",
            "--new-workspace",
            "local",
            "task",
        ],
        vec!["import", "session"],
        vec!["daemon", "stop", "--timeout", "NaN"],
        vec!["daemon", "stop", "--timeout", "0"],
        vec!["ls", "--unknown"],
    ] {
        assert!(
            Cli::try_parse_from(std::iter::once("rust-paseo").chain(argv.iter().copied())).is_err(),
            "accepted {argv:?}"
        );
    }
}

#[test]
fn prompt_files_preserve_utf8_whitespace_and_never_evaluate_shell_text() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("prompt with spaces.txt");
    let text = "  中文\n`touch no` $(no) $HOME\n";
    std::fs::write(&path, text).unwrap();
    let cli = parse(&[
        "send",
        "fixture",
        "--prompt-file",
        path.to_str().unwrap(),
        "--no-wait",
        "--json",
    ]);
    let Command::Send(args) = cli.command else {
        panic!()
    };
    assert_eq!(read_prompt(&args.prompt).unwrap(), text);
    std::fs::write(&path, [0xff, 0xff]).unwrap();
    assert_eq!(
        read_prompt(&args.prompt).unwrap_err().code,
        "PROMPT_FILE_READ_ERROR"
    );
    std::fs::write(&path, " \n ").unwrap();
    assert_eq!(
        read_prompt(&args.prompt).unwrap_err().code,
        "MISSING_PROMPT"
    );
}

// bug-20261220-b2141a: the agent-swarm supervisor attributes an errored session by
// reading LastError from `paseo inspect --json`. Dropping the persisted lastError made
// every quota/rate-limit failure look like a generic "session became error" fault.
#[test]
fn inspect_surfaces_the_persisted_last_error_only_when_present() {
    let mut raw = corpus()["agents"][1].clone();
    raw["lastError"] = json!("ed API error (429): rate_limit");
    let failed: AgentSnapshot = serde_json::from_value(raw).unwrap();
    assert_eq!(
        failed.last_error.as_deref(),
        Some("ed API error (429): rate_limit")
    );
    let summary = inspect_summary(&failed);
    assert_eq!(summary["Status"], failed.status);
    assert_eq!(
        summary["LastError"],
        json!("ed API error (429): rate_limit")
    );

    // Healthy agents keep the exact upstream key set (no `LastError: null`).
    let healthy = inspect_summary(&agents()[1]);
    assert!(healthy.get("LastError").is_none());
    let blank: AgentSnapshot = serde_json::from_value({
        let mut raw = corpus()["agents"][0].clone();
        raw["lastError"] = json!("   ");
        raw
    })
    .unwrap();
    assert!(inspect_summary(&blank).get("LastError").is_none());
}

#[test]
fn inspect_is_a_capitalized_summary_with_exact_nullable_fields() {
    let agents = agents();
    let minimal = inspect_summary(&agents[0]);
    assert_eq!(minimal.as_object().unwrap().len(), 18);
    for key in [
        "Id",
        "Status",
        "LastUsage",
        "Capabilities",
        "AvailableModes",
        "Worktree",
        "ParentAgentId",
    ] {
        assert!(minimal.get(key).is_some());
    }
    assert!(minimal.get("id").is_none());
    assert_eq!(minimal["Model"], "-");
    assert_eq!(minimal["Thinking"], "auto");
    assert_eq!(minimal["PendingPermissions"], json!([]));
    assert!(minimal["LastUsage"].is_null());
    let rich = inspect_summary(&agents[1]);
    assert_eq!(rich["Model"], "xc/gpt-fixture");
    assert_eq!(
        rich["LastUsage"],
        json!({"InputTokens":12,"OutputTokens":7,"CachedTokens":3,"CostUsd":0.005})
    );
    assert_eq!(rich["Capabilities"]["McpServers"], false);
    assert_eq!(
        rich["AvailableModes"],
        json!([{"id":"default","label":"Default"}])
    );
    assert_eq!(
        rich["PendingPermissions"][1],
        json!({"id":"permission-2","tool":"unknown"})
    );
    assert_eq!(rich["ParentAgentId"], "parent-fixture");
    assert_eq!(inspect_summary(&agents[2])["LastUsage"]["InputTokens"], 0);
    assert_eq!(inspect_summary(&agents[2])["Thinking"], "");
    assert_eq!(agents[3].display_model(), Some("configured-fallback"));
}

#[test]
fn run_and_send_use_original_summary_shapes() {
    assert!(run_summary(&agents()[0]).get("title").is_none());
    assert_eq!(run_summary(&agents()[0])["status"], "created");
    assert_eq!(run_summary(&agents()[1])["status"], "running");
    assert_eq!(
        send_no_wait_summary("id", &json!({})),
        json!({"agentId":"id","status":"sent","message":"Message sent, not waiting for completion"})
    );
    assert_eq!(
        send_no_wait_summary(
            "id",
            &json!({"deliveryStatus":"queued","activeTurnBehavior":"queue","guidance":"wait"})
        ),
        json!({"agentId":"id","status":"queued","activeTurnBehavior":"queue","message":"wait"})
    );
}

#[test]
fn list_scope_filters_sort_and_field_shapes_match_supervisor() {
    let Command::Ls(args) = parse(&["ls", "-g"]).command else {
        panic!()
    };
    assert_eq!(list_fetch_options(&args).unwrap(), json!({}));
    let data = list_summary(
        &agents(),
        &args,
        corpus()["nowMs"].as_i64().unwrap(),
        "/fixture/user",
    );
    assert_eq!(data.as_array().unwrap().len(), 3);
    assert_eq!(data[0]["id"], agents()[1].id);
    assert_eq!(data[1]["id"], agents()[3].id);
    assert_eq!(data[0]["cwd"], "~/ws/项目 with spaces");
    assert_eq!(data[0]["shortId"], "2000000");
    let Command::Ls(args) = parse(&["ls"]).command else {
        panic!()
    };
    assert_eq!(
        list_fetch_options(&args).unwrap(),
        json!({"scope":"active"})
    );
    let Command::Ls(args) = parse(&[
        "ls",
        "-a",
        "--label",
        "scope=other",
        "--label",
        "scope=parallel",
        "--thinking",
        " max ",
    ])
    .command
    else {
        panic!()
    };
    assert_eq!(
        list_fetch_options(&args).unwrap(),
        json!({"filter":{"includeArchived":true,"includeBackground":true,"labels":{"scope":"parallel"},"thinkingOptionId":"max"}})
    );
    assert_eq!(
        list_summary(&agents(), &args, 0, "")
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let Command::Ls(args) = parse(&["ls", "--thinking", " "]).command else {
        panic!()
    };
    assert_eq!(
        list_fetch_options(&args).unwrap_err().code,
        "INVALID_THINKING_OPTION"
    );
}

#[test]
fn project_and_workspace_use_display_dtos() {
    assert_eq!(
        workspace_summary(&corpus()["workspaces"][0]),
        json!({"workspaceId":"wks-1","project":"Alpha","name":"Main","isolation":"local","cwd":"/fixture/user/ws/alpha","background":false})
    );
    assert_eq!(
        workspace_summary(&corpus()["workspaces"][1])["isolation"],
        "worktree"
    );
    assert_eq!(
        project_summary(&corpus()["projects"][0]),
        json!({"projectId":"prj-1","name":"Alpha","kind":"git","path":"/fixture/user/ws/alpha"})
    );
}

#[test]
fn output_priority_quiet_json_yaml_and_table() {
    let output = CommandOutput {
        data: json!([{"id":"a","title":"中文\n\u{1b}[31m"},{"id":"b","title":"second"}]),
        quiet_ids: vec!["a".into(), "b".into()],
        columns: vec![
            Column {
                header: "ID",
                field: "id",
            },
            Column {
                header: "TITLE",
                field: "title",
            },
        ],
    };
    assert_eq!(
        output.render(&parse(&["ls", "--quiet", "--json"]).global),
        "a\nb"
    );
    assert_eq!(
        serde_json::from_str::<Value>(&output.render(&parse(&["ls", "--json"]).global)).unwrap(),
        output.data
    );
    let table = output.render(&parse(&["ls"]).global);
    assert!(table.starts_with("ID"));
    assert!(!table.contains('\u{1b}'));
    assert!(table.contains("\\n"));
    assert!(
        !output
            .render(&parse(&["ls", "--no-headers"]).global)
            .starts_with("ID")
    );
    assert_eq!(
        yaml(&json!({"ambiguous":"true","empty":[],"nested":{"bool":true,"nil":null}})),
        "\"ambiguous\": \"true\"\n\"empty\": []\n\"nested\":\n  \"bool\": true\n  \"nil\": null"
    );
}

fn environment<'a>() -> TargetEnvironment<'a> {
    TargetEnvironment {
        user_home: Path::new("/fixture/user"),
        cwd: Path::new("/fixture/work"),
        paseo_home: None,
        paseo_host: None,
    }
}

#[test]
fn target_precedence_expands_home_without_io() {
    let mut env = environment();
    assert_eq!(
        resolve(&GlobalArgs::default(), &env, false).unwrap(),
        DaemonTarget::Local {
            home: "/fixture/user/.paseo".into()
        }
    );
    env.paseo_host = Some("unix:///fixture/remote.sock");
    assert!(matches!(
        resolve(&GlobalArgs::default(), &env, false).unwrap(),
        DaemonTarget::Endpoint { .. }
    ));
    let cli = parse(&["--home", "~/isolated/../home", "ls"]);
    assert_eq!(
        resolve(&cli.global, &env, false).unwrap(),
        DaemonTarget::Local {
            home: "/fixture/user/home".into()
        }
    );
    env.paseo_home = Some("../test-home");
    assert_eq!(
        resolve(&GlobalArgs::default(), &env, false)
            .unwrap_err()
            .code,
        "TARGET_AMBIGUOUS"
    );
    assert_eq!(
        resolve(&GlobalArgs::default(), &env, true).unwrap(),
        DaemonTarget::Local {
            home: "/fixture/test-home".into()
        }
    );
    let cli = parse(&["--host", "127.0.0.1:0", "ls"]);
    assert!(matches!(
        resolve(&cli.global, &env, false).unwrap(),
        DaemonTarget::Endpoint { .. }
    ));
    assert_eq!(
        resolve(&cli.global, &env, true).unwrap_err().code,
        "LOCAL_OPERATION"
    );
}

#[test]
fn duplicate_or_conflicting_targets_are_not_silently_overridden() {
    for argv in [
        vec!["--home", "/fixture/one", "ls", "--home", "/fixture/two"],
        vec!["--home", "relative", "project", "ls", "--home=relative/."],
        vec!["--home", "./one", "ls", "--home", "./one/"],
        vec!["--host", "127.0.0.1:0", "ls", "--host", "127.0.0.2:0"],
        vec!["--home", "/fixture/home", "ls", "--host", "127.0.0.1:0"],
    ] {
        assert_eq!(
            resolve(&parse(&argv).global, &environment(), false)
                .unwrap_err()
                .code,
            "TARGET_AMBIGUOUS"
        );
    }
    let cli = parse(&["--home", "/fixture/one", "ls", "--home", "/fixture/one"]);
    assert!(resolve(&cli.global, &environment(), false).is_ok());
    assert_eq!(
        resolve(&parse(&["ls", "--host", ""]).global, &environment(), false)
            .unwrap_err()
            .code,
        "TARGET_INVALID"
    );
}

fn binary(home: &Path, argv: &[&str]) -> std::process::Output {
    Process::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .args(argv)
        .env_clear()
        .env("HOME", home)
        .current_dir(home)
        .output()
        .unwrap()
}

#[test]
fn public_terminal_help_checks_duplicate_selectors_within_each_scope() {
    let home = tempfile::tempdir().unwrap();
    for group in ["terminal", "script"] {
        let expected = binary(home.path(), &[group, "ls", "--help"]);
        assert!(expected.status.success());
        for args in [
            vec!["--home", "a", group, "ls", "--home", "b", "--help"],
            vec![group, "ls", "--home", "a", "--home=a", "-h"],
            vec![group, "--home", "a", "ls", "--help"],
            vec![group, "ls", "--help", "--", "--home=a", "--home=b"],
        ] {
            let out = binary(home.path(), &args);
            assert!(out.status.success(), "{args:?}");
            assert_eq!(out.stdout, expected.stdout, "{args:?}");
            assert!(out.stderr.is_empty(), "{args:?}");
        }
        for (name, args) in [
            ("home", vec!["--home=a", "--home=b", group, "ls", "--help"]),
            (
                "home",
                vec![group, "ls", "--home", "a", "--home=b", "--help"],
            ),
            ("home", vec![group, "ls", "--home=a", "--help", "--home=b"]),
            (
                "host",
                vec![group, "ls", "--host=a", "--host", "b", "--version"],
            ),
            (
                "host",
                vec![
                    group, "ls", "--host=a", "--host=b", "--home=a", "--home=b", "-h",
                ],
            ),
        ] {
            let out = binary(home.path(), &args);
            assert_eq!(out.status.code(), Some(1), "{args:?}");
            assert!(out.stdout.is_empty(), "{args:?}");
            assert_eq!(
                out.stderr,
                format!("Error: Conflicting duplicate --{name} selectors.\n").as_bytes()
            );
        }
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn host_help_keeps_public_usage_and_offline_parser_registration_separate() {
    let home = tempfile::tempdir().unwrap();
    let group = binary(home.path(), &["host", "--help"]);
    assert!(group.status.success() && group.stderr.is_empty());
    assert!(
        group
            .stdout
            .starts_with(b"Usage: paseo host [options] [command]\n")
    );
    for args in [
        vec!["help", "host"],
        vec!["host", "help"],
        vec!["host", "-h"],
    ] {
        assert_eq!(binary(home.path(), &args).stdout, group.stdout);
    }
    for action in ["ls", "add", "update", "inspect", "enable", "disable", "rm"] {
        let help = binary(home.path(), &["host", action, "--help"]);
        assert!(help.status.success() && help.stderr.is_empty());
        let screen = String::from_utf8(help.stdout).unwrap();
        assert!(screen.starts_with(&format!("Usage: paseo host {action} [options]")));
        assert_eq!(screen.contains("--replace-identity"), action == "update");
        assert!(!screen.contains("--quiet"));
        for args in [
            vec!["host", "help", action],
            vec!["host", action, "-h"],
            vec!["--home", "a", "host", action, "--format=json", "--help"],
        ] {
            let result = binary(home.path(), &args);
            assert!(result.status.success() && result.stderr.is_empty());
            assert_eq!(result.stdout, screen.as_bytes());
        }
        let offline = Process::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .args(["host", action, "--help"])
            .env_clear()
            .env("HOME", home.path())
            .env("RUST_PASEO_HELP_STYLE", "clap")
            .current_dir(home.path())
            .output()
            .unwrap();
        assert!(offline.status.success() && offline.stderr.is_empty());
        let parser = String::from_utf8(offline.stdout).unwrap();
        assert!(parser.contains("Usage: rust-paseo host ") && parser.contains("--quiet"));
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn binary_help_version_and_parser_errors_do_not_touch_home() {
    let home = tempfile::tempdir().unwrap();
    for argv in [
        vec!["--help"],
        vec!["--version"],
        vec!["-v"],
        vec!["-V"],
        vec!["agent", "logs", "--help"],
        vec!["workspace", "ls", "--help"],
    ] {
        let result = binary(home.path(), &argv);
        assert!(
            result.status.success(),
            "{:?}: {}",
            argv,
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(result.stderr.is_empty());
        assert!(!result.stdout.is_empty());
    }
    assert_eq!(
        binary(home.path(), &["logs", "id", "--tail", "-1"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn binary_missing_daemon_fails_explicitly_with_clean_machine_stdout() {
    let home = tempfile::tempdir().unwrap();
    let result = binary(
        home.path(),
        &[
            "inspect",
            "fixture",
            "--json",
            "--home",
            home.path().to_str().unwrap(),
        ],
    );
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    let error: Value = serde_json::from_slice(&result.stderr).unwrap();
    assert_eq!(error["error"]["code"], "DAEMON_NOT_RUNNING");
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn missing_values_follow_the_public_signature_before_discovery() {
    let home = tempfile::tempdir().unwrap();
    for (argv, option) in [
        (vec!["--host"], "--host <host>"),
        (vec!["clone", "--host"], "--host <host>"),
        (vec!["--json", "usage", "-o"], "-o, --format <format>"),
        (vec!["agent", "wait", "--home"], "--home <path>"),
        (vec!["daemon", "config", "set", "--home"], "--home <path>"),
        (
            vec!["hub", "permissions", "grant", "--host"],
            "--host <host>",
        ),
        (vec!["plugin", "add", "--home"], "--home <path>"),
        (
            vec!["--home", "provider", "schedule", "ls", "--host"],
            "--host <host>",
        ),
        (vec!["-o"], "-o, --format <format>"),
        (
            vec!["--home", "./home", "agent", "ls", "--home"],
            "--home <path>",
        ),
        (
            vec!["--home=agent", "host", "add", "--label"],
            "--label <name>",
        ),
        (
            vec!["--home", "host", "run", "--label"],
            "--label <key=value>",
        ),
        (vec!["agent", "run", "--name"], "--name <name>"),
        (
            vec!["onboard", "--allowed-hosts"],
            "--allowed-hosts <hosts>",
        ),
        (vec!["host", "update", "--meta"], "--meta <key=value>"),
        (
            vec!["daemon", "--json", "stop", "--kill-timeout"],
            "--kill-timeout <seconds>",
        ),
    ] {
        let proc = binary(home.path(), &argv);
        assert_eq!(proc.status.code(), Some(1), "{argv:?}");
        assert!(proc.stdout.is_empty());
        assert_eq!(
            proc.stderr,
            format!("error: option '{option}' argument missing\n").as_bytes(),
            "{argv:?}"
        );
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn missing_value_translation_preserves_other_parser_errors() {
    let home = tempfile::tempdir().unwrap();
    for argv in [
        vec!["--format=bad", "--home"],
        vec!["--format=", "--format"],
        vec!["--format", "", "-o"],
        vec!["--unknown", "--host"],
        vec!["--home", "--host"],
        vec!["--home", "--home"],
        vec!["--", "--format"],
        vec!["not-a-command", "--host"],
        vec!["agent", "not-a-command", "--host"],
        vec!["daemon", "config", "set", "--host"],
        vec!["schedule", "ls", "--format"],
        vec!["hub", "permissions", "--host"],
        vec!["plugin", "init", "--home"],
        vec!["provider", "--unknown", "--host"],
        vec!["worktree", "--", "--home"],
        vec!["schedule", "ls", "extra", "--home"],
        vec!["clone", "--format=", "--home"],
        vec!["clone", "--home", "complete"],
        vec!["daemon", "restart", "--kill-timeout"],
        vec!["doctor", "--offline", "--home"],
        vec!["agent", "ls", "--format", "--help"],
    ] {
        let proc = binary(home.path(), &argv);
        assert_eq!(proc.status.code(), Some(2), "{argv:?}");
        assert!(proc.stdout.is_empty());
        assert!(
            !String::from_utf8_lossy(&proc.stderr).contains("argument missing"),
            "{argv:?}"
        );
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn commander_reports_the_first_missing_public_operand() {
    let home = tempfile::tempdir().unwrap();
    for (argv, name) in [
        (vec!["host", "add"], "connection"),
        (vec!["host", "update"], "registration-id"),
        (vec!["agent", "run"], "prompt"),
        (vec!["--home", "host", "send"], "id"),
        (vec!["agent", "import", "--provider", "pi"], "id"),
        (vec!["workspace", "archive"], "workspace-id"),
        (vec!["project", "delete"], "project-id"),
    ] {
        let proc = binary(home.path(), &argv);
        assert_eq!(proc.status.code(), Some(1), "{argv:?}");
        assert!(proc.stdout.is_empty());
        assert_eq!(
            proc.stderr,
            format!("error: missing required argument '{name}'\n").as_bytes(),
            "{argv:?}"
        );
    }
    for argv in [vec!["import"], vec!["agent", "import", "example"]] {
        let proc = binary(home.path(), &argv);
        assert_eq!(proc.status.code(), Some(1));
        assert!(proc.stdout.is_empty());
        assert_eq!(
            proc.stderr,
            b"error: required option '--provider <provider>' not specified\n"
        );
    }
    let proc = binary(home.path(), &["agent", "send", "example"]);
    assert_eq!(proc.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&proc.stderr).contains("missing required argument 'id'"));
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn public_syntax_checks_local_options_without_dispatching_actions() {
    let home = tempfile::tempdir().unwrap();
    for argv in [
        vec!["--home", ".", "ls", "--label", "broken", "--json"],
        vec![
            "--home", ".", "agent", "ls", "--json", "--quiet", "--label", "=x=y",
        ],
        vec![
            "--home",
            ".",
            "agent",
            "ls",
            "--json",
            "--label",
            "   =value",
        ],
    ] {
        let out = binary(home.path(), &argv);
        assert_eq!(out.status.code(), Some(1), "{argv:?}");
        assert!(out.stdout.is_empty());
        let error: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(error["error"]["code"], "INVALID_LABEL");
        assert_eq!(
            error["error"]["details"],
            "Labels must include a non-empty key in key=value format"
        );
        assert!(!home.path().join("cli-client-id").exists());
    }
    let behavior = "error: option '--behavior <behavior>' argument 'later' is invalid. Allowed choices are queue, steer, interrupt.\n";
    let protocol = "error: option '--protocol <protocol>' argument 'ftp' is invalid. Allowed choices are https, ssh.\n";
    for (argv, expected) in [
        (
            vec!["unlisted-cmd"],
            "error: unknown command 'unlisted-cmd'\n",
        ),
        (vec!["--new-flag"], "error: unknown option '--new-flag'\n"),
        (
            vec!["--new-flag=hidden"],
            "error: unknown option '--new-flag'\n",
        ),
        (
            vec!["--home", "private", "send", "--behavior", "later"],
            behavior,
        ),
        (
            vec!["agent", "send", "id", "private", "--behavior=later"],
            behavior,
        ),
        (
            vec![
                "--home",
                "send",
                "agent",
                "--format=json",
                "send",
                "--behavior=later",
            ],
            behavior,
        ),
        (vec!["clone", "--protocol", "ftp"], protocol),
        (vec!["--json", "clone", "--protocol=ftp"], protocol),
    ] {
        let out = binary(home.path(), &argv);
        assert_eq!(out.status.code(), Some(1), "{argv:?}");
        assert!(out.stdout.is_empty());
        assert_eq!(out.stderr, expected.as_bytes(), "{argv:?}");
    }
    for argv in [
        vec!["clone", "--protocol", "ssh"],
        vec!["clone", "--protocol=https"],
        vec!["clone", "--", "--protocol", "ftp"],
        vec!["unknown", "clone", "--protocol", "ftp"],
        vec!["agent", "send", "--unknown", "--behavior", "later"],
        vec!["--format", "bad", "send", "--behavior", "later"],
        vec![
            "--home",
            "send",
            "--format=bad",
            "agent",
            "send",
            "--behavior=later",
        ],
    ] {
        let out = binary(home.path(), &argv);
        assert_eq!(out.status.code(), Some(2), "{argv:?}");
        assert!(!String::from_utf8_lossy(&out.stderr).contains("Allowed choices"));
    }
    for command in [
        ["send", "--behavior", "private/value"],
        ["clone", "--protocol", "private/value"],
    ] {
        let out = binary(home.path(), &command);
        assert_eq!(out.status.code(), Some(1));
        let text = String::from_utf8(out.stderr).unwrap();
        assert!(text.contains("<redacted>") && !text.contains("private"));
    }
    for (argv, expected) in [
        (
            vec!["clone"],
            "required option '--dir <path>' not specified",
        ),
        (
            vec!["--quiet", "heartbeat", "create"],
            "required option '--cron <expr>' not specified",
        ),
        (
            vec!["workspace", "create"],
            "required option '--isolation <local|worktree>' not specified",
        ),
        (vec!["hooks"], "missing required argument 'agent'"),
        (vec!["plugin", "add"], "missing required argument 'source'"),
        (
            vec!["daemon", "config", "set"],
            "missing required argument 'path'",
        ),
        (
            vec!["--home", "plugin", "agent", "open"],
            "missing required argument 'agent-id'",
        ),
        (
            vec!["agent", "update", "--label"],
            "option '--label <label>' argument missing",
        ),
        (
            vec!["hub", "deploy", "-p"],
            "option '-p, --project <slug>' argument missing",
        ),
        (
            vec!["hub", "run", "--input"],
            "option '-i, --input <name=value>' argument missing",
        ),
        (
            vec!["workspace", "create", "--project"],
            "option '--project <id>' argument missing",
        ),
        (
            vec!["plugin", "update", "--version"],
            "option '--version <version>' argument missing",
        ),
        (
            vec!["permit", "allow", "--input"],
            "option '--input <json>' argument missing",
        ),
        (
            vec!["schedule", "create", "--target"],
            "option '--target <target>' argument missing",
        ),
        (
            vec!["daemon", "start", "--port"],
            "option '--port <port>' argument missing",
        ),
    ] {
        let proc = binary(home.path(), &argv);
        assert_eq!(proc.status.code(), Some(1), "{argv:?}");
        assert!(proc.stdout.is_empty());
        assert_eq!(
            proc.stderr,
            format!("error: {expected}\n").as_bytes(),
            "{argv:?}"
        );
    }
    for argv in [
        vec!["clone", "--dir", ".", "repo"],
        vec!["clone", "--dir="],
        vec!["agent", "open", "id"],
        vec!["plugin", "add", "source"],
        vec!["hub", "permissions", "grant", "name"],
        vec!["heartbeat", "create", "--cron", "value"],
        vec!["schedule", "create", "--model"],
        vec!["schedule", "update", "--target"],
        vec!["--bad", "plugin", "install"],
        vec!["agent", "open", "--", "--server"],
        vec!["daemon", "start", "--bogus", "--port"],
        vec!["daemon", "status", "--port"],
        vec!["workspace", "create", "-p"],
        vec!["hub", "run", "--api-key", "private", "--project"],
        vec!["hub", "unknown", "--api-key"],
    ] {
        let proc = binary(home.path(), &argv);
        assert_eq!(proc.status.code(), Some(2), "{argv:?}");
        assert!(proc.stdout.is_empty());
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn public_leaf_help_keeps_shortcuts_distinct_from_nested_actions() {
    let home = tempfile::tempdir().unwrap();
    for path in "ls import logs stop inspect archive status agent.ls agent.import agent.logs agent.stop agent.inspect agent.archive daemon.status daemon.stop project.ls project.create project.rename project.delete workspace.ls".split_whitespace() {
        let mut words: Vec<_> = path.split('.').collect();
        let nested = words.len() == 2;
        let action = words.pop().unwrap();
        let mut argv = words.clone();
        argv.extend([action, "--help"]);
        let out = binary(home.path(), &argv);
        assert!(out.status.success() && out.stderr.is_empty(), "{path}");
        let screen = std::str::from_utf8(&out.stdout).unwrap();
        assert!(screen.starts_with(&format!("Usage: paseo {} [options]",path.replace('.', " "))));
        assert_eq!(screen.contains("--quiet"), !nested);
        assert_eq!(screen.contains("--json"), path != "agent.logs");
        for suffix in [vec![action,"-h"], vec!["help",action], vec![action,"--format=json","--help"]] {
            let mut args = vec!["--home","./home"];
            args.extend(&words);
            args.extend(suffix);
            let short = binary(home.path(), &args);
            assert!(short.status.success() && short.stderr.is_empty(), "{args:?}");
            assert_eq!(short.stdout, out.stdout, "{args:?}");
        }
        let native = Process::new(env!("CARGO_BIN_EXE_rust-paseo")).args(argv)
            .env_clear().env("HOME", home.path()).env("RUST_PASEO_HELP_STYLE", "clap")
            .current_dir(home.path()).output().unwrap();
        assert!(native.status.success() && native.stderr.is_empty());
        let native = std::str::from_utf8(&native.stdout).unwrap();
        assert!(native.contains("Usage: rust-paseo ") && native.contains("--quiet"));
    }
    let projects = binary(home.path(), &["project", "--help"]);
    assert!(projects.status.success() && projects.stderr.is_empty());
    assert!(
        std::str::from_utf8(&projects.stdout)
            .unwrap()
            .contains("rename [options] <project-id> [name]")
    );
    for (args, code) in [
        (
            vec!["project", "create", "--host", "127.0.0.1:1"],
            "MISSING_PATH",
        ),
        (vec!["project", "rename", "id"], "MISSING_NAME"),
        (vec!["project", "rename", "id", "   "], "MISSING_NAME"),
        (
            vec!["project", "rename", "id", "new", "--reset"],
            "INVALID_OPTIONS",
        ),
    ] {
        let out = binary(home.path(), &[&["--json"][..], &args].concat());
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(out.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&out.stderr).unwrap()["error"]["code"],
            code
        );
    }
    for args in [
        vec!["project", "rename", "id", "name", "extra"],
        vec![
            "--json", "project", "rename", "id", "--format", "json", "name", "extra",
        ],
    ] {
        let out = binary(home.path(), &args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(out.stdout.is_empty());
        assert_eq!(
            out.stderr,
            b"error: too many arguments for 'rename'. Expected 2 arguments but got 3.\n"
        );
    }
    let unknown = binary(
        home.path(),
        &["project", "rename", "id", "name", "--oops", "extra"],
    );
    assert!(!unknown.status.success());
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("--oops"));
    let group = binary(home.path(), &["agent", "--help"]);
    assert_eq!(
        binary(home.path(), &["agent", "--help", "ls"]).stdout,
        group.stdout
    );
    let bad = binary(
        home.path(),
        &["agent", "ls", "--host=a", "--host=b", "--help"],
    );
    assert_eq!(bad.status.code(), Some(1));
    assert!(bad.stdout.is_empty());
    assert_eq!(
        bad.stderr,
        b"Error: Conflicting duplicate --host selectors.\n"
    );
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}
