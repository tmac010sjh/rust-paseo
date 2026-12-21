use super::*;
use std::ffi::OsString;

fn parse(args: &[&str]) -> Cli {
    Cli::try_parse_from(std::iter::once("rust-paseo").chain(args.iter().copied())).unwrap()
}

#[test]
fn format_and_global_selector_recovery_cover_aliases_and_positions() {
    assert_eq!(parse(&["ls"]).global.effective_format(), Format::Table);
    assert_eq!(
        parse(&["ls", "--json"]).global.effective_format(),
        Format::Json
    );
    assert_eq!(
        parse(&["ls", "--format", "yaml"]).global.format,
        Format::Yaml
    );
    assert_eq!(parse(&["ls", "-o", "cli"]).global.format, Format::Table);

    for args in [
        &["--home=/tmp/one", "--host=ws://one", "ls"][..],
        &["ls", "--home", "/tmp/one", "--host", "ws://one"][..],
        &["ls", "--home=/tmp/one", "--host", "ws://one"][..],
    ] {
        let cli = parse(args);
        assert_eq!(cli.global.home, [std::path::PathBuf::from("/tmp/one")]);
        assert_eq!(cli.global.host, [String::from("ws://one")]);
    }
    let cli = Cli::try_parse_from([
        OsString::from("rust-paseo"),
        OsString::from("run"),
        OsString::from("--"),
        OsString::from("--home"),
    ])
    .unwrap();
    assert_eq!(cli.global.home, [] as [PathBuf; 0]);
    let Command::Run(args) = cli.command else {
        panic!()
    };
    assert_eq!(args.prompt, "--home");
}

#[test]
fn normalized_agent_namespace_maps_every_command() {
    let run = RunArgs {
        prompt: "p".into(),
        provider: None,
        model: None,
        thinking: None,
        mode: None,
        title: None,
        cwd: None,
        workspace: None,
        new_workspace: None,
        worktree: None,
        worktree_mode: None,
        worktree_slug: None,
        new_branch: None,
        base: None,
        branch: None,
        pr_number: None,
        forge: None,
        image: vec![],
        env: vec![],
        label: vec![],
        no_wait: false,
        wait_timeout: None,
        output_schema: None,
    };
    let commands = [
        AgentCommand::Run(Box::new(run)),
        AgentCommand::Ls(ListArgs::default()),
        AgentCommand::Logs(LogsArgs {
            id: "x".into(),
            follow: false,
            tail: None,
            filter: None,
            since: None,
        }),
        AgentCommand::Inspect(IdArgs { id: "x".into() }),
        AgentCommand::Send(SendArgs {
            id: "x".into(),
            prompt: PromptArgs {
                prompt_argument: Some("p".into()),
                prompt: None,
                prompt_file: None,
            },
            image: vec![],
            behavior: None,
            no_wait: true,
        }),
        AgentCommand::Stop(StopArgs {
            id: Some("x".into()),
            all: false,
            cwd: None,
        }),
        AgentCommand::Archive(ArchiveArgs {
            id: "x".into(),
            force: true,
        }),
        AgentCommand::Import(ImportArgs {
            id: "x".into(),
            provider: "pi".into(),
            cwd: None,
            label: vec![],
        }),
    ];
    for command in commands {
        assert!(!matches!(
            Command::Agent { command }.normalized(),
            Command::Agent { .. }
        ));
    }
    assert!(matches!(Command::Status.normalized(), Command::Status));
}

#[test]
fn value_parsers_accept_valid_values_and_reject_bad_boundaries() {
    assert_eq!(
        parse_key_value(" key = value=tail ").unwrap(),
        ("key".into(), " value=tail ".into())
    );
    assert_eq!(parse_key_value("key=").unwrap(), ("key".into(), "".into()));
    assert_eq!(
        parse_key_value("missing").unwrap_err(),
        "expected key=value"
    );
    assert_eq!(
        parse_key_value(" =value").unwrap_err(),
        "key must not be empty"
    );

    for (text, expected) in [("1", 1.0), ("0.25", 0.25), ("2.5", 2.5)] {
        assert_eq!(parse_seconds(text).unwrap(), expected);
    }
    for text in ["0", "-1", "NaN", "inf", "-inf", "bad", " 2 "] {
        assert!(parse_seconds(text).is_err(), "accepted {text}");
    }
}

#[test]
fn parser_rejects_missing_subcommands_and_accepts_full_structural_matrix() {
    assert!(Cli::try_parse_from(["rust-paseo"]).is_err());
    assert!(Cli::try_parse_from(["rust-paseo", "ls", "--unknown"]).is_err());
    let cli = parse(&[
        "run",
        "prompt",
        "--provider",
        "pi/model",
        "--new-workspace",
        "worktree",
        "--mode",
        "default",
        "--worktree-mode",
        "checkout-pr",
        "--pr-number",
        "7",
        "--forge",
        "github",
        "--image",
        "/tmp/a.png",
        "--env",
        "A=B",
        "--label",
        "L=V",
        "--wait-timeout",
        "5s",
        "--output-schema",
        "{}",
        "--no-wait",
    ]);
    let Command::Run(args) = cli.command else {
        panic!()
    };
    assert_eq!(args.provider.as_deref(), Some("pi/model"));
    assert_eq!(args.pr_number, Some(7));
    assert!(args.no_wait);
    let cli = parse(&[
        "daemon",
        "restart",
        "--timeout",
        "1.5",
        "--listen",
        "127.0.0.1:1",
        "--force",
        "--kill-timeout",
        "2",
    ]);
    assert!(
        matches!(cli.command, Command::Daemon { command: DaemonCommand::Restart { timeout, force: true, kill_timeout, .. } } if timeout == 1.5 && kill_timeout == 2.0)
    );
}
