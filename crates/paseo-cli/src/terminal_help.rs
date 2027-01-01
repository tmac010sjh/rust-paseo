//! Commander-style help and syntax errors for supported command groups.
use std::{ffi::OsString, io::Write, process::ExitCode};

const HOST: &str = "Explicit daemon endpoint: host:port, TCP, socket, SSH, or pairing URL (default: local home). For TLS, use wss://host:port.";
const PROJECTS: &[(&str, &str)] = &[
    ("create [options] [path]", "Register a project directory"),
    ("ls [options]", "List projects"),
    (
        "rename [options] <project-id> [name]",
        "Set a project's user-visible name",
    ),
    (
        "delete [options] <project-id>",
        "Delete a project and its workspaces",
    ),
];
const HOSTS: &[(&str, &str)] = &[
    (
        "ls [options]",
        "List saved hosts, including disabled and failed entries",
    ),
    ("add [options] <connection>", ""),
    ("update [options] <registration-id>", ""),
    ("inspect [options] <registration-id>", ""),
    ("enable [options] <registration-id>", ""),
    ("disable [options] <registration-id>", ""),
    ("rm [options] <registration-id>", ""),
];
const TERMINAL: &[(&str, &str)] = &[
    ("ls [options]", "List terminals"),
    ("create [options]", "Create a terminal"),
    ("kill [options] <terminal-id>", "Kill a terminal"),
    ("capture [options] <terminal-id>", "Capture terminal output"),
    (
        "send-keys [options] <terminal-id> <keys...>",
        "Send keys to a terminal",
    ),
];
const SCRIPT: &[(&str, &str)] = &[
    ("ls [options]", "List configured workspace scripts"),
    (
        "start [options] <name>",
        "Start a configured workspace script",
    ),
    ("stop [options] <name>", "Stop a running workspace script"),
];
fn section(name: &str, rows: &[(&str, &str)], width: usize) {
    if rows.is_empty() {
        return;
    }
    println!("\n{name}:");
    for (label, description) in rows {
        if description.is_empty() {
            println!("  {label}");
            continue;
        }
        print!("  {label:width$}  ");
        let mut col = width + 4;
        for word in description.split_whitespace() {
            if width + 4 <= 40 && col > width + 4 && col + 1 + word.len() >= 80 {
                print!("\n{:indent$}", "", indent = width + 4);
                col = width + 4;
            }
            if col > width + 4 {
                print!(" ");
                col += 1;
            }
            print!("{word}");
            col += word.len();
        }
        println!();
    }
}

const JSON: Row = ("--json", "Output in JSON format");
const TARGET: [Row; 2] = [
    ("--host <host>", HOST),
    (
        "--home <path>",
        "Select a local daemon home (default: ~/.paseo)",
    ),
];
const VERSION: Row = ("-v, --version", "output the version number");
const HELP: Row = ("-h, --help", "display help for command");

fn format_options(options: &mut Vec<Row>, include_json: bool) {
    options.push((
        "-o, --format <format>",
        r#"output format: table, json, yaml (default: "table")"#,
    ));
    if include_json {
        options.push(("--json", "output in JSON format (alias for --format json)"));
    }
    options.extend([
        ("-q, --quiet", "minimal output (IDs only)"),
        ("--no-headers", "omit table headers"),
        ("--no-color", "disable colored output"),
    ]);
}

fn help(group: &str, action: Option<&str>) -> Option<ExitCode> {
    let mut options = vec![];
    let mut args = vec![];
    let mut commands = vec![];
    let (menu, summary) = match group {
        "project" => (PROJECTS, "Manage projects"),
        "terminal" => (TERMINAL, "Manage workspace terminals"),
        "script" => (SCRIPT, "Manage configured workspace scripts"),
        "host" => (HOSTS, "Manage hosts connected to the selected daemon"),
        _ => return None,
    };
    let (usage, description) = if let Some(action) = action {
        let item = menu
            .iter()
            .find(|(usage, _)| usage.split_whitespace().next() == Some(action))?;
        if group == "project" {
            match action {
                "create" => args.push(("path", "Project directory (default: current directory)")),
                "rename" => {
                    args.extend([("project-id", "Project id"), ("name", "New project name")]);
                    options.push((
                        "--reset",
                        "Clear the custom name and use the directory name",
                    ));
                }
                "delete" => args.push(("project-id", "Project id")),
                _ => {}
            }
        } else if group == "host" {
            match action {
                "add" => options.extend([
                    ("--label <name>", ""),
                    ("--meta <key=value>", "Set metadata (default: [])"),
                ]),
                "update" => options.extend([
                    ("--label <name>", ""),
                    ("--connection <connection>", ""),
                    ("--replace-identity", "Accept a new destination identity"),
                    (
                        "--meta <key=value>",
                        "Replace supplied metadata keys (default: [])",
                    ),
                    ("--remove-meta <key>", "Remove a metadata key (default: [])"),
                ]),
                _ => {}
            }
        } else if group == "script" {
            options.extend([
                (
                    "--cwd <path>",
                    "Workspace directory (default: current directory)",
                ),
                (
                    "--workspace <workspace-id>",
                    "Workspace ID (required when a directory has multiple workspaces)",
                ),
            ]);
        } else if matches!(action, "ls" | "create") {
            if action == "ls" {
                options.push(("--all", "List terminals across all workspaces"));
            }
            options.extend([
                ("--workspace <id>", "Workspace ID"),
                ("--cwd <path>", "Working directory"),
            ]);
            if action == "create" {
                options.push(("--name <name>", "Terminal name"));
            }
        } else {
            args.push(("terminal-id", "Terminal ID, ID prefix, or name"));
            if action == "capture" {
                options.extend([
                    ("--start <n>", "Capture start line"),
                    ("--end <n>", "Capture end line"),
                    (
                        "-S, --scrollback",
                        "Capture from the beginning of scrollback",
                    ),
                    ("--ansi", "Preserve ANSI escape codes"),
                ]);
            } else if action == "send-keys" {
                args.push(("keys", "Keys to send"));
                options.push((
                    "-l, --literal",
                    "Send raw keys without interpreting special tokens",
                ));
            }
        }
        options.push(JSON);
        *item
    } else {
        commands.extend_from_slice(menu);
        commands.push(("help [command]", "display help for command"));
        format_options(&mut options, true);
        ("[options] [command]", summary)
    };
    options.extend(TARGET);
    if action.is_none() {
        options.push(VERSION);
    }
    options.push(HELP);
    render(
        &format!("{group} {usage}"),
        description,
        &args,
        &options,
        &commands,
    )
}

type Row = (&'static str, &'static str);

fn render(
    usage: &str,
    description: &str,
    args: &[Row],
    options: &[Row],
    commands: &[Row],
) -> Option<ExitCode> {
    let width = commands
        .iter()
        .chain(args)
        .chain(options)
        .map(|r| r.0.len())
        .max()?;
    println!("Usage: paseo {usage}");
    if !description.is_empty() {
        println!("\n{description}");
    }
    section("Arguments", args, width);
    section("Options", options, width);
    section("Commands", commands, width);
    Some(ExitCode::SUCCESS)
}

// Top-level agent shortcuts inherit format controls, while the corresponding
// nested actions have only their own options in the public CLI.
fn leaf_help(group: &str, action: Option<&str>, conflict: Option<&str>) -> Option<ExitCode> {
    let nested = matches!(group, "agent" | "daemon" | "workspace");
    let name = if nested { action? } else { group };
    let mut args = vec![];
    let mut options = vec![];
    let mut synopsis = "[options]";
    let description = match (group, name) {
        ("daemon" | "status", "status") => "Observe the selected daemon and its published endpoint",
        ("daemon", "stop") => "Stop the selected daemon",
        ("workspace", "ls") => {
            options.push(("--background", "Include background workspaces"));
            "List active workspaces"
        }
        ("agent" | "ls", "ls") => {
            options.extend([
                ("-a, --all", "Include archived and background agents"),
                ("-g, --global", "List agents across all directories"),
                (
                    "--background",
                    "Include background agents and agents in background workspaces",
                ),
                (
                    "--label <key=value>",
                    "Filter by label (can be used multiple times) (default: [])",
                ),
                ("--thinking <id>", "Filter by thinking option ID"),
            ]);
            "List agents. By default excludes archived agents."
        }
        ("agent" | "logs", "logs") => {
            synopsis = "[options] <id>";
            args.push(("id", "Agent ID (or prefix)"));
            options.extend([
                ("-f, --follow", "Follow log output (streaming)"),
                ("--tail <n>", "Show last n entries"),
                (
                    "--filter <type>",
                    "Filter by event type (tools, text, errors, permissions)",
                ),
                ("--since <time>", "Show logs since timestamp"),
            ]);
            "View agent activity/timeline"
        }
        ("agent" | "stop", "stop") => {
            synopsis = "[options] [id]";
            args.push((
                "id",
                "Agent ID (or prefix) - optional if --all or --cwd specified",
            ));
            options.extend([
                ("--all", "Stop all agents"),
                ("--cwd <path>", "Stop all agents in directory"),
            ]);
            "Interrupt an agent if it is running (no-op for idle agents)"
        }
        ("agent" | "import", "import") => {
            synopsis = "[options] <id>";
            args.push(("id", "Provider session/thread ID to import"));
            options.extend([
                ("--provider <provider>", "Agent provider id"),
                (
                    "--cwd <path>",
                    "Working directory for providers that require it",
                ),
                (
                    "--label <key=value>",
                    "Add label(s) to the agent (can be used multiple times) (default: [])",
                ),
            ]);
            "Import an existing provider session as a Paseo agent"
        }
        ("agent" | "inspect", "inspect") => {
            synopsis = "[options] <id>";
            args.push(("id", "Agent ID (or prefix)"));
            "Show detailed information about an agent"
        }
        ("agent" | "archive", "archive") => {
            synopsis = "[options] <id>";
            args.push(("id", "Agent ID, prefix, or name"));
            options.push((
                "--force",
                "Force archive running agent (interrupts active run first)",
            ));
            "Archive an agent (soft-delete)"
        }
        _ => return None,
    };
    if let Some(flag) = conflict {
        eprintln!("Error: Conflicting duplicate {flag} selectors.");
        return Some(ExitCode::FAILURE);
    }
    if name != "logs" {
        options.push(JSON);
    }
    options.extend(TARGET);
    if group == "daemon" && name == "stop" {
        options.extend([
            (
                "--timeout <seconds>",
                "Graceful exit deadline (default: 15)",
            ),
            ("--force", "Permit forced local process cleanup"),
            (
                "--keep-terminals",
                "Leave terminals running; the next daemon started for this home takes them back",
            ),
            (
                "--kill-timeout <seconds>",
                "Forced exit deadline (default: 3)",
            ),
        ]);
    }
    let path = if nested {
        format!("{group} {name}")
    } else {
        format_options(&mut options, name == "logs");
        options.push(VERSION);
        name.to_owned()
    };
    options.push(HELP);
    render(
        &format!("{path} {synopsis}"),
        description,
        &args,
        &options,
        &[],
    )
}

// Commander parses root selectors and selectors following the group in
// separate scopes, even when a help or version flag short-circuits execution.
fn diagnostic_args<'a>(args: &[&'a str]) -> (Option<&'a str>, Option<&'static str>) {
    let (mut home, mut host, mut action) = (None, None, None);
    let mut words = args.iter().copied();
    while let Some(word) = words.next() {
        let (flag, inline) = match word.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (word, None),
        };
        let (name, slot) = match flag {
            "--home" => ("--home", &mut home),
            "--host" => ("--host", &mut host),
            "-o" | "--format" => {
                if inline.is_none() {
                    words.next();
                }
                continue;
            }
            _ => {
                if action.is_none() && !word.starts_with('-') && word != "help" {
                    action = Some(word);
                }
                continue;
            }
        };
        if let Some(value) = inline.or_else(|| words.next())
            && slot.replace(value).is_some_and(|old| old != value)
        {
            return (action, Some(name));
        }
    }
    (action, None)
}

// For surplus rename operands, count positional values only. Leave ambiguous
// forms and earlier option errors to clap.
fn extra_rename_args(rest: &[&str], error: &clap::Error) -> Option<usize> {
    use clap::error::{ContextKind, ContextValue};
    let ContextValue::String(rejected) = error.get(ContextKind::InvalidArg)? else {
        return None;
    };
    let mut words = rest.iter().copied();
    let mut positionals = Vec::new();
    while let Some(word) = words.next() {
        match word {
            "--home" | "--host" | "-o" | "--format" => {
                words.next()?;
            }
            "--json" | "-q" | "--quiet" | "--no-color" | "--no-headers" | "--reset" => (),
            flag if flag.starts_with('-') => return None,
            value => positionals.push(value),
        }
    }
    match positionals.as_slice() {
        ["rename", _, _, extra, ..] if extra == rejected => Some(positionals.len() - 1),
        _ => None,
    }
}

// Only translate clap diagnostics. Successful actions always follow the typed parser.
pub(super) fn diagnostic(argv: &[OsString], error: &clap::Error) -> Option<ExitCode> {
    use clap::error::ErrorKind;
    let args = argv
        .iter()
        .skip(1)
        .map(|s| s.to_str())
        .collect::<Option<Vec<_>>>()?;
    let mut words = args.iter().copied().peekable();
    while let Some(&word) = words.peek() {
        match word {
            "--home" | "--host" | "-o" | "--format" => {
                words.next();
                words.next()?;
            }
            "--json" | "-q" | "--quiet" | "--no-color" | "--no-headers" => {
                words.next();
            }
            s if s.starts_with("--") && s.contains('=') => {
                words.next();
            }
            _ => break,
        }
    }
    let root_help = words.peek() == Some(&"help");
    if root_help {
        words.next();
    }
    let group = words.next()?;
    let root = &args[..args.len() - words.len() - 1];
    let rest: Vec<_> = words.take_while(|s| *s != "--").collect();
    if group == "project"
        && !root_help
        && error.kind() == ErrorKind::UnknownArgument
        && let Some(n) = extra_rename_args(&rest, error)
    {
        eprintln!("error: too many arguments for 'rename'. Expected 2 arguments but got {n}.");
        return Some(ExitCode::FAILURE);
    }
    if error.kind() == ErrorKind::DisplayHelp {
        // Offline generators need the complete inherited option schema.
        if std::env::var("RUST_PASEO_HELP_STYLE").as_deref() == Ok("clap") {
            return None;
        }
        if !matches!(group, "host" | "terminal" | "script") {
            // Later words cannot redirect an already requested group help.
            let before_help = rest.split(|w| matches!(*w, "--help" | "-h")).next()?;
            let (action, conflict) = diagnostic_args(before_help);
            let conflict = diagnostic_args(root).1.or(conflict);
            if matches!(group, "project" | "onboard") {
                if let Some(flag) = conflict {
                    eprintln!("Error: Conflicting duplicate {flag} selectors.");
                    return Some(ExitCode::FAILURE);
                }
                if group == "onboard" {
                    if std::io::stdout()
                        .lock()
                        .write_all(paseo_cli::onboard::HELP.as_bytes())
                        .is_err()
                    {
                        let _ = writeln!(std::io::stderr().lock(), "Error: Cannot write output");
                        return Some(ExitCode::FAILURE);
                    }
                    return Some(ExitCode::SUCCESS);
                }
                return help(group, action);
            }
            return leaf_help(group, action, conflict);
        }
    } else if !matches!(group, "terminal" | "script") {
        return None;
    }
    let (action, conflict) = diagnostic_args(&rest);
    match error.kind() {
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            if let Some(flag) = diagnostic_args(root).1.or(conflict) =>
        {
            eprintln!("Error: Conflicting duplicate {flag} selectors.");
        }
        ErrorKind::DisplayHelp => return help(group, action),
        ErrorKind::DisplayVersion => {
            println!("{}", paseo_protocol::PROTOCOL_BASELINE_VERSION);
            return Some(ExitCode::SUCCESS);
        }
        ErrorKind::MissingRequiredArgument => {
            let arg = match action? {
                "kill" | "capture" => "terminal-id",
                "send-keys" if rest.iter().filter(|s| !s.starts_with('-')).count() > 1 => "keys",
                "send-keys" => "terminal-id",
                "start" | "stop" => "name",
                _ => return None,
            };
            eprintln!("error: missing required argument '{arg}'");
        }
        ErrorKind::ArgumentConflict
            if group == "terminal" && action == Some("ls") && rest.contains(&"--all") =>
        {
            let option = if rest.contains(&"--cwd") {
                "--cwd <path>"
            } else {
                "--workspace <id>"
            };
            eprintln!("error: option '--all' cannot be used with option '{option}'");
        }
        ErrorKind::InvalidValue => {
            let flag = match *rest.last()? {
                "-o" | "--format" => "-o, --format <format>",
                "--host" => "--host <host>",
                "--home" => "--home <path>",
                "--workspace" if group == "script" => "--workspace <workspace-id>",
                "--workspace" => "--workspace <id>",
                "--name" => "--name <name>",
                "--cwd" => "--cwd <path>",
                "--start" => "--start <n>",
                "--end" => "--end <n>",
                _ => return None,
            };
            eprintln!("error: option '{flag}' argument missing");
        }
        _ => return None,
    }
    Some(ExitCode::FAILURE)
}
