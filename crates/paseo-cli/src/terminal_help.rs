//! Commander-style help and syntax errors for supported command groups.
use std::{ffi::OsString, process::ExitCode};

const HOST: &str = "Explicit daemon endpoint: host:port, TCP, socket, SSH, or pairing URL (default: local home). For TLS, use wss://host:port.";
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

fn help(group: &str, action: Option<&str>) -> Option<ExitCode> {
    let mut options = vec![];
    let mut args = vec![];
    let mut commands = vec![];
    let (menu, summary) = match group {
        "terminal" => (TERMINAL, "Manage workspace terminals"),
        "script" => (SCRIPT, "Manage configured workspace scripts"),
        "host" => (HOSTS, "Manage hosts connected to the selected daemon"),
        _ => return None,
    };
    let (usage, description) = if let Some(action) = action {
        let item = menu
            .iter()
            .find(|(usage, _)| usage.split_whitespace().next() == Some(action))?;
        if group == "host" {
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
        options.push(("--json", "Output in JSON format"));
        *item
    } else {
        commands.extend_from_slice(menu);
        commands.push(("help [command]", "display help for command"));
        options.extend([
            (
                "-o, --format <format>",
                "output format: table, json, yaml (default: \"table\")",
            ),
            ("--json", "output in JSON format (alias for --format json)"),
            ("-q, --quiet", "minimal output (IDs only)"),
            ("--no-headers", "omit table headers"),
            ("--no-color", "disable colored output"),
        ]);
        ("[options] [command]", summary)
    };
    options.extend([
        ("--host <host>", HOST),
        (
            "--home <path>",
            "Select a local daemon home (default: ~/.paseo)",
        ),
    ]);
    if action.is_none() {
        options.push(("-v, --version", "output the version number"));
    }
    options.push(("-h, --help", "display help for command"));
    let width = commands
        .iter()
        .chain(&args)
        .chain(&options)
        .map(|r| r.0.len())
        .max()?;
    println!("Usage: paseo {group} {usage}");
    if !description.is_empty() {
        println!("\n{description}");
    }
    section("Arguments", &args, width);
    section("Options", &options, width);
    section("Commands", &commands, width);
    Some(ExitCode::SUCCESS)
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
    // Host actions keep the typed parser's version and error diagnostics.
    match group {
        "terminal" | "script" => {}
        "host" if error.kind() == ErrorKind::DisplayHelp => {}
        _ => return None,
    }
    let root = &args[..args.len() - words.len() - 1];
    let rest: Vec<_> = words.take_while(|s| *s != "--").collect();
    let (action, conflict) = diagnostic_args(&rest);
    match error.kind() {
        // Offline generators need the complete inherited option schema.
        ErrorKind::DisplayHelp
            if std::env::var("RUST_PASEO_HELP_STYLE").as_deref() == Ok("clap") =>
        {
            return None;
        }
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
