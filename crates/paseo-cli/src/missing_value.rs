//! Render rejected arguments in the public CLI dialect. The typed
//! parser remains responsible for deciding that this invocation is invalid.
use clap::error::{ContextKind, ContextValue, ErrorKind};
use std::ffi::OsString;

fn command_path(prefix: &[OsString]) -> Option<[&str; 2]> {
    let mut words = prefix.iter();
    let mut path = ["", ""];
    for part in &mut path {
        while let Some(word) = words.next() {
            match word.to_str()? {
                "--host" | "--home" | "--format" | "-o" => {
                    words.next()?;
                }
                "--json" | "-q" | "--quiet" | "--no-headers" | "--no-color" => (),
                value if value.starts_with("--") && value.contains('=') => (),
                value if value.starts_with('-') => return Some(path),
                value => {
                    *part = value;
                    break;
                }
            }
        }
    }
    Some(path)
}

/// The public CLI accepts target selectors even on command families whose
/// actions are not available locally. Check option scope independently of
/// action dispatch. A complete invocation must still fail as unsupported.
fn public_target(path: &[&str], option: &str) -> bool {
    match path {
        [
            "clone" | "attach" | "delete" | "wait" | "start" | "hooks" | "restart" | "reload"
            | "pair" | "hub" | "schedule" | "heartbeat" | "permit" | "provider" | "usage"
            | "plugin" | "speech" | "worktree",
        ] => true,
        ["daemon", "run"] | ["daemon", "config", "get" | "set" | "unset"] => option == "--home",
        [
            "agent",
            "attach" | "open" | "delete" | "wait" | "mode" | "reload" | "detach" | "update",
        ]
        | ["daemon", "reload" | "pair"]
        | ["hub", "connect" | "status" | "disconnect" | "logout"]
        | ["hub", "permissions", "list" | "grant" | "revoke"]
        | [
            "schedule",
            "create" | "ls" | "inspect" | "logs" | "pause" | "resume" | "delete" | "run-once"
            | "update",
        ]
        | ["heartbeat", "create" | "update" | "delete"]
        | ["permit", "ls" | "allow" | "deny"]
        | ["provider", "ls" | "models" | "diagnostic"]
        | ["usage", "ls" | "inspect"]
        | [
            "plugin",
            "ls" | "status" | "logs" | "install" | "add" | "update" | "reload" | "enable"
            | "disable" | "require" | "unrequire" | "remove",
        ]
        | ["project", "rename" | "delete"]
        | ["workspace", "setup" | "create" | "rename"]
        | ["worktree", "ls" | "create" | "archive"] => matches!(option, "--host" | "--home"),
        _ => false,
    }
}

fn public_path(prefix: &[OsString], group_options: bool) -> Option<Vec<&str>> {
    let mut path = Vec::with_capacity(3);
    let mut words = prefix.iter();
    while let Some(word) = words.next() {
        let word = word.to_str()?;
        if !word.starts_with('-') {
            if path.len() == 3 {
                return None;
            }
            path.push(word);
            continue;
        }
        // Only consume unambiguous global options. Earlier parser failures,
        // empty operands, and the argument separator keep their precedence.
        if path.len() > usize::from(group_options) {
            return None;
        }
        let (name, inline) = word
            .split_once('=')
            .map_or((word, None), |(k, v)| (k, Some(v)));
        match name {
            "--json" | "--no-color" | "--quiet" | "-q" | "--no-headers" if inline.is_none() => {
                continue;
            }
            "--host" | "--home" | "-o" | "--format" => (),
            _ => return None,
        }
        let value = match inline {
            Some(value) => value,
            None => words.next()?.to_str()?,
        };
        if value.is_empty()
            || value.starts_with('-')
            || (matches!(name, "-o" | "--format")
                && !matches!(value, "json" | "yaml" | "table" | "cli"))
        {
            return None;
        }
    }
    Some(path)
}

fn public_operand(argv: &[OsString]) -> Option<&'static str> {
    let (last, prefix) = argv.get(1..)?.split_last()?;
    let option = last.to_str()?;
    let path = public_path(prefix, true)?;
    let signature = match option {
        "--host" => "--host <host>",
        "--home" => "--home <path>",
        "--format" | "-o" => "-o, --format <format>",
        _ => return local_operand(&path, option),
    };
    public_target(&path, option).then_some(signature)
}

// Only signatures belong here. The action parser must still reject complete
// requests for commands it does not implement. In particular, do not forward
// arbitrary user input to the diagnostic or try to connect to a daemon.
fn local_operand(path: &[&str], option: &str) -> Option<&'static str> {
    Some(match (path, option) {
        (["clone"], "--dir") => "--dir <path>",
        (["clone"], "--protocol") => "--protocol <protocol>",
        (
            ["delete"]
            | ["agent", "delete"]
            | ["schedule", "create" | "update"]
            | ["worktree", "ls" | "archive" | "create"],
            "--cwd",
        ) => "--cwd <path>",
        (["wait" | "start" | "restart"] | ["agent", "wait"], "--timeout") => "--timeout <seconds>",
        (["start" | "restart"] | ["daemon", "run"], "--listen") => "--listen <listen>",
        (["start" | "restart"] | ["daemon", "start" | "restart" | "run"], "--port") => {
            "--port <port>"
        }
        (["start" | "restart"] | ["daemon", "start" | "restart" | "run"], "--hostnames") => {
            "--hostnames <hosts>"
        }
        (["start" | "restart"] | ["daemon", "start" | "restart" | "run"], "--allowed-hosts") => {
            "--allowed-hosts <hosts>"
        }
        (["agent", "open"], "--server") => "--server <server-id>",
        (["agent", "update"], "--label") => "--label <label>",
        (["agent", "update"] | ["schedule", "create"], "--thinking") => "--thinking <id>",
        (
            ["agent", "update"] | ["schedule", "create" | "update"] | ["heartbeat", "create"],
            "--name",
        ) => "--name <name>",
        (["hub", "connect" | "projects" | "export" | "deploy" | "run"], "--api-key") => {
            "--api-key <secret>"
        }
        (["hub", "connect"], "--permission") => "--permission <permission...>",
        (["hub", "projects" | "export" | "deploy" | "run"], "--hub") => "--hub <origin>",
        (["hub", "deploy" | "run"], "-p" | "--project") => "-p, --project <slug>",
        (["hub", "run"], "-i" | "--input") => "-i, --input <name=value>",
        (["hub", "run"], "--prompt-file") => "--prompt-file <path>",
        (["hub", "run"], "--actor") => "--actor <name>",
        (["hub", "run"], "--delivery-key") => "--delivery-key <key>",
        (["schedule" | "heartbeat", "create" | "update"], "--cron") => "--cron <expr>",
        (["schedule" | "heartbeat", "create" | "update"], "--timezone") => "--timezone <iana>",
        (["schedule", "create" | "update"] | ["heartbeat", "create"], "--max-runs") => {
            "--max-runs <n>"
        }
        (["schedule", "create" | "update"] | ["heartbeat", "create"], "--expires-in") => {
            "--expires-in <duration>"
        }
        (["schedule", "create" | "update"], "--every") => "--every <duration>",
        (["schedule", "create" | "update"], "--provider") => "--provider <provider>",
        (["schedule", "create"], "--target") => "--target <target>",
        (["schedule", "update"], "--prompt") => "--prompt <text>",
        (["schedule", "update"], "--model") => "--model <model>",
        (["permit", "allow"], "--input") => "--input <json>",
        (["permit", "deny"], "--message") => "--message <msg>",
        (["usage"] | ["usage", "ls"], "--agent") => "--agent <id>",
        (["plugin", "init" | "install" | "add"], "--id") => "--id <id>",
        (["plugin", "install" | "add" | "update"], "--ref") => "--ref <ref>",
        (["plugin", "update"], "--version") => "--version <version>",
        (["plugin", "install" | "add"] | ["workspace", "create"], "--path") => "--path <path>",
        (["workspace", "create"], "--isolation") => "--isolation <local|worktree>",
        (["workspace", "create"], "--project") => "--project <id>",
        (["workspace", "create"], "--title") => "--title <title>",
        (["workspace", "create"], "--worktree-slug") => "--worktree-slug <slug>",
        (["workspace", "create"], "--forge") => "--forge <forge>",
        (["workspace" | "worktree", "create"] | ["schedule", "create" | "update"], "--mode") => {
            "--mode <mode>"
        }
        (["workspace" | "worktree", "create"], "--new-branch") => "--new-branch <name>",
        (["workspace" | "worktree", "create"], "--base") => "--base <ref>",
        (["workspace" | "worktree", "create"], "--branch") => "--branch <name>",
        (["workspace" | "worktree", "create"], "--pr-number") => "--pr-number <n>",
        _ => return None,
    })
}

fn public_required(argv: &[OsString]) -> Option<&'static str> {
    // Restrict this fallback to bare paths, optionally preceded by root flags.
    // A supplied argument or command option requires a real action parser.
    let path = public_path(argv.get(1..)?, false)?;
    Some(match path.as_slice() {
        ["clone"] => "required option '--dir <path>' not specified",
        ["heartbeat", "create" | "update"] => "required option '--cron <expr>' not specified",
        ["workspace", "create"] => "required option '--isolation <local|worktree>' not specified",
        ["hooks"] | ["permit", "allow" | "deny"] => "missing required argument 'agent'",
        ["agent", "open"] => "missing required argument 'agent-id'",
        ["daemon", "config", "set" | "unset"] => "missing required argument 'path'",
        ["hub", "permissions", "grant" | "revoke"] => "missing required argument 'permission'",
        ["schedule", "create"] => "missing required argument 'prompt'",
        ["provider", "models" | "diagnostic"] => "missing required argument 'provider'",
        ["usage", "inspect"] => "missing required argument 'report-id'",
        ["plugin", "init"] => "missing required argument 'directory'",
        ["plugin", "install" | "add"] => "missing required argument 'source'",
        ["project", "rename"] => "missing required argument 'project-id'",
        ["workspace", "setup" | "rename"] => "missing required argument 'workspace-id'",
        ["worktree", "archive"] => "missing required argument 'name'",
        ["attach" | "wait"]
        | [
            "agent",
            "attach" | "wait" | "mode" | "reload" | "detach" | "update",
        ]
        | [
            "schedule",
            "inspect" | "logs" | "pause" | "resume" | "delete" | "run-once" | "update",
        ]
        | ["heartbeat", "delete"]
        | [
            "plugin",
            "logs" | "reload" | "enable" | "disable" | "require" | "unrequire" | "remove",
        ] => "missing required argument 'id'",
        _ => return None,
    })
}

pub(super) fn signature(argv: &[OsString], error: &clap::Error) -> Option<&'static str> {
    if error.kind() == ErrorKind::InvalidSubcommand {
        return public_operand(argv);
    }
    if error.kind() == ErrorKind::UnknownArgument {
        // The typed daemon start/restart commands expose only a subset of
        // the public listener options. Never override an earlier clap error.
        let (last, prefix) = argv.get(1..)?.split_last()?;
        let Some(ContextValue::String(arg)) = error.get(ContextKind::InvalidArg) else {
            return None;
        };
        let path = public_path(prefix, true)?;
        if matches!(path.as_slice(), ["daemon", "start" | "restart"]) && arg == last.to_str()? {
            return local_operand(&path, arg);
        }
        return None;
    }
    if error.kind() != ErrorKind::InvalidValue
        || !matches!(error.get(ContextKind::InvalidValue), Some(ContextValue::String(s)) if s.is_empty())
    {
        return None;
    }
    let (last, prefix) = argv.get(1..)?.split_last()?;
    let flag = last.to_str()?;
    let Some(ContextValue::String(arg)) = error.get(ContextKind::InvalidArg) else {
        return None;
    };
    // Clap reports the canonical option even when invoked through an alias.
    let canonical = match flag {
        "-o" => "--format",
        "--name" => "--title",
        "--allowed-hosts" => "--hostnames",
        other => other,
    };
    if arg.split_whitespace().next()? != canonical {
        return None;
    }
    // Clap also uses InvalidValue for an explicitly supplied empty string.
    // Never attribute it (or an earlier missing operand) to a later flag.
    for (i, word) in prefix.iter().enumerate() {
        if word == "--" {
            return None;
        }
        let Some(word) = word.to_str() else { continue };
        let (name, inline) = word
            .split_once('=')
            .map_or((word, None), |(n, v)| (n, Some(v)));
        if name == flag || name == canonical || (name == "-o" && canonical == "--format") {
            match inline {
                Some("") => return None,
                None if prefix
                    .get(i + 1)
                    .is_none_or(|v| v.is_empty() || v.as_encoded_bytes().starts_with(b"-")) =>
                {
                    return None;
                }
                _ => (),
            }
        }
    }
    let path = command_path(prefix)?;
    if matches!(path[0], "terminal" | "script" | "daemon-serve" | "doctor") {
        return None;
    }
    Some(match flag {
        "-o" | "--format" => "-o, --format <format>",
        "--host" => "--host <host>",
        "--home" => "--home <path>",
        "--label" if path[0] == "host" => "--label <name>",
        "--label" => "--label <key=value>",
        "--meta" => "--meta <key=value>",
        "--connection" => "--connection <connection>",
        "--remove-meta" => "--remove-meta <key>",
        "--thinking" => "--thinking <id>",
        "--title" => "--title <title>",
        "--name" => "--name <name>",
        "--provider" => "--provider <provider>",
        "--model" => "--model <model>",
        "--mode" => "--mode <mode>",
        "--new-workspace" => "--new-workspace <local|worktree>",
        "--worktree" => "--worktree <name>",
        "--worktree-mode" => "--worktree-mode <mode>",
        "--worktree-slug" => "--worktree-slug <slug>",
        "--new-branch" => "--new-branch <name>",
        "--base" => "--base <ref>",
        "--branch" => "--branch <name>",
        "--pr-number" => "--pr-number <n>",
        "--forge" => "--forge <forge>",
        "--workspace" => "--workspace <id>",
        "--image" => "--image <path>",
        "--cwd" => "--cwd <path>",
        "--env" => "--env <key=value>",
        "--wait-timeout" => "--wait-timeout <duration>",
        "--output-schema" => "--output-schema <schema>",
        "--tail" => "--tail <n>",
        "--filter" => "--filter <type>",
        "--since" => "--since <time>",
        "--prompt" => "--prompt <text>",
        "--prompt-file" => "--prompt-file <path>",
        "--behavior" => "--behavior <behavior>",
        "--listen" => "--listen <listen>",
        "--port" => "--port <port>",
        "--hostnames" => "--hostnames <hosts>",
        "--allowed-hosts" => "--allowed-hosts <hosts>",
        "--timeout" => "--timeout <seconds>",
        "--voice" => "--voice <mode>",
        // The restart variant is a Rust-only extension.
        "--kill-timeout" if path == ["daemon", "stop"] => "--kill-timeout <seconds>",
        _ => return None,
    })
}

/// Translate only required fields that the command actually lacks. In
/// particular, a missing message alone is not a missing send target.
pub(super) fn required(argv: &[OsString], error: &clap::Error) -> Option<&'static str> {
    if error.kind() == ErrorKind::InvalidSubcommand {
        return public_required(argv);
    }
    if error.kind() != ErrorKind::MissingRequiredArgument {
        return None;
    }
    let Some(ContextValue::Strings(fields)) = error.get(ContextKind::InvalidArg) else {
        return None;
    };
    let lacks = |name: &str| fields.iter().any(|s| s == name);
    let [group, leaf] = command_path(argv.get(1..)?)?;
    let command = if group == "agent" { leaf } else { group };
    match command {
        "import" if lacks("--provider <PROVIDER>") => {
            Some("required option '--provider <provider>' not specified")
        }
        "run" if lacks("<PROMPT>") => Some("missing required argument 'prompt'"),
        "import" | "send" | "logs" | "inspect" | "archive" if lacks("<ID>") => {
            Some("missing required argument 'id'")
        }
        "host" if lacks("<CONNECTION>") => Some("missing required argument 'connection'"),
        "host" if lacks("<ID>") => Some("missing required argument 'registration-id'"),
        "project" if lacks("<ID>") => Some("missing required argument 'project-id'"),
        "workspace" if lacks("<ID>") => Some("missing required argument 'workspace-id'"),
        _ => None,
    }
}

// Keep values from other options (especially connection selectors) out of
// diagnostics. Only an enum-like identifier is suitable for display.
fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn invalid_choice(option: &str, value: &str, choices: &str) -> String {
    let value = if identifier(value) {
        value
    } else {
        "<redacted>"
    };
    format!("option '{option}' argument '{value}' is invalid. Allowed choices are {choices}.")
}

pub(super) fn rejection(argv: &[OsString], error: &clap::Error) -> Option<String> {
    let args = argv.get(1..)?;
    if error.kind() == ErrorKind::InvalidValue {
        let ContextValue::String(option) = error.get(ContextKind::InvalidArg)? else {
            return None;
        };
        let ContextValue::String(value) = error.get(ContextKind::InvalidValue)? else {
            return None;
        };
        // The typed send parser identifies the rejected operand even after
        // a prompt or ID. Missing values are handled by signature first.
        // Clap can validate the leaf before validating root options. Require
        // a valid path through send, excluding selectors whose value is send.
        if option.split_whitespace().next() == Some("--behavior")
            && !value.is_empty()
            && args
                .iter()
                .enumerate()
                .take_while(|(_, word)| *word != "--")
                .any(|(i, word)| {
                    word == "send"
                        && matches!(
                            public_path(&args[..=i], true).as_deref(),
                            Some(["send"] | ["agent", "send"])
                        )
                })
        {
            return Some(invalid_choice(
                "--behavior <behavior>",
                value,
                "queue, steer, interrupt",
            ));
        }
        return None;
    }

    let (last, prefix) = args.split_last()?;
    let last = last.to_str()?;
    match error.kind() {
        ErrorKind::InvalidSubcommand => {
            // clone has no local action. Diagnose a single invalid protocol
            // only after checking that everything before it is unambiguous.
            let protocol = if let Some(value) = last.strip_prefix("--protocol=") {
                Some((prefix, value))
            } else if let Some((flag, before)) = prefix.split_last()
                && flag == "--protocol"
            {
                Some((before, last))
            } else {
                None
            };
            if let Some((before, value)) = protocol
                && public_path(before, true)?.as_slice() == ["clone"]
                && !value.is_empty()
                && !value.starts_with('-')
                && !matches!(value, "https" | "ssh")
            {
                return Some(invalid_choice("--protocol <protocol>", value, "https, ssh"));
            }
            if identifier(last)
                && !last.starts_with('-')
                && !public_target(&[last], "--home")
                && public_path(prefix, false)?.is_empty()
            {
                return Some(format!("unknown command '{last}'"));
            }
        }
        ErrorKind::UnknownArgument if public_path(prefix, false)?.is_empty() => {
            let name = last.strip_prefix("--")?.split('=').next()?;
            if identifier(name) && !name.starts_with('-') {
                return Some(format!("unknown option '--{name}'"));
            }
        }
        _ => (),
    }
    None
}
