//! Render missing option operands in the public CLI dialect. The typed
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

pub(super) fn signature(argv: &[OsString], error: &clap::Error) -> Option<&'static str> {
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
