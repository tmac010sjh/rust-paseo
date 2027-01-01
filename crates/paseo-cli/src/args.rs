//! Command-line contract. Parsing never opens a home, socket or provider process.
use clap::{Args, Parser, Subcommand, ValueEnum};
use std::{
    ffi::{OsStr, OsString},
    path::PathBuf,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum Format {
    #[default]
    #[value(alias = "cli")]
    Table,
    Json,
    Yaml,
}

#[derive(Debug, Parser)]
#[command(
    name = "rust-paseo",
    version,
    about = "Control Paseo coding agents",
    arg_required_else_help = true,
    disable_version_flag = true,
    propagate_version = true
)]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalArgs,
    #[command(subcommand)]
    pub command: Command,
}

impl Cli {
    /// Clap propagates a global argument from a child back to its parent, which
    /// can discard values supplied before the subcommand. Recover selectors from
    /// the validated argv so conflicting targets cannot silently select a daemon.
    pub fn try_parse_from<I, T>(argv: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let argv: Vec<OsString> = argv.into_iter().map(Into::into).collect();
        let mut cli = <Self as Parser>::try_parse_from(&argv)?;
        let mut home = Vec::new();
        let mut host = Vec::new();
        let mut args = argv.iter().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--" {
                break;
            }
            if arg == "--home" {
                if let Some(value) = args.next() {
                    home.push(PathBuf::from(value));
                }
            } else if arg == "--host" {
                if let Some(value) = args.next() {
                    host.push(value.to_string_lossy().into_owned());
                }
            } else if let Some(value) = strip_option_prefix(arg, "--home=") {
                home.push(PathBuf::from(value));
            } else if let Some(value) = strip_option_prefix(arg, "--host=") {
                host.push(value.to_string_lossy().into_owned());
            }
        }
        cli.global.home = home;
        cli.global.host = host;
        Ok(cli)
    }

    pub fn parse() -> Self {
        Self::try_parse_from(std::env::args_os()).unwrap_or_else(|error| error.exit())
    }
}

fn strip_option_prefix(value: &OsStr, prefix: &str) -> Option<OsString> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        value
            .as_bytes()
            .strip_prefix(prefix.as_bytes())
            .map(|bytes| OsString::from_vec(bytes.to_vec()))
    }
    #[cfg(not(unix))]
    {
        value.to_str()?.strip_prefix(prefix).map(OsString::from)
    }
}

#[derive(Clone, Debug, Default, Args)]
pub struct GlobalArgs {
    #[arg(short = 'v', short_alias = 'V', long, global = true, action = clap::ArgAction::Version)]
    pub version: Option<bool>,
    /// Select a local daemon home (default: ~/.paseo)
    #[arg(long, global = true, action = clap::ArgAction::Append)]
    pub home: Vec<PathBuf>,
    /// Explicit daemon endpoint (Unix socket, WS, TCP, SSH or pairing URL)
    #[arg(long, global = true, action = clap::ArgAction::Append)]
    pub host: Vec<String>,
    #[arg(long, global = true)]
    pub json: bool,
    #[arg(short = 'o', long, global = true, value_enum, default_value = "table")]
    pub format: Format,
    /// Output IDs only
    #[arg(short, long, global = true)]
    pub quiet: bool,
    #[arg(long, global = true)]
    pub no_headers: bool,
    #[arg(long, global = true)]
    pub no_color: bool,
}

impl GlobalArgs {
    pub fn effective_format(&self) -> Format {
        if self.json { Format::Json } else { self.format }
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Manage workspace terminals
    Terminal {
        #[command(subcommand)]
        command: TerminalCommand,
    },
    /// Manage configured workspace scripts
    Script {
        #[command(subcommand)]
        command: ScriptCommand,
    },
    /// Start an agent
    Run(Box<RunArgs>),
    /// List agents
    Ls(ListArgs),
    /// Read agent timeline
    Logs(LogsArgs),
    Inspect(IdArgs),
    Send(SendArgs),
    Stop(StopArgs),
    Archive(ArchiveArgs),
    Workspace {
        #[command(subcommand)]
        command: WorkspaceCommand,
    },
    Project {
        #[command(subcommand)]
        command: ProjectCommand,
    },
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
    /// Internal single-binary daemon worker
    #[command(hide = true)]
    DaemonServe {
        #[arg(long, default_value = "127.0.0.1:0")]
        listen: std::net::SocketAddr,
    },
    Status,
    /// Run local and daemon diagnostics without modifying state
    Doctor {
        /// Skip all daemon and relay network checks
        #[arg(long)]
        offline: bool,
    },
    /// Configure a local daemon and pair a Paseo client
    Onboard(OnboardArgs),
    Host {
        #[command(subcommand)]
        command: HostCommand,
    },
    Import(ImportArgs),
    /// Compatibility namespace for agent commands
    Agent {
        #[command(subcommand)]
        command: AgentCommand,
    },
}

#[derive(Debug, Subcommand)]
pub enum AgentCommand {
    Run(Box<RunArgs>),
    Ls(ListArgs),
    Logs(LogsArgs),
    Inspect(IdArgs),
    Send(SendArgs),
    Stop(StopArgs),
    Archive(ArchiveArgs),
    Import(ImportArgs),
}

impl Command {
    pub fn normalized(self) -> Self {
        match self {
            Self::Agent { command } => match command {
                AgentCommand::Run(args) => Self::Run(args),
                AgentCommand::Ls(args) => Self::Ls(args),
                AgentCommand::Logs(args) => Self::Logs(args),
                AgentCommand::Inspect(args) => Self::Inspect(args),
                AgentCommand::Send(args) => Self::Send(args),
                AgentCommand::Stop(args) => Self::Stop(args),
                AgentCommand::Archive(args) => Self::Archive(args),
                AgentCommand::Import(args) => Self::Import(args),
            },
            other => other,
        }
    }
}

#[derive(Debug, Args)]
pub struct OnboardArgs {
    /// Daemon listen address (must be loopback)
    #[arg(long, conflicts_with = "port")]
    pub listen: Option<String>,
    /// Daemon listen port (0 selects an available port)
    #[arg(long, conflicts_with = "listen")]
    pub port: Option<u16>,
    /// Enable relay pairing
    #[arg(long, conflicts_with = "no_relay")]
    pub relay: bool,
    /// Disable relay pairing
    #[arg(long)]
    pub no_relay: bool,
    /// Disable the daemon MCP endpoint
    #[arg(long)]
    pub no_mcp: bool,
    /// Additional allowed application hostnames
    #[arg(long, alias = "allowed-hosts", value_delimiter = ',', action = clap::ArgAction::Append)]
    pub hostnames: Vec<String>,
    /// Daemon startup and ready timeout in seconds
    #[arg(long, default_value_t = 600.0)]
    pub timeout: f64,
    /// Dictation and voice mode preference
    #[arg(long, value_enum, default_value_t = VoiceChoice::Ask)]
    pub voice: VoiceChoice,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum VoiceChoice {
    #[default]
    Ask,
    Enable,
    Disable,
}

#[derive(Debug, Args)]
pub struct RunArgs {
    pub prompt: String,
    #[arg(long)]
    pub provider: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long)]
    pub thinking: Option<String>,
    #[arg(long)]
    pub mode: Option<String>,
    #[arg(long, alias = "name")]
    pub title: Option<String>,
    #[arg(long)]
    pub cwd: Option<PathBuf>,
    #[arg(long)]
    pub workspace: Option<String>,
    #[arg(long, value_parser = ["local", "worktree"], conflicts_with = "workspace")]
    pub new_workspace: Option<String>,
    #[arg(long)]
    pub worktree: Option<String>,
    #[arg(long, value_parser = ["branch-off", "checkout-branch", "checkout-pr"])]
    pub worktree_mode: Option<String>,
    #[arg(long)]
    pub worktree_slug: Option<String>,
    #[arg(long)]
    pub new_branch: Option<String>,
    #[arg(long)]
    pub base: Option<String>,
    #[arg(long)]
    pub branch: Option<String>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    pub pr_number: Option<u32>,
    #[arg(long)]
    pub forge: Option<String>,
    #[arg(long)]
    pub image: Vec<PathBuf>,
    #[arg(long = "env", value_parser = parse_key_value)]
    pub env: Vec<(String, String)>,
    #[arg(long, value_parser = parse_key_value)]
    pub label: Vec<(String, String)>,
    #[arg(long, short = 'd', aliases = ["background", "detach"])]
    pub no_wait: bool,
    #[arg(long)]
    pub wait_timeout: Option<String>,
    #[arg(long)]
    pub output_schema: Option<String>,
}

#[derive(Debug, Default, Args)]
pub struct ListArgs {
    #[arg(short, long)]
    pub all: bool,
    #[arg(short, long)]
    pub global: bool,
    #[arg(long)]
    pub background: bool,
    // Preserve malformed input until the global error format is known.
    #[arg(long)]
    pub label: Vec<String>,
    #[arg(long)]
    pub thinking: Option<String>,
}

#[derive(Debug, Args)]
pub struct LogsArgs {
    pub id: String,
    #[arg(short, long)]
    pub follow: bool,
    #[arg(long)]
    pub tail: Option<usize>,
    #[arg(long)]
    pub filter: Option<String>,
    #[arg(long)]
    pub since: Option<String>,
}

#[derive(Debug, Args)]
pub struct IdArgs {
    pub id: String,
}

#[derive(Debug, Args)]
#[group(id = "prompt_source", required = true, multiple = false)]
pub struct PromptArgs {
    #[arg(group = "prompt_source")]
    pub prompt_argument: Option<String>,
    #[arg(long, group = "prompt_source")]
    pub prompt: Option<String>,
    #[arg(long, group = "prompt_source")]
    pub prompt_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct SendArgs {
    pub id: String,
    #[command(flatten)]
    pub prompt: PromptArgs,
    #[arg(long)]
    pub image: Vec<PathBuf>,
    #[arg(long, value_parser = ["queue", "steer", "interrupt"])]
    pub behavior: Option<String>,
    #[arg(long)]
    pub no_wait: bool,
}

#[derive(Debug, Args)]
#[group(id = "stop_target", required = true, multiple = true)]
pub struct StopArgs {
    #[arg(group = "stop_target")]
    pub id: Option<String>,
    #[arg(long, group = "stop_target")]
    pub all: bool,
    #[arg(long, group = "stop_target")]
    pub cwd: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct ArchiveArgs {
    pub id: String,
    #[arg(long)]
    pub force: bool,
}

#[derive(Debug, Subcommand)]
pub enum WorkspaceCommand {
    Ls {
        #[arg(long)]
        background: bool,
    },
    Archive(IdArgs),
}

#[derive(Debug, Subcommand)]
pub enum ProjectCommand {
    Ls,
    /// Register a directory as a project
    Create {
        path: Option<PathBuf>,
    },
    /// Set or reset the project display name
    Rename {
        id: String,
        name: Option<String>,
        #[arg(long)]
        reset: bool,
    },
    Delete(IdArgs),
}

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    Start {
        #[arg(long, default_value = "600", value_parser = parse_seconds)]
        timeout: f64,
        #[arg(long)]
        listen: Option<String>,
        #[arg(long)]
        foreground: bool,
    },
    Stop {
        #[arg(long, default_value = "15", value_parser = parse_seconds)]
        timeout: f64,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        keep_terminals: bool,
        #[arg(long, default_value = "3", value_parser = parse_seconds)]
        kill_timeout: f64,
    },
    Restart {
        #[arg(long, default_value = "15", value_parser = parse_seconds)]
        timeout: f64,
        #[arg(long)]
        listen: Option<String>,
        #[arg(long)]
        force: bool,
        #[arg(long, default_value = "3", value_parser = parse_seconds)]
        kill_timeout: f64,
    },
    SetPassword {
        /// Remove the daemon password without prompting
        #[arg(long)]
        remove: bool,
    },
    Status,
}

#[derive(Debug, Subcommand)]
pub enum HostCommand {
    Ls,
    Add {
        connection: String,
        #[arg(long)]
        label: Option<String>,
        #[arg(long, value_parser = parse_key_value)]
        meta: Vec<(String, String)>,
    },
    Update {
        id: String,
        #[arg(long)]
        label: Option<String>,
        #[arg(long)]
        connection: Option<String>,
        #[arg(long)]
        replace_identity: bool,
        #[arg(long, value_parser = parse_key_value)]
        meta: Vec<(String, String)>,
        #[arg(long)]
        remove_meta: Vec<String>,
    },
    Inspect(IdArgs),
    Enable(IdArgs),
    Disable(IdArgs),
    Rm(IdArgs),
}

#[derive(Debug, Args)]
pub struct ImportArgs {
    pub id: String,
    #[arg(long, required = true)]
    pub provider: String,
    #[arg(long)]
    pub cwd: Option<PathBuf>,
    #[arg(long, value_parser = parse_key_value)]
    pub label: Vec<(String, String)>,
}

fn parse_key_value(value: &str) -> Result<(String, String), String> {
    let (key, value) = value.split_once('=').ok_or("expected key=value")?;
    let key = key.trim();
    if key.is_empty() {
        return Err("key must not be empty".into());
    }
    Ok((key.into(), value.into()))
}

fn parse_seconds(value: &str) -> Result<f64, String> {
    let seconds: f64 = value.parse().map_err(|_| "expected seconds")?;
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err("seconds must be finite and positive".into());
    }
    Ok(seconds)
}

#[derive(Debug, Args)]
pub struct TerminalScope {
    /// Workspace ID
    #[arg(long)]
    pub workspace: Option<String>,
    /// Working directory (default: current directory)
    #[arg(long)]
    pub cwd: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum TerminalCommand {
    /// List terminals
    Ls {
        #[command(flatten)]
        scope: TerminalScope,
        /// List terminals across all workspaces
        #[arg(long, conflicts_with_all = ["cwd", "workspace"])]
        all: bool,
    },
    /// Create a terminal
    Create {
        #[command(flatten)]
        scope: TerminalScope,
        /// Terminal name
        #[arg(long)]
        name: Option<String>,
    },
    /// Kill a terminal
    Kill {
        /// Terminal ID, ID prefix, or name
        terminal_id: String,
    },
    /// Capture terminal output
    Capture {
        /// Terminal ID, ID prefix, or name
        terminal_id: String,
        /// Capture start line
        #[arg(long, allow_negative_numbers = true)]
        start: Option<String>,
        /// Capture end line
        #[arg(long, allow_negative_numbers = true)]
        end: Option<String>,
        /// Capture from the beginning of scrollback
        #[arg(short = 'S', long)]
        scrollback: bool,
        /// Preserve ANSI escape codes
        #[arg(long)]
        ansi: bool,
    },
    /// Send keys to a terminal
    SendKeys {
        /// Terminal ID, ID prefix, or name
        terminal_id: String,
        /// Keys to send, such as text followed by Enter
        #[arg(required = true, num_args=1..)]
        keys: Vec<String>,
        /// Send raw keys without interpreting special tokens
        #[arg(short = 'l', long)]
        literal: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ScriptCommand {
    /// List configured workspace scripts
    Ls(TerminalScope),
    /// Start an approved workspace script
    Start {
        /// Configured script name
        name: String,
        #[command(flatten)]
        scope: TerminalScope,
    },
    /// Stop a running workspace script
    Stop {
        /// Configured script name
        name: String,
        #[command(flatten)]
        scope: TerminalScope,
    },
}

#[cfg(test)]
#[path = "args_tests.rs"]
mod args_tests;
