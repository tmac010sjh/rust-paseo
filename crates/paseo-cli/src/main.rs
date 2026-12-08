use paseo_cli::{
    CliError,
    args::{Cli, Command, DaemonCommand},
    output::render_error,
    target::{self, TargetEnvironment},
};
use std::{path::PathBuf, process::ExitCode};

fn main() -> ExitCode {
    let cli = Cli::parse();
    let format = cli.global.effective_format();
    match execute(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", render_error(&error, format));
            ExitCode::FAILURE
        }
    }
}

fn execute(cli: Cli) -> Result<(), CliError> {
    let command = cli.command.normalized();
    let cwd = std::env::current_dir()
        .map_err(|_| CliError::new("INVALID_CWD", "Cannot resolve current directory"))?;
    let user_home = std::env::var_os("HOME").map(PathBuf::from).ok_or_else(|| {
        CliError::new(
            "TARGET_INVALID",
            "HOME is not set; select a local daemon home",
        )
    })?;
    let paseo_home = std::env::var("PASEO_HOME").ok();
    let paseo_host = std::env::var("PASEO_HOST").ok();
    let env = TargetEnvironment {
        user_home: &user_home,
        cwd: &cwd,
        paseo_home: paseo_home.as_deref(),
        paseo_host: paseo_host.as_deref(),
    };
    let local_only = matches!(
        command,
        Command::Daemon {
            command: DaemonCommand::Start { .. }
        }
    );
    let _target = target::resolve(&cli.global, &env, local_only)?;
    match &command {
        Command::Send(args) => {
            paseo_cli::read_prompt(&args.prompt)?;
        }
        Command::Ls(args) => {
            paseo_cli::model::list_fetch_options(args)?;
        }
        Command::Logs(args) => {
            if args
                .since
                .as_deref()
                .is_some_and(|s| paseo_cli::model::timestamp_ms(s).is_none())
            {
                return Err(CliError::new(
                    "INVALID_TIMESTAMP",
                    "Invalid --since value; use an RFC3339 timestamp",
                ));
            }
        }
        _ => {}
    }
    Err(CliError::new(
        "TRANSPORT_UNAVAILABLE",
        "Daemon transport is awaiting protocol and daemon integration (rp-1a / rp-3a)",
    ))
}
