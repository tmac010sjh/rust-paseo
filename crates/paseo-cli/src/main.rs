mod missing_value;
mod terminal_help;
#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use paseo_cli::{
    CliError,
    args::{Cli, Command, DaemonCommand},
    output::render_error,
    target::{self, DaemonTarget, TargetEnvironment},
};
use std::{io::Write, path::PathBuf, process::ExitCode};

fn main() -> ExitCode {
    if let Some(code) = paseo_daemon::lifecycle::supervisor::run_internal() {
        return ExitCode::from(code as u8);
    }
    let argv: Vec<_> = std::env::args_os().collect();
    if argv.get(1).is_some_and(|arg| arg == "onboard")
        && argv
            .iter()
            .skip(2)
            .any(|arg| arg == "--help" || arg == "-h")
    {
        if std::io::stdout()
            .lock()
            .write_all(paseo_cli::onboard::HELP.as_bytes())
            .is_err()
        {
            let _ = writeln!(std::io::stderr().lock(), "Error: Cannot write output");
            return ExitCode::FAILURE;
        }
        return ExitCode::SUCCESS;
    }
    let cli = match Cli::try_parse_from(&argv) {
        Ok(cli) => cli,
        Err(error) => {
            if let Some(code) = terminal_help::diagnostic(&argv, &error) {
                return code;
            }
            if let Some(option) = missing_value::signature(&argv, &error) {
                let _ = writeln!(
                    std::io::stderr().lock(),
                    "error: option '{option}' argument missing"
                );
                return ExitCode::FAILURE;
            }
            if let Some(message) = missing_value::required(&argv, &error) {
                let _ = writeln!(std::io::stderr().lock(), "error: {message}");
                return ExitCode::FAILURE;
            }
            error.exit()
        }
    };
    let format = cli.global.effective_format();
    match execute(cli) {
        Ok(healthy) => {
            if healthy {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            let _ = writeln!(std::io::stderr().lock(), "{}", render_error(&error, format));
            ExitCode::FAILURE
        }
    }
}
fn execute(cli: Cli) -> Result<bool, CliError> {
    let command = cli.command.normalized();
    paseo_cli::execute::validate(&command)?;
    let cwd = std::env::current_dir()
        .map_err(|_| CliError::new("INVALID_CWD", "Cannot resolve current directory"))?;
    let user_home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or_else(|| CliError::new("TARGET_INVALID", "HOME is not set"))?;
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
            command: DaemonCommand::Start { .. } | DaemonCommand::SetPassword { .. }
        } | Command::DaemonServe { .. }
    );
    let target = target::resolve(&cli.global, &env, local_only)?;
    let auth_home = paseo_home
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(|| user_home.join(".paseo"));
    // One event loop is enough for a short CLI request; daemon workers use native Tokio threads.
    let runtime = if matches!(
        command,
        Command::DaemonServe { .. }
            | Command::Daemon {
                command: DaemonCommand::Start {
                    foreground: true,
                    ..
                }
            }
    ) {
        paseo_daemon::lifecycle::daemon_runtime(4)
    } else {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    }
    .map_err(|_| CliError::new("RUNTIME_FAILED", "Cannot initialize runtime"))?;
    if let Command::DaemonServe { listen } = command {
        let DaemonTarget::Local { home } = target else {
            unreachable!()
        };
        runtime.block_on(paseo_cli::lifecycle::serve(&home, listen, None))?;
        return Ok(true);
    }
    if let Command::Doctor { offline } = &command {
        return runtime.block_on(paseo_cli::doctor::execute(
            &target,
            &auth_home,
            &cli.global,
            *offline,
        ));
    }
    runtime.block_on(paseo_cli::execute::execute(
        command, cli.global, target, &auth_home, &user_home,
    ))?;
    Ok(true)
}
