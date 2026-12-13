//! Optional host-owned process launcher. No shell interpolation or environment transport.
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::Command,
};

#[derive(Clone, Debug)]
pub struct ProcessSupervisor {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
}

pub(crate) fn command(
    supervisor: Option<&ProcessSupervisor>,
    binary: &Path,
    args: impl IntoIterator<Item = impl AsRef<std::ffi::OsStr>>,
) -> Command {
    let mut command = if let Some(supervisor) = supervisor {
        let mut command = Command::new(&supervisor.executable);
        command.args(&supervisor.args).arg("--").arg(binary);
        command
    } else {
        Command::new(binary)
    };
    command.args(args);
    command
}
