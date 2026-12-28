//! The home owner approves a fixed executable and argv. Repository contents
//! may opt out of this approval, but can never supply additional arguments.
use paseo_pty::SessionOptions;
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::HashSet,
    fs::{File, OpenOptions},
    io::{self, Read},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

const MAX_CONFIG: u64 = 64 * 1024;
const INVALID: &str = "Invalid workspace service policy";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Grant {
    workspace_id: String,
    script_name: String,
    cwd: PathBuf,
    argv: Vec<String>,
    port: Option<u16>,
}

pub(super) struct Approved {
    pub workspace: String,
    pub name: String,
    pub cwd: PathBuf,
    pub port: Option<u16>,
    argv: Vec<String>,
    root: File,
    executable: File,
    executable_change: (i64, i64),
}

pub(super) fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 200
        && !matches!(value, "." | "..")
        && !value.contains(['/', '\\', ':'])
        && !value.chars().any(char::is_control)
        && value.trim() == value
}

fn pinned(file: &File) -> PathBuf {
    format!("/proc/{}/fd/{}", std::process::id(), file.as_raw_fd()).into()
}

fn open(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

fn config(file: File, private: bool) -> io::Result<Vec<u8>> {
    let info = file.metadata()?;
    if !info.is_file() || info.nlink() != 1 || info.len() > MAX_CONFIG
        // SAFETY: geteuid has no inputs and always returns the effective user.
        || (private && (info.mode() & 0o777 != 0o600 || info.uid() != unsafe { libc::geteuid() }))
    {
        return Err(io::Error::other(INVALID));
    }
    let mut bytes = Vec::new();
    file.take(MAX_CONFIG + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_CONFIG {
        return Err(io::Error::other(INVALID));
    }
    Ok(bytes)
}

pub(super) fn load(home: &Path) -> io::Result<Vec<Approved>> {
    let file = match open(&home.join("workspace-services.json")) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        result => result?,
    };
    let grants: Vec<Grant> = serde_json::from_slice(&config(file, true)?)?;
    if grants.len() > 16 {
        return Err(io::Error::other(INVALID));
    }
    for grant in &grants {
        if grants.iter().any(|other| {
            (grant.workspace_id == other.workspace_id && grant.cwd != other.cwd)
                || grant
                    .argv
                    .first()
                    .is_some_and(|path| Path::new(path).starts_with(&other.cwd))
        }) {
            return Err(io::Error::other(INVALID));
        }
    }
    let mut keys = HashSet::new();
    let home = home.canonicalize()?;
    let mut services = Vec::new();
    for grant in grants {
        let Grant {
            workspace_id,
            script_name,
            cwd,
            argv,
            port,
        } = grant;
        if !valid_id(&workspace_id)
            || !valid_id(&script_name)
            || !keys.insert((workspace_id.clone(), script_name.clone()))
            || cwd.starts_with(&home)
            || home.starts_with(&cwd)
            || !cwd.is_absolute()
            || cwd.canonicalize()? != cwd
            || port.is_some_and(|p| p < 1024 || p == 6767)
            || argv.is_empty()
            || argv.len() > 32
            || argv.join(" ").len() > 4096
            || argv.iter().skip(1).any(|arg| {
                arg.is_empty()
                    || arg.contains("..")
                    || !arg
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.=".contains(&c))
            })
        {
            return Err(io::Error::other(INVALID));
        }
        let program = Path::new(&argv[0]);
        if !program.is_absolute()
            || program.canonicalize()? != program
            || program.starts_with(&home)
            || matches!(
                program.file_name().and_then(|v| v.to_str()),
                Some("sh" | "bash" | "dash" | "ksh" | "zsh" | "fish" | "env" | "busybox")
            )
            || !argv[0]
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_/+.".contains(&c))
        {
            return Err(io::Error::other(INVALID));
        }
        let root = open(&cwd)?;
        let executable = open(program)?;
        let info = executable.metadata()?;
        if !root.metadata()?.is_dir()
            || !info.is_file()
            || info.mode() & 0o6022 != 0
            || info.mode() & 0o111 == 0
            // SAFETY: geteuid has no inputs and returns the effective user.
            || (info.uid() != 0 && info.uid() != unsafe { libc::geteuid() })
            || pinned(&root).read_link()? != cwd
            || pinned(&executable).read_link()? != program
        {
            return Err(io::Error::other(INVALID));
        }
        services.push(Approved {
            workspace: workspace_id,
            name: script_name,
            cwd,
            port,
            argv,
            root,
            executable,
            executable_change: (info.ctime(), info.ctime_nsec()),
        });
    }
    Ok(services)
}

impl Approved {
    pub fn read_config(&self) -> io::Result<Value> {
        let root = pinned(&self.root);
        if root.read_link()? != self.cwd || self.cwd.canonicalize()? != self.cwd {
            return Err(io::Error::other(INVALID));
        }
        let bytes = config(open(&root.join("paseo.json"))?, false)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub fn configured(&self, document: &Value) -> bool {
        let script = &document["scripts"][&self.name];
        script["type"] == "service"
            && script["command"].as_str().map(str::trim) == Some(self.argv.join(" ").as_str())
            && script["port"] == serde_json::json!(self.port)
    }

    pub fn check_executable(&self) -> io::Result<()> {
        // A pinned inode alone does not cover in-place edits or chmod.
        let info = self.executable.metadata()?;
        if (info.ctime(), info.ctime_nsec()) != self.executable_change
            || pinned(&self.executable).read_link()? != Path::new(&self.argv[0])
        {
            return Err(io::Error::other(INVALID));
        }
        Ok(())
    }

    pub fn options(&self, port: u16) -> SessionOptions {
        let mut options = SessionOptions::new(pinned(&self.root));
        options.command = pinned(&self.executable);
        options.args = self.argv.iter().skip(1).map(Into::into).collect();
        options.inherit_env = false;
        let url = format!("http://localhost:{port}");
        let key = self
            .name
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("_")
            .to_ascii_uppercase();
        for (key, value) in [
            ("HOST".to_owned(), "127.0.0.1".to_owned()),
            ("HOME".to_owned(), self.cwd.to_string_lossy().into_owned()),
            ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
            ("PASEO_PORT".to_owned(), port.to_string()),
            ("PASEO_URL".to_owned(), url.clone()),
            (format!("PASEO_SERVICE_{key}_PORT"), port.to_string()),
            (format!("PASEO_SERVICE_{key}_URL"), url),
        ] {
            options.env.insert(key.into(), value.into());
        }
        options
    }
}

#[cfg(test)]
#[path = "policy_boundary_tests.rs"]
mod policy_boundary_tests;
