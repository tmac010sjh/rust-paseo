//! Pure target selection; endpoint parsing and authentication belong to transport.
use crate::{CliError, args::GlobalArgs};
use std::path::{Component, Path, PathBuf};

#[derive(Clone, PartialEq, Eq)]
pub enum DaemonTarget {
    Local { home: PathBuf },
    // Do not include the endpoint in diagnostics: pairing URLs may contain credentials.
    Endpoint { address: String },
}

impl std::fmt::Debug for DaemonTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local { home } => f.debug_struct("Local").field("home", home).finish(),
            Self::Endpoint { .. } => f.write_str("Endpoint { address: [redacted] }"),
        }
    }
}

pub struct TargetEnvironment<'a> {
    pub user_home: &'a Path,
    pub cwd: &'a Path,
    pub paseo_home: Option<&'a str>,
    pub paseo_host: Option<&'a str>,
}

pub fn resolve(
    args: &GlobalArgs,
    env: &TargetEnvironment<'_>,
    local_only: bool,
) -> Result<DaemonTarget, CliError> {
    // Path equality collapses trailing separators and dot components.
    // Duplicate selectors must agree before any path normalization.
    let home = unique(args.home.iter().map(|path| path.as_os_str()), "home")?.map(Path::new);
    let host = unique(&args.host, "host")?;
    if home.is_some_and(|p| p.as_os_str().is_empty()) || host.is_some_and(|s| s.trim().is_empty()) {
        return Err(CliError::new(
            "TARGET_INVALID",
            "Target requires a non-empty value",
        ));
    }
    if home.is_some() && host.is_some() {
        return Err(ambiguous("Choose either --home or --host, not both."));
    }
    if local_only && host.is_some() {
        return Err(CliError::new(
            "LOCAL_OPERATION",
            "This is a local operation; use --home.",
        ));
    }
    if let Some(home) = home {
        return Ok(DaemonTarget::Local {
            home: absolute_home(home, env),
        });
    }
    if !local_only {
        if let Some(host) = host {
            return Ok(DaemonTarget::Endpoint {
                address: host.clone(),
            });
        }
        if env.paseo_home.is_some_and(|s| !s.is_empty())
            && env.paseo_host.is_some_and(|s| !s.is_empty())
        {
            return Err(ambiguous(
                "PASEO_HOME and PASEO_HOST are both set. Choose --home or --host explicitly.",
            ));
        }
        if let Some(host) = env.paseo_host.filter(|s| !s.is_empty()) {
            return Ok(DaemonTarget::Endpoint {
                address: host.to_owned(),
            });
        }
    }
    let home = env
        .paseo_home
        .map(PathBuf::from)
        .unwrap_or_else(|| env.user_home.join(".paseo"));
    Ok(DaemonTarget::Local {
        home: absolute_home(&home, env),
    })
}

fn unique<'a, T: PartialEq + ?Sized + 'a>(
    values: impl IntoIterator<Item = &'a T>,
    selector: &str,
) -> Result<Option<&'a T>, CliError> {
    let mut values = values.into_iter();
    let first = values.next();
    if values.any(|v| Some(v) != first) {
        return Err(ambiguous(&format!(
            "Conflicting duplicate --{selector} selectors."
        )));
    }
    Ok(first)
}

fn ambiguous(message: &str) -> CliError {
    CliError::new("TARGET_AMBIGUOUS", message)
}

fn absolute_home(home: &Path, env: &TargetEnvironment<'_>) -> PathBuf {
    let home = if home == Path::new("~") {
        env.user_home.to_path_buf()
    } else if let Ok(suffix) = home.strip_prefix("~/") {
        env.user_home.join(suffix)
    } else {
        home.to_path_buf()
    };
    resolve_path(env.cwd, &home)
}

/// Resolve like Node's path.resolve, without consulting the local filesystem.
pub(crate) fn resolve_path(cwd: &Path, path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in cwd.join(path).components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[cfg(test)]
#[path = "target_tests.rs"]
mod target_tests;
