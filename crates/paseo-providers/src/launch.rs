use std::{collections::BTreeMap, ffi::OsString, path::PathBuf};

use crate::{PiMode, ProviderError, SessionConfig};

/// Argument arrays and environment overlays only: no shell interpolation.
#[derive(Clone)]
pub struct PiLaunch {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub supervisor: Option<crate::ProcessSupervisor>,
}

impl PiLaunch {
    pub fn build(executable: PathBuf, config: &SessionConfig) -> Result<Self, ProviderError> {
        if !config.cwd.is_absolute() || !config.home.is_absolute() {
            return Err(ProviderError::Config(
                "cwd and home must be absolute paths".into(),
            ));
        }
        if let Some(thinking) = &config.thinking
            && !["off", "minimal", "low", "medium", "high", "xhigh", "max"]
                .contains(&thinking.as_str())
        {
            return Err(ProviderError::Config("unsupported thinking level".into()));
        }
        let mut args: Vec<OsString> = vec!["--mode".into(), config.mode.as_str().into()];
        if let Some(provider) = &config.upstream_provider {
            args.extend(["--provider".into(), provider.into()]);
        }
        if let Some(model) = &config.model {
            args.extend(["--model".into(), model.into()]);
        }
        if let Some(thinking) = &config.thinking {
            args.extend(["--thinking".into(), thinking.into()]);
        }
        match &config.session_file {
            Some(path) => args.extend(["--session".into(), path.as_os_str().into()]),
            None => args.push("--no-session".into()),
        }
        if config.mode == PiMode::Json {
            // `--` protects prompts beginning with a dash from Pi's option parser.
            args.extend(["--print".into(), "--".into(), config.prompt.clone().into()]);
        }
        let mut env = config.env.clone();
        env.insert("HOME".into(), config.home.to_string_lossy().into_owned());
        env.insert(
            "PI_CODING_AGENT_DIR".into(),
            config.home.join(".pi/agent").to_string_lossy().into_owned(),
        );
        env.insert("PI_OFFLINE".into(), "1".into());
        Ok(Self {
            executable,
            args,
            cwd: config.cwd.clone(),
            env,
            supervisor: config.supervisor.clone(),
        })
    }
}
