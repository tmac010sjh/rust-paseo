use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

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
        if is_card_deepseek_flash(config) {
            disable_unsupported_card_reasoning_effort(&config.home)?;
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

fn is_card_deepseek_flash(config: &SessionConfig) -> bool {
    config.model.as_deref() == Some("card/deepseek-v4.1-flash")
        || (config.model.as_deref() == Some("deepseek-v4.1-flash")
            && config.upstream_provider.as_deref() == Some("card"))
}

/// Pi infers OpenAI-style reasoning_effort support from the endpoint URL when this
/// compatibility flag is missing. The card API rejects that parameter for this model,
/// although it still uses DeepSeek's native `thinking` format.
fn disable_unsupported_card_reasoning_effort(home: &Path) -> Result<(), ProviderError> {
    let path = home.join(".pi/agent/models.json");
    let parent = path
        .parent()
        .ok_or_else(|| ProviderError::Config("invalid Pi model configuration path".into()))?;
    let (contents, permissions) = match fs::read(&path) {
        Ok(contents) => {
            let permissions = fs::metadata(&path)
                .map_err(|_| ProviderError::Config("cannot inspect Pi model configuration".into()))?
                .permissions();
            (contents, Some(permissions))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(parent).map_err(|_| {
                ProviderError::Config("cannot create Pi model configuration".into())
            })?;
            (b"{}".to_vec(), None)
        }
        Err(_) => {
            return Err(ProviderError::Config(
                "cannot read Pi model configuration".into(),
            ));
        }
    };
    let mut models: serde_json::Value = serde_json::from_slice(&contents)
        .map_err(|_| ProviderError::Config("invalid Pi model configuration".into()))?;
    let object_error = || ProviderError::Config("invalid Pi model configuration".into());
    let root = models.as_object_mut().ok_or_else(object_error)?;
    let providers = root
        .entry("providers")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or_else(object_error)?;
    let provider = providers
        .entry("card")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or_else(object_error)?;
    let overrides = provider
        .entry("modelOverrides")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or_else(object_error)?;
    let model = overrides
        .entry("deepseek-v4.1-flash")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or_else(object_error)?;
    let compat = model
        .entry("compat")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or_else(object_error)?;
    if compat.get("supportsReasoningEffort") == Some(&serde_json::Value::Bool(false)) {
        return Ok(());
    }
    compat.insert(
        "supportsReasoningEffort".into(),
        serde_json::Value::Bool(false),
    );
    let mut temporary = tempfile::NamedTempFile::new_in(parent)
        .map_err(|_| ProviderError::Config("cannot update Pi model configuration".into()))?;
    serde_json::to_writer_pretty(&mut temporary, &models)
        .map_err(|_| ProviderError::Config("cannot serialize Pi model configuration".into()))?;
    temporary
        .write_all(b"\n")
        .map_err(|_| ProviderError::Config("cannot write Pi model configuration".into()))?;
    if let Some(permissions) = permissions {
        temporary
            .as_file()
            .set_permissions(permissions)
            .map_err(|_| {
                ProviderError::Config("cannot preserve Pi model configuration permissions".into())
            })?;
    }
    temporary
        .persist(&path)
        .map_err(|_| ProviderError::Config("cannot replace Pi model configuration".into()))?;
    Ok(())
}
