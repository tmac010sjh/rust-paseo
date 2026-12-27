//! Bounded, per-instance agy discovery; credentials are never retained in results.
use crate::{
    PiModel, ProviderError, ProviderLimits, Singleflight,
    contract::{ProviderKind, SessionSpec},
    runtime::{ProcessGroup, reap_group},
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

/// A cache instance belongs to one fixed executable, cwd and environment.
/// Clone this object to share discoveries across concurrent clients; do not create
/// a new instance per request. Availability and model discovery have separate flights.
#[derive(Clone)]
pub struct AntigravityCatalog {
    spec: Arc<SessionSpec>,
    limits: ProviderLimits,
    models: Singleflight<Vec<PiModel>>,
    available: Singleflight<bool>,
}
impl AntigravityCatalog {
    pub fn new(spec: SessionSpec, limits: ProviderLimits) -> Result<Self, ProviderError> {
        if spec.provider != ProviderKind::Antigravity
            || !spec.args.is_empty()
            || limits.max_frame_bytes == 0
            || limits.request_timeout.is_zero()
        {
            return Err(ProviderError::Config(
                "invalid Antigravity discovery configuration".into(),
            ));
        }
        spec.validate()
            .map_err(|e| ProviderError::Config(e.to_string()))?;
        Ok(Self {
            spec: Arc::new(spec),
            models: Singleflight::new(limits.catalog_ttl, limits.catalog_error_ttl),
            available: Singleflight::new(limits.catalog_ttl, limits.catalog_error_ttl),
            limits,
        })
    }
    pub async fn models(&self) -> Result<Arc<Vec<PiModel>>, ProviderError> {
        let spec = self.spec.clone();
        let limits = self.limits.clone();
        self.models
            .get_or_refresh(move || async move {
                let stdout = probe(&spec, &limits, "models").await?;
                parse_models(&stdout)
            })
            .await
    }
    /// Errors (including not-found and failed help) are cached with the error TTL;
    /// they are never presented as a successful empty model list.
    pub async fn available(&self) -> Result<bool, ProviderError> {
        let spec = self.spec.clone();
        let limits = self.limits.clone();
        self.available
            .get_or_refresh(move || async move {
                let stdout = probe(&spec, &limits, "--help").await?;
                let help =
                    std::str::from_utf8(&stdout).map_err(|_| invalid("help is not UTF-8"))?;
                if !help.contains("--input-format")
                    || !help.contains("--output-format")
                    || !help.contains("--print")
                {
                    return Err(invalid(
                        "executable does not advertise print stream formats",
                    ));
                }
                Ok(true)
            })
            .await
            .map(|value| *value)
    }
}
fn invalid(message: &str) -> ProviderError {
    ProviderError::Protocol(format!("Antigravity catalog: {message}"))
}

async fn probe(
    spec: &SessionSpec,
    limits: &ProviderLimits,
    arg: &str,
) -> Result<Vec<u8>, ProviderError> {
    let mut command = Command::new(&spec.binary);
    command
        .arg(arg)
        .current_dir(&spec.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if spec.clear_env {
        command.env_clear();
    }
    command.envs(&spec.env);
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(target_os = "linux")]
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut child = crate::process::spawn_with_emfile_recovery(&mut command)?;
    let group = ProcessGroup(child.id().expect("spawned catalog PID") as i32, false);
    let stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let result = timeout(limits.request_timeout, async {
        let output = async {
            let mut data = Vec::new();
            stdout
                .take(limits.max_frame_bytes as u64 + 1)
                .read_to_end(&mut data)
                .await?;
            if data.len() > limits.max_frame_bytes {
                return Err(invalid("output exceeds limit"));
            }
            Ok(data)
        };
        let drain = async {
            let mut diagnostics = Vec::new();
            if arg == "--help" {
                // agy (Go flag parser) writes successful --help to stderr.
                (&mut stderr)
                    .take(limits.max_frame_bytes as u64 + 1)
                    .read_to_end(&mut diagnostics)
                    .await?;
                if diagnostics.len() > limits.max_frame_bytes {
                    return Err(invalid("help exceeds limit"));
                }
            } else {
                let mut buf = [0u8; 8192];
                while stderr.read(&mut buf).await? != 0 {}
            }
            Ok::<_, ProviderError>(diagnostics)
        };
        let (mut data, diagnostics, status) = tokio::try_join!(output, drain, async {
            child.wait().await.map_err(ProviderError::from)
        })?;
        if !status.success() {
            return Err(invalid("discovery process exited unsuccessfully"));
        }
        if !diagnostics.is_empty() {
            if data.len().saturating_add(diagnostics.len()) > limits.max_frame_bytes {
                return Err(invalid("combined help exceeds limit"));
            }
            data.extend_from_slice(&diagnostics);
        }
        Ok(data)
    })
    .await
    .unwrap_or(Err(ProviderError::Timeout));
    // Always target only this probe's group, including helpers holding pipes open.
    group.signal(libc::SIGTERM);
    let grace = limits.shutdown_grace.min(Duration::from_millis(200));
    if timeout(grace, child.wait()).await.is_err() {
        group.signal(libc::SIGKILL);
        let _ = timeout(Duration::from_secs(1), child.wait()).await;
    }
    group.signal(libc::SIGKILL);
    let _ = reap_group(&mut child, group.0, grace).await;
    result
}

fn model_id(id: &str) -> bool {
    !id.is_empty()
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id.len() <= 1024
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.:/@+".contains(c))
}
/// Parse either structured model data or a plain ID / ID-and-name table.
/// Unknown prose is rejected, rather than silently becoming a model or an empty list.
pub fn parse_models(stdout: &[u8]) -> Result<Vec<PiModel>, ProviderError> {
    let text = std::str::from_utf8(stdout)
        .map_err(|_| invalid("models are not UTF-8"))?
        .trim();
    if text.is_empty() {
        return Err(invalid("empty model output"));
    }
    let mut models = vec![];
    if text.starts_with('[') || text.starts_with('{') {
        let value: Value = serde_json::from_str(text).map_err(|_| invalid("invalid model JSON"))?;
        let array = value
            .as_array()
            .or_else(|| value["models"].as_array())
            .ok_or_else(|| invalid("models must be an array"))?;
        if array.len() > 4096 {
            return Err(invalid("too many models"));
        }
        for item in array {
            let id = item
                .as_str()
                .or_else(|| item["id"].as_str())
                .ok_or_else(|| invalid("model requires an ID"))?;
            let mut metadata = BTreeMap::new();
            // Whitelist public display/capability fields, never cache arbitrary
            // command output that could contain credentials or private settings.
            for key in [
                "name",
                "displayName",
                "description",
                "contextWindow",
                "reasoning",
                "efforts",
            ] {
                if let Some(value) = item.get(key) {
                    metadata.insert(key.into(), value.clone());
                }
            }
            models.push(PiModel {
                provider: "antigravity".into(),
                id: id.into(),
                metadata,
            });
        }
    } else {
        let mut table = false;
        for line in text.lines().map(str::trim).filter(|s| !s.is_empty()) {
            if line.eq_ignore_ascii_case("available models:")
                || line.eq_ignore_ascii_case("models:")
            {
                continue;
            }
            let fields: Vec<_> = line.split_whitespace().collect();
            if fields
                .first()
                .is_some_and(|s| s.eq_ignore_ascii_case("id") || s.eq_ignore_ascii_case("model"))
            {
                table = true;
                continue;
            }
            if line
                .chars()
                .all(|c| c == '-' || c == '=' || c.is_whitespace())
            {
                continue;
            }
            if models.len() >= 4096 {
                return Err(invalid("too many models"));
            }
            let id = fields[0];
            // agy prints slug + display label without a header (documented
            // headless model listing). Require a slug marker in that case so
            // authentication prose such as "Please login first" is rejected.
            if !model_id(id) || (!table && fields.len() > 1 && !id.contains('-')) {
                return Err(invalid("unrecognized model table"));
            }
            let mut metadata = BTreeMap::new();
            if fields.len() > 1 {
                metadata.insert("name".into(), Value::String(fields[1..].join(" ")));
            }
            models.push(PiModel {
                provider: "antigravity".into(),
                id: id.into(),
                metadata,
            });
        }
        if models.is_empty() {
            return Err(invalid("model table contains no models"));
        }
    }
    let mut ids = BTreeSet::new();
    for model in &models {
        if !model_id(&model.id) || !ids.insert(model.id.clone()) {
            return Err(invalid("invalid or duplicate model ID"));
        }
    }
    Ok(models)
}

#[cfg(test)]
#[path = "antigravity_catalog_tests.rs"]
mod boundary_tests;
