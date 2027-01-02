use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Result, StorageError, blocking, index::KeyedLocks, read_optional, remove_optional,
    write_file_atomic, write_json_atomic,
};

/// NaCl box key pair file; key generation belongs to the relay/crypto layer.
/// Deliberately does not implement Debug (the secret must never enter logs).
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DaemonKeyPair {
    pub v: u8,
    pub public_key_b64: String,
    pub secret_key_b64: String,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl DaemonKeyPair {
    pub fn validate(&self) -> Result<()> {
        crate::no_reserved_fields(&self.extra, &["v", "publicKeyB64", "secretKeyB64"])?;
        if self.v != 2
            || [&self.public_key_b64, &self.secret_key_b64]
                .iter()
                .any(|key| STANDARD.decode(key).map_or(true, |bytes| bytes.len() != 32))
        {
            return Err(StorageError::Invalid(
                "expected v2 base64-encoded 32-byte daemon keys",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct HomeStorage {
    path: PathBuf,
    locks: Arc<KeyedLocks>,
}

impl HomeStorage {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            locks: Arc::new(KeyedLocks::default()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Missing config is None; reading never initializes or silently repairs it.
    /// Preserve provider/plugin settings, including fields unknown to Rust.
    pub async fn read_config(&self) -> Result<Option<Value>> {
        let path = self.path.join("config.json");
        blocking(move || {
            read_optional(&path)?
                .map(|bytes| {
                    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
                    let value: Value = serde_json::from_slice(bytes)?;
                    validate_config(&value)?;
                    Ok(value)
                })
                .transpose()
        })
        .await
    }

    pub async fn write_config(&self, config: Value) -> Result<()> {
        validate_config(&config)?;
        let path = self.path.join("config.json");
        let guard = self.locks.get("config").lock_owned().await;
        blocking(move || {
            let _guard = guard;
            write_json_atomic(&path, &config)
        })
        .await
    }

    /// Read/modify/write under one config lease. Accepted blocking writes retain
    /// the lease even if the requesting task disconnects or is cancelled.
    pub async fn update_config<F>(&self, update: F) -> Result<()>
    where
        F: FnOnce(&mut Value) -> Result<()> + Send + 'static,
    {
        let guard = self.locks.get("config").lock_owned().await;
        let path = self.path.join("config.json");
        blocking(move || {
            let _guard = guard;
            let mut config = match read_optional(&path)? {
                Some(bytes) => {
                    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
                    serde_json::from_slice(bytes)?
                }
                None => serde_json::json!({}),
            };
            validate_config(&config)?;
            update(&mut config)?;
            validate_config(&config)?;
            write_json_atomic(&path, &config)
        })
        .await
    }

    pub async fn read_server_id(&self) -> Result<Option<String>> {
        let path = self.path.join("server-id");
        blocking(move || read_text(&path)).await
    }

    pub async fn write_server_id(&self, id: String) -> Result<()> {
        validate_server_id(&id)?;
        let guard = self.locks.get("server-id").lock_owned().await;
        let path = self.path.join("server-id");
        blocking(move || {
            let _guard = guard;
            write_file_atomic(&path, format!("{}\n", id.trim()).as_bytes())
        })
        .await
    }

    pub async fn get_or_create_server_id(&self) -> Result<String> {
        let guard = self.locks.get("server-id").lock_owned().await;
        let path = self.path.join("server-id");
        blocking(move || {
            let _guard = guard;
            get_or_create_identity(&path, read_text, || {
                let id = format!("srv_{}", random_token::<9>()?);
                write_file_atomic(&path, format!("{id}\n").as_bytes())?;
                Ok(id)
            })
        })
        .await
    }

    pub async fn read_local_credential(&self) -> Result<Option<String>> {
        let path = self.path.join("local-credential");
        blocking(move || Ok(read_text(&path)?.filter(|s| valid_credential(s)))).await
    }

    pub async fn write_local_credential(&self, token: String) -> Result<()> {
        if !valid_credential(&token) {
            return Err(StorageError::Invalid("invalid local credential"));
        }
        let guard = self.locks.get("local-credential").lock_owned().await;
        let path = self.path.join("local-credential");
        blocking(move || {
            let _guard = guard;
            write_file_atomic(&path, format!("{token}\n").as_bytes())
        })
        .await
    }

    pub async fn rotate_local_credential(&self) -> Result<String> {
        let token = random_token::<32>()?;
        self.write_local_credential(token.clone()).await?;
        Ok(token)
    }

    pub async fn delete_local_credential(&self) -> Result<()> {
        let guard = self.locks.get("local-credential").lock_owned().await;
        let path = self.path.join("local-credential");
        blocking(move || {
            let _guard = guard;
            remove_optional(&path)
        })
        .await
    }

    pub async fn read_daemon_keypair(&self) -> Result<Option<DaemonKeyPair>> {
        let path = self.path.join("daemon-keypair.json");
        blocking(move || {
            read_optional(&path)?
                .map(|bytes| {
                    let pair: DaemonKeyPair = serde_json::from_slice(&bytes)?;
                    pair.validate()?;
                    Ok(pair)
                })
                .transpose()
        })
        .await
    }

    pub async fn write_daemon_keypair(&self, pair: DaemonKeyPair) -> Result<()> {
        pair.validate()?;
        let guard = self.locks.get("daemon-keypair").lock_owned().await;
        let path = self.path.join("daemon-keypair.json");
        blocking(move || {
            let _guard = guard;
            write_json_atomic(&path, &pair)
        })
        .await
    }

    /// Invalid persisted keys are reported rather than silently changing identity.
    pub async fn get_or_create_daemon_keypair<F>(&self, generate: F) -> Result<DaemonKeyPair>
    where
        F: FnOnce() -> Result<DaemonKeyPair> + Send + 'static,
    {
        let guard = self.locks.get("daemon-keypair").lock_owned().await;
        let path = self.path.join("daemon-keypair.json");
        blocking(move || {
            let _guard = guard;
            let read = |path: &Path| {
                let Some(bytes) = read_optional(path)? else {
                    return Ok(None);
                };
                let pair: DaemonKeyPair = serde_json::from_slice(&bytes)?;
                pair.validate()?;
                Ok(Some(pair))
            };
            get_or_create_identity(&path, read, || {
                let pair = generate()?;
                pair.validate()?;
                write_json_atomic(&path, &pair)?;
                Ok(pair)
            })
        })
        .await
    }
}

fn get_or_create_identity<T>(
    path: &Path,
    read: impl Fn(&Path) -> Result<Option<T>>,
    create: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if let Some(value) = read(path)? {
        return Ok(value);
    }

    // Atomic publication replaces the data inode. Keep a stable lock file so
    // independent opens (including waiters) always lock the same inode.
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut options = fs::File::options();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let lock = options.open(path.with_extension("lock"))?;
    FileExt::lock_exclusive(&lock)?;
    match read(path)? {
        Some(value) => Ok(value),
        None => create(),
    }
}

fn validate_config(value: &Value) -> Result<()> {
    if !value.is_object() {
        return Err(StorageError::Invalid("config must be a JSON object"));
    }
    Ok(())
}

fn validate_server_id(value: &str) -> Result<()> {
    if value.trim().is_empty() || value.trim().contains(['\n', '\r', '\0']) {
        return Err(StorageError::Invalid("server ID must be a nonempty line"));
    }
    Ok(())
}

fn read_text(path: &Path) -> Result<Option<String>> {
    read_optional(path)?
        .map(|bytes| {
            let value = String::from_utf8(bytes)
                .map_err(|_| StorageError::Invalid("expected UTF-8 identity file"))?;
            Ok(value.trim().to_owned())
        })
        .transpose()
        .map(|s| s.filter(|s| !s.is_empty()))
}

fn valid_credential(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn random_token<const N: usize>() -> Result<String> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes)
        .map_err(|_| StorageError::Invalid("OS random source unavailable"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}
