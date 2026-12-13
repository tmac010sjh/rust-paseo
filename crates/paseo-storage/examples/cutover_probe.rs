//! W4.3 synthetic-home probe; contract: docs/prd/rp-4c-cutover-readiness-pack.md.
//! No daemon, provider, network, implicit home, identity creation, or TTL engine.
use std::{
    error::Error,
    fs, io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
};

use paseo_storage::Storage;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

type ProbeResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn ensure(condition: bool) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other("probe_contract_violation"))
    }
}

// Preflight the entire private tree before Storage can follow a file path.
fn check_tree(root: &Path, directory: &Path) -> ProbeResult<usize> {
    let mut agent_files = 0;
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        let info = fs::symlink_metadata(&path)?;
        ensure(!info.file_type().is_symlink())?;
        if info.is_dir() {
            agent_files += check_tree(root, &path)?;
        } else {
            ensure(info.is_file() && info.nlink() == 1 && info.len() <= 8 * 1024 * 1024)?;
            let relative = path.strip_prefix(root)?;
            if relative.starts_with("agents")
                && path
                    .extension()
                    .is_some_and(|extension| extension == "json")
            {
                ensure(matches!(relative.components().count(), 2 | 3))?;
                agent_files += 1;
            }
        }
    }
    Ok(agent_files)
}

fn guard_home(home: &Path) -> ProbeResult<usize> {
    ensure(home.is_absolute() && home == fs::canonicalize(home)?)?;
    ensure(!home.components().any(|part| part.as_os_str() == ".paseo"))?;
    let parent = home
        .parent()
        .ok_or_else(|| io::Error::other("missing_parent"))?;
    ensure(home.file_name().is_some_and(|name| name == "load-home"))?;
    ensure(parent.parent() == Some(fs::canonicalize(std::env::temp_dir())?.as_path()))?;
    ensure(
        parent
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("paseo-cutover-")),
    )?;
    ensure(fs::metadata(parent)?.permissions().mode() & 0o777 == 0o700)?;
    let marker = parent.join(".cutover-storage-probe");
    let info = fs::symlink_metadata(&marker)?;
    ensure(info.is_file() && !info.file_type().is_symlink() && info.nlink() == 1)?;
    ensure(fs::read(marker)? == b"synthetic-cutover-storage-v1\n")?;
    let count = check_tree(home, home)?;
    ensure(fs::read(home.join("server-id"))? == b"synthetic-server-never-register\n")?;
    let config: Value = serde_json::from_slice(&fs::read(home.join("config.json"))?)?;
    ensure(config["daemon"]["listen"] == "127.0.0.1:0")?;
    ensure(config["daemon"]["relay"]["enabled"] == false)?;
    ensure(config["agents"]["resumeOnStartup"] == false && config["pluginsEnabled"] == false)?;
    Ok(count)
}

fn canonical(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut keys: Vec<_> = object.keys().collect();
            keys.sort();
            Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), canonical(&object[key])))
                    .collect(),
            )
        }
        Value::Array(rows) => Value::Array(rows.iter().map(canonical).collect()),
        other => other.clone(),
    }
}

fn state_digest(state: &Value) -> ProbeResult<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&canonical(state))?)
    ))
}

fn ordered(mut rows: Vec<Value>, id: &str) -> Vec<Value> {
    rows.sort_by(|left, right| left[id].as_str().cmp(&right[id].as_str()));
    rows
}

async fn state(store: &Storage) -> ProbeResult<Value> {
    ensure(store.agents.load_issues().is_empty())?;
    let agents = store
        .agents
        .list_all()
        .into_iter()
        .map(|record| serde_json::to_value(&*record))
        .collect::<Result<Vec<_>, _>>()?;
    let projects = store
        .projects
        .list_all()
        .into_iter()
        .map(|row| (*row).clone())
        .collect();
    let workspaces = store
        .workspaces
        .list_all()
        .into_iter()
        .map(|row| (*row).clone())
        .collect();
    let config = store
        .home
        .read_config()
        .await?
        .ok_or_else(|| io::Error::other("missing_config"))?;
    Ok(json!({"config": config, "agents": ordered(agents, "id"),
        "projects": ordered(projects, "projectId"), "workspaces": ordered(workspaces, "workspaceId")}))
}

async fn run() -> ProbeResult<Value> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    ensure(args.len() == 4 && args[0] == "--home" && args[2] == "--mode")?;
    let home = Path::new(&args[1]);
    let mode = args[3]
        .to_str()
        .ok_or_else(|| io::Error::other("invalid_mode"))?;
    ensure(matches!(mode, "read-only" | "writeback"))?;
    let input_agents = guard_home(home)?;
    let store = Storage::open(home).await?;
    let before = state(&store).await?;
    // Duplicate files must not become a successful smaller in-memory snapshot.
    ensure(
        before["agents"]
            .as_array()
            .is_some_and(|rows| rows.len() == input_agents),
    )?;
    let server_id = store
        .home
        .read_server_id()
        .await?
        .ok_or_else(|| io::Error::other("missing_identity"))?;
    let credential = store
        .home
        .read_local_credential()
        .await?
        .ok_or_else(|| io::Error::other("missing_identity"))?;
    let keys = store
        .home
        .read_daemon_keypair()
        .await?
        .ok_or_else(|| io::Error::other("missing_identity"))?;
    if mode == "writeback" {
        store.home.write_config(before["config"].clone()).await?;
        store.home.write_server_id(server_id.clone()).await?;
        store
            .home
            .write_local_credential(credential.clone())
            .await?;
        store.home.write_daemon_keypair(keys.clone()).await?;
        for record in store.agents.list_all() {
            store.agents.upsert((*record).clone()).await?;
        }
        for row in store.projects.list_all() {
            store.projects.upsert((*row).clone()).await?;
        }
        for row in store.workspaces.list_all() {
            store.workspaces.upsert((*row).clone()).await?;
        }
    }
    drop(store);
    let reopened = Storage::open(home).await?;
    let after = state(&reopened).await?;
    ensure(before == after)?;
    ensure(reopened.home.read_server_id().await?.as_ref() == Some(&server_id))?;
    ensure(reopened.home.read_local_credential().await?.as_ref() == Some(&credential))?;
    ensure(reopened.home.read_daemon_keypair().await?.as_ref() == Some(&keys))?;
    Ok(
        json!({"schema_version": 1, "status": "passed", "scope": "isolated_rust_storage_probe",
        "mode": mode, "before_sha256": state_digest(&before)?, "reopened_sha256": state_digest(&after)?,
        "counts": {"agents": before["agents"].as_array().map(Vec::len),
            "projects": before["projects"].as_array().map(Vec::len),
            "workspaces": before["workspaces"].as_array().map(Vec::len)},
        "load_issues": 0, "identity_roundtrip_unchanged": true}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::unix::fs::symlink, path::PathBuf};
    use tempfile::{Builder, TempDir};

    fn fixture() -> (TempDir, PathBuf) {
        let root = Builder::new().prefix("paseo-cutover-").tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = root.path().join("load-home");
        fs::create_dir(&home).unwrap();
        fs::write(
            root.path().join(".cutover-storage-probe"),
            b"synthetic-cutover-storage-v1\n",
        )
        .unwrap();
        fs::write(home.join("server-id"), b"synthetic-server-never-register\n").unwrap();
        fs::write(
            home.join("config.json"),
            serde_json::to_vec(&json!({
                "daemon": {"listen": "127.0.0.1:0", "relay": {"enabled": false}},
                "agents": {"resumeOnStartup": false}, "pluginsEnabled": false
            }))
            .unwrap(),
        )
        .unwrap();
        (root, home)
    }

    #[test]
    fn guard_requires_marker_and_disabled_network_and_execution() {
        let (root, home) = fixture();
        assert_eq!(guard_home(&home).unwrap(), 0);
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o750)).unwrap();
        assert!(guard_home(&home).is_err());
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let marker = root.path().join(".cutover-storage-probe");
        fs::remove_file(&marker).unwrap();
        assert!(guard_home(&home).is_err());
        fs::write(marker, b"synthetic-cutover-storage-v1\n").unwrap();
        let config_path = home.join("config.json");
        let config: Value = serde_json::from_slice(&fs::read(&config_path).unwrap()).unwrap();
        for pointer in [
            "/daemon/relay/enabled",
            "/agents/resumeOnStartup",
            "/pluginsEnabled",
        ] {
            let mut unsafe_config = config.clone();
            *unsafe_config.pointer_mut(pointer).unwrap() = json!(true);
            fs::write(&config_path, serde_json::to_vec(&unsafe_config).unwrap()).unwrap();
            assert!(guard_home(&home).is_err());
        }
    }

    #[test]
    fn guard_rejects_linked_files_and_directories_without_modifying_targets() {
        let (root, home) = fixture();
        let config = home.join("config.json");
        let original = fs::read(&config).unwrap();
        let link = home.join("linked");
        symlink(&config, &link).unwrap();
        assert!(guard_home(&home).is_err());
        fs::remove_file(&link).unwrap();
        fs::hard_link(&config, &link).unwrap();
        assert!(guard_home(&home).is_err());
        fs::remove_file(&link).unwrap();
        symlink(&home, &link).unwrap();
        assert!(guard_home(&home).is_err());
        fs::remove_file(&link).unwrap();
        let alias = root.path().join("alias-home");
        symlink(&home, &alias).unwrap();
        assert!(guard_home(&alias).is_err());
        assert_eq!(fs::read(config).unwrap(), original);
        assert_eq!(guard_home(&home).unwrap(), 0);
    }

    #[test]
    fn guard_rejects_marker_alias_and_noncanonical_home_name() {
        let (root, home) = fixture();
        let marker = root.path().join(".cutover-storage-probe");
        let relocated = root.path().join("marker-copy");
        fs::rename(&marker, &relocated).unwrap();
        symlink(&relocated, &marker).unwrap();
        assert!(guard_home(&home).is_err());
        fs::remove_file(&marker).unwrap();
        fs::rename(relocated, marker).unwrap();
        let snapshot = root.path().join("snapshot-home");
        fs::rename(&home, &snapshot).unwrap();
        assert!(guard_home(&snapshot).is_err());
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    match run().await {
        Ok(report) => println!("{report}"),
        Err(_) => {
            // Do not forward Rust IO, JSON or schema errors containing input data.
            println!(
                "{}",
                json!({"schema_version": 1, "status": "failed", "error_code": "rust_storage_probe_failed"})
            );
            std::process::exit(2);
        }
    }
}
