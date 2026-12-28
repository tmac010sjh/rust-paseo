//! The files stand in for approved paths. No service process is started.
use super::*;
use serde_json::json;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};

struct Fixture {
    _temp: tempfile::TempDir,
    home: PathBuf,
    cwd: PathBuf,
    program: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let home = root.join("config");
        let cwd = root.join("checkout");
        let program = root.join("run-local");
        fs::create_dir(&home).unwrap();
        fs::create_dir(&cwd).unwrap();
        fs::write(&program, b"fixture only").unwrap();
        fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            _temp: temp,
            home,
            cwd,
            program,
        }
    }
    fn grant(&self) -> Value {
        json!({"workspaceId":"local", "scriptName":"serve", "cwd":self.cwd,"argv":[self.program,"--offline"],"port":1024})
    }
    fn save(&self, grants: &[Value]) -> PathBuf {
        let path = self.home.join("workspace-services.json");
        fs::write(&path, serde_json::to_vec(grants).unwrap()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    }
    fn rejected(&self) {
        let Some(e) = load(&self.home).err() else {
            panic!("invalid policy accepted")
        };
        assert_eq!(e.kind(), io::ErrorKind::Other);
        assert_eq!(e.to_string(), INVALID);
    }
}

#[test]
fn malformed_or_ambiguous_grants_fail_atomically_and_a_valid_reload_is_possible() {
    let f = Fixture::new();
    let root = f.cwd.parent().unwrap();
    let alias = root.join("alias");
    symlink(&f.cwd, &alias).unwrap();
    let link = root.join("program");
    symlink(&f.program, &link).unwrap();
    let odd = root.join("bad name");
    fs::write(&odd, b"fixture").unwrap();
    let other = root.join("other");
    fs::create_dir(&other).unwrap();
    let granted = f.grant();
    for id in ["", &"x".repeat(201), ".", "..", "x\ny", " x", "x:y"] {
        assert!(!valid_id(id));
    }
    assert!(valid_id(&"é".repeat(100)));
    for (key, value) in [
        ("workspaceId", json!("")),
        ("scriptName", json!("..")),
        ("cwd", json!(f.home)),
        ("cwd", json!(root)),
        ("cwd", json!("relative")),
        ("cwd", json!(alias)),
        ("cwd", json!(odd)),
        ("port", json!(1023)),
        ("port", json!(6767)),
        ("argv", json!([])),
        ("argv", json!(vec!["x"; 33])),
        ("argv", json!([f.program, "a".repeat(4096)])),
        ("argv", json!([f.program, ""])),
        ("argv", json!([f.program, "a..b"])),
        ("argv", json!([f.program, "bad argument"])),
        ("argv", json!(["relative"])),
        ("argv", json!([link])),
        ("argv", json!([f.home])),
        ("argv", json!([other])),
        ("argv", json!([odd])),
    ] {
        let mut changed = granted.clone();
        changed[key] = value;
        f.save(&[changed]);
        f.rejected();
    }
    let mut conflict = granted.clone();
    conflict["cwd"] = json!(other);
    f.save(&[granted.clone(), conflict]);
    f.rejected();
    f.save(&[granted.clone(), granted.clone()]);
    f.rejected();
    f.save(&[granted]);
    for mode in [0o722, 0o600] {
        fs::set_permissions(&f.program, fs::Permissions::from_mode(mode)).unwrap();
        f.rejected();
    }
    fs::set_permissions(&f.program, fs::Permissions::from_mode(0o700)).unwrap();
    let mut accepted = load(&f.home).unwrap();
    assert_eq!(accepted.len(), 1);
    let grant = accepted.pop().unwrap();
    assert_eq!(grant.port, Some(1024));
    grant.check_executable().unwrap();
    let config = json!({"scripts":{"serve":{"type":"service","command":format!("{} --offline",f.program.display()),"port":1024}}});
    fs::write(f.cwd.join("paseo.json"), config.to_string()).unwrap();
    assert!(grant.configured(&grant.read_config().unwrap()));
    fs::rename(&f.cwd, root.join("moved")).unwrap();
    fs::create_dir(&f.cwd).unwrap();
    assert_eq!(grant.read_config().unwrap_err().to_string(), INVALID);
    fs::rename(&f.program, root.join("old")).unwrap();
    fs::write(&f.program, b"new").unwrap();
    assert_eq!(grant.check_executable().unwrap_err().to_string(), INVALID);
}

#[test]
fn policy_requires_a_single_private_file_even_if_the_document_is_empty() {
    let f = Fixture::new();
    let path = f.save(&[]);
    assert!(load(&f.home).unwrap().is_empty());
    let second = f.home.join("other");
    fs::hard_link(&path, &second).unwrap();
    f.rejected();
    fs::remove_file(second).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    f.rejected();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    f.rejected();
    fs::remove_dir(&path).unwrap();
    assert!(load(&f.home).unwrap().is_empty());
}
