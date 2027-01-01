//! Stable client identity for local list, terminal and workspace service sessions.
use std::{
    fs::OpenOptions,
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use uuid::Uuid;

pub(super) fn load(home: &Path) -> io::Result<String> {
    let path = home.join("cli-client-id");
    let open = || {
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
    };
    let file = match open() {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let id = format!("cid_{}", Uuid::new_v4().simple());
            let staging = home.join(format!(".{id}.tmp"));
            let mut writer = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&staging)?;
            let result = writer
                .write_all(id.as_bytes())
                .and_then(|_| std::fs::hard_link(&staging, &path));
            std::fs::remove_file(staging)?;
            match result {
                Ok(()) => return Ok(id),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => open()?,
                Err(e) => return Err(e),
            }
        }
        Err(e) => return Err(e),
    };
    let info = file.metadata()?;
    if !info.is_file() || info.mode() & 0o777 != 0o600 || info.len() != 36 {
        return Err(io::Error::other("Invalid private CLI identity file"));
    }
    let mut id = String::new();
    file.take(37).read_to_string(&mut id)?;
    if !id.strip_prefix("cid_").is_some_and(|s| {
        s.len() == 32
            && Uuid::parse_str(s)
                .is_ok_and(|u| u.get_version_num() == 4 && u.simple().to_string() == s)
    }) {
        return Err(io::Error::other("Invalid CLI identity"));
    }
    Ok(id)
}
