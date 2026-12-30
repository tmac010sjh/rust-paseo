use std::{collections::BTreeMap, fs, path::PathBuf};

pub fn descriptors() -> BTreeMap<i32, PathBuf> {
    let dir = fs::canonicalize("/proc/self/fd").unwrap();
    fs::read_dir(&dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let fd = entry.file_name().to_str().unwrap().parse().unwrap();
            (fd, fs::read_link(entry.path()).unwrap())
        })
        .filter(|(_, target)| target != &dir)
        .collect()
}
