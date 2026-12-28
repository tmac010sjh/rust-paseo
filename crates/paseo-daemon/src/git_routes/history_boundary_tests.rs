use super::*;

#[test]
fn tracked_head_selection_ignores_ephemeral_heads_and_falls_back_on_ambiguity() {
    let hash = "b".repeat(40);
    let mut raw = String::new();
    for (name, branch) in [
        ("fork", "trunk"),
        ("upstream", "stable"),
        ("paseo-pr-5", "private"),
    ] {
        let target = format!("refs/remotes/{name}/{branch}");
        raw.push_str(&format!(
            "{target}\0{hash}\0\0\0\nrefs/remotes/{name}/HEAD\0{hash}\0{target}\0\0\n"
        ));
    }
    raw.push_str(&format!(
        "refs/remotes/origin/HEAD\0{hash}\0refs/heads/main\0\0\n"
    ));
    raw.push_str(&format!(
        "refs/heads/main\0{hash}\0\0refs/heads/topic\0refs/heads/main\n"
    ));
    let names = "fork\nupstream\npaseo-pr-5\norigin";
    let refs = Refs::new(&raw, names).unwrap();
    assert_eq!(refs.heads.len(), 2);
    assert_eq!(refs.tracked("main"), None);
    assert_eq!(refs.default_branch("topic"), Some("stable"));
    raw.push_str(&format!(
        "refs/heads/topic\0{hash}\0\0refs/remotes/fork/trunk\0refs/heads/topic\n"
    ));
    assert_eq!(
        Refs::new(&raw, names).unwrap().default_branch("topic"),
        Some("trunk")
    );
    raw.push_str(&format!(
        "refs/heads/main\0{hash}\0\0refs/remotes/upstream/stable\0refs/heads/main\n"
    ));
    assert_eq!(
        Refs::new(&raw, names).unwrap().default_branch("topic"),
        Some("stable")
    );
}

#[test]
fn malformed_history_cannot_emit_a_record_for_a_truncated_revision() {
    let mut records = Vec::new();
    assert!(matches!(
        parse("\x1eabcd\0", true, None, &mut records),
        Err(Failed)
    ));
    assert!(records.is_empty());
    let log = format!(
        "\x1e{}\0abcd\0author\0date\0subject\0:100644 100644 123 456 M\0blob\x001\t-\tblob\0",
        "a".repeat(40)
    );
    let mut records = Vec::new();
    parse(&log, false, None, &mut records).unwrap();
    assert_eq!(records.len(), 1);
    let item = &records[0].files[0];
    assert_eq!(
        (item.path, item.status, item.additions, item.deletions),
        ("blob", Some("modified"), 0, 0)
    );
}
