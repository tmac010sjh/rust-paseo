//! Positive controls and an argument recorder. All Git commands run real Git.
use super::common::{Repo, git_at, script};
use std::{
    fs,
    path::{Path, PathBuf},
};

const DRIVER: &str = "diff driver's recorder";
const FORWARDER: &str = "record git flags";
const EXTERNAL: &str = "repository external";
const COMMAND: &str = "named command";
const TEXTCONV: &str = "named textconv";

pub(super) enum Driver {
    External,
    Command,
    Textconv(Change),
}

pub(super) enum Change {
    Added,
    Modified,
    Deleted,
}

pub(super) fn install(repo: &Repo) {
    // Only use the configured label. Never open the file arguments from Git.
    let driver = script(
        repo,
        DRIVER,
        r#"set -eu
printf '%s\n' "$1" >> "$0.calls"
printf '%s\n' 'fixed driver output'"#,
    );
    let quoted = driver.to_str().unwrap().replace('\'', r"'\''");
    for (key, label) in [
        ("diff.external", EXTERNAL),
        ("diff.inspect.command", COMMAND),
        ("diff.preview.textconv", TEXTCONV),
    ] {
        repo.git(["config", "--local", key, &format!("'{quoted}' '{label}'")]);
    }
    // A plain text file using this driver must have unknown counts without textconv.
    repo.git(["config", "--local", "diff.preview.binary", "true"]);
}

pub(super) fn assert_silent(repo: &Repo) {
    let calls = repo.destination(&format!("{DRIVER}.calls"));
    assert!(
        !calls.try_exists().unwrap(),
        "unexpected diff driver call: {:?}",
        fs::read_to_string(calls)
    );
}

pub(super) fn positive(repo: &Repo, root: &Path, path: &str, driver: Driver) {
    assert_silent(repo);
    let (expected, ext, conv) = match driver {
        Driver::External => (EXTERNAL, "--ext-diff", "--no-textconv"),
        Driver::Command => (COMMAND, "--ext-diff", "--no-textconv"),
        Driver::Textconv(_) => (TEXTCONV, "--no-ext-diff", "--textconv"),
    };
    let output = git_at(
        root,
        repo.temp.path(),
        ["diff", "--patch", ext, conv, "HEAD", "--", path],
    );
    let calls = repo.destination(&format!("{DRIVER}.calls"));
    let log = fs::read_to_string(&calls).unwrap();
    assert!(
        !log.is_empty() && log.lines().all(|line| line == expected),
        "{root:?} {path}: {log:?}"
    );
    let patch = String::from_utf8(output.stdout).unwrap();
    match driver {
        Driver::External | Driver::Command => assert_eq!(patch, "fixed driver output\n"),
        // Both sides of an edit convert to the same fixed text.
        Driver::Textconv(Change::Modified) => assert!(patch.is_empty(), "{patch}"),
        Driver::Textconv(Change::Added) => {
            assert!(patch.ends_with("\n+fixed driver output\n"), "{patch}")
        }
        Driver::Textconv(Change::Deleted) => {
            assert!(patch.ends_with("\n-fixed driver output\n"), "{patch}")
        }
    }
    fs::remove_file(calls).unwrap();
}

// Some Git versions skip drivers for --numstat even when allowed. Record the
// effective options independently of the driver markers, then forward unchanged.
pub(super) fn recording_git(repo: &Repo) -> PathBuf {
    script(
        repo,
        FORWARDER,
        r#"set -eu
diff= ext= conv= target=working
for arg do
    case "$arg" in
        diff) diff=yes ;;
        --ext-diff|--no-ext-diff) ext=$arg ;;
        --textconv|--no-textconv) conv=$arg ;;
        --cached|HEAD) target=$arg ;;
        --) break ;;
    esac
done
if [ "$diff" = yes ]; then
    printf '%s %s\n' "$ext" "$conv" > "$0.$target"
fi
exec git "$@""#,
    )
}

pub(super) fn assert_flags(repo: &Repo) {
    for target in ["--cached", "working", "HEAD"] {
        let log = repo.destination(&format!("{FORWARDER}.{target}"));
        assert_eq!(
            fs::read_to_string(log).unwrap(),
            "--no-ext-diff --no-textconv\n",
            "{target}"
        );
    }
}
