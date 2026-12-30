use std::process::Command;

/// The host-operator verifier pins the test and CLI together before releasing
/// the shared Cargo target. A different worktree may already be building there.
pub(super) fn command() -> Command {
    if std::env::var_os("RUST_PASEO_PINNED_TEST_BINARIES").is_some() {
        Command::new(
            std::env::current_exe()
                .unwrap()
                .with_file_name("rust-paseo"),
        )
    } else {
        Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
    }
}
