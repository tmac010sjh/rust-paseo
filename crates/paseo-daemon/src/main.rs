fn main() {
    println!(
        "{} v{}",
        paseo_daemon::DAEMON_NAME,
        env!("CARGO_PKG_VERSION")
    );
}
