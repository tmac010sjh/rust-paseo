//! Core wire protocol types compatible with `@getpaseo/protocol` v0.18.2.

pub const PROTOCOL_BASELINE_VERSION: &str = "0.18.2";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn baseline_version_matches() {
        assert_eq!(PROTOCOL_BASELINE_VERSION, "0.18.2");
    }
}
