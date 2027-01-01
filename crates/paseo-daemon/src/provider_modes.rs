//! One permission contract for draft catalogs, live agents and native launches.
use crate::dispatch::{DispatchError, Result};
use paseo_providers::PermissionMode::{self, *};
use serde_json::{Value, json};

type Choice = (&'static str, &'static str, PermissionMode);

// First is the fallback for clients without defaultModeId.
fn choices(provider: &str) -> &'static [Choice] {
    match provider {
        "codex" => &[
            ("auto", "Default Permissions", Default),
            ("auto-review", "Auto-review", AutoReview),
            ("full-access", "Full Access", Bypass),
        ],
        "claude" => &[
            ("default", "Always Ask", Default),
            ("plan", "Plan Mode", Plan),
            ("acceptEdits", "Accept File Edits", AcceptEdits),
            ("auto", "Auto mode", AutoReview),
            ("bypassPermissions", "Bypass", Bypass),
        ],
        "opencode" => &[("build", "Build", Default), ("plan", "Plan", Plan)],
        "antigravity" | "agy" => &[
            ("default", "Default", Default),
            ("acceptEdits", "Accept edits", AcceptEdits),
            ("plan", "Plan", Plan),
            ("bypassPermissions", "Bypass permissions", Bypass),
        ],
        _ => &[],
    }
}

pub(crate) fn parse_permission_mode(provider: &str, id: &str) -> Result<PermissionMode> {
    if let Some(choice) = choices(provider).iter().find(|c| c.0 == id) {
        return Ok(choice.2);
    }
    if provider == "opencode" {
        return Err(DispatchError::invalid(
            "OpenCode mode must be build or plan",
        ));
    }
    // Preserve existing CLI and stored aliases, not other providers' new IDs.
    match id {
        "default" | "auto" => Ok(Default),
        "acceptEdits" | "accept-edits" | "accept_edits" => Ok(AcceptEdits),
        "plan" => Ok(Plan),
        "bypassPermissions" | "bypass" | "bypass_permissions" => Ok(Bypass),
        _ => Err(DispatchError::invalid("Unsupported agent mode")),
    }
}

pub(crate) fn current(provider: &str, stored: Option<&str>) -> Option<String> {
    let options = choices(provider);
    let Some(id) = stored else {
        return options.first().map(|c| c.0.to_owned());
    };
    let policy = match (provider, parse_permission_mode(provider, id).ok()?) {
        ("codex", AcceptEdits) => Default,
        (_, policy) => policy,
    };
    Some(
        options
            .iter()
            .find(|c| c.2 == policy)
            .map_or(id, |c| c.0)
            .to_owned(),
    )
}

pub(crate) fn menu(provider: &str, current: Option<&str>) -> Vec<Value> {
    let mut modes: Vec<_> = choices(provider)
        .iter()
        .map(|&(id, label, policy)| {
            let mut mode = json!({"id":id,"label":label});
            let (icon, tier) = match policy {
                Default if provider == "claude" => ("Shield", "safe"),
                Default => ("Shield", "moderate"),
                Plan => ("ShieldEllipsis", "planning"),
                AcceptEdits => ("ShieldPlus", "moderate"),
                AutoReview => ("ShieldCheck", "moderate"),
                Bypass => {
                    mode["isUnattended"] = json!(true);
                    ("ShieldOff", "dangerous")
                }
            };
            mode["icon"] = json!(icon);
            mode["colorTier"] = json!(tier);
            mode
        })
        .collect();
    // Old Codex plan sessions are read-only, not workspace-write.
    if provider == "codex" && current == Some("plan") {
        modes.push(json!({"id":"plan","label":"Read Only","colorTier":"planning"}));
    }
    modes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_specific_ids_and_legacy_policies() {
        for (provider, id, expected, canonical) in [
            ("codex", "auto", Default, "auto"),
            ("codex", "auto-review", AutoReview, "auto-review"),
            ("codex", "full-access", Bypass, "full-access"),
            ("codex", "bypassPermissions", Bypass, "full-access"),
            ("codex", "plan", Plan, "plan"),
            ("claude", "auto", AutoReview, "auto"),
            ("antigravity", "auto", Default, "default"),
            ("agy", "accept-edits", AcceptEdits, "acceptEdits"),
        ] {
            assert_eq!(parse_permission_mode(provider, id).unwrap(), expected);
            assert_eq!(current(provider, Some(id)).as_deref(), Some(canonical));
            assert!(
                menu(provider, Some(canonical))
                    .iter()
                    .any(|m| m["id"] == canonical)
            );
        }
        assert!(menu("pi", None).is_empty());
        assert!(parse_permission_mode("claude", "full-access").is_err());
        assert!(parse_permission_mode("antigravity", "auto-review").is_err());
    }
}
