#![cfg(target_os = "linux")]
//! Repeat the lib regression through the actual daemon guardian executable.
use paseo_daemon::{lifecycle, provider_runs};

#[path = "../src/provider_startup_tests.rs"]
mod provider_startup_tests;
