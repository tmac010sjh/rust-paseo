//! Multi-threaded high-concurrency Paseo daemon core.
//!
//! Local transport, sharded state and validated persistent session dispatch.

mod agent_attention;
#[cfg(test)]
#[path = "archived_error_tests.rs"]
mod archived_error_tests;
pub mod auth;
pub mod auth_admission;
mod checkout_events;
pub mod checkout_pipeline;
mod client_observations;
mod connected_clients;
pub mod daemon_password;
mod diff_subscriptions;
pub mod directory;
mod directory_v021;
mod discovery_page;
#[cfg(test)]
#[path = "discovery_page_tests.rs"]
mod discovery_page_tests;
mod discovery_query;
pub mod dispatch;
mod durable_queue;
mod durable_timeline;
mod failure_diagnostics;
#[cfg(test)]
mod failure_diagnostics_tests;
mod file_observation;
pub mod folder_list;
pub mod git_execution;
mod git_mutations;
mod git_routes;
mod hosts;
pub mod manager;
#[cfg(test)]
mod manager_cancel_tests;
pub mod mcp_gateway;
pub mod pairing;
mod password_management;
mod persistent_directory;
mod pi_sessions;
mod provider_catalog;
#[cfg(test)]
mod provider_children_tests;
mod provider_handoff;
mod provider_modes;
pub mod provider_runs;
#[cfg(test)]
mod provider_startup_tests;
mod queue_observations;
mod resource_locks;
#[cfg(all(test, target_os = "linux"))]
mod restart_inspect_tests;
pub mod server;
mod session_context;
#[cfg(test)]
mod settled_error_cancel_tests;
mod sharded;
pub mod singleflight;
pub mod stream_capsule;
mod terminal_collections;
mod terminal_model;
mod terminal_screen;
mod terminal_service;
mod terminal_streams;
mod terminal_wrap;
pub mod timeline;
mod timeline_projection;
pub mod transport;
mod transport_http;
mod workspace_activity;
mod workspace_scripts;

pub mod relay_bridge;

pub const DAEMON_NAME: &str = "rust-paseo-daemon";

/// Linux lifecycle ownership and primitives, reusable by daemon and CLI entries.
#[cfg(target_os = "linux")]
pub mod lifecycle;
