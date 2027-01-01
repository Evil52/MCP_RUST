//! Application adapters for the access registry, credentials and background jobs.
//! Preserve the public paths consumed by existing binaries and integrations.

pub use mcp_reporting::*;

pub mod advertising_history;
pub mod collector_service;
pub mod cost_import_service;
#[cfg(unix)]
pub mod credential_bootstrap;
mod registry_adapter;
pub mod service;
pub mod source_collection;

#[cfg(test)]
mod readiness_tests;
#[cfg(test)]
mod test_files;
