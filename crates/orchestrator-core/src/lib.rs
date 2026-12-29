//! Typed domain core for Rejentt Orchestrator.
//!
//! Design stage: minimal foundation crate. Domain IDs, errors and ports
//! are introduced incrementally as capability work packages are accepted.
//! Safe Rust by default.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

pub mod app_server;
pub mod benchmark;
pub mod cli;
pub mod codex_cloud;
pub mod codex_runner;
pub mod config;

pub mod process;

pub mod github_gateway;

pub mod mcp;
pub mod orchestrator;

pub mod review;

pub mod roles;

pub mod scheduler;
pub mod tracker;
pub mod workspace;

pub use process::{ProcessSupervisor, ProcessSupervisorError, WorkspaceCleanupError};

/// Domain-scoped identifier for orchestration entities (task, session, turn, etc.).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct DomainId(u64);

impl DomainId {
    /// Creates a new domain identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed error domain for the orchestration core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreError {
    /// The requested domain identifier is not registered or known.
    UnknownDomainId(DomainId),
    /// The requested operation is not supported in the current state.
    UnsupportedOperation,
}

impl core::fmt::Display for CoreError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            CoreError::UnknownDomainId(id) => write!(f, "unknown domain id {}", id.value()),
            CoreError::UnsupportedOperation => write!(f, "unsupported operation in current state"),
        }
    }
}

impl core::error::Error for CoreError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domain_id_round_trip() {
        let id = DomainId::new(42);
        assert_eq!(id.value(), 42);
        assert_eq!(DomainId::default().value(), 0);
    }

    #[test]
    fn core_error_display_unknown() {
        let err = CoreError::UnknownDomainId(DomainId::new(7));
        assert_eq!(err.to_string(), "unknown domain id 7");
    }

    #[test]
    fn core_error_display_unsupported() {
        let err = CoreError::UnsupportedOperation;
        assert_eq!(err.to_string(), "unsupported operation in current state");
    }
}
