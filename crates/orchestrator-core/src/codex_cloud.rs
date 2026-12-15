//! Codex Cloud adapter interface (interface only, default-off).
//!
//! This module defines the interface contract for a future Codex Cloud
//! adapter. It is intentionally implementation-free: no code is written
//! until the verification items in docs/codex-cloud-verification.md are
//! accepted. Extensions remain disabled by default.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

/// Error domain for Codex Cloud adapter operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudError {
    /// The adapter is disabled by default and has not been enabled.
    Disabled,
    /// The Cloud interface is not yet verified against the official spec.
    NotVerified,
    /// The Cloud session/thread is not available.
    SessionUnavailable {
        /// The thread identifier.
        thread_id: String,
    },
    /// Model selection is not supported for the requested model.
    ModelNotSupported {
        /// The requested model name.
        model: String,
    },
    /// Authentication to Cloud failed.
    AuthenticationFailed {
        /// The underlying reason.
        reason: String,
    },
    /// The Cloud operation exceeded its deadline.
    Timeout {
        /// The operation that timed out.
        operation: String,
    },
    /// The Cloud operation failed.
    OperationFailed {
        /// The operation that failed.
        operation: String,
        /// The underlying error message.
        reason: String,
    },
}

impl std::fmt::Display for CloudError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloudError::Disabled => {
                write!(f, "Codex Cloud adapter is disabled by default")
            }
            CloudError::NotVerified => {
                write!(
                    f,
                    "Codex Cloud interface is not verified against the official spec"
                )
            }
            CloudError::SessionUnavailable { thread_id } => {
                write!(f, "Cloud session unavailable: {thread_id}")
            }
            CloudError::ModelNotSupported { model } => {
                write!(f, "model not supported: {model}")
            }
            CloudError::AuthenticationFailed { reason } => {
                write!(f, "Cloud authentication failed: {reason}")
            }
            CloudError::Timeout { operation } => {
                write!(f, "Cloud operation timed out: {operation}")
            }
            CloudError::OperationFailed { operation, reason } => {
                write!(f, "Cloud operation failed: {operation}: {reason}")
            }
        }
    }
}

impl std::error::Error for CloudError {}

/// Result of a Cloud start/resume operation.
#[derive(Debug, Clone)]
pub struct CloudSessionResult {
    /// Cloud thread/session identifier.
    pub thread_id: String,
    /// Model selected for this session.
    pub model: String,
    /// Whether the session was resumed (true) or newly started (false).
    pub resumed: bool,
}

/// Abstract Cloud runtime interface.
///
/// This trait defines the contract that a verified Codex Cloud adapter must
/// implement. It is intentionally minimal and does not perform any network
/// operations itself. Implementations must not be enabled until the
/// verification items in docs/codex-cloud-verification.md are accepted.
pub trait CloudRuntimeInterface: Send + Sync {
    /// Starts or resumes a Cloud session for the given thread/model.
    fn start_or_resume(
        &self,
        thread_id: Option<&str>,
        model: Option<&str>,
    ) -> Result<CloudSessionResult, CloudError>;

    /// Sends a message to a Cloud session.
<<<<<<< HEAD
    fn send_message(&self, thread_id: &str, message: &str) -> Result<(), CloudError>;
=======
    fn send_message(
        &self,
        thread_id: &str,
        message: &str,
    ) -> Result<(), CloudError>;
>>>>>>> 4d7fae1 (Add Codex Cloud verification plan and adapter interface (F6B))

    /// Retrieves the latest result/events from a Cloud session.
    fn get_result(&self, thread_id: &str) -> Result<String, CloudError>;

    /// Cancels a Cloud session.
    fn cancel_session(&self, thread_id: &str) -> Result<(), CloudError>;
}

/// Cloud adapter wrapping a CloudRuntimeInterface implementation.
///
/// The adapter is disabled by default: all operations return
/// `CloudError::Disabled` until `enable()` is called, and even then the
/// underlying implementation must be verified against the official spec
/// before any real integration.
pub struct CloudAdapter {
    inner: Box<dyn CloudRuntimeInterface>,
    enabled: bool,
    verified: bool,
}

impl CloudAdapter {
    /// Creates a new CloudAdapter wrapping the given implementation.
    ///
    /// The adapter starts disabled. It must not be enabled until the
    /// verification items in docs/codex-cloud-verification.md are accepted.
    pub fn new(inner: Box<dyn CloudRuntimeInterface>) -> Self {
        Self {
            inner,
            enabled: false,
            verified: false,
        }
    }

    /// Returns whether the adapter is enabled.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Returns whether the adapter has been verified against the official spec.
    pub fn verified(&self) -> bool {
        self.verified
    }

    /// Enables the adapter. Requires prior verification.
    pub fn enable(&mut self) -> Result<(), CloudError> {
        if !self.verified {
            return Err(CloudError::NotVerified);
        }
        self.enabled = true;
        Ok(())
    }

    /// Marks the adapter as verified against the official spec.
    ///
    /// This should only be called after the verification items in
    /// docs/codex-cloud-verification.md are accepted and evidence is
    /// recorded privately in Engineering.
    pub fn mark_verified(&mut self) {
        self.verified = true;
    }

    /// Starts or resumes a Cloud session.
    pub fn start_or_resume(
        &self,
        thread_id: Option<&str>,
        model: Option<&str>,
    ) -> Result<CloudSessionResult, CloudError> {
        if !self.enabled {
            return Err(CloudError::Disabled);
        }
        self.inner.start_or_resume(thread_id, model)
    }

    /// Sends a message to a Cloud session.
    pub fn send_message(&self, thread_id: &str, message: &str) -> Result<(), CloudError> {
        if !self.enabled {
            return Err(CloudError::Disabled);
        }
        self.inner.send_message(thread_id, message)
    }

    /// Retrieves the latest result/events from a Cloud session.
    pub fn get_result(&self, thread_id: &str) -> Result<String, CloudError> {
        if !self.enabled {
            return Err(CloudError::Disabled);
        }
        self.inner.get_result(thread_id)
    }

    /// Cancels a Cloud session.
    pub fn cancel_session(&self, thread_id: &str) -> Result<(), CloudError> {
        if !self.enabled {
            return Err(CloudError::Disabled);
        }
        self.inner.cancel_session(thread_id)
    }
}

impl Default for CloudAdapter {
    fn default() -> Self {
        Self {
            inner: Box::new(UnverifiedCloud),
            enabled: false,
            verified: false,
        }
    }
}

/// Placeholder implementation that rejects all operations until a verified
/// implementation is provided.
struct UnverifiedCloud;

impl CloudRuntimeInterface for UnverifiedCloud {
    fn start_or_resume(
        &self,
        _thread_id: Option<&str>,
        _model: Option<&str>,
    ) -> Result<CloudSessionResult, CloudError> {
        Err(CloudError::NotVerified)
    }

    fn send_message(&self, _thread_id: &str, _message: &str) -> Result<(), CloudError> {
        Err(CloudError::NotVerified)
    }

    fn get_result(&self, _thread_id: &str) -> Result<String, CloudError> {
        Err(CloudError::NotVerified)
    }

    fn cancel_session(&self, _thread_id: &str) -> Result<(), CloudError> {
        Err(CloudError::NotVerified)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapter_disabled_by_default() {
        let _adapter = CloudAdapter::default();
        assert!(!_adapter.enabled());
        assert!(!_adapter.verified());
        assert!(matches!(
            _adapter.start_or_resume(None, None),
            Err(CloudError::Disabled)
        ));
        assert!(matches!(
            _adapter.send_message("thread-1", "hello"),
            Err(CloudError::Disabled)
        ));
        assert!(matches!(
            _adapter.get_result("thread-1"),
            Err(CloudError::Disabled)
        ));
        assert!(matches!(
            _adapter.cancel_session("thread-1"),
            Err(CloudError::Disabled)
        ));
    }

    #[test]
    fn adapter_cannot_enable_without_verification() {
        let mut adapter = CloudAdapter::default();
<<<<<<< HEAD
        assert!(matches!(adapter.enable(), Err(CloudError::NotVerified)));
=======
        assert!(matches!(
            adapter.enable(),
            Err(CloudError::NotVerified)
        ));
>>>>>>> 4d7fae1 (Add Codex Cloud verification plan and adapter interface (F6B))
        assert!(!adapter.enabled());
    }

    #[test]
    fn adapter_enable_after_verification() {
        let mut adapter = CloudAdapter::default();
        adapter.mark_verified();
        assert!(adapter.enable().is_ok());
        assert!(adapter.enabled());
        assert!(adapter.verified());
    }

    #[test]
    fn unverified_inner_returns_not_verified() {
        let _adapter = CloudAdapter::default();
        // Even after enabling, unverified inner returns NotVerified.
        // (enable() itself requires verification, so this tests the inner
        // implementation directly.)
        let inner: Box<dyn CloudRuntimeInterface> = Box::new(UnverifiedCloud);
        assert!(matches!(
            inner.start_or_resume(None, None),
            Err(CloudError::NotVerified)
        ));
    }

    #[test]
    fn cloud_error_display() {
        let err = CloudError::SessionUnavailable {
            thread_id: "thread-abc".to_string(),
        };
        assert!(err.to_string().contains("thread-abc"));

        let err = CloudError::ModelNotSupported {
            model: "unknown-model".to_string(),
        };
        assert!(err.to_string().contains("unknown-model"));
    }

    #[test]
    fn cloud_session_result_fields() {
        let result = CloudSessionResult {
            thread_id: "thread-123".to_string(),
            model: "gpt-4".to_string(),
            resumed: true,
        };
        assert_eq!(result.thread_id, "thread-123");
        assert_eq!(result.model, "gpt-4");
        assert!(result.resumed);
    }
}
