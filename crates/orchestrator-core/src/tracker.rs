//! Tracker contract and first baseline adapter for Rejentt Orchestrator.
//!
//! Provides an abstract tracker port trait, opaque ID normalization,
//! provider profile, pagination, eligibility checking, and failure/rate-limit
//! handling. Includes a mock provider for reproducible tests; no live writes
//! to external trackers in baseline.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::collections::HashMap;

/// Typed identifier for tracker issues/tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct TrackerId(u64);

impl TrackerId {
    /// Creates a new tracker identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed error domain for tracker operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackerError {
    /// The tracker ID is not recognized or not eligible.
    NotEligible {
        /// The tracker ID that failed eligibility.
        id: TrackerId,
    },
    /// The tracker operation failed.
    IoError {
        /// The operation that failed.
        operation: String,
        /// The underlying error message.
        source: String,
    },
    /// The tracker returned a rate-limit response.
    RateLimited {
        /// Suggested retry-after duration in seconds.
        retry_after_seconds: u64,
    },
    /// The tracker ID could not be normalized.
    InvalidId {
        /// The raw ID that failed normalization.
        raw: String,
    },
}

impl std::fmt::Display for TrackerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TrackerError::NotEligible { id } => {
                write!(f, "tracker not eligible: {}", id.value())
            }
            TrackerError::IoError { operation, source } => {
                write!(f, "tracker IO error during {operation}: {source}")
            }
            TrackerError::RateLimited {
                retry_after_seconds,
            } => {
                write!(
                    f,
                    "tracker rate limited, retry after {retry_after_seconds}s"
                )
            }
            TrackerError::InvalidId { raw } => {
                write!(f, "invalid tracker ID: {raw}")
            }
        }
    }
}

impl std::error::Error for TrackerError {}

/// Provider profile for a tracker integration.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProviderProfile {
    /// Provider name (e.g. "github", "linear").
    pub name: String,
    /// Whether the provider is enabled.
    pub enabled: bool,
    /// Base API URL.
    pub base_url: String,
    /// Authentication token (kept out of logs).
    pub auth_token: String,
    /// Maximum retries for transient failures.
    pub max_retries: u32,
}

impl ProviderProfile {
    /// Creates a provider profile with sensible defaults.
    pub fn new(name: String, base_url: String, auth_token: String) -> Self {
        Self {
            name,
            enabled: true,
            base_url,
            auth_token,
            max_retries: 3,
        }
    }

    /// Returns a safe (redacted) representation for logging.
    pub fn safe_repr(&self) -> String {
        format!(
            "ProviderProfile {{ name: {}, enabled: {}, base_url: {}, max_retries: {} }}",
            self.name, self.enabled, self.base_url, self.max_retries
        )
    }
}

/// Pagination parameters for tracker list operations.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Pagination {
    /// Page number (1-based).
    pub page: u32,
    /// Page size (max 100).
    pub page_size: u32,
}

impl Pagination {
    /// Creates pagination with validation.
    pub fn new(page: u32, page_size: u32) -> Result<Self, TrackerError> {
        if page == 0 {
            return Err(TrackerError::InvalidId {
                raw: format!("page={page}"),
            });
        }
        if page_size == 0 || page_size > 100 {
            return Err(TrackerError::InvalidId {
                raw: format!("page_size={page_size}"),
            });
        }
        Ok(Self { page, page_size })
    }
}

/// Result of eligibility check for a tracker item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Eligibility {
    /// Whether the item is eligible for processing.
    pub eligible: bool,
    /// Reason for the decision (public-safe, no secrets).
    pub reason: String,
}

/// Abstract tracker port. Implementations talk to external trackers;
/// the orchestrator depends only on this trait.
pub trait TrackerPort: Send + Sync {
    /// Returns the provider profile for this tracker.
    fn provider_profile(&self) -> ProviderProfile;

    /// Normalizes an opaque external ID into a TrackerId.
    ///
    /// Returns `InvalidId` if the raw ID cannot be parsed.
    fn normalize_id(&self, raw_id: &str) -> Result<TrackerId, TrackerError>;

    /// Checks whether a tracker item is eligible for orchestration.
    fn check_eligibility(&self, id: TrackerId) -> Result<Eligibility, TrackerError>;

    /// Lists eligible tracker items with pagination.
    fn list_eligible(&self, pagination: Pagination) -> Result<Vec<TrackerId>, TrackerError>;

    /// Reports a failure for a tracker item (e.g. reconciliation mismatch).
    fn report_failure(&self, id: TrackerId, reason: &str) -> Result<(), TrackerError>;
}

/// Mock tracker for reproducible tests. No live writes.
#[derive(Debug, Clone, Default)]
pub struct MockTracker {
    provider: ProviderProfile,
    eligible_ids: Vec<TrackerId>,
    failures: HashMap<TrackerId, String>,
    rate_limited: bool,
}

impl MockTracker {
    /// Creates a mock tracker with the given provider and eligible IDs.
    pub fn new(provider: ProviderProfile, eligible_ids: Vec<TrackerId>) -> Self {
        Self {
            provider,
            eligible_ids,
            failures: HashMap::new(),
            rate_limited: false,
        }
    }

    /// Marks the tracker as rate-limited.
    pub fn with_rate_limit(mut self) -> Self {
        self.rate_limited = true;
        self
    }

    /// Records a failure reason for a tracker ID.
    pub fn with_failure(mut self, id: TrackerId, reason: String) -> Self {
        self.failures.insert(id, reason);
        self
    }

    /// Returns a reference to the recorded failures.
    pub fn failures(&self) -> &HashMap<TrackerId, String> {
        &self.failures
    }
}

impl TrackerPort for MockTracker {
    fn provider_profile(&self) -> ProviderProfile {
        self.provider.clone()
    }

    fn normalize_id(&self, raw_id: &str) -> Result<TrackerId, TrackerError> {
        let parsed: u64 = raw_id.parse().map_err(|_| TrackerError::InvalidId {
            raw: raw_id.to_string(),
        })?;
        Ok(TrackerId::new(parsed))
    }

    fn check_eligibility(&self, id: TrackerId) -> Result<Eligibility, TrackerError> {
        if self.rate_limited {
            return Err(TrackerError::RateLimited {
                retry_after_seconds: 30,
            });
        }
        if self.eligible_ids.contains(&id) {
            Ok(Eligibility {
                eligible: true,
                reason: "in mock eligible list".to_string(),
            })
        } else {
            Err(TrackerError::NotEligible { id })
        }
    }

    fn list_eligible(&self, _pagination: Pagination) -> Result<Vec<TrackerId>, TrackerError> {
        if self.rate_limited {
            return Err(TrackerError::RateLimited {
                retry_after_seconds: 30,
            });
        }
        Ok(self.eligible_ids.clone())
    }

    fn report_failure(&self, id: TrackerId, reason: &str) -> Result<(), TrackerError> {
        if self.rate_limited {
            return Err(TrackerError::RateLimited {
                retry_after_seconds: 30,
            });
        }
        // Mock records but does not persist (no live writes).
        let _ = id;
        let _ = reason;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_id_round_trip() {
        let id = TrackerId::new(42);
        assert_eq!(id.value(), 42);
    }

    #[test]
    fn provider_profile_safe_repr_no_secret() {
        let profile = ProviderProfile::new(
            "github".to_string(),
            "https://api.example.com".to_string(),
            "secret-token".to_string(),
        );
        let repr = profile.safe_repr();
        assert!(!repr.contains("secret-token"));
        assert!(repr.contains("github"));
    }

    #[test]
    fn normalize_id_valid() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![],
        );
        let id = tracker.normalize_id("42").unwrap();
        assert_eq!(id.value(), 42);
    }

    #[test]
    fn normalize_id_invalid() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![],
        );
        let result = tracker.normalize_id("not-a-number");
        assert!(matches!(result, Err(TrackerError::InvalidId { .. })));
    }

    #[test]
    fn eligibility_eligible() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![TrackerId::new(1), TrackerId::new(2)],
        );
        let result = tracker.check_eligibility(TrackerId::new(1)).unwrap();
        assert!(result.eligible);
    }

    #[test]
    fn eligibility_not_eligible() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![TrackerId::new(1)],
        );
        let result = tracker.check_eligibility(TrackerId::new(99));
        assert!(matches!(result, Err(TrackerError::NotEligible { .. })));
    }

    #[test]
    fn eligibility_rate_limited() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![TrackerId::new(1)],
        )
        .with_rate_limit();
        let result = tracker.check_eligibility(TrackerId::new(1));
        assert!(matches!(result, Err(TrackerError::RateLimited { .. })));
    }

    #[test]
    fn pagination_validation() {
        assert!(Pagination::new(0, 10).is_err());
        assert!(Pagination::new(1, 0).is_err());
        assert!(Pagination::new(1, 101).is_err());
        assert!(Pagination::new(1, 10).is_ok());
    }

    #[test]
    fn list_eligible() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![TrackerId::new(1), TrackerId::new(2), TrackerId::new(3)],
        );
        let ids = tracker
            .list_eligible(Pagination::new(1, 10).unwrap())
            .unwrap();
        assert_eq!(ids.len(), 3);
    }

    #[test]
    fn report_failure_no_live_write() {
        let tracker = MockTracker::new(
            ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
            vec![],
        );
        let result = tracker.report_failure(TrackerId::new(1), "test failure");
        assert!(result.is_ok());
        assert!(tracker.failures().is_empty());
    }
}
