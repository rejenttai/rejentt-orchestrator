//! Tracker contract and first baseline adapter for Rejentt Orchestrator.
//!
//! Provides an abstract tracker port trait, opaque ID normalization,
//! provider profile, pagination, eligibility checking, and failure/rate-limit
//! handling. Includes a mock provider for reproducible tests; no live writes
//! to external trackers in baseline.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use crate::process::{self, ProcessSupervisor};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_GH_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_GH_STDOUT_BYTES: usize = 64 * 1024 * 1024;
const MAX_GH_STDERR_BYTES: usize = 1024 * 1024;
const GH_LIST_ISSUES_QUERY: &str = "query($owner: String!, $name: String!, $endCursor: String) { repository(owner: $owner, name: $name) { issues(first: 100, after: $endCursor, states: [OPEN, CLOSED]) { nodes { number title body state createdAt url labels(first: 100) { nodes { name } pageInfo { hasNextPage } } blockedBy(first: 100) { nodes { number state } pageInfo { hasNextPage } } } pageInfo { hasNextPage endCursor } } } }";
const GH_LIST_ISSUES_FILTER: &str = ".data.repository.issues.nodes[] | {number,title,body,state,created_at:.createdAt,url,labels:.labels.nodes,labelsHasNextPage:.labels.pageInfo.hasNextPage,blockedBy:.blockedBy.nodes,blockedByHasNextPage:.blockedBy.pageInfo.hasNextPage}";
const GH_VIEW_ISSUE_QUERY: &str = "query($owner: String!, $name: String!, $number: Int!) { repository(owner: $owner, name: $name) { issue(number: $number) { number title body state createdAt url labels(first: 100) { nodes { name } pageInfo { hasNextPage } } blockedBy(first: 100) { nodes { number state } pageInfo { hasNextPage } } } } }";
const GH_VIEW_ISSUE_FILTER: &str = ".data.repository.issue | if . == null then null else {number,title,body,state,created_at:.createdAt,url,labels:.labels.nodes,labelsHasNextPage:.labels.pageInfo.hasNextPage,blockedBy:.blockedBy.nodes,blockedByHasNextPage:.blockedBy.pageInfo.hasNextPage} end";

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
    /// The caller cancelled an in-flight tracker operation.
    Cancelled,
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
            TrackerError::Cancelled => write!(f, "tracker operation cancelled"),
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
#[derive(Clone, PartialEq, Eq, Default)]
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

impl std::fmt::Debug for ProviderProfile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProviderProfile")
            .field("name", &self.name)
            .field("enabled", &self.enabled)
            .field("base_url", &self.base_url)
            .field("auth_token", &"[REDACTED]")
            .field("max_retries", &self.max_retries)
            .finish()
    }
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
    fn debug_output_redacts_provider_token_in_profile_and_mock() {
        let token = "private-test-token";
        let profile = ProviderProfile::new(
            "github".to_string(),
            "https://api.example.com".to_string(),
            token.to_string(),
        );
        let tracker = MockTracker::new(profile.clone(), vec![]);

        assert!(!format!("{profile:?}").contains(token));
        assert!(!format!("{tracker:?}").contains(token));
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

/// Normalized tracker work item used for dispatch and prompt rendering.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TrackerIssue {
    /// Stable opaque dispatch identity within the configured tracker scope.
    pub id: String,
    /// Human-readable unique identifier used for workspace keys and logs.
    pub identifier: String,
    /// Issue title.
    pub title: String,
    /// Optional issue description.
    pub description: Option<String>,
    /// Optional priority (lower numbers are higher priority).
    pub priority: Option<i64>,
    /// Provider-native state name.
    pub state: String,
    /// Normalized (lowercase) labels.
    pub labels: Vec<String>,
    /// Whether the adapter considers this issue dispatchable.
    pub dispatchable: bool,
    /// Identifiers or IDs of blocking issues (best effort).
    pub blocked_by: Vec<String>,
    /// Optional human-readable URL.
    pub url: Option<String>,
    /// Optional creation timestamp in Unix milliseconds.
    pub created_at_ms: Option<i64>,
}

impl TrackerIssue {
    /// Creates a normalized issue with default dispatchable=true and no blockers.
    pub fn new(
        id: impl Into<String>,
        identifier: impl Into<String>,
        title: impl Into<String>,
        state: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            identifier: identifier.into(),
            title: title.into(),
            description: None,
            priority: None,
            state: state.into(),
            labels: Vec::new(),
            dispatchable: true,
            blocked_by: Vec::new(),
            url: None,
            created_at_ms: None,
        }
    }

    /// Returns the normalized (trimmed, lowercase) state name.
    pub fn normalized_state(&self) -> String {
        self.state.trim().to_ascii_lowercase()
    }
}

/// Read/write tracked issues port used by the orchestrator runtime.
///
/// Implementations must be safe for concurrent reads and state updates. All
/// external input failures map to [`TrackerError`].
pub trait IssueStore: Send + Sync {
    /// Returns all tracked issues visible to the configured scope.
    fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError>;

    /// Fetches a single issue by opaque ID.
    fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError>;

    /// Fetches an issue while observing worker cancellation when supported.
    fn get_issue_cancellable(
        &self,
        id: &str,
        cancel: &AtomicBool,
    ) -> Result<Option<TrackerIssue>, TrackerError> {
        if cancel.load(Ordering::SeqCst) {
            return Err(TrackerError::Cancelled);
        }
        self.get_issue(id)
    }

    /// Updates the provider-native state for an issue.
    fn set_issue_state(&self, id: &str, state: &str) -> Result<(), TrackerError>;
}

/// Local JSON-backed issue store for deterministic development and tests.
///
/// The file contains a JSON array of issue objects. Updates replace the file
/// atomically via a privately created sibling temp file and rename. The path
/// is used as given; deployments must place it in a directory writable only by
/// the orchestrator account.
pub struct LocalJsonIssueStore {
    path: PathBuf,
    update_lock: Mutex<()>,
}

impl LocalJsonIssueStore {
    /// Creates a local store rooted at `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            update_lock: Mutex::new(()),
        }
    }

    /// Returns the configured store path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn read_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
        let content = std::fs::read_to_string(&self.path).map_err(|e| TrackerError::IoError {
            operation: "read local issue store".to_string(),
            source: e.to_string(),
        })?;
        let values: Vec<serde_json::Value> =
            serde_json::from_str(&content).map_err(|e| TrackerError::IoError {
                operation: "parse local issue store".to_string(),
                source: e.to_string(),
            })?;
        let mut issues = Vec::with_capacity(values.len());
        for value in values {
            issues.push(parse_json_issue(&value)?);
        }
        let mut ids = std::collections::HashSet::new();
        let mut identifiers = std::collections::HashSet::new();
        for issue in &issues {
            if issue.id.trim().is_empty() || issue.identifier.trim().is_empty() {
                return Err(TrackerError::IoError {
                    operation: "validate local issue store".to_string(),
                    source: "issue id and identifier must be non-empty".to_string(),
                });
            }
            if !ids.insert(issue.id.clone()) {
                return Err(TrackerError::IoError {
                    operation: "validate local issue store".to_string(),
                    source: format!("duplicate issue id: {}", issue.id),
                });
            }
            if !identifiers.insert(issue.identifier.clone()) {
                return Err(TrackerError::IoError {
                    operation: "validate local issue store".to_string(),
                    source: format!("duplicate issue identifier: {}", issue.identifier),
                });
            }
        }
        Ok(issues)
    }

    fn write_issues(&self, issues: &[TrackerIssue]) -> Result<(), TrackerError> {
        static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
        let value = serde_json::to_value(issues).map_err(|e| TrackerError::IoError {
            operation: "serialize local issue store".to_string(),
            source: e.to_string(),
        })?;
        let body = serde_json::to_string_pretty(&value).map_err(|e| TrackerError::IoError {
            operation: "serialize local issue store".to_string(),
            source: e.to_string(),
        })?;
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        let file_name = self
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| TrackerError::IoError {
                operation: "write local issue store".to_string(),
                source: "store path must have a UTF-8 file name".to_string(),
            })?;
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)
            .map_err(|e| TrackerError::IoError {
                operation: "create local issue store temp file".to_string(),
                source: e.to_string(),
            })?;
        let write_result = file
            .write_all(body.as_bytes())
            .and_then(|_| file.write_all(b"\n"))
            .and_then(|_| file.sync_all());
        drop(file);
        if let Err(e) = write_result {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(TrackerError::IoError {
                operation: "write local issue store".to_string(),
                source: e.to_string(),
            });
        }
        if let Err(e) = std::fs::rename(&tmp_path, &self.path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(TrackerError::IoError {
                operation: "replace local issue store".to_string(),
                source: e.to_string(),
            });
        }
        Ok(())
    }
}

fn parse_json_issue(value: &serde_json::Value) -> Result<TrackerIssue, TrackerError> {
    let object = value.as_object().ok_or_else(|| TrackerError::IoError {
        operation: "parse local issue store".to_string(),
        source: "each issue must be a JSON object".to_string(),
    })?;
    let required = |key: &str| -> Result<String, TrackerError> {
        object
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse local issue store".to_string(),
                source: format!("missing string field '{key}'"),
            })
    };
    let description = match object.get("description") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(_) => {
            return Err(TrackerError::IoError {
                operation: "parse local issue store".to_string(),
                source: "description must be a string or null".to_string(),
            });
        }
    };
    let priority = match object.get("priority") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(value.as_i64().ok_or_else(|| TrackerError::IoError {
            operation: "parse local issue store".to_string(),
            source: "priority must be an integer or null".to_string(),
        })?),
    };
    let labels = match object.get("labels") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(|text| text.trim().to_ascii_lowercase())
                    .ok_or_else(|| TrackerError::IoError {
                        operation: "parse local issue store".to_string(),
                        source: "labels must be strings".to_string(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => {
            return Err(TrackerError::IoError {
                operation: "parse local issue store".to_string(),
                source: "labels must be an array".to_string(),
            });
        }
    };
    let dispatchable = object
        .get("dispatchable")
        .map(|value| {
            value.as_bool().ok_or_else(|| TrackerError::IoError {
                operation: "parse local issue store".to_string(),
                source: "dispatchable must be a boolean".to_string(),
            })
        })
        .transpose()?
        .unwrap_or(true);
    let blocked_by = match object.get("blocked_by") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| TrackerError::IoError {
                        operation: "parse local issue store".to_string(),
                        source: "blocked_by must contain strings".to_string(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => {
            return Err(TrackerError::IoError {
                operation: "parse local issue store".to_string(),
                source: "blocked_by must be an array".to_string(),
            });
        }
    };
    let url = object
        .get("url")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let created_at_ms = object
        .get("created_at_ms")
        .and_then(serde_json::Value::as_i64);
    Ok(TrackerIssue {
        id: required("id")?,
        identifier: required("identifier")?,
        title: required("title")?,
        description,
        priority,
        state: required("state")?,
        labels,
        dispatchable,
        blocked_by,
        url,
        created_at_ms,
    })
}

impl IssueStore for LocalJsonIssueStore {
    fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
        self.read_issues()
    }

    fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
        Ok(self.read_issues()?.into_iter().find(|issue| issue.id == id))
    }

    fn set_issue_state(&self, id: &str, state: &str) -> Result<(), TrackerError> {
        if id.trim().is_empty() || state.trim().is_empty() {
            return Err(TrackerError::InvalidId {
                raw: format!("id={id:?} state={state:?}"),
            });
        }
        let _guard = self.update_lock.lock().map_err(|_| TrackerError::IoError {
            operation: "lock local issue store".to_string(),
            source: "update lock poisoned".to_string(),
        })?;
        let mut issues = self.read_issues()?;
        let issue = issues
            .iter_mut()
            .find(|issue| issue.id == id)
            .ok_or_else(|| TrackerError::InvalidId {
                raw: id.to_string(),
            })?;
        issue.state = state.to_string();
        self.write_issues(&issues)
    }
}

/// GitHub Issues adapter backed by the authenticated `gh` CLI.
///
/// Commands are invoked without a shell, with explicit repository and issue
/// arguments. Authentication and repository access are enforced by the `gh`
/// CLI using host-side credentials; no credentials are passed in arguments or
/// returned in issue data.
pub struct GitHubCliIssueStore {
    repo: String,
    host: Option<String>,
    gh_executable: String,
    command_timeout: Duration,
    supervisor: Option<ProcessSupervisor>,
}

impl GitHubCliIssueStore {
    /// Creates an adapter for `repo` (`owner/name`) using `gh` from `PATH`.
    pub fn new(repo: impl Into<String>) -> Self {
        Self {
            repo: repo.into(),
            host: None,
            gh_executable: "gh".to_string(),
            command_timeout: DEFAULT_GH_COMMAND_TIMEOUT,
            supervisor: None,
        }
    }

    /// Overrides the `gh` executable path (used for tests and pinning).
    pub fn with_gh_executable(mut self, executable: impl Into<String>) -> Self {
        self.gh_executable = executable.into();
        self
    }

    /// Pins every command to a specific GitHub hostname.
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// Sets the bounded execution time for one `gh` command.
    pub fn with_command_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.command_timeout = timeout;
        self
    }

    /// Uses the runtime's shared process supervisor for GitHub CLI children.
    pub fn with_supervisor(mut self, supervisor: ProcessSupervisor) -> Self {
        self.supervisor = Some(supervisor);
        self
    }

    fn run_gh(&self, args: &[&str]) -> Result<String, TrackerError> {
        self.run_gh_cancellable(args, None)
    }

    fn run_gh_cancellable(
        &self,
        args: &[&str],
        cancel: Option<&AtomicBool>,
    ) -> Result<String, TrackerError> {
        let supervisor = match &self.supervisor {
            Some(supervisor) => supervisor.clone(),
            None => ProcessSupervisor::new().map_err(|error| TrackerError::IoError {
                operation: "start GitHub CLI process supervisor".to_string(),
                source: error.to_string(),
            })?,
        };
        let (stdout_reader, stdout_writer) =
            UnixStream::pair().map_err(|error| TrackerError::IoError {
                operation: "create gh stdout transport".to_string(),
                source: error.to_string(),
            })?;
        let (stderr_reader, stderr_writer) =
            UnixStream::pair().map_err(|error| TrackerError::IoError {
                operation: "create gh stderr transport".to_string(),
                source: error.to_string(),
            })?;
        stdout_reader
            .set_nonblocking(true)
            .and_then(|_| stderr_reader.set_nonblocking(true))
            .map_err(|error| TrackerError::IoError {
                operation: "configure gh output transport".to_string(),
                source: error.to_string(),
            })?;
        let mut command = Command::new(&self.gh_executable);
        command
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::from(OwnedFd::from(stdout_writer)))
            .stderr(Stdio::from(OwnedFd::from(stderr_writer)));
        apply_github_environment(&mut command);
        command
            .env("GH_PROMPT_DISABLED", "1")
            .env("GH_NO_UPDATE_NOTIFIER", "1");
        if let Some(host) = &self.host {
            command.env("GH_HOST", host);
        }
        process::start_process_group(&mut command);
        let child = command.spawn().map_err(|error| TrackerError::IoError {
            operation: "run gh".to_string(),
            source: error.to_string(),
        })?;
        let pid = child.id();
        let cancelled = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        let stdout_cancel = Arc::clone(&cancelled);
        let stdout_finished = Arc::clone(&finished);
        let stdout_thread = match thread::Builder::new()
            .name("rejentt-gh-stdout".to_string())
            .spawn(move || {
                capture_gh_output(
                    stdout_reader,
                    stdout_cancel,
                    stdout_finished,
                    MAX_GH_STDOUT_BYTES,
                )
            }) {
            Ok(thread) => thread,
            Err(error) => {
                let _ = process::terminate_child_process_for_workspace(
                    child,
                    &supervisor.reaper(),
                    None,
                );
                return Err(TrackerError::IoError {
                    operation: "start gh stdout reader".to_string(),
                    source: error.to_string(),
                });
            }
        };
        let stderr_cancel = Arc::clone(&cancelled);
        let stderr_finished = Arc::clone(&finished);
        let stderr_thread = match thread::Builder::new()
            .name("rejentt-gh-stderr".to_string())
            .spawn(move || {
                capture_gh_output(
                    stderr_reader,
                    stderr_cancel,
                    stderr_finished,
                    MAX_GH_STDERR_BYTES,
                )
            }) {
            Ok(thread) => thread,
            Err(error) => {
                cancelled.store(true, Ordering::SeqCst);
                let _ = process::terminate_child_process_for_workspace(
                    child,
                    &supervisor.reaper(),
                    None,
                );
                let _ = stdout_thread.join();
                return Err(TrackerError::IoError {
                    operation: "start gh stderr reader".to_string(),
                    source: error.to_string(),
                });
            }
        };

        let deadline = Instant::now().checked_add(self.command_timeout);
        let mut wait_error = None;
        let mut timed_out = false;
        let mut cancelled_by_request = false;
        loop {
            if cancel.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
                cancelled_by_request = true;
                break;
            }
            match process::unreaped_child_exited(pid) {
                Ok(true) => break,
                Ok(false) if deadline.is_none_or(|deadline| Instant::now() >= deadline) => {
                    timed_out = true;
                    break;
                }
                Ok(false) => thread::sleep(Duration::from_millis(20)),
                Err(error) => {
                    wait_error = Some(error.to_string());
                    break;
                }
            }
        }
        let termination =
            process::terminate_child_process_for_workspace(child, &supervisor.reaper(), None);
        if timed_out
            || cancelled_by_request
            || wait_error.is_some()
            || termination.cleanup_error.is_some()
        {
            cancelled.store(true, Ordering::SeqCst);
        } else {
            // The leader may have exited before the reader threads were
            // scheduled. Drain all bytes already written before allowing the
            // nonblocking collectors to stop. A process that escaped the
            // group cannot hold shutdown open because WouldBlock ends a
            // finished capture.
            finished.store(true, Ordering::SeqCst);
        }
        let stdout = stdout_thread.join().map_err(|_| TrackerError::IoError {
            operation: "collect gh stdout".to_string(),
            source: "output reader panicked".to_string(),
        })?;
        let stderr = stderr_thread.join().map_err(|_| TrackerError::IoError {
            operation: "collect gh stderr".to_string(),
            source: "output reader panicked".to_string(),
        })?;
        if let Some(source) = termination.cleanup_error {
            return Err(TrackerError::IoError {
                operation: "clean up gh process group".to_string(),
                source,
            });
        }
        if cancelled_by_request {
            return Err(TrackerError::Cancelled);
        }
        if let Some(source) = wait_error {
            return Err(TrackerError::IoError {
                operation: "wait for gh".to_string(),
                source,
            });
        }
        if timed_out {
            return Err(TrackerError::IoError {
                operation: "run gh".to_string(),
                source: format!("command timed out after {:?}", self.command_timeout),
            });
        }
        if let Some(source) = stdout.error.or(stderr.error) {
            return Err(TrackerError::IoError {
                operation: "read gh output".to_string(),
                source,
            });
        }
        if stdout.truncated || stderr.truncated {
            return Err(TrackerError::IoError {
                operation: "read gh output".to_string(),
                source: "gh output exceeded its configured byte limit".to_string(),
            });
        }
        let status = termination.status.ok_or_else(|| TrackerError::IoError {
            operation: "run gh".to_string(),
            source: "gh process status unavailable after cleanup".to_string(),
        })?;
        let stderr = redact_gh_credentials(&String::from_utf8_lossy(&stderr.bytes));
        if !status.success() {
            let lower = stderr.to_ascii_lowercase();
            if lower.contains("rate limit") || lower.contains("secondary rate") {
                let retry_after = parse_retry_after_hint(&stderr).unwrap_or(60);
                return Err(TrackerError::RateLimited {
                    retry_after_seconds: retry_after,
                });
            }
            return Err(TrackerError::IoError {
                operation: "run gh".to_string(),
                source: format!(
                    "gh exited with {}: {}",
                    status,
                    stderr.chars().take(400).collect::<String>()
                ),
            });
        }
        String::from_utf8(stdout.bytes).map_err(|e| TrackerError::IoError {
            operation: "decode gh output".to_string(),
            source: e.to_string(),
        })
    }

    fn parse_github_issue(value: &serde_json::Value) -> Result<TrackerIssue, TrackerError> {
        let number = value
            .get("number")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse gh issue".to_string(),
                source: "missing issue number".to_string(),
            })?;
        let title = value
            .get("title")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse gh issue".to_string(),
                source: "missing issue title".to_string(),
            })?
            .to_string();
        let body = value
            .get("body")
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_string);
        let state = value
            .get("state")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse gh issue".to_string(),
                source: "missing issue state".to_string(),
            })?
            .to_ascii_lowercase();
        let labels = value
            .get("labels")
            .and_then(serde_json::Value::as_array)
            .or_else(|| {
                value
                    .pointer("/labels/nodes")
                    .and_then(serde_json::Value::as_array)
            })
            .map(|items| {
                items
                    .iter()
                    .filter_map(|label| label.get("name").and_then(serde_json::Value::as_str))
                    .map(|name| name.trim().to_ascii_lowercase())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let url = value
            .get("url")
            .or_else(|| value.get("html_url"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        let created_at_ms = value
            .get("createdAt")
            .or_else(|| value.get("created_at"))
            .and_then(serde_json::Value::as_str)
            .and_then(parse_rfc3339_ms);
        Ok(TrackerIssue {
            id: number.to_string(),
            identifier: format!("#{number}"),
            title,
            description: body,
            priority: None,
            state,
            labels,
            dispatchable: true,
            blocked_by: Vec::new(),
            url,
            created_at_ms,
        })
    }

    fn query_issue_list(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
        let (owner, name) = self.repo_parts()?;
        let owner_arg = format!("owner={owner}");
        let name_arg = format!("name={name}");
        let query_arg = format!("query={GH_LIST_ISSUES_QUERY}");
        let json = self.run_gh(&[
            "api",
            "graphql",
            "--paginate",
            "-F",
            &owner_arg,
            "-F",
            &name_arg,
            "-f",
            &query_arg,
            "--jq",
            GH_LIST_ISSUES_FILTER,
        ])?;
        parse_json_lines(&json, "parse GitHub issue list")?
            .iter()
            .map(Self::parse_github_issue_with_dependencies)
            .collect()
    }

    fn repo_parts(&self) -> Result<(&str, &str), TrackerError> {
        let Some((owner, name)) = self.repo.split_once('/') else {
            return Err(TrackerError::IoError {
                operation: "validate GitHub repository".to_string(),
                source: "repository must use owner/name form".to_string(),
            });
        };
        if owner.is_empty() || name.is_empty() || name.contains('/') {
            return Err(TrackerError::IoError {
                operation: "validate GitHub repository".to_string(),
                source: "repository must use owner/name form".to_string(),
            });
        }
        Ok((owner, name))
    }

    fn parse_github_issue_with_dependencies(
        value: &serde_json::Value,
    ) -> Result<TrackerIssue, TrackerError> {
        let mut issue = Self::parse_github_issue(value)?;
        let blockers = value
            .get("blockedBy")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse GitHub issue dependencies".to_string(),
                source: "blockedBy was not an array".to_string(),
            })?;
        for blocker in blockers {
            let state = blocker
                .get("state")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| TrackerError::IoError {
                    operation: "parse GitHub issue dependencies".to_string(),
                    source: "blocking issue state is missing".to_string(),
                })?;
            if state.eq_ignore_ascii_case("open") {
                let number = blocker
                    .get("number")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| TrackerError::IoError {
                        operation: "parse GitHub issue dependencies".to_string(),
                        source: "blocking issue number is missing".to_string(),
                    })?;
                issue.blocked_by.push(number.to_string());
            } else if !state.eq_ignore_ascii_case("closed") {
                return Err(TrackerError::IoError {
                    operation: "parse GitHub issue dependencies".to_string(),
                    source: "blocking issue has an unknown state".to_string(),
                });
            }
        }
        let has_more_blockers = value
            .get("blockedByHasNextPage")
            .and_then(serde_json::Value::as_bool)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse GitHub issue dependencies".to_string(),
                source: "blockedBy pagination status is missing".to_string(),
            })?;
        let labels_truncated = value
            .get("labelsHasNextPage")
            .and_then(serde_json::Value::as_bool)
            .ok_or_else(|| TrackerError::IoError {
                operation: "parse GitHub issue labels".to_string(),
                source: "label pagination status is missing".to_string(),
            })?;
        issue.dispatchable = issue.blocked_by.is_empty() && !has_more_blockers && !labels_truncated;
        Ok(issue)
    }
}

struct GhOutputCapture {
    bytes: Vec<u8>,
    truncated: bool,
    error: Option<String>,
}

fn capture_gh_output(
    mut stream: UnixStream,
    cancelled: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
    limit: usize,
) -> GhOutputCapture {
    let mut capture = GhOutputCapture {
        bytes: Vec::new(),
        truncated: false,
        error: None,
    };
    let mut chunk = [0u8; 8192];
    loop {
        if cancelled.load(Ordering::SeqCst) {
            break;
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => {
                let available = limit.saturating_sub(capture.bytes.len());
                let copied = available.min(read);
                capture.bytes.extend_from_slice(&chunk[..copied]);
                if copied < read {
                    capture.truncated = true;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if finished.load(Ordering::SeqCst) {
                    break;
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => {
                capture.error = Some(error.to_string());
                break;
            }
        }
    }
    capture
}

fn apply_github_environment(command: &mut Command) {
    const ALLOWED: &[&str] = &[
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
        "GH_HOST",
        "GH_CONFIG_DIR",
        "GH_NO_UPDATE_NOTIFIER",
        "GH_PROMPT_DISABLED",
    ];
    command.env_clear().envs(
        std::env::vars_os()
            .filter(|(key, _)| key.to_str().is_some_and(|name| ALLOWED.contains(&name))),
    );
}

fn redact_gh_credentials(message: &str) -> String {
    let mut redacted = message.to_string();
    for name in [
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    ] {
        if let Ok(secret) = std::env::var(name)
            && !secret.is_empty()
        {
            redacted = redacted.replace(&secret, "[REDACTED]");
        }
    }
    redacted
}

fn parse_json_lines(input: &str, operation: &str) -> Result<Vec<serde_json::Value>, TrackerError> {
    input
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line).map_err(|error| TrackerError::IoError {
                operation: operation.to_string(),
                source: error.to_string(),
            })
        })
        .collect()
}

fn parse_retry_after_hint(stderr: &str) -> Option<u64> {
    for word in stderr.split_whitespace() {
        if let Ok(value) = word
            .trim_matches(|c: char| !c.is_ascii_digit())
            .parse::<u64>()
            && value > 0
            && value <= 3600
        {
            return Some(value);
        }
    }
    None
}

fn parse_rfc3339_ms(input: &str) -> Option<i64> {
    // Minimal parser for `YYYY-MM-DDTHH:MM:SSZ` timestamps used for sorting.
    let bytes = input.as_bytes();
    if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || bytes[10] != b'T' {
        return None;
    }
    let date = parse_digits(&input[0..4])?;
    let month = parse_digits(&input[5..7])?;
    let day = parse_digits(&input[8..10])?;
    let hour = parse_digits(&input[11..13])?;
    let minute = parse_digits(&input[14..16])?;
    let second = parse_digits(&input[17..19])?;
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let days = days_from_civil(date as i64, month as i64, day as i64);
    let seconds = days * 86_400 + (hour as i64) * 3600 + (minute as i64) * 60 + second as i64;
    Some(seconds * 1000)
}

fn parse_digits(input: &str) -> Option<u32> {
    if input.is_empty() || !input.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    input.parse().ok()
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

impl IssueStore for GitHubCliIssueStore {
    fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
        self.query_issue_list()
    }

    fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
        self.get_issue_with_cancel(id, None)
    }

    fn get_issue_cancellable(
        &self,
        id: &str,
        cancel: &AtomicBool,
    ) -> Result<Option<TrackerIssue>, TrackerError> {
        self.get_issue_with_cancel(id, Some(cancel))
    }

    fn set_issue_state(&self, id: &str, state: &str) -> Result<(), TrackerError> {
        let number: u64 = id.parse().map_err(|_| TrackerError::InvalidId {
            raw: id.to_string(),
        })?;
        let number_arg = number.to_string();
        let normalized = state.trim().to_ascii_lowercase();
        let subcommand = match normalized.as_str() {
            "closed" | "close" | "done" => "close",
            "open" | "opened" | "reopen" => "reopen",
            _ => {
                return Err(TrackerError::IoError {
                    operation: "set github issue state".to_string(),
                    source: format!("unsupported GitHub state mapping: {state}"),
                });
            }
        };
        self.run_gh(&["issue", subcommand, &number_arg, "--repo", &self.repo])?;
        Ok(())
    }
}

impl GitHubCliIssueStore {
    fn get_issue_with_cancel(
        &self,
        id: &str,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<TrackerIssue>, TrackerError> {
        let number: u64 = id.parse().map_err(|_| TrackerError::InvalidId {
            raw: id.to_string(),
        })?;
        let (owner, name) = self.repo_parts()?;
        let owner_arg = format!("owner={owner}");
        let name_arg = format!("name={name}");
        let number_arg = format!("number={number}");
        let query_arg = format!("query={GH_VIEW_ISSUE_QUERY}");
        let json = match self.run_gh_cancellable(
            &[
                "api",
                "graphql",
                "-F",
                &owner_arg,
                "-F",
                &name_arg,
                "-F",
                &number_arg,
                "-f",
                &query_arg,
                "--jq",
                GH_VIEW_ISSUE_FILTER,
            ],
            cancel,
        ) {
            Ok(json) => json,
            Err(TrackerError::IoError { source, .. })
                if source
                    .to_ascii_lowercase()
                    .contains("could not resolve to an issue")
                    || source.to_ascii_lowercase().contains("not found") =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let value: serde_json::Value =
            serde_json::from_str(&json).map_err(|error| TrackerError::IoError {
                operation: "parse GitHub issue view".to_string(),
                source: error.to_string(),
            })?;
        if value.is_null() {
            return Ok(None);
        }
        let issue = Self::parse_github_issue_with_dependencies(&value)?;
        Ok(Some(issue))
    }
}

#[cfg(test)]
mod adapter_tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::time::Duration;

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        let mut permissions = fs::metadata(&path).expect("metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod");
        path
    }

    #[test]
    fn local_json_store_reads_updates_and_validates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("issues.json");
        fs::write(
            &path,
            r#"[
  {
    "id": "1",
    "identifier": "APP-1",
    "title": "First",
    "description": "Details",
    "priority": 2,
    "state": "todo",
    "labels": ["Ready", " runtime "],
    "dispatchable": false,
    "blocked_by": ["2"],
    "url": "https://example.invalid/1",
    "created_at_ms": 1700000000000
  }
]"#,
        )
        .expect("write issues");
        let store = LocalJsonIssueStore::new(&path);
        assert_eq!(store.path(), path.as_path());
        let issues = store.list_issues().expect("list");
        assert_eq!(issues.len(), 1);
        let issue = &issues[0];
        assert_eq!(issue.id, "1");
        assert_eq!(issue.identifier, "APP-1");
        assert_eq!(issue.priority, Some(2));
        assert_eq!(
            issue.labels,
            vec!["ready".to_string(), "runtime".to_string()]
        );
        assert!(!issue.dispatchable);
        assert_eq!(issue.blocked_by, vec!["2".to_string()]);
        assert_eq!(issue.created_at_ms, Some(1_700_000_000_000));
        assert_eq!(issue.normalized_state(), "todo");

        store
            .set_issue_state("1", "in progress")
            .expect("update state");
        let updated = store.get_issue("1").expect("get").expect("present");
        assert_eq!(updated.state, "in progress");
        assert_eq!(updated.title, "First");
        assert_eq!(updated.labels.len(), 2);
        assert_eq!(
            fs::metadata(&path)
                .expect("updated issue file metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "atomic replacement must retain a private mode"
        );
        assert!(matches!(
            store.set_issue_state("missing", "done"),
            Err(TrackerError::InvalidId { .. })
        ));
        assert!(matches!(
            store.set_issue_state(" ", "done"),
            Err(TrackerError::InvalidId { .. })
        ));
        let entries: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .map(|entry| entry.expect("entry").file_name())
            .collect();
        assert_eq!(entries.len(), 1, "no temp files should remain: {entries:?}");

        fs::write(
            &path,
            r#"[{"id":"1","identifier":"APP-1","title":"A","state":"todo"},
                {"id":"1","identifier":"APP-2","title":"B","state":"todo"}]"#,
        )
        .expect("write duplicate ids");
        assert!(matches!(
            store.list_issues(),
            Err(TrackerError::IoError { .. })
        ));

        fs::write(
            &path,
            r#"[{"id":"1","identifier":"APP-1","title":"A","state":"todo"},
                {"id":"2","identifier":"APP-1","title":"B","state":"todo"}]"#,
        )
        .expect("write duplicate identifiers");
        assert!(matches!(
            store.list_issues(),
            Err(TrackerError::IoError { .. })
        ));

        fs::write(&path, "not-json").expect("write malformed");
        assert!(matches!(
            store.list_issues(),
            Err(TrackerError::IoError { .. })
        ));

        fs::write(
            &path,
            r#"[{"id":"","identifier":"APP-1","title":"A","state":"todo"}]"#,
        )
        .expect("write blank id");
        assert!(matches!(
            store.list_issues(),
            Err(TrackerError::IoError { .. })
        ));
    }

    #[test]
    fn github_cli_store_parses_lists_updates_and_maps_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log = dir.path().join("gh.log");
        let list_json = dir.path().join("list.json");
        let view_json = dir.path().join("view.json");
        fs::write(
            &list_json,
            concat!(
                "{\"number\":42,\"title\":\"Issue title\",\"body\":\"Body\",\"state\":\"OPEN\",\"labels\":[{\"name\":\"Ready\"}],\"labelsHasNextPage\":false,\"created_at\":\"1970-01-01T00:00:00Z\",\"url\":\"https://example.invalid/42\",\"blockedBy\":[],\"blockedByHasNextPage\":false}\n",
                "{\"number\":43,\"title\":\"Blocked issue\",\"body\":\"\",\"state\":\"OPEN\",\"labels\":[],\"labelsHasNextPage\":false,\"created_at\":\"1970-01-01T00:00:00Z\",\"url\":\"https://example.invalid/43\",\"blockedBy\":[{\"number\":44,\"state\":\"OPEN\"},{\"number\":46,\"state\":\"CLOSED\"}],\"blockedByHasNextPage\":false}\n",
                "{\"number\":44,\"title\":\"Prerequisite\",\"body\":\"\",\"state\":\"OPEN\",\"labels\":[],\"labelsHasNextPage\":false,\"created_at\":\"1970-01-01T00:00:00Z\",\"url\":\"https://example.invalid/44\",\"blockedBy\":[],\"blockedByHasNextPage\":false}\n",
                "{\"number\":45,\"title\":\"Too many dependencies\",\"body\":\"\",\"state\":\"OPEN\",\"labels\":[],\"labelsHasNextPage\":false,\"created_at\":\"1970-01-01T00:00:00Z\",\"url\":\"https://example.invalid/45\",\"blockedBy\":[],\"blockedByHasNextPage\":true}\n",
                "{\"number\":46,\"title\":\"Too many labels\",\"body\":\"\",\"state\":\"OPEN\",\"labels\":[],\"labelsHasNextPage\":true,\"created_at\":\"1970-01-01T00:00:00Z\",\"url\":\"https://example.invalid/46\",\"blockedBy\":[],\"blockedByHasNextPage\":false}\n"
            ),
        )
        .expect("list json");
        fs::write(
            &view_json,
            r#"{"number":42,"title":"Issue title","body":"","state":"CLOSED","labels":{"nodes":[]},"labelsHasNextPage":false,"created_at":"1970-01-01T00:00:00Z","url":"https://example.invalid/42","blockedBy":[],"blockedByHasNextPage":false}"#,
        )
        .expect("view json");
        let script = write_script(
            dir.path(),
            "gh-fake.sh",
            &format!(
                r#"#!/bin/sh
printf '%s\n' "$*" >> "{}"
printf 'host=%s\n' "$GH_HOST" >> "{}"
if [ "$1" = "api" ] && [ "$2" = "graphql" ]; then
  case "$*" in
    *'issues(first: 100'*) cat "{}" ;;
    *'number=99'*)
      printf '%s\n' 'Could not resolve to an Issue with the number of 99.' >&2
    exit 1
      ;;
    *'number=42'*) cat "{}" ;;
    *) printf 'unexpected API query: %s\n' "$*" >&2; exit 2 ;;
  esac
elif [ "$1" = "issue" ] && [ "$2" = "close" ]; then
  printf 'ok\n'
elif [ "$1" = "issue" ] && [ "$2" = "reopen" ]; then
  printf 'ok\n'
else
  printf 'unexpected command: %s\n' "$*" >&2
  exit 2
fi
"#,
                log.display(),
                log.display(),
                list_json.display(),
                view_json.display()
            ),
        );
        let store = GitHubCliIssueStore::new("owner/name")
            .with_host("ghe.example.com")
            .with_gh_executable(script.display().to_string());
        let issues = store.list_issues().expect("list");
        assert_eq!(issues.len(), 5);
        assert_eq!(issues[0].id, "42");
        assert_eq!(issues[0].identifier, "#42");
        assert_eq!(issues[0].state, "open");
        assert_eq!(issues[0].labels, vec!["ready".to_string()]);
        assert_eq!(issues[0].description.as_deref(), Some("Body"));
        assert_eq!(issues[0].created_at_ms, Some(0));
        assert!(issues[0].dispatchable);
        assert!(issues[0].blocked_by.is_empty());
        assert_eq!(issues[1].id, "43");
        assert!(!issues[1].dispatchable);
        assert_eq!(issues[1].blocked_by, vec!["44".to_string()]);
        assert!(issues[2].dispatchable);
        assert!(
            !issues[3].dispatchable,
            "truncated blockers must fail closed"
        );
        assert!(!issues[4].dispatchable, "truncated labels must fail closed");

        let viewed = store.get_issue("42").expect("view").expect("present");
        assert_eq!(viewed.state, "closed");
        assert_eq!(viewed.description, None);
        assert!(store.get_issue("99").expect("not found").is_none());
        assert!(matches!(
            store.get_issue("not-a-number"),
            Err(TrackerError::InvalidId { .. })
        ));

        store.set_issue_state("42", "Closed").expect("close");
        store.set_issue_state("42", "open").expect("reopen");
        assert!(matches!(
            store.set_issue_state("42", "in progress"),
            Err(TrackerError::IoError { .. })
        ));
        let logged = fs::read_to_string(&log).expect("log");
        assert!(logged.contains("api graphql --paginate"), "{logged}");
        assert!(logged.contains("host=ghe.example.com"), "{logged}");
        assert!(logged.contains("issues(first: 100"), "{logged}");
        assert!(
            logged.contains("issue close 42 --repo owner/name"),
            "{logged}"
        );
        assert!(
            logged.contains("issue reopen 42 --repo owner/name"),
            "{logged}"
        );

        let rate_limited = write_script(
            dir.path(),
            "gh-rate.sh",
            r#"#!/bin/sh
printf '%s\n' 'API rate limit exceeded; retry after 45 seconds' >&2
exit 1
"#,
        );
        let limited = GitHubCliIssueStore::new("owner/name")
            .with_gh_executable(rate_limited.display().to_string());
        assert!(matches!(
            limited.list_issues(),
            Err(TrackerError::RateLimited {
                retry_after_seconds: 45
            })
        ));
    }

    #[test]
    fn github_cli_command_timeout_is_reported() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_path = dir.path().join("gh.pid");
        let script = write_script(
            dir.path(),
            "gh-slow.sh",
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$$\" > '{}'\nsleep 30 &\nwait\n",
                pid_path.display()
            ),
        );
        let store = GitHubCliIssueStore::new("owner/name")
            .with_gh_executable(script.display().to_string())
            .with_command_timeout(Duration::from_millis(100));
        let started = std::time::Instant::now();
        let error = store
            .list_issues()
            .expect_err("slow command should time out");
        assert!(
            error.to_string().contains("timed out"),
            "unexpected error: {error}"
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        let pid = fs::read_to_string(pid_path)
            .expect("gh pid file")
            .trim()
            .parse::<u32>()
            .expect("gh pid");
        assert!(
            !crate::process::process_is_running(pid),
            "timed-out gh leader should be reaped"
        );
    }
}
