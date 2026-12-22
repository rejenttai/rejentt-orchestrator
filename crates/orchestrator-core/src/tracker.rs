//! Tracker contract and first baseline adapter for Rejentt Orchestrator.
//!
//! Provides an abstract tracker port trait, opaque ID normalization,
//! provider profile, pagination, eligibility checking, and failure/rate-limit
//! handling. Includes a mock provider for reproducible tests; no live writes
//! to external trackers in baseline.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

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

    /// Updates the provider-native state for an issue.
    fn set_issue_state(&mut self, id: &str, state: &str) -> Result<(), TrackerError>;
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

    fn set_issue_state(&mut self, id: &str, state: &str) -> Result<(), TrackerError> {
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
    gh_executable: String,
}

impl GitHubCliIssueStore {
    /// Creates an adapter for `repo` (`owner/name`) using `gh` from `PATH`.
    pub fn new(repo: impl Into<String>) -> Self {
        Self {
            repo: repo.into(),
            gh_executable: "gh".to_string(),
        }
    }

    /// Overrides the `gh` executable path (used for tests and pinning).
    pub fn with_gh_executable(mut self, executable: impl Into<String>) -> Self {
        self.gh_executable = executable.into();
        self
    }

    fn run_gh(&self, args: &[&str]) -> Result<String, TrackerError> {
        let output = Command::new(&self.gh_executable)
            .args(args)
            .output()
            .map_err(|e| TrackerError::IoError {
                operation: "run gh".to_string(),
                source: e.to_string(),
            })?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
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
                    output.status,
                    stderr.chars().take(400).collect::<String>()
                ),
            });
        }
        String::from_utf8(output.stdout).map_err(|e| TrackerError::IoError {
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
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        let created_at_ms = value
            .get("createdAt")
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
        let json = self.run_gh(&[
            "issue",
            "list",
            "--repo",
            &self.repo,
            "--state",
            "all",
            "--limit",
            "100",
            "--json",
            "number,title,body,state,labels,createdAt,url",
        ])?;
        let values: Vec<serde_json::Value> =
            serde_json::from_str(&json).map_err(|e| TrackerError::IoError {
                operation: "parse gh issue list".to_string(),
                source: e.to_string(),
            })?;
        values.iter().map(Self::parse_github_issue).collect()
    }

    fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
        let number: u64 = id.parse().map_err(|_| TrackerError::InvalidId {
            raw: id.to_string(),
        })?;
        let number_arg = number.to_string();
        let json = match self.run_gh(&[
            "issue",
            "view",
            &number_arg,
            "--repo",
            &self.repo,
            "--json",
            "number,title,body,state,labels,createdAt,url",
        ]) {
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
            serde_json::from_str(&json).map_err(|e| TrackerError::IoError {
                operation: "parse gh issue view".to_string(),
                source: e.to_string(),
            })?;
        Ok(Some(Self::parse_github_issue(&value)?))
    }

    fn set_issue_state(&mut self, id: &str, state: &str) -> Result<(), TrackerError> {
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

#[cfg(test)]
mod adapter_tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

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
        let mut store = LocalJsonIssueStore::new(&path);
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
            r#"[{"number":42,"title":"Issue title","body":"Body","state":"OPEN","labels":[{"name":"Ready"}],"createdAt":"1970-01-01T00:00:00Z","url":"https://example.invalid/42"}]"#,
        )
        .expect("list json");
        fs::write(
            &view_json,
            r#"{"number":42,"title":"Issue title","body":"","state":"CLOSED","labels":[],"createdAt":"1970-01-01T00:00:00Z","url":"https://example.invalid/42"}"#,
        )
        .expect("view json");
        let script = write_script(
            dir.path(),
            "gh-fake.sh",
            &format!(
                r#"#!/bin/sh
printf '%s\n' "$*" >> "{}"
if [ "$1" = "issue" ] && [ "$2" = "list" ]; then
  cat "{}"
elif [ "$1" = "issue" ] && [ "$2" = "view" ]; then
  if [ "$3" = "99" ]; then
    printf '%s\n' 'GraphQL: Could not resolve to an Issue with the number of 99.' >&2
    exit 1
  fi
  cat "{}"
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
                list_json.display(),
                view_json.display()
            ),
        );
        let mut store =
            GitHubCliIssueStore::new("owner/name").with_gh_executable(script.display().to_string());
        let issues = store.list_issues().expect("list");
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].id, "42");
        assert_eq!(issues[0].identifier, "#42");
        assert_eq!(issues[0].state, "open");
        assert_eq!(issues[0].labels, vec!["ready".to_string()]);
        assert_eq!(issues[0].description.as_deref(), Some("Body"));
        assert_eq!(issues[0].created_at_ms, Some(0));
        assert!(issues[0].dispatchable);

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
        assert!(
            logged.contains(
                "issue list --repo owner/name --state all --limit 100 --json number,title,body,state,labels,createdAt,url"
            ),
            "{logged}"
        );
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
}
