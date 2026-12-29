//! End-to-end orchestrator runtime.
//!
//! Wires configuration, tracker polling, scheduling, per-issue workspaces,
//! the Codex app-server client, retries, reconciliation, cancellation and
//! graceful drain into one runtime loop. Safe Rust by default; all external
//! inputs produce typed errors and no production path panics.

use crate::app_server::{AppServerClient, AppServerError, AppServerOptions};
use crate::config::{ConfigError, MAX_TIMEOUT_SECONDS, OrchestratorConfig};
use crate::process::{ProcessSupervisor, ProcessSupervisorError};
use crate::scheduler::{Scheduler, SchedulerError, TaskId};
use crate::tracker::{
    GitHubCliIssueStore, IssueStore, LocalJsonIssueStore, TrackerError, TrackerIssue,
};
use crate::workspace::{
    WorkspaceError, WorkspaceManager, has_symlink_in_path, validate_workspace_key,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Typed error domain for runtime startup and operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeError {
    /// Configuration failed validation.
    Config(ConfigError),
    /// Tracker integration is disabled in configuration.
    TrackerDisabled,
    /// Tracker adapter selection or setup failed.
    InvalidTrackerConfig {
        /// Human-readable reason.
        reason: String,
    },
    /// A tracker operation failed.
    Tracker(TrackerError),
    /// Process supervision initialization failed.
    Process(ProcessSupervisorError),
    /// Workspace manager or lifecycle operation failed.
    Workspace(WorkspaceError),
    /// Scheduler operation failed.
    Scheduler(SchedulerError),
    /// A workspace hook command string was malformed.
    InvalidHook {
        /// Hook field or command label.
        hook: String,
        /// Parse failure reason.
        reason: String,
    },
    /// A worker thread could not be started.
    ThreadSpawn {
        /// Underlying operating-system error message.
        source: String,
    },
    /// Another runtime already owns this tracker/workspace scope.
    AlreadyRunning {
        /// Tracker or workspace scope held by the other runtime.
        scope: String,
    },
    /// Durable runtime journal could not be read or written safely.
    RuntimeState {
        /// Human-readable cause.
        source: String,
    },
    /// Worker process or workspace cleanup failed.
    WorkerCleanupFailed {
        /// Human-readable cause.
        source: String,
    },
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RuntimeError::Config(error) => write!(f, "configuration error: {error}"),
            RuntimeError::TrackerDisabled => write!(f, "tracker integration is disabled"),
            RuntimeError::InvalidTrackerConfig { reason } => {
                write!(f, "invalid tracker configuration: {reason}")
            }
            RuntimeError::Tracker(error) => write!(f, "tracker error: {error}"),
            RuntimeError::Process(error) => write!(f, "process supervisor error: {error}"),
            RuntimeError::Workspace(error) => write!(f, "workspace error: {error}"),
            RuntimeError::Scheduler(error) => write!(f, "scheduler error: {error}"),
            RuntimeError::InvalidHook { hook, reason } => {
                write!(f, "invalid {hook} hook: {reason}")
            }
            RuntimeError::ThreadSpawn { source } => write!(f, "worker spawn failed: {source}"),
            RuntimeError::AlreadyRunning { scope } => {
                write!(f, "another runtime already owns {scope}")
            }
            RuntimeError::RuntimeState { source } => write!(f, "runtime state error: {source}"),
            RuntimeError::WorkerCleanupFailed { source } => {
                write!(f, "worker cleanup failed: {source}")
            }
        }
    }
}

impl std::error::Error for RuntimeError {}

/// Options controlling one runtime invocation.
#[derive(Debug, Clone, Default)]
pub struct RuntimeOptions {
    /// Stop after the first poll cycle and drain dispatched work (including
    /// scheduled retries) before exiting. No additional poll cycles run.
    pub once: bool,
    /// Stop after at most this many poll cycles, cancelling active work and
    /// draining worker cleanup before returning.
    pub max_cycles: Option<u64>,
    /// Optional external shutdown flag. When set, active work is cancelled
    /// and worker cleanup is drained before returning.
    pub shutdown: Option<Arc<AtomicBool>>,
    /// Timeout used while waiting for cancelled workers to drain. Clamped to
    /// the configured runtime timeout bounds.
    pub drain_timeout_seconds: u64,
}

/// Summary counters for one runtime invocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeReport {
    /// Completed poll cycles.
    pub cycles: u64,
    /// Worker attempts dispatched.
    pub dispatched: u64,
    /// Issues observed in the most recent successful poll.
    pub issues_seen: usize,
    /// Worker turns that completed successfully.
    pub completed: u64,
    /// Worker attempts that failed.
    pub failed_attempts: u64,
    /// Retry entries scheduled after failures.
    pub retries_scheduled: u64,
    /// Issues that exhausted configured retries.
    pub terminal_failures: u64,
    /// Active tasks cancelled during reconciliation or shutdown.
    pub cancelled: u64,
    /// Poll cycles that failed while reading or parsing the tracker.
    pub poll_errors: u64,
    /// Tracker read/update errors outside the poll cycle.
    pub tracker_errors: u64,
    /// Running tasks that exceeded the configured stall timeout.
    pub stalls_detected: u64,
    /// Active tasks still running when the drain timeout expired.
    pub pending_after_drain: u64,
    /// Tracker state-update failures after successful turns.
    pub state_update_failures: u64,
}

impl RuntimeReport {
    /// Returns a concise single-line summary for CLI output.
    pub fn summary(&self) -> String {
        format!(
            "cycles={} dispatched={} completed={} failed_attempts={} retries_scheduled={} terminal_failures={} cancelled={} issues_seen={} poll_errors={} tracker_errors={} stalls_detected={} pending_after_drain={} state_update_failures={}",
            self.cycles,
            self.dispatched,
            self.completed,
            self.failed_attempts,
            self.retries_scheduled,
            self.terminal_failures,
            self.cancelled,
            self.issues_seen,
            self.poll_errors,
            self.tracker_errors,
            self.stalls_detected,
            self.pending_after_drain,
            self.state_update_failures,
        )
    }
}

struct RetryEntry {
    attempt: u32,
    due_at: Instant,
    kind: RetryKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryKind {
    Agent,
    CompletedTurnRefresh,
}

impl Default for RetryKind {
    fn default() -> Self {
        Self::Agent
    }
}

struct StateUpdateRetry {
    attempt: u32,
    due_at: Instant,
    identifier: String,
    workspace_key: String,
    completed_state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct CompletionEntry {
    identifier: String,
    workspace_key: String,
    #[serde(default)]
    state_update_target: Option<String>,
    state_update_pending: bool,
    state_update_attempts: u32,
    state_update_exhausted: bool,
    #[serde(default)]
    refresh_pending: bool,
    #[serde(default)]
    continue_after_refresh: bool,
    #[serde(default)]
    continuation_pending: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CompletionJournal {
    version: u32,
    identity: String,
    #[serde(default)]
    entries: BTreeMap<String, CompletionEntry>,
}

const ROLLBACK_BARRIER_JOURNAL_VERSION: u32 = 3;

fn is_supported_completion_journal_version(version: u32) -> bool {
    (1..=2).contains(&version) || version == ROLLBACK_BARRIER_JOURNAL_VERSION
}

fn completion_journal_version(journal: &CompletionJournal) -> u32 {
    if journal.entries.values().any(|entry| {
        entry.refresh_pending || entry.continue_after_refresh || entry.continuation_pending
    }) {
        2
    } else {
        1
    }
}

struct RuntimeStateStore {
    identity: String,
    journal_path: PathBuf,
    legacy_journals: Vec<LegacyJournal>,
    legacy_host_ambiguous: bool,
    rollback_barrier_active: AtomicBool,
    compatibility_mirrors_stale: AtomicBool,
    _locks: Arc<Vec<File>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkspaceSetupStatus {
    Pending,
    Complete,
}

struct LegacyJournal {
    identity: String,
    path: PathBuf,
}

impl RuntimeStateStore {
    fn open(
        config: &OrchestratorConfig,
        workspace_root: &Path,
        state_root: Option<&Path>,
    ) -> Result<Self, RuntimeError> {
        let base = match state_root {
            Some(path) => path.to_path_buf(),
            None => state_directory()?,
        };
        let legacy_roots = if state_root.is_some() {
            Vec::new()
        } else {
            legacy_state_directories()?
        };
        Self::open_with_paths(config, workspace_root, base, legacy_roots)
    }

    fn open_with_paths(
        config: &OrchestratorConfig,
        workspace_root: &Path,
        base: PathBuf,
        legacy_roots: Vec<PathBuf>,
    ) -> Result<Self, RuntimeError> {
        Self::open_with_paths_and_host(
            config,
            workspace_root,
            base,
            legacy_roots,
            std::env::var("GH_HOST").ok(),
        )
    }

    fn open_with_paths_and_host(
        config: &OrchestratorConfig,
        workspace_root: &Path,
        base: PathBuf,
        legacy_roots: Vec<PathBuf>,
        github_host: Option<String>,
    ) -> Result<Self, RuntimeError> {
        let provider = config.tracker.provider.trim().to_ascii_lowercase();
        let tracker_scope = tracker_scope(config, github_host.as_deref())?;
        let identity = format!(
            "version=1\nprovider={provider}\ntracker={tracker_scope}\nworkspace={}",
            workspace_root.display()
        );
        let digest = Sha256::digest(identity.as_bytes());
        let key = digest[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        fs::create_dir_all(&base).map_err(|error| RuntimeError::RuntimeState {
            source: format!("create state directory {}: {error}", base.display()),
        })?;
        let metadata = fs::symlink_metadata(&base).map_err(|error| RuntimeError::RuntimeState {
            source: format!("inspect state directory {}: {error}", base.display()),
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(RuntimeError::RuntimeState {
                source: format!("state directory {} is not a real directory", base.display()),
            });
        }
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).map_err(|error| {
            RuntimeError::RuntimeState {
                source: format!("secure state directory {}: {error}", base.display()),
            }
        })?;
        let base = fs::canonicalize(&base).map_err(|error| RuntimeError::RuntimeState {
            source: format!("canonicalize state directory {}: {error}", base.display()),
        })?;
        let state_owner = fs::metadata(&base)
            .map_err(|error| RuntimeError::RuntimeState {
                source: format!("inspect state directory owner {}: {error}", base.display()),
            })?
            .uid();
        let tracker_key = state_key(&format!(
            "version=1\nprovider={provider}\ntracker={tracker_scope}"
        ));
        let workspace_digest = Sha256::digest(workspace_root.as_os_str().as_encoded_bytes());
        let workspace_key = workspace_digest[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let mut lock_specs = vec![
            (
                base.join(format!("tracker-{tracker_key}.lock")),
                format!("tracker scope {provider}:{tracker_scope}"),
            ),
            (
                base.join(format!("workspace-{workspace_key}.lock")),
                format!("workspace {}", workspace_root.display()),
            ),
        ];
        let legacy_tracker_scope = legacy_tracker_scope(config)?;
        let legacy_tracker_key = state_key(&format!(
            "version=1\nprovider={provider}\ntracker={legacy_tracker_scope}"
        ));
        let mut legacy_roots = legacy_roots;
        legacy_roots.sort();
        legacy_roots.dedup();
        let mut state_roots = vec![base.clone()];
        for root in legacy_roots {
            match fs::symlink_metadata(&root) {
                Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                    return Err(RuntimeError::RuntimeState {
                        source: format!(
                            "legacy state directory {} is not a real directory",
                            root.display()
                        ),
                    });
                }
                Ok(metadata) => {
                    if metadata.uid() != state_owner || metadata.permissions().mode() & 0o077 != 0 {
                        return Err(RuntimeError::RuntimeState {
                            source: format!(
                                "legacy state directory {} must be owned by the runtime user and private",
                                root.display()
                            ),
                        });
                    }
                    let canonical =
                        fs::canonicalize(&root).map_err(|error| RuntimeError::RuntimeState {
                            source: format!(
                                "canonicalize legacy state directory {}: {error}",
                                root.display()
                            ),
                        })?;
                    if !state_roots.contains(&canonical) {
                        state_roots.push(canonical);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(RuntimeError::RuntimeState {
                        source: format!(
                            "inspect legacy state directory {}: {error}",
                            root.display()
                        ),
                    });
                }
            }
        }
        for root in &state_roots {
            lock_specs.push((
                root.join(format!("tracker-{legacy_tracker_key}.lock")),
                format!("legacy tracker scope {provider}:{legacy_tracker_scope}"),
            ));
            lock_specs.push((
                root.join(format!("workspace-{workspace_key}.lock")),
                format!("legacy workspace {}", workspace_root.display()),
            ));
        }
        lock_specs.sort_by(|left, right| left.0.cmp(&right.0));
        lock_specs.dedup_by(|left, right| left.0 == right.0);
        let mut locks = Vec::with_capacity(lock_specs.len());
        for (lock_path, scope) in lock_specs {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(&lock_path)
                .map_err(|error| RuntimeError::RuntimeState {
                    source: format!("open runtime lock {}: {error}", lock_path.display()),
                })?;
            if let Err(error) = lock.try_lock() {
                match error {
                    std::fs::TryLockError::WouldBlock => {
                        return Err(RuntimeError::AlreadyRunning { scope });
                    }
                    std::fs::TryLockError::Error(error) => {
                        return Err(RuntimeError::RuntimeState {
                            source: format!("lock runtime scope {scope}: {error}"),
                        });
                    }
                }
            }
            locks.push(lock);
        }
        let journal_path = base.join(format!("runtime-{key}.json"));
        let legacy_identity = format!(
            "version=1\nprovider={provider}\ntracker={legacy_tracker_scope}\nworkspace={}",
            workspace_root.display()
        );
        let legacy_key = state_key(&legacy_identity);
        let legacy_journals = state_roots
            .into_iter()
            .map(|root| LegacyJournal {
                identity: legacy_identity.clone(),
                path: root.join(format!("runtime-{legacy_key}.json")),
            })
            .filter(|legacy| legacy.path != journal_path)
            .collect();
        Ok(Self {
            identity,
            journal_path,
            legacy_journals,
            legacy_host_ambiguous: provider == "github-cli",
            rollback_barrier_active: AtomicBool::new(true),
            compatibility_mirrors_stale: AtomicBool::new(false),
            _locks: Arc::new(locks),
        })
    }

    fn load(&self) -> Result<CompletionJournal, RuntimeError> {
        let current = match fs::read(&self.journal_path) {
            Ok(bytes) => Some(serde_json::from_slice::<CompletionJournal>(&bytes).map_err(
                |error| RuntimeError::RuntimeState {
                    source: format!("parse {}: {error}", self.journal_path.display()),
                },
            )?),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(RuntimeError::RuntimeState {
                    source: format!("read {}: {error}", self.journal_path.display()),
                });
            }
        };
        if current.as_ref().is_some_and(|journal| {
            !is_supported_completion_journal_version(journal.version)
                || journal.identity != self.identity
        }) {
            return Err(RuntimeError::RuntimeState {
                source: format!(
                    "{} has an unsupported version or scope",
                    self.journal_path.display()
                ),
            });
        }

        if self.legacy_host_ambiguous {
            for legacy in &self.legacy_journals {
                match fs::symlink_metadata(&legacy.path) {
                    Ok(_) => {
                        return Err(RuntimeError::RuntimeState {
                            source: format!(
                                "cannot safely migrate host-ambiguous GitHub journal {}",
                                legacy.path.display()
                            ),
                        });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(RuntimeError::RuntimeState {
                            source: format!(
                                "inspect legacy journal {}: {error}",
                                legacy.path.display()
                            ),
                        });
                    }
                }
            }
        }

        // The current journal is committed before compatibility mirrors. Once
        // it exists, it is the source of truth; compatibility mirrors carry a
        // version barrier while this runtime is active.
        if let Some(mut journal) = current {
            let required_version = completion_journal_version(&journal);
            if required_version > journal.version {
                self.save(&journal)?;
                journal.version = required_version;
            }
            self.write_compatibility_mirrors(&journal)?;
            return Ok(journal);
        }

        let mut entries = BTreeMap::new();
        let mut found_legacy = false;
        for legacy in &self.legacy_journals {
            let bytes = match fs::read(&legacy.path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(RuntimeError::RuntimeState {
                        source: format!("read legacy journal {}: {error}", legacy.path.display()),
                    });
                }
            };
            let journal = serde_json::from_slice::<CompletionJournal>(&bytes).map_err(|error| {
                RuntimeError::RuntimeState {
                    source: format!("parse legacy journal {}: {error}", legacy.path.display()),
                }
            })?;
            if !is_supported_completion_journal_version(journal.version)
                || journal.identity != legacy.identity
            {
                return Err(RuntimeError::RuntimeState {
                    source: format!(
                        "{} has an unsupported version or legacy scope",
                        legacy.path.display()
                    ),
                });
            }
            found_legacy = true;
            for (issue_id, entry) in journal.entries {
                if let Some(existing) = entries.get(&issue_id) {
                    if existing != &entry {
                        return Err(RuntimeError::RuntimeState {
                            source: format!(
                                "conflicting completion entries across legacy journals for issue {issue_id}"
                            ),
                        });
                    }
                } else {
                    entries.insert(issue_id, entry);
                }
            }
        }

        let journal = CompletionJournal {
            version: 1,
            identity: self.identity.clone(),
            entries,
        };
        if found_legacy {
            self.save(&journal)?;
            self.retry_stale_compatibility_mirrors(&journal)?;
        } else {
            write_journal_at(&self.journal_path, &journal)?;
        }
        self.write_compatibility_mirrors(&journal)?;
        Ok(journal)
    }

    fn workspace_setup_marker_path(&self, workspace_key: &str) -> PathBuf {
        let namespace = self
            .journal_path
            .file_stem()
            .and_then(|value| value.to_str())
            .unwrap_or("runtime");
        self.journal_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(format!("{namespace}-workspace-{workspace_key}.setup"))
    }

    fn save(&self, journal: &CompletionJournal) -> Result<(), RuntimeError> {
        if journal.identity != self.identity {
            return Err(RuntimeError::RuntimeState {
                source: "refusing to write a journal for a different scope".to_string(),
            });
        }
        let version = completion_journal_version(journal);
        let mut current = journal.clone();
        current.version = version;
        write_journal_at(&self.journal_path, &current)?;
        if let Err(error) = self.write_compatibility_mirrors(&current) {
            eprintln!("[rejentt] compatibility journal sync is pending: {error}");
        }
        Ok(())
    }

    fn write_compatibility_mirrors(&self, journal: &CompletionJournal) -> Result<(), RuntimeError> {
        if self.legacy_host_ambiguous {
            self.compatibility_mirrors_stale
                .store(false, Ordering::SeqCst);
            return Ok(());
        }

        let mut failures = Vec::new();
        for legacy in &self.legacy_journals {
            let mut legacy_copy = journal.clone();
            legacy_copy.version = if self.rollback_barrier_active.load(Ordering::SeqCst) {
                ROLLBACK_BARRIER_JOURNAL_VERSION
            } else {
                journal.version
            };
            legacy_copy.identity = legacy.identity.clone();
            if let Err(error) = write_journal_at(&legacy.path, &legacy_copy) {
                failures.push(format!("{}: {error}", legacy.path.display()));
            }
        }

        if failures.is_empty() {
            let was_stale = self
                .compatibility_mirrors_stale
                .swap(false, Ordering::SeqCst);
            if was_stale {
                eprintln!("[rejentt] compatibility journal synchronization recovered");
            }
            Ok(())
        } else {
            self.compatibility_mirrors_stale
                .store(true, Ordering::SeqCst);
            Err(RuntimeError::RuntimeState {
                source: format!("compatibility journal sync failed: {}", failures.join("; ")),
            })
        }
    }

    fn retry_stale_compatibility_mirrors(
        &self,
        journal: &CompletionJournal,
    ) -> Result<(), RuntimeError> {
        if !self.compatibility_mirrors_stale.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.write_compatibility_mirrors(journal)
    }

    fn start_compatibility_sync(&self, journal: &CompletionJournal) -> Result<(), RuntimeError> {
        self.rollback_barrier_active.store(true, Ordering::SeqCst);
        let current = self.read_durable_journal(journal, "starting")?;
        self.write_compatibility_mirrors(&current)
    }

    fn finish_compatibility_sync(&self, journal: &CompletionJournal) -> Result<(), RuntimeError> {
        let mut current = self.read_durable_journal(journal, "releasing")?;
        current.version = completion_journal_version(&current);
        self.rollback_barrier_active.store(false, Ordering::SeqCst);
        if let Err(error) = self.write_compatibility_mirrors(&current) {
            self.rollback_barrier_active.store(true, Ordering::SeqCst);
            return Err(error);
        }
        Ok(())
    }

    fn read_durable_journal(
        &self,
        expected: &CompletionJournal,
        operation: &str,
    ) -> Result<CompletionJournal, RuntimeError> {
        let bytes = fs::read(&self.journal_path).map_err(|error| RuntimeError::RuntimeState {
            source: format!(
                "read durable journal before {operation} rollback barrier {}: {error}",
                self.journal_path.display()
            ),
        })?;
        let current = serde_json::from_slice::<CompletionJournal>(&bytes).map_err(|error| {
            RuntimeError::RuntimeState {
                source: format!(
                    "parse durable journal before {operation} rollback barrier {}: {error}",
                    self.journal_path.display()
                ),
            }
        })?;
        if !is_supported_completion_journal_version(current.version)
            || current.identity != self.identity
            || current.entries != expected.entries
        {
            return Err(RuntimeError::RuntimeState {
                source: format!(
                    "refusing to {operation} rollback barrier from an uncommitted journal snapshot"
                ),
            });
        }
        Ok(current)
    }
}

fn write_journal_at(path: &Path, journal: &CompletionJournal) -> Result<(), RuntimeError> {
    let bytes = serde_json::to_vec_pretty(journal).map_err(|error| RuntimeError::RuntimeState {
        source: format!("serialize completion journal: {error}"),
    })?;
    let temp_path = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&temp_path, path)?;
        File::open(path.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temp_path);
        return Err(RuntimeError::RuntimeState {
            source: format!("persist {}: {error}", path.display()),
        });
    }
    Ok(())
}

fn read_workspace_setup_marker(path: &Path) -> Result<Option<WorkspaceSetupStatus>, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("inspect setup marker: {error}")),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("workspace setup marker is not a regular file".to_string());
    }
    match fs::read(path)
        .map_err(|error| format!("read setup marker: {error}"))?
        .as_slice()
    {
        b"pending\n" => Ok(Some(WorkspaceSetupStatus::Pending)),
        b"complete\n" => Ok(Some(WorkspaceSetupStatus::Complete)),
        _ => Err("workspace setup marker has an invalid value".to_string()),
    }
}

fn write_workspace_setup_marker(path: &Path, status: WorkspaceSetupStatus) -> Result<(), String> {
    let contents: &[u8] = match status {
        WorkspaceSetupStatus::Pending => b"pending\n",
        WorkspaceSetupStatus::Complete => b"complete\n",
    };
    let temp_path = path.with_extension(format!(
        "setup-tmp-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp_path)?;
        file.write_all(contents)?;
        file.sync_all()?;
        fs::rename(&temp_path, path)?;
        File::open(path.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temp_path);
        return Err(format!("persist workspace setup marker: {error}"));
    }
    Ok(())
}

fn remove_workspace_setup_marker(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => File::open(path.parent().unwrap_or_else(|| Path::new(".")))
            .and_then(|directory| directory.sync_all())
            .map_err(|error| format!("sync workspace setup marker removal: {error}")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("remove workspace setup marker: {error}")),
    }
}

fn tracker_scope(
    config: &OrchestratorConfig,
    github_host: Option<&str>,
) -> Result<String, RuntimeError> {
    let provider = config.tracker.provider.trim().to_ascii_lowercase();
    match provider.as_str() {
        "local" => {
            let path = config.tracker.path.as_deref().map(str::trim).unwrap_or("");
            let path = PathBuf::from(path);
            let path = if path.is_absolute() {
                path
            } else {
                std::env::current_dir()
                    .map_err(|error| RuntimeError::RuntimeState {
                        source: format!("resolve local tracker scope: {error}"),
                    })?
                    .join(path)
            };
            Ok(fs::canonicalize(&path)
                .unwrap_or(path)
                .display()
                .to_string())
        }
        "github-cli" => {
            let host = effective_github_host_from(github_host);
            let repo = config
                .tracker
                .repo
                .as_deref()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            Ok(format!("{host}/{repo}"))
        }
        other => Ok(other.to_string()),
    }
}

fn effective_github_host() -> String {
    effective_github_host_from(std::env::var("GH_HOST").ok().as_deref())
}

fn effective_github_host_from(github_host: Option<&str>) -> String {
    github_host
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .filter(|host| !host.is_empty())
        .unwrap_or_else(|| "github.com".to_string())
}

fn legacy_tracker_scope(config: &OrchestratorConfig) -> Result<String, RuntimeError> {
    let provider = config.tracker.provider.trim().to_ascii_lowercase();
    if provider == "github-cli" {
        return Ok(config
            .tracker
            .repo
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase());
    }
    tracker_scope(config, None)
}

fn state_key(identity: &str) -> String {
    Sha256::digest(identity.as_bytes())[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn state_directory() -> Result<PathBuf, RuntimeError> {
    let home = std::env::var_os("HOME").ok_or_else(|| RuntimeError::RuntimeState {
        source: "HOME is not available".to_string(),
    })?;
    Ok(PathBuf::from(home)
        .join(".local")
        .join("state")
        .join("rejentt-orchestrator"))
}

fn legacy_state_directories() -> Result<Vec<PathBuf>, RuntimeError> {
    let home = std::env::var_os("HOME").ok_or_else(|| RuntimeError::RuntimeState {
        source: "HOME is not available".to_string(),
    })?;
    let mut roots = Vec::new();
    if let Some(path) = std::env::var_os("XDG_STATE_HOME") {
        let path = PathBuf::from(path);
        if path.is_absolute() {
            roots.push(path.join("rejentt-orchestrator"));
        }
    }
    roots.push(
        PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("rejentt-orchestrator"),
    );
    roots.sort();
    roots.dedup();
    Ok(roots)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelReason {
    None,
    Reconciliation,
    IssueRemoved,
    Shutdown,
    Stall,
}

struct RunningTask {
    slot_id: u64,
    task_id: TaskId,
    cancel: Arc<AtomicBool>,
    cancel_reason: CancelReason,
    identifier: String,
    workspace_key: String,
    activity: Arc<Mutex<Instant>>,
    stall_detection_active: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

enum WorkerOutcome {
    Succeeded {
        thread_id: String,
        turn_id: String,
        continue_after_exit: bool,
        journal_completion: bool,
        update_completed_state: bool,
        cleanup_workspace: bool,
    },
    Cancelled,
    RefreshFailed {
        thread_id: String,
        turn_id: String,
        continue_after_refresh: bool,
        update_completed_state: bool,
        error: String,
    },
    CleanupFailed {
        error: String,
    },
    Failed {
        error: String,
    },
}

fn is_tracker_cleanup_error(error: &TrackerError) -> bool {
    matches!(
        error,
        TrackerError::IoError { operation, .. } if operation == "clean up gh process group"
    )
}

struct WorkerEvent {
    issue_id: String,
    task_id: TaskId,
    slot_id: u64,
    outcome: WorkerOutcome,
}

trait RuntimeClock: Send + Sync {
    fn now(&self) -> Instant;

    fn deadline_after(&self, duration: Duration) -> Instant {
        let now = self.now();
        now.checked_add(duration).unwrap_or(now)
    }
}

struct SystemRuntimeClock;

impl RuntimeClock for SystemRuntimeClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

struct WorkerContext {
    config: OrchestratorConfig,
    supervisor: ProcessSupervisor,
    workspace: WorkspaceManager,
    tracker: Arc<dyn IssueStore>,
    clock: Arc<dyn RuntimeClock>,
    issue: TrackerIssue,
    workspace_key: String,
    workspace_setup_marker: PathBuf,
    dispatch_attempt: u32,
    max_turns: u32,
    once: bool,
    continuation: bool,
    cancel: Arc<AtomicBool>,
    activity: Arc<Mutex<Instant>>,
    stall_detection_active: Arc<AtomicBool>,
}

struct RunState {
    scheduler: Scheduler,
    once: bool,
    running: HashMap<String, RunningTask>,
    retries: HashMap<String, RetryEntry>,
    state_update_retries: HashMap<String, StateUpdateRetry>,
    failures: HashMap<String, u32>,
    exhausted: HashSet<String>,
    durable_exhausted: HashSet<String>,
    completed: HashSet<String>,
    retry_refresh_failures: HashMap<String, u32>,
    cleanup_attempted: HashSet<String>,
    next_task_id: u64,
    report: RuntimeReport,
}

impl RunState {
    fn new(config: &OrchestratorConfig) -> Self {
        Self {
            scheduler: Scheduler::new(config.scheduler.max_concurrent_tasks as u64),
            once: false,
            running: HashMap::new(),
            retries: HashMap::new(),
            state_update_retries: HashMap::new(),
            failures: HashMap::new(),
            exhausted: HashSet::new(),
            durable_exhausted: HashSet::new(),
            completed: HashSet::new(),
            retry_refresh_failures: HashMap::new(),
            cleanup_attempted: HashSet::new(),
            next_task_id: 1,
            report: RuntimeReport::default(),
        }
    }
}

/// Real end-to-end orchestrator runtime.
pub struct OrchestratorRuntime {
    config: OrchestratorConfig,
    supervisor: ProcessSupervisor,
    workspace: WorkspaceManager,
    tracker: Arc<dyn IssueStore>,
    clock: Arc<dyn RuntimeClock>,
    state_store: RuntimeStateStore,
    journal: CompletionJournal,
}

impl std::fmt::Debug for OrchestratorRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrchestratorRuntime")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl OrchestratorRuntime {
    /// Builds a runtime from validated configuration.
    pub fn from_config(config: OrchestratorConfig) -> Result<Self, RuntimeError> {
        Self::from_config_with_state_root(config, None)
    }

    fn from_config_with_state_root(
        config: OrchestratorConfig,
        state_root: Option<&Path>,
    ) -> Result<Self, RuntimeError> {
        config.validate().map_err(RuntimeError::Config)?;
        if !config.tracker.enabled {
            return Err(RuntimeError::TrackerDisabled);
        }
        if !config.workspace.isolate_per_issue {
            return Err(RuntimeError::Config(ConfigError::ValidationError {
                field: "workspace.isolate_per_issue".to_string(),
                reason: "runtime requires per-issue workspace isolation".to_string(),
            }));
        }
        for (hook, command) in [
            ("after_create", config.workspace.after_create.as_deref()),
            ("before_remove", config.workspace.before_remove.as_deref()),
        ] {
            if let Some(command) = command
                && let Err(reason) = parse_hook_command(command)
            {
                return Err(RuntimeError::InvalidHook {
                    hook: hook.to_string(),
                    reason,
                });
            }
        }
        let supervisor = ProcessSupervisor::new().map_err(RuntimeError::Process)?;
        let workspace = WorkspaceManager::new(&config.workspace.root, &supervisor)
            .map_err(RuntimeError::Workspace)?;
        let provider = config.tracker.provider.trim().to_ascii_lowercase();
        let tracker: Box<dyn IssueStore> = match provider.as_str() {
            "local" => {
                let path = config
                    .tracker
                    .path
                    .as_deref()
                    .map(str::trim)
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| RuntimeError::InvalidTrackerConfig {
                        reason: "local tracker requires a path".to_string(),
                    })?;
                let store = LocalJsonIssueStore::new(PathBuf::from(path));
                // Preflight local store readability/format so bounded runs do
                // not loop on an obviously invalid path.
                store.list_issues().map_err(RuntimeError::Tracker)?;
                Box::new(store)
            }
            "github-cli" => {
                let repo = config
                    .tracker
                    .repo
                    .as_deref()
                    .map(str::trim)
                    .filter(|repo| !repo.is_empty())
                    .ok_or_else(|| RuntimeError::InvalidTrackerConfig {
                        reason: "github-cli tracker requires repo in owner/name form".to_string(),
                    })?;
                Box::new(
                    GitHubCliIssueStore::new(repo)
                        .with_host(effective_github_host())
                        .with_supervisor(supervisor.clone()),
                )
            }
            other => {
                return Err(RuntimeError::InvalidTrackerConfig {
                    reason: format!("unsupported tracker provider: {other}"),
                });
            }
        };
        let state_store = RuntimeStateStore::open(&config, workspace.root(), state_root)?;
        let mut journal = state_store.load()?;
        let mut migrated = false;
        for entry in journal.entries.values_mut() {
            if entry.state_update_pending && entry.state_update_target.is_none() {
                let target = config
                    .tracker
                    .completed_state
                    .as_deref()
                    .map(str::trim)
                    .filter(|target| !target.is_empty())
                    .ok_or_else(|| RuntimeError::RuntimeState {
                        source: "pending completion state update has no persisted target or configured fallback".to_string(),
                    })?;
                entry.state_update_target = Some(target.to_string());
                migrated = true;
            }
        }
        if migrated {
            state_store.save(&journal)?;
        }
        let tracker = Arc::<dyn IssueStore>::from(tracker);
        Ok(Self {
            config,
            supervisor,
            workspace,
            tracker,
            clock: Arc::new(SystemRuntimeClock),
            state_store,
            journal,
        })
    }

    /// Runs the orchestrator polling loop until the requested stop condition.
    pub fn run(&mut self, options: RuntimeOptions) -> Result<RuntimeReport, RuntimeError> {
        self.state_store.start_compatibility_sync(&self.journal)?;
        let mut state = RunState::new(&self.config);
        state.once = options.once;
        for (issue_id, entry) in &self.journal.entries {
            state.completed.insert(issue_id.clone());
            if entry.state_update_exhausted {
                state.exhausted.insert(issue_id.clone());
                state.durable_exhausted.insert(issue_id.clone());
                state.report.terminal_failures = state.report.terminal_failures.saturating_add(1);
                state.report.tracker_errors = state.report.tracker_errors.saturating_add(1);
                state.report.state_update_failures =
                    state.report.state_update_failures.saturating_add(1);
            }
            if entry.state_update_pending {
                state.state_update_retries.insert(
                    issue_id.clone(),
                    StateUpdateRetry {
                        attempt: entry.state_update_attempts,
                        due_at: self.clock.now(),
                        identifier: entry.identifier.clone(),
                        workspace_key: entry.workspace_key.clone(),
                        completed_state: entry.state_update_target.clone().ok_or_else(|| {
                            RuntimeError::RuntimeState {
                                source: format!(
                                    "pending state update for {issue_id} has no persisted target"
                                ),
                            }
                        })?,
                    },
                );
            }
        }
        let (tx, rx) = mpsc::channel::<WorkerEvent>();
        let poll_interval = Duration::from_millis(self.config.scheduler.poll_interval_ms.max(1));
        let drain_timeout =
            Duration::from_secs(options.drain_timeout_seconds.clamp(1, MAX_TIMEOUT_SECONDS));
        let mut poll_due = self.clock.now();
        let mut cycle_count = 0u64;
        let mut consecutive_poll_errors = 0u32;
        let mut stop_requested = false;
        let mut draining = false;
        let mut drain_started: Option<Instant> = None;
        let mut fatal_error: Option<RuntimeError> = None;
        loop {
            while let Ok(event) = rx.try_recv() {
                if let Err(error) = self.handle_worker_event(event, &mut state)
                    && fatal_error.is_none()
                {
                    fatal_error = Some(error);
                }
            }

            if options
                .shutdown
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::SeqCst))
            {
                stop_requested = true;
            }

            if (stop_requested || fatal_error.is_some()) && !draining {
                draining = true;
                drain_started = Some(self.clock.now());
                begin_drain(&mut state);
            }

            if draining {
                if state.running.is_empty() {
                    break;
                }
                if let Some(started) = drain_started
                    && self.clock.now().saturating_duration_since(started) >= drain_timeout
                {
                    state.report.pending_after_drain = state.running.len() as u64;
                    for task in state.running.values() {
                        let _ = state
                            .scheduler
                            .fail_terminal_now(task.slot_id, task.task_id);
                        state.scheduler.retire(task.task_id);
                    }
                    state.running.clear();
                    break;
                }
            } else {
                let now = self.clock.now();
                let can_poll = !(options.once && cycle_count >= 1);
                if now >= poll_due && can_poll {
                    let result = self.poll_cycle(&tx, &mut state);
                    cycle_count = cycle_count.saturating_add(1);
                    state.report.cycles = cycle_count;
                    match result {
                        Ok(()) => {
                            consecutive_poll_errors = 0;
                            poll_due = self.clock.deadline_after(poll_interval);
                        }
                        Err(error @ RuntimeError::Tracker(_)) if !options.once => {
                            state.report.poll_errors = state.report.poll_errors.saturating_add(1);
                            consecutive_poll_errors = consecutive_poll_errors.saturating_add(1);
                            let base_ms = self.config.scheduler.poll_interval_ms.max(1);
                            let cap_ms = self.config.scheduler.max_backoff_ms.max(base_ms);
                            let delay = retry_delay(base_ms, cap_ms, consecutive_poll_errors);
                            eprintln!("[rejentt] tracker poll failed: {error}");
                            poll_due = self.clock.deadline_after(delay);
                        }
                        Err(error) => {
                            state.report.poll_errors = state.report.poll_errors.saturating_add(1);
                            eprintln!("[rejentt] poll cycle failed: {error}");
                            fatal_error = Some(error);
                            begin_drain(&mut state);
                            draining = true;
                            drain_started = Some(self.clock.now());
                            continue;
                        }
                    }

                    if options.max_cycles.is_some_and(|max| cycle_count >= max) {
                        begin_drain(&mut state);
                        draining = true;
                        drain_started = Some(self.clock.now());
                        continue;
                    }
                }

                self.enforce_stall_timeouts(&mut state);

                if let Err(error) = self.dispatch_due_retries(&tx, &mut state)
                    && fatal_error.is_none()
                {
                    fatal_error = Some(error);
                    begin_drain(&mut state);
                    draining = true;
                    drain_started = Some(self.clock.now());
                    continue;
                }

                if let Err(error) = self.retry_state_updates(&mut state) {
                    if fatal_error.is_none() {
                        fatal_error = Some(error);
                    }
                    begin_drain(&mut state);
                    draining = true;
                    drain_started = Some(self.clock.now());
                    continue;
                }

                if options.once
                    && cycle_count >= 1
                    && state.running.is_empty()
                    && state.retries.is_empty()
                    && state.state_update_retries.is_empty()
                {
                    break;
                }
            }

            let now = self.clock.now();
            let mut wait = Duration::from_millis(50);
            if !draining {
                if !(options.once && cycle_count >= 1) {
                    let until_poll = poll_due.saturating_duration_since(now);
                    if until_poll < wait {
                        wait = until_poll;
                    }
                }
                if state.scheduler.free_slots() > 0
                    && let Some(earliest) = state.retries.values().map(|entry| entry.due_at).min()
                {
                    let until_retry = earliest.saturating_duration_since(now);
                    if until_retry < wait {
                        wait = until_retry;
                    }
                }
                if let Some(earliest) = state
                    .state_update_retries
                    .values()
                    .map(|entry| entry.due_at)
                    .min()
                {
                    let until_retry = earliest.saturating_duration_since(now);
                    if until_retry < wait {
                        wait = until_retry;
                    }
                }
            } else if let Some(started) = drain_started {
                let deadline = started + drain_timeout;
                let until_deadline = deadline.saturating_duration_since(now);
                if until_deadline < wait {
                    wait = until_deadline;
                }
            }
            if wait.is_zero() {
                continue;
            }
            match rx.recv_timeout(wait) {
                Ok(event) => {
                    if let Err(error) = self.handle_worker_event(event, &mut state)
                        && fatal_error.is_none()
                    {
                        fatal_error = Some(error);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    if state.running.is_empty() {
                        break;
                    }
                }
            }
        }

        if state.report.pending_after_drain == 0
            && fatal_error.is_none()
            && let Err(error) = self.state_store.finish_compatibility_sync(&self.journal)
        {
            if fatal_error.is_none() {
                fatal_error = Some(error);
            } else {
                eprintln!("[rejentt] compatibility journal remains stale after drain: {error}");
            }
        }

        if let Some(error) = fatal_error {
            return Err(error);
        }
        Ok(state.report)
    }

    fn poll_cycle(
        &mut self,
        tx: &Sender<WorkerEvent>,
        state: &mut RunState,
    ) -> Result<(), RuntimeError> {
        self.state_store
            .retry_stale_compatibility_mirrors(&self.journal)?;
        let issues = self.tracker.list_issues().map_err(RuntimeError::Tracker)?;
        state.report.issues_seen = issues.len();
        let by_id: HashMap<String, &TrackerIssue> = issues
            .iter()
            .map(|issue| (issue.id.clone(), issue))
            .collect();

        for (issue_id, task) in state.running.iter_mut() {
            let cancel_reason = match by_id.get(issue_id) {
                Some(issue) if !self.is_active(issue) || !self.is_routable(issue) => {
                    Some(CancelReason::Reconciliation)
                }
                None => Some(CancelReason::IssueRemoved),
                Some(_) => None,
            };
            if let Some(cancel_reason) = cancel_reason {
                let issue_removed_after_reconciliation = cancel_reason
                    == CancelReason::IssueRemoved
                    && task.cancel_reason == CancelReason::Reconciliation;
                if task.cancel_reason == CancelReason::None || issue_removed_after_reconciliation {
                    task.cancel_reason = cancel_reason;
                    task.cancel.store(true, Ordering::SeqCst);
                }
            }
        }

        let retry_ids: Vec<String> = state
            .retries
            .iter()
            .filter_map(|(issue_id, retry)| {
                let keep = by_id.get(issue_id).is_some_and(|issue| {
                    if retry.kind == RetryKind::CompletedTurnRefresh {
                        self.is_active(issue)
                    } else {
                        self.is_active(issue) && self.is_routable(issue)
                    }
                });
                (!keep).then(|| issue_id.clone())
            })
            .collect();
        for issue_id in retry_ids {
            state.retries.remove(&issue_id);
            state.retry_refresh_failures.remove(&issue_id);
        }

        let active_ids: HashSet<&str> = issues
            .iter()
            .filter(|issue| self.is_active(issue))
            .map(|issue| issue.id.as_str())
            .collect();
        state
            .failures
            .retain(|id, _| active_ids.contains(id.as_str()));
        state
            .exhausted
            .retain(|id| active_ids.contains(id.as_str()));
        let resolved_entries: Vec<String> = self
            .journal
            .entries
            .keys()
            .filter(|id| {
                !state.running.contains_key(id.as_str())
                    && by_id.get(*id).is_none_or(|issue| self.is_terminal(issue))
            })
            .cloned()
            .collect();
        if !resolved_entries.is_empty() {
            for id in &resolved_entries {
                if let Some(entry) = self.journal.entries.get(id)
                    && (entry.refresh_pending || entry.continuation_pending)
                    && !by_id.contains_key(id)
                    && !state.cleanup_attempted.contains(id)
                {
                    self.cleanup_workspace(&entry.workspace_key, &entry.identifier)?;
                    state.cleanup_attempted.insert(id.clone());
                }
                if state.durable_exhausted.remove(id) {
                    state.report.terminal_failures =
                        state.report.terminal_failures.saturating_sub(1);
                    state.report.tracker_errors = state.report.tracker_errors.saturating_sub(1);
                    state.report.state_update_failures =
                        state.report.state_update_failures.saturating_sub(1);
                }
                self.journal.entries.remove(id);
                state.completed.remove(id);
                state.state_update_retries.remove(id);
                state.exhausted.remove(id);
            }
            self.persist_journal()?;
        }
        for (issue_id, entry) in &self.journal.entries {
            if entry.refresh_pending || entry.continuation_pending {
                state.completed.remove(issue_id);
            } else {
                state.completed.insert(issue_id.clone());
            }
        }
        state.state_update_retries.retain(|id, _| {
            self.journal
                .entries
                .get(id)
                .is_some_and(|entry| entry.state_update_pending && !entry.refresh_pending)
        });
        for (issue_id, entry) in &self.journal.entries {
            if state.running.contains_key(issue_id) || state.retries.contains_key(issue_id) {
                continue;
            }
            let kind = if entry.refresh_pending
                && !state.exhausted.contains(issue_id)
                && by_id
                    .get(issue_id)
                    .is_some_and(|issue| self.is_active(issue))
            {
                Some(RetryKind::CompletedTurnRefresh)
            } else if entry.continuation_pending
                && !state.exhausted.contains(issue_id)
                && by_id
                    .get(issue_id)
                    .is_some_and(|issue| self.is_active(issue) && self.is_routable(issue))
            {
                Some(RetryKind::Agent)
            } else {
                None
            };
            if let Some(kind) = kind {
                state.retries.insert(
                    issue_id.clone(),
                    RetryEntry {
                        attempt: 0,
                        due_at: self.clock.now(),
                        kind,
                    },
                );
            }
        }
        state
            .cleanup_attempted
            .retain(|id| by_id.get(id).is_some_and(|issue| self.is_terminal(issue)));

        for issue in &issues {
            if self.is_terminal(issue)
                && !state.running.contains_key(&issue.id)
                && !state.retries.contains_key(&issue.id)
                && !state.cleanup_attempted.contains(&issue.id)
            {
                state.cleanup_attempted.insert(issue.id.clone());
                self.cleanup_terminal_workspace(issue)?;
            }
        }

        let mut candidates: Vec<&TrackerIssue> =
            issues
                .iter()
                .filter(|issue| {
                    self.is_active(issue)
                        && self.is_routable(issue)
                        && !state.running.contains_key(&issue.id)
                        && !state.retries.contains_key(&issue.id)
                        && !state.exhausted.contains(&issue.id)
                        && !state.completed.contains(&issue.id)
                        && !self.journal.entries.get(&issue.id).is_some_and(|entry| {
                            entry.refresh_pending || entry.continuation_pending
                        })
                })
                .collect();
        candidates.sort_by(|left, right| {
            let left_key = (
                priority_rank(left.priority),
                left.created_at_ms.unwrap_or(i64::MAX),
                left.identifier.as_str(),
                left.id.as_str(),
            );
            let right_key = (
                priority_rank(right.priority),
                right.created_at_ms.unwrap_or(i64::MAX),
                right.identifier.as_str(),
                right.id.as_str(),
            );
            left_key.cmp(&right_key)
        });

        for issue in candidates {
            if state.scheduler.free_slots() == 0 {
                break;
            }
            self.dispatch_issue(issue, 0, false, tx, state)?;
        }
        Ok(())
    }

    fn dispatch_due_retries(
        &mut self,
        tx: &Sender<WorkerEvent>,
        state: &mut RunState,
    ) -> Result<(), RuntimeError> {
        let now = self.clock.now();
        let mut due: Vec<(String, u32, RetryKind)> = state
            .retries
            .iter()
            .filter(|(_, entry)| entry.due_at <= now)
            .map(|(issue_id, entry)| (issue_id.clone(), entry.attempt, entry.kind))
            .collect();
        due.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(&right.0)));
        for (issue_id, attempt, kind) in due {
            if state.running.contains_key(&issue_id) {
                continue;
            }
            if kind == RetryKind::Agent && state.scheduler.free_slots() == 0 {
                break;
            }
            state.retries.remove(&issue_id);
            if kind == RetryKind::CompletedTurnRefresh {
                self.retry_completed_turn_refresh(&issue_id, attempt, state)?;
                continue;
            }
            match self.tracker.get_issue(&issue_id) {
                Ok(Some(issue)) if self.is_active(&issue) && self.is_routable(&issue) => {
                    state.retry_refresh_failures.remove(&issue_id);
                    let continuation = self
                        .journal
                        .entries
                        .get(&issue_id)
                        .is_some_and(|entry| entry.continuation_pending);
                    self.dispatch_issue(&issue, attempt, continuation, tx, state)?;
                }
                Ok(Some(issue)) if self.is_terminal(&issue) => {
                    state.retry_refresh_failures.remove(&issue_id);
                    if state.cleanup_attempted.insert(issue.id.clone()) {
                        self.cleanup_terminal_workspace(&issue)?;
                    }
                }
                Ok(Some(_)) | Ok(None) => {
                    state.retry_refresh_failures.remove(&issue_id);
                }
                Err(error) => {
                    state.report.tracker_errors = state.report.tracker_errors.saturating_add(1);
                    let refresh_failures = state
                        .retry_refresh_failures
                        .entry(issue_id.clone())
                        .and_modify(|count| *count = count.saturating_add(1))
                        .or_insert(1);
                    let limit = self.config.scheduler.max_retries.max(1);
                    if *refresh_failures >= limit {
                        state.retry_refresh_failures.remove(&issue_id);
                        state.exhausted.insert(issue_id.clone());
                        state.report.terminal_failures =
                            state.report.terminal_failures.saturating_add(1);
                        eprintln!(
                            "[rejentt] retry refresh failed for issue {issue_id}; marking exhausted: {error}"
                        );
                        continue;
                    }
                    let next_attempt = attempt.saturating_add(1);
                    let delay = retry_delay(
                        self.config.scheduler.initial_backoff_ms,
                        self.config.scheduler.max_backoff_ms,
                        next_attempt,
                    );
                    state.retries.insert(
                        issue_id,
                        RetryEntry {
                            attempt: next_attempt,
                            due_at: self.clock.deadline_after(delay),
                            kind: RetryKind::Agent,
                        },
                    );
                    eprintln!("[rejentt] retry refresh failed: {error}");
                }
            }
        }
        Ok(())
    }

    fn retry_completed_turn_refresh(
        &mut self,
        issue_id: &str,
        attempt: u32,
        state: &mut RunState,
    ) -> Result<(), RuntimeError> {
        let Some(pending) = self.journal.entries.get(issue_id).cloned() else {
            return Ok(());
        };
        if !pending.refresh_pending {
            return Ok(());
        }

        match self.tracker.get_issue(issue_id) {
            Err(error) => {
                if is_tracker_cleanup_error(&error) {
                    return Err(RuntimeError::WorkerCleanupFailed {
                        source: format!(
                            "issue {}: completed-turn tracker cleanup failed: {error}",
                            pending.identifier
                        ),
                    });
                }
                state.report.tracker_errors = state.report.tracker_errors.saturating_add(1);
                let limit = self.config.scheduler.max_retries;
                if attempt < limit {
                    let next_attempt = attempt.saturating_add(1);
                    let delay = retry_delay(
                        self.config.scheduler.initial_backoff_ms,
                        self.config.scheduler.max_backoff_ms,
                        next_attempt,
                    );
                    state.retries.insert(
                        issue_id.to_string(),
                        RetryEntry {
                            attempt: next_attempt,
                            due_at: self.clock.deadline_after(delay),
                            kind: RetryKind::CompletedTurnRefresh,
                        },
                    );
                } else if state.exhausted.insert(issue_id.to_string()) {
                    state.report.terminal_failures =
                        state.report.terminal_failures.saturating_add(1);
                }
                state.retry_refresh_failures.remove(issue_id);
                eprintln!("[rejentt] completed-turn tracker refresh failed: {error}");
            }
            Ok(None) => {
                self.journal.entries.remove(issue_id);
                state.completed.remove(issue_id);
                self.persist_journal()?;
                self.cleanup_workspace(&pending.workspace_key, &pending.identifier)?;
                state.retry_refresh_failures.remove(issue_id);
            }
            Ok(Some(issue)) if self.is_terminal(&issue) => {
                self.journal.entries.remove(issue_id);
                state.completed.remove(issue_id);
                self.persist_journal()?;
                self.cleanup_terminal_workspace(&issue)?;
                state.cleanup_attempted.insert(issue_id.to_string());
                state.retry_refresh_failures.remove(issue_id);
            }
            Ok(Some(issue)) if self.is_active(&issue) && self.is_routable(&issue) => {
                state.retry_refresh_failures.remove(issue_id);
                let (continue_after_refresh, target) = {
                    let Some(entry) = self.journal.entries.get_mut(issue_id) else {
                        return Ok(());
                    };
                    entry.refresh_pending = false;
                    let continue_after_refresh = entry.continue_after_refresh;
                    entry.continue_after_refresh = false;
                    entry.continuation_pending = continue_after_refresh;
                    if !continue_after_refresh {
                        entry.state_update_pending = entry.state_update_target.is_some();
                        entry.state_update_attempts = 0;
                    }
                    let target = (!continue_after_refresh)
                        .then(|| entry.state_update_target.clone())
                        .flatten();
                    (continue_after_refresh, target)
                };
                self.persist_journal()?;
                if continue_after_refresh {
                    state.retries.insert(
                        issue_id.to_string(),
                        RetryEntry {
                            attempt: 1,
                            due_at: self.clock.now(),
                            kind: RetryKind::Agent,
                        },
                    );
                    state.report.retries_scheduled =
                        state.report.retries_scheduled.saturating_add(1);
                } else {
                    state.completed.insert(issue_id.to_string());
                    state.report.completed = state.report.completed.saturating_add(1);
                    if let Some(target) = target {
                        if let Some(entry) = self.journal.entries.get_mut(issue_id) {
                            entry.state_update_pending = true;
                            entry.state_update_attempts = 0;
                        }
                        self.persist_journal()?;
                        state.state_update_retries.insert(
                            issue_id.to_string(),
                            StateUpdateRetry {
                                attempt: 0,
                                due_at: self.clock.now(),
                                identifier: pending.identifier,
                                workspace_key: pending.workspace_key,
                                completed_state: target,
                            },
                        );
                    }
                }
            }
            Ok(Some(issue)) if !self.is_active(&issue) => {
                // Pause refresh retries while the issue is inactive. Reconciliation
                // starts a fresh retry budget if the issue becomes active again.
                state.retry_refresh_failures.remove(issue_id);
            }
            Ok(Some(_)) => {
                // Keep the failure count while an active issue is temporarily
                // unroutable; reconciliation retries on the next poll.
                state.retries.insert(
                    issue_id.to_string(),
                    RetryEntry {
                        attempt,
                        due_at: self.clock.deadline_after(Duration::from_millis(
                            self.config.scheduler.poll_interval_ms.max(1),
                        )),
                        kind: RetryKind::CompletedTurnRefresh,
                    },
                );
            }
        }
        Ok(())
    }

    fn dispatch_issue(
        &mut self,
        issue: &TrackerIssue,
        attempt: u32,
        continuation: bool,
        tx: &Sender<WorkerEvent>,
        state: &mut RunState,
    ) -> Result<(), RuntimeError> {
        let task_id = TaskId::new(state.next_task_id);
        state.next_task_id = state.next_task_id.wrapping_add(1);
        state
            .scheduler
            .enqueue(task_id)
            .map_err(RuntimeError::Scheduler)?;
        let (slot_id, claimed_id) = state.scheduler.claim_next().map_err(|error| {
            let _ = state.scheduler.cancel(task_id);
            state.scheduler.retire(task_id);
            RuntimeError::Scheduler(error)
        })?;
        if claimed_id != task_id {
            let _ = state.scheduler.cancel(task_id);
            state.scheduler.retire(task_id);
            let _ = state.scheduler.fail_terminal_now(slot_id, claimed_id);
            state.scheduler.retire(claimed_id);
            return Err(RuntimeError::Scheduler(SchedulerError::AlreadyClaimed {
                id: task_id,
            }));
        }
        let workspace_key = self.workspace_key_for_issue(issue);
        let cancel = Arc::new(AtomicBool::new(false));
        let activity = Arc::new(Mutex::new(self.clock.now()));
        let stall_detection_active = Arc::new(AtomicBool::new(false));
        let context = WorkerContext {
            config: self.config.clone(),
            supervisor: self.supervisor.clone(),
            workspace: self.workspace.clone(),
            tracker: Arc::clone(&self.tracker),
            clock: Arc::clone(&self.clock),
            issue: issue.clone(),
            workspace_key: workspace_key.clone(),
            workspace_setup_marker: self.state_store.workspace_setup_marker_path(&workspace_key),
            dispatch_attempt: attempt,
            max_turns: if state.once {
                1
            } else {
                self.config.agent.max_turns
            },
            once: state.once,
            continuation,
            cancel: Arc::clone(&cancel),
            activity: Arc::clone(&activity),
            stall_detection_active: Arc::clone(&stall_detection_active),
        };
        // Retain scope locks until worker cleanup finishes, including when a
        // drain timeout drops the orchestrator's JoinHandle.
        let worker_lock_guard = Arc::clone(&self.state_store._locks);
        let event_tx = tx.clone();
        let issue_id = issue.id.clone();
        let thread_issue_id = issue_id.clone();
        let spawn_result = thread::Builder::new()
            .name(format!("rejentt-worker-{}", task_id.value()))
            .spawn(move || {
                let _worker_lock_guard = worker_lock_guard;
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    execute_issue(context)
                }))
                .unwrap_or_else(|_| WorkerOutcome::Failed {
                    error: "worker panicked".to_string(),
                });
                let _ = event_tx.send(WorkerEvent {
                    issue_id: thread_issue_id,
                    task_id,
                    slot_id,
                    outcome,
                });
            });
        let handle = match spawn_result {
            Ok(handle) => handle,
            Err(error) => {
                let _ = state.scheduler.fail_terminal_now(slot_id, task_id);
                state.scheduler.retire(task_id);
                state.report.failed_attempts = state.report.failed_attempts.saturating_add(1);
                eprintln!(
                    "[rejentt] issue {} failed: worker spawn failed: {error}",
                    issue.identifier
                );
                self.record_failure(
                    &issue_id,
                    &issue.identifier,
                    &format!("worker spawn failed: {error}"),
                    state,
                );
                return Ok(());
            }
        };
        state.running.insert(
            issue_id,
            RunningTask {
                slot_id,
                task_id,
                cancel,
                cancel_reason: CancelReason::None,
                identifier: issue.identifier.clone(),
                workspace_key,
                activity,
                stall_detection_active,
                handle: Some(handle),
            },
        );
        state.report.dispatched = state.report.dispatched.saturating_add(1);
        Ok(())
    }

    fn enforce_stall_timeouts(&self, state: &mut RunState) {
        let limit = Duration::from_secs(self.config.scheduler.stall_timeout_seconds);
        let mut newly_stalled = 0u64;
        for task in state.running.values_mut() {
            if !task.stall_detection_active.load(Ordering::SeqCst) {
                continue;
            }
            let last_activity = *task
                .activity
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if task.cancel_reason == CancelReason::None
                && self.clock.now().saturating_duration_since(last_activity) >= limit
            {
                task.cancel_reason = CancelReason::Stall;
                task.cancel.store(true, Ordering::SeqCst);
                newly_stalled = newly_stalled.saturating_add(1);
                eprintln!(
                    "[rejentt] issue {} stalled after {}s; requesting cancellation",
                    task.identifier, self.config.scheduler.stall_timeout_seconds
                );
            }
        }
        state.report.stalls_detected = state.report.stalls_detected.saturating_add(newly_stalled);
    }

    fn persist_journal(&self) -> Result<(), RuntimeError> {
        self.state_store.save(&self.journal)
    }

    fn retry_state_updates(&mut self, state: &mut RunState) -> Result<(), RuntimeError> {
        let now = self.clock.now();
        let mut due: Vec<(String, StateUpdateRetry)> = state
            .state_update_retries
            .iter()
            .filter(|(_, entry)| entry.due_at <= now)
            .map(|(issue_id, entry)| {
                (
                    issue_id.clone(),
                    StateUpdateRetry {
                        attempt: entry.attempt,
                        due_at: entry.due_at,
                        identifier: entry.identifier.clone(),
                        workspace_key: entry.workspace_key.clone(),
                        completed_state: entry.completed_state.clone(),
                    },
                )
            })
            .collect();
        due.sort_by(|left, right| left.0.cmp(&right.0));

        for (issue_id, retry) in due {
            state.state_update_retries.remove(&issue_id);
            match self
                .tracker
                .set_issue_state(&issue_id, retry.completed_state.trim())
            {
                Ok(()) => {
                    if let Some(entry) = self.journal.entries.get_mut(&issue_id) {
                        entry.state_update_pending = false;
                        entry.state_update_attempts = retry.attempt;
                        entry.state_update_exhausted = false;
                    }
                    self.persist_journal()?;
                    state.cleanup_attempted.insert(issue_id);
                    self.cleanup_workspace(&retry.workspace_key, &retry.identifier)?;
                }
                Err(error) => {
                    if is_tracker_cleanup_error(&error) {
                        return Err(RuntimeError::WorkerCleanupFailed {
                            source: format!(
                                "issue {}: tracker state update cleanup failed: {error}",
                                retry.identifier
                            ),
                        });
                    }
                    state.report.tracker_errors = state.report.tracker_errors.saturating_add(1);
                    state.report.state_update_failures =
                        state.report.state_update_failures.saturating_add(1);
                    if retry.attempt >= self.config.scheduler.max_retries {
                        state.exhausted.insert(issue_id.clone());
                        if let Some(entry) = self.journal.entries.get_mut(&issue_id) {
                            entry.state_update_pending = false;
                            entry.state_update_attempts = retry.attempt;
                            entry.state_update_exhausted = true;
                        }
                        self.persist_journal()?;
                        state.report.terminal_failures =
                            state.report.terminal_failures.saturating_add(1);
                        eprintln!(
                            "[rejentt] tracker state update retries exhausted for {}: {error}",
                            retry.identifier
                        );
                        continue;
                    }
                    let attempt = retry.attempt.saturating_add(1);
                    if let Some(entry) = self.journal.entries.get_mut(&issue_id) {
                        entry.state_update_pending = true;
                        entry.state_update_attempts = attempt;
                    }
                    self.persist_journal()?;
                    let delay = retry_delay(
                        self.config.scheduler.initial_backoff_ms,
                        self.config.scheduler.max_backoff_ms,
                        attempt,
                    );
                    state.state_update_retries.insert(
                        issue_id,
                        StateUpdateRetry {
                            attempt,
                            due_at: self.clock.deadline_after(delay),
                            identifier: retry.identifier,
                            workspace_key: retry.workspace_key,
                            completed_state: retry.completed_state,
                        },
                    );
                    state.report.retries_scheduled =
                        state.report.retries_scheduled.saturating_add(1);
                    eprintln!("[rejentt] tracker state update retry failed: {error}");
                }
            }
        }
        Ok(())
    }

    fn handle_worker_event(
        &mut self,
        event: WorkerEvent,
        state: &mut RunState,
    ) -> Result<(), RuntimeError> {
        match state.running.get(&event.issue_id) {
            None => return Ok(()),
            Some(task) if task.task_id != event.task_id || task.slot_id != event.slot_id => {
                eprintln!(
                    "[rejentt] ignoring mismatched worker event for issue {}",
                    event.issue_id
                );
                return Ok(());
            }
            Some(_) => {}
        }
        let Some(mut task) = state.running.remove(&event.issue_id) else {
            return Ok(());
        };
        if let Some(handle) = task.handle.take() {
            let _ = handle.join();
        }
        let stalled = task.cancel_reason == CancelReason::Stall;
        match event.outcome {
            WorkerOutcome::Succeeded {
                thread_id,
                turn_id,
                continue_after_exit,
                journal_completion,
                update_completed_state,
                cleanup_workspace,
            } => {
                if stalled {
                    state
                        .scheduler
                        .fail_terminal_now(task.slot_id, task.task_id)
                        .map_err(RuntimeError::Scheduler)?;
                    state.scheduler.retire(task.task_id);
                    state.report.failed_attempts = state.report.failed_attempts.saturating_add(1);
                    eprintln!(
                        "[rejentt] issue {} completed after being marked stalled; scheduling failure handling",
                        task.identifier
                    );
                    self.record_failure(
                        &event.issue_id,
                        &task.identifier,
                        "stalled task completed after cancellation was requested",
                        state,
                    );
                    return Ok(());
                }
                if task.cancel_reason != CancelReason::None {
                    self.cancel_task(&event.issue_id, &task, state)?;
                    if cleanup_workspace
                        && task.cancel_reason != CancelReason::IssueRemoved
                        && state.cleanup_attempted.insert(event.issue_id.clone())
                    {
                        self.cleanup_workspace(&task.workspace_key, &task.identifier)?;
                    }
                    return Ok(());
                }
                state
                    .scheduler
                    .complete(task.slot_id, task.task_id)
                    .map_err(RuntimeError::Scheduler)?;
                state.scheduler.retire(task.task_id);
                state.failures.remove(&event.issue_id);
                state.exhausted.remove(&event.issue_id);
                state.report.completed = state.report.completed.saturating_add(1);
                if continue_after_exit {
                    self.journal.entries.insert(
                        event.issue_id.clone(),
                        CompletionEntry {
                            identifier: task.identifier.clone(),
                            workspace_key: task.workspace_key.clone(),
                            state_update_target: None,
                            state_update_pending: false,
                            state_update_attempts: 0,
                            state_update_exhausted: false,
                            refresh_pending: false,
                            continue_after_refresh: false,
                            continuation_pending: true,
                        },
                    );
                    self.persist_journal()?;
                    state.completed.remove(&event.issue_id);
                    state.retries.insert(
                        event.issue_id.clone(),
                        RetryEntry {
                            attempt: 1,
                            due_at: self.clock.deadline_after(Duration::from_secs(1)),
                            kind: RetryKind::Agent,
                        },
                    );
                    state.report.retries_scheduled =
                        state.report.retries_scheduled.saturating_add(1);
                    eprintln!(
                        "[rejentt] issue {} reached its per-session turn limit; scheduling continuation",
                        task.identifier
                    );
                    return Ok(());
                }
                if !journal_completion {
                    if cleanup_workspace {
                        state.cleanup_attempted.insert(event.issue_id.clone());
                        self.cleanup_workspace(&task.workspace_key, &task.identifier)?;
                    }
                    eprintln!(
                        "[rejentt] issue {} worker finished after tracker eligibility changed thread={} turn={}",
                        task.identifier, thread_id, turn_id
                    );
                    return Ok(());
                }
                state.completed.insert(event.issue_id.clone());
                let completed_state = update_completed_state
                    .then_some(self.config.tracker.completed_state.as_deref())
                    .flatten()
                    .map(str::trim)
                    .filter(|target| !target.is_empty())
                    .map(str::to_string);
                self.journal.entries.insert(
                    event.issue_id.clone(),
                    CompletionEntry {
                        identifier: task.identifier.clone(),
                        workspace_key: task.workspace_key.clone(),
                        state_update_target: completed_state.clone(),
                        state_update_pending: completed_state.is_some(),
                        state_update_attempts: 0,
                        state_update_exhausted: false,
                        refresh_pending: false,
                        continue_after_refresh: false,
                        continuation_pending: false,
                    },
                );
                self.persist_journal()?;
                if let Some(completed_state) = completed_state {
                    match self
                        .tracker
                        .set_issue_state(&event.issue_id, completed_state.trim())
                    {
                        Ok(()) => {
                            if let Some(entry) = self.journal.entries.get_mut(&event.issue_id) {
                                entry.state_update_pending = false;
                            }
                            self.persist_journal()?;
                            state.cleanup_attempted.insert(event.issue_id.clone());
                            self.cleanup_workspace(&task.workspace_key, &task.identifier)?;
                        }
                        Err(error) => {
                            state.report.tracker_errors =
                                state.report.tracker_errors.saturating_add(1);
                            state.report.state_update_failures =
                                state.report.state_update_failures.saturating_add(1);
                            eprintln!(
                                "[rejentt] tracker state update failed for {}: {error}",
                                task.identifier
                            );
                            let attempt = 1;
                            if self.config.scheduler.max_retries > 0 {
                                if let Some(entry) = self.journal.entries.get_mut(&event.issue_id) {
                                    entry.state_update_pending = true;
                                    entry.state_update_attempts = attempt;
                                }
                                let delay = retry_delay(
                                    self.config.scheduler.initial_backoff_ms,
                                    self.config.scheduler.max_backoff_ms,
                                    attempt,
                                );
                                state.state_update_retries.insert(
                                    event.issue_id.clone(),
                                    StateUpdateRetry {
                                        attempt,
                                        due_at: self.clock.deadline_after(delay),
                                        identifier: task.identifier.clone(),
                                        workspace_key: task.workspace_key.clone(),
                                        completed_state,
                                    },
                                );
                                state.report.retries_scheduled =
                                    state.report.retries_scheduled.saturating_add(1);
                            } else if let Some(entry) =
                                self.journal.entries.get_mut(&event.issue_id)
                            {
                                entry.state_update_pending = false;
                                entry.state_update_exhausted = true;
                                state.exhausted.insert(event.issue_id.clone());
                                state.report.terminal_failures =
                                    state.report.terminal_failures.saturating_add(1);
                            }
                            self.persist_journal()?;
                        }
                    }
                }
                eprintln!(
                    "[rejentt] issue {} completed thread={} turn={}",
                    task.identifier, thread_id, turn_id
                );
            }
            WorkerOutcome::RefreshFailed {
                thread_id,
                turn_id,
                continue_after_refresh,
                update_completed_state,
                error,
            } => {
                let state_update_target = (!continue_after_refresh && update_completed_state)
                    .then_some(self.config.tracker.completed_state.as_deref())
                    .flatten()
                    .map(str::trim)
                    .filter(|target| !target.is_empty())
                    .map(str::to_string);
                self.journal.entries.insert(
                    event.issue_id.clone(),
                    CompletionEntry {
                        identifier: task.identifier.clone(),
                        workspace_key: task.workspace_key.clone(),
                        state_update_target,
                        state_update_pending: false,
                        state_update_attempts: 0,
                        state_update_exhausted: false,
                        refresh_pending: true,
                        continue_after_refresh,
                        continuation_pending: false,
                    },
                );
                self.persist_journal()?;
                state.completed.remove(&event.issue_id);
                state.report.tracker_errors = state.report.tracker_errors.saturating_add(1);
                eprintln!(
                    "[rejentt] issue {} turn completed thread={} turn={}, tracker refresh deferred: {error}",
                    task.identifier, thread_id, turn_id
                );
                if task.cancel_reason != CancelReason::None {
                    self.cancel_task(&event.issue_id, &task, state)?;
                    return Ok(());
                }
                state
                    .scheduler
                    .complete(task.slot_id, task.task_id)
                    .map_err(RuntimeError::Scheduler)?;
                state.scheduler.retire(task.task_id);
                if self.config.scheduler.max_retries == 0 {
                    if state.exhausted.insert(event.issue_id.clone()) {
                        state.report.terminal_failures =
                            state.report.terminal_failures.saturating_add(1);
                    }
                } else {
                    let delay = retry_delay(
                        self.config.scheduler.initial_backoff_ms,
                        self.config.scheduler.max_backoff_ms,
                        1,
                    );
                    state.retries.insert(
                        event.issue_id.clone(),
                        RetryEntry {
                            attempt: 1,
                            due_at: self.clock.deadline_after(delay),
                            kind: RetryKind::CompletedTurnRefresh,
                        },
                    );
                    state.report.retries_scheduled =
                        state.report.retries_scheduled.saturating_add(1);
                }
            }
            WorkerOutcome::Cancelled => {
                if stalled {
                    state
                        .scheduler
                        .fail_terminal_now(task.slot_id, task.task_id)
                        .map_err(RuntimeError::Scheduler)?;
                    state.scheduler.retire(task.task_id);
                    state.report.failed_attempts = state.report.failed_attempts.saturating_add(1);
                    eprintln!(
                        "[rejentt] issue {} cancelled after stall timeout",
                        task.identifier
                    );
                    self.record_failure(&event.issue_id, &task.identifier, "stalled", state);
                } else {
                    self.cancel_task(&event.issue_id, &task, state)?;
                }
            }
            WorkerOutcome::CleanupFailed { error } => {
                state
                    .scheduler
                    .fail_terminal_now(task.slot_id, task.task_id)
                    .map_err(RuntimeError::Scheduler)?;
                state.scheduler.retire(task.task_id);
                state.report.failed_attempts = state.report.failed_attempts.saturating_add(1);
                state.report.terminal_failures = state.report.terminal_failures.saturating_add(1);
                state.exhausted.insert(event.issue_id.clone());
                return Err(RuntimeError::WorkerCleanupFailed {
                    source: format!("issue {}: {error}", task.identifier),
                });
            }
            WorkerOutcome::Failed { error } => {
                if stalled {
                    state
                        .scheduler
                        .fail_terminal_now(task.slot_id, task.task_id)
                        .map_err(RuntimeError::Scheduler)?;
                    state.scheduler.retire(task.task_id);
                    state.report.failed_attempts = state.report.failed_attempts.saturating_add(1);
                    eprintln!(
                        "[rejentt] issue {} stalled and failed: {error}",
                        task.identifier
                    );
                    self.record_failure(
                        &event.issue_id,
                        &task.identifier,
                        &format!("stalled: {error}"),
                        state,
                    );
                } else if task.cancel_reason != CancelReason::None {
                    self.cancel_task(&event.issue_id, &task, state)?;
                } else {
                    state
                        .scheduler
                        .fail_terminal_now(task.slot_id, task.task_id)
                        .map_err(RuntimeError::Scheduler)?;
                    state.scheduler.retire(task.task_id);
                    state.report.failed_attempts = state.report.failed_attempts.saturating_add(1);
                    eprintln!("[rejentt] issue {} failed: {error}", task.identifier);
                    self.record_failure(&event.issue_id, &task.identifier, &error, state);
                }
            }
        }
        Ok(())
    }

    fn cancel_task(
        &self,
        issue_id: &str,
        task: &RunningTask,
        state: &mut RunState,
    ) -> Result<(), RuntimeError> {
        if let Err(error) = state.scheduler.cancel(task.task_id)
            && !matches!(error, SchedulerError::NotFound { .. })
        {
            return Err(RuntimeError::Scheduler(error));
        }
        state.scheduler.retire(task.task_id);
        state.report.cancelled = state.report.cancelled.saturating_add(1);
        if task.cancel_reason == CancelReason::IssueRemoved
            && state.cleanup_attempted.insert(issue_id.to_string())
        {
            self.cleanup_workspace(&task.workspace_key, &task.identifier)?;
        }
        Ok(())
    }

    fn record_failure(&self, issue_id: &str, identifier: &str, error: &str, state: &mut RunState) {
        let failure_count = state
            .failures
            .get(issue_id)
            .copied()
            .unwrap_or(0)
            .saturating_add(1);
        state.failures.insert(issue_id.to_string(), failure_count);
        if failure_count > self.config.scheduler.max_retries {
            state.exhausted.insert(issue_id.to_string());
            state.report.terminal_failures = state.report.terminal_failures.saturating_add(1);
            eprintln!(
                "[rejentt] issue {} exhausted retries after {} failure(s): {error}",
                identifier, failure_count
            );
        } else {
            let delay = retry_delay(
                self.config.scheduler.initial_backoff_ms,
                self.config.scheduler.max_backoff_ms,
                failure_count,
            );
            state.retries.insert(
                issue_id.to_string(),
                RetryEntry {
                    attempt: failure_count,
                    due_at: self.clock.deadline_after(delay),
                    kind: RetryKind::Agent,
                },
            );
            state.report.retries_scheduled = state.report.retries_scheduled.saturating_add(1);
            eprintln!(
                "[rejentt] issue {} failed attempt {}; retrying in {}ms: {error}",
                identifier,
                failure_count,
                delay.as_millis()
            );
        }
    }

    fn cleanup_terminal_workspace(&self, issue: &TrackerIssue) -> Result<(), RuntimeError> {
        self.cleanup_workspace(&self.workspace_key_for_issue(issue), &issue.identifier)
    }

    fn workspace_key_for_issue(&self, issue: &TrackerIssue) -> String {
        workspace_key_for_scope(&self.state_store.identity, issue)
    }

    fn cleanup_workspace(&self, key: &str, identifier: &str) -> Result<(), RuntimeError> {
        let dir = self.workspace.workspace_dir_named(key).map_err(|error| {
            RuntimeError::WorkerCleanupFailed {
                source: format!("issue {identifier}: resolve workspace cleanup path: {error}"),
            }
        })?;
        match fs::symlink_metadata(&dir) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                remove_workspace_setup_marker(&self.state_store.workspace_setup_marker_path(key))
                    .map_err(|error| RuntimeError::WorkerCleanupFailed {
                    source: format!("issue {identifier}: clear workspace setup state: {error}"),
                })?;
                return Ok(());
            }
            Err(error) => {
                return Err(RuntimeError::WorkerCleanupFailed {
                    source: format!(
                        "issue {identifier}: inspect workspace before cleanup: {error}"
                    ),
                });
            }
            Ok(_) => {}
        }
        if let Some(command) = self.config.workspace.before_remove.as_deref() {
            match parse_hook_command(command) {
                Ok(parts) if !parts.is_empty() => {
                    let args: Vec<&str> = parts[1..].iter().map(String::as_str).collect();
                    let cancel = AtomicBool::new(false);
                    if let Err(error) = self.workspace.run_hook_named_cancellable(
                        key,
                        &parts[0],
                        &args,
                        Duration::from_secs(self.config.workspace.hook_timeout_seconds),
                        &cancel,
                    ) {
                        return Err(RuntimeError::WorkerCleanupFailed {
                            source: format!(
                                "issue {identifier}: before_remove hook failed: {error}"
                            ),
                        });
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    return Err(RuntimeError::WorkerCleanupFailed {
                        source: format!("issue {identifier}: invalid before_remove hook: {error}"),
                    });
                }
            }
        }
        if let Err(error) = self.workspace.remove_named(key)
            && !matches!(error, WorkspaceError::NotFoundKey { .. })
        {
            return Err(RuntimeError::WorkerCleanupFailed {
                source: format!("issue {identifier}: remove workspace failed: {error}"),
            });
        }
        remove_workspace_setup_marker(&self.state_store.workspace_setup_marker_path(key)).map_err(
            |error| RuntimeError::WorkerCleanupFailed {
                source: format!("issue {identifier}: clear workspace setup state: {error}"),
            },
        )?;
        Ok(())
    }

    fn is_active(&self, issue: &TrackerIssue) -> bool {
        issue_is_active(&self.config, issue)
    }

    fn is_terminal(&self, issue: &TrackerIssue) -> bool {
        issue_is_terminal(&self.config, issue)
    }

    fn is_routable(&self, issue: &TrackerIssue) -> bool {
        issue_is_routable(&self.config, issue)
    }
}

fn issue_is_active(config: &OrchestratorConfig, issue: &TrackerIssue) -> bool {
    let state = issue.state.trim().to_ascii_lowercase();
    config
        .tracker
        .active_states
        .iter()
        .any(|candidate| candidate.trim().to_ascii_lowercase() == state)
        && !issue_is_terminal(config, issue)
}

fn issue_is_terminal(config: &OrchestratorConfig, issue: &TrackerIssue) -> bool {
    let state = issue.state.trim().to_ascii_lowercase();
    config
        .tracker
        .terminal_states
        .iter()
        .any(|candidate| candidate.trim().to_ascii_lowercase() == state)
}

fn issue_is_routable(config: &OrchestratorConfig, issue: &TrackerIssue) -> bool {
    if !issue.dispatchable
        || !issue.blocked_by.is_empty()
        || issue.id.trim().is_empty()
        || issue.identifier.trim().is_empty()
        || issue.title.trim().is_empty()
        || issue.state.trim().is_empty()
    {
        return false;
    }
    let labels: HashSet<String> = issue
        .labels
        .iter()
        .map(|label| label.trim().to_ascii_lowercase())
        .collect();
    config
        .tracker
        .required_labels
        .iter()
        .all(|required| labels.contains(&required.trim().to_ascii_lowercase()))
}

fn begin_drain(state: &mut RunState) {
    for task in state.running.values_mut() {
        if task.cancel_reason == CancelReason::None {
            task.cancel_reason = CancelReason::Shutdown;
        }
        task.cancel.store(true, Ordering::SeqCst);
    }
    state.retries.clear();
    state.state_update_retries.clear();
}

fn app_server_start_failure(error: AppServerError, cancel_requested: bool) -> WorkerOutcome {
    match error {
        AppServerError::CleanupFailed { source } => WorkerOutcome::CleanupFailed {
            error: format!("agent startup cleanup failed: {source}"),
        },
        AppServerError::Cancelled => WorkerOutcome::Cancelled,
        _ if cancel_requested => WorkerOutcome::Cancelled,
        error => WorkerOutcome::Failed {
            error: format!("agent start failed: {error}"),
        },
    }
}

fn cleanup_workspace_setup(context: &WorkerContext) -> Result<(), String> {
    match context.workspace.remove_named(&context.workspace_key) {
        Ok(_) | Err(WorkspaceError::NotFoundKey { .. }) => {
            remove_workspace_setup_marker(&context.workspace_setup_marker)
        }
        Err(error) => Err(format!("remove incomplete workspace: {error}")),
    }
}

fn execute_issue(context: WorkerContext) -> WorkerOutcome {
    if context.cancel.load(Ordering::SeqCst) {
        return WorkerOutcome::Cancelled;
    }
    let key = &context.workspace_key;
    let workspace_path = match context.workspace.workspace_dir_named(key) {
        Ok(path) => path,
        Err(error) => {
            return WorkerOutcome::Failed {
                error: format!("workspace path failed: {error}"),
            };
        }
    };
    let mut marker_status = match read_workspace_setup_marker(&context.workspace_setup_marker) {
        Ok(status) => status,
        Err(error) => {
            return WorkerOutcome::Failed {
                error: format!("workspace setup state is unavailable: {error}"),
            };
        }
    };
    let mut workspace_exists = match fs::symlink_metadata(&workspace_path) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return WorkerOutcome::Failed {
                error: format!("inspect workspace setup state: {error}"),
            };
        }
    };
    if marker_status == Some(WorkspaceSetupStatus::Pending) {
        if workspace_exists && let Err(error) = context.workspace.remove_named(key) {
            return WorkerOutcome::Failed {
                error: format!("remove incomplete workspace before retry: {error}"),
            };
        }
        if let Err(error) = remove_workspace_setup_marker(&context.workspace_setup_marker) {
            return WorkerOutcome::Failed {
                error: format!("clear incomplete workspace setup state: {error}"),
            };
        }
        workspace_exists = false;
        marker_status = None;
    } else if marker_status == Some(WorkspaceSetupStatus::Complete) && !workspace_exists {
        if let Err(error) = remove_workspace_setup_marker(&context.workspace_setup_marker) {
            return WorkerOutcome::Failed {
                error: format!("clear missing workspace setup state: {error}"),
            };
        }
        marker_status = None;
    }
    let needs_setup_marker = context.config.workspace.after_create.is_some();
    let reserve_new_workspace = needs_setup_marker
        && !matches!(marker_status, Some(WorkspaceSetupStatus::Complete))
        && !workspace_exists;
    if reserve_new_workspace
        && let Err(error) = write_workspace_setup_marker(
            &context.workspace_setup_marker,
            WorkspaceSetupStatus::Pending,
        )
    {
        return WorkerOutcome::Failed {
            error: format!("reserve workspace initialization: {error}"),
        };
    }
    let created = match context.workspace.create_named(key) {
        Ok(_) => true,
        Err(WorkspaceError::AlreadyExistsKey { .. }) => {
            if reserve_new_workspace {
                return WorkerOutcome::Failed {
                    error: "workspace appeared after initialization was reserved".to_string(),
                };
            }
            let Ok(dir) = context.workspace.workspace_dir_named(key) else {
                return WorkerOutcome::Failed {
                    error: "workspace key is invalid".to_string(),
                };
            };
            if has_symlink_in_path(context.workspace.root(), &dir) {
                return WorkerOutcome::Failed {
                    error: format!("workspace path contains a symlink: {}", dir.display()),
                };
            }
            if !dir.is_dir() {
                return WorkerOutcome::Failed {
                    error: format!("workspace path is not a directory: {}", dir.display()),
                };
            }
            if context.supervisor.is_workspace_cleanup_pending(&dir) {
                return WorkerOutcome::Failed {
                    error: format!("workspace cleanup is pending: {}", dir.display()),
                };
            }
            false
        }
        Err(error) => {
            return WorkerOutcome::Failed {
                error: format!("workspace setup failed: {error}"),
            };
        }
    };
    if created && let Some(command) = context.config.workspace.after_create.as_deref() {
        let parts = match parse_hook_command(command) {
            Ok(parts) => parts,
            Err(reason) => {
                let cleanup = cleanup_workspace_setup(&context);
                if let Err(cleanup) = cleanup {
                    return WorkerOutcome::CleanupFailed {
                        error: format!(
                            "invalid after_create hook: {reason}; workspace cleanup failed: {cleanup}"
                        ),
                    };
                }
                return WorkerOutcome::Failed {
                    error: format!("invalid after_create hook: {reason}"),
                };
            }
        };
        if !parts.is_empty() {
            let args: Vec<&str> = parts[1..].iter().map(String::as_str).collect();
            if let Err(error) = context.workspace.run_hook_named_cancellable(
                key,
                &parts[0],
                &args,
                Duration::from_secs(context.config.workspace.hook_timeout_seconds),
                &context.cancel,
            ) {
                if matches!(error, WorkspaceError::HookCancelled { .. })
                    || context.cancel.load(Ordering::SeqCst)
                {
                    if let Err(cleanup) = cleanup_workspace_setup(&context) {
                        return WorkerOutcome::CleanupFailed {
                            error: format!(
                                "workspace cleanup after cancelled hook failed: {cleanup}"
                            ),
                        };
                    }
                    return WorkerOutcome::Cancelled;
                }
                if let Err(cleanup) = cleanup_workspace_setup(&context) {
                    return WorkerOutcome::CleanupFailed {
                        error: format!(
                            "workspace cleanup after after_create failure failed: {cleanup}"
                        ),
                    };
                }
                return WorkerOutcome::Failed {
                    error: format!("after_create hook failed: {error}"),
                };
            }
        }
        if let Err(error) = write_workspace_setup_marker(
            &context.workspace_setup_marker,
            WorkspaceSetupStatus::Complete,
        ) {
            return WorkerOutcome::CleanupFailed {
                error: format!("persist initialized workspace state: {error}"),
            };
        }
    }
    if context.cancel.load(Ordering::SeqCst) {
        if created && let Err(error) = cleanup_workspace_setup(&context) {
            return WorkerOutcome::CleanupFailed {
                error: format!("workspace cleanup after cancellation failed: {error}"),
            };
        }
        return WorkerOutcome::Cancelled;
    }
    let prompt = render_prompt(
        &context.config.agent.prompt_template,
        &context.issue,
        context.dispatch_attempt,
    );
    let continuation_task_prompt = context
        .continuation
        .then(|| format!("{CONTINUATION_TASK_PROMPT}\n\n{prompt}"));
    let options = AppServerOptions {
        executable: context.config.agent.command.clone(),
        args: context.config.agent.args.clone(),
        workspace: workspace_path,
        model: context.config.agent.model.clone(),
        sandbox: context.config.agent.sandbox.clone(),
        approval_policy: context.config.agent.approval_policy.clone(),
        startup_timeout: Duration::from_secs(context.config.agent.startup_timeout_seconds),
        read_timeout: Duration::from_secs(context.config.agent.read_timeout_seconds),
        turn_timeout: Duration::from_secs(context.config.agent.turn_timeout_seconds),
        max_turn_duration: Some(effective_turn_cap(&context.config)),
    };
    let mut client = match AppServerClient::start_with_cancel_and_activity(
        &options,
        &context.supervisor,
        Arc::clone(&context.cancel),
        Arc::clone(&context.activity),
    ) {
        Ok(client) => client,
        Err(error) => {
            return app_server_start_failure(error, context.cancel.load(Ordering::SeqCst));
        }
    };
    let turn_timeout = Duration::from_secs(context.config.agent.turn_timeout_seconds);
    let mut last_turn = None;
    let mut turn_error = None;
    let mut was_cancelled = false;
    let mut tracker_cleanup_failed = false;
    let mut refresh_failure = None;
    let mut continue_after_exit = false;
    let mut journal_completion = false;
    let mut update_completed_state = false;
    let mut cleanup_workspace = false;
    let max_turns = context.max_turns.max(1);
    for turn_number in 0..max_turns {
        if context.cancel.load(Ordering::SeqCst) {
            was_cancelled = true;
            turn_error = Some("agent turn cancelled".to_string());
            break;
        }
        let turn_prompt = if turn_number == 0 {
            continuation_task_prompt.as_deref().unwrap_or(&prompt)
        } else {
            CONTINUATION_PROMPT
        };
        *context
            .activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = context.clock.now();
        context.stall_detection_active.store(true, Ordering::SeqCst);
        let turn_result = client.run_turn(turn_prompt, turn_timeout);
        context
            .stall_detection_active
            .store(false, Ordering::SeqCst);
        let outcome = match turn_result {
            Ok(outcome) => outcome,
            Err(error) => {
                was_cancelled = matches!(error, AppServerError::Cancelled)
                    || context.cancel.load(Ordering::SeqCst);
                turn_error = Some(format!("agent turn failed: {error}"));
                break;
            }
        };
        last_turn = Some(outcome);
        let completed_thread_id = last_turn
            .as_ref()
            .map(|turn| turn.thread_id.clone())
            .unwrap_or_default();
        let completed_turn_id = last_turn
            .as_ref()
            .map(|turn| turn.turn_id.clone())
            .unwrap_or_default();

        let refreshed_issue = match context
            .tracker
            .get_issue_cancellable(&context.issue.id, &context.cancel)
        {
            Ok(issue) => issue,
            Err(TrackerError::Cancelled) => {
                let completion_state_configured = context
                    .config
                    .tracker
                    .completed_state
                    .as_deref()
                    .is_some_and(|target| !target.trim().is_empty());
                refresh_failure = Some((
                    completed_thread_id,
                    completed_turn_id,
                    turn_number + 1 < max_turns || (!context.once && !completion_state_configured),
                    completion_state_configured,
                    "tracker refresh was cancelled after the agent turn completed".to_string(),
                ));
                break;
            }
            Err(error) => {
                tracker_cleanup_failed = is_tracker_cleanup_error(&error);
                let message = format!("tracker refresh after agent turn failed: {error}");
                if tracker_cleanup_failed {
                    turn_error = Some(message);
                } else {
                    let completion_state_configured = context
                        .config
                        .tracker
                        .completed_state
                        .as_deref()
                        .is_some_and(|target| !target.trim().is_empty());
                    refresh_failure = Some((
                        completed_thread_id,
                        completed_turn_id,
                        turn_number + 1 < max_turns
                            || (!context.once && !completion_state_configured),
                        completion_state_configured,
                        message,
                    ));
                }
                break;
            }
        };
        let Some(refreshed_issue) = refreshed_issue else {
            cleanup_workspace = true;
            break;
        };
        if context.cancel.load(Ordering::SeqCst) {
            was_cancelled = true;
            turn_error = Some("agent turn cancelled during tracker refresh".to_string());
            break;
        }
        if issue_is_terminal(&context.config, &refreshed_issue) {
            cleanup_workspace = true;
            break;
        }
        if !issue_is_active(&context.config, &refreshed_issue)
            || !issue_is_routable(&context.config, &refreshed_issue)
        {
            break;
        }

        if turn_number + 1 == max_turns {
            if context.once {
                journal_completion = true;
                update_completed_state = context
                    .config
                    .tracker
                    .completed_state
                    .as_deref()
                    .is_some_and(|target| !target.trim().is_empty());
            } else if context
                .config
                .tracker
                .completed_state
                .as_deref()
                .is_some_and(|target| !target.trim().is_empty())
            {
                journal_completion = true;
                update_completed_state = true;
            } else {
                continue_after_exit = true;
            }
        }
    }
    let shutdown_result = client.shutdown();
    if let Some((thread_id, turn_id, continue_after_refresh, update_completed_state, error)) =
        refresh_failure
    {
        if let Err(cleanup) = shutdown_result {
            return WorkerOutcome::CleanupFailed {
                error: format!("{error}; agent cleanup failed: {cleanup}"),
            };
        }
        return WorkerOutcome::RefreshFailed {
            thread_id,
            turn_id,
            continue_after_refresh,
            update_completed_state,
            error,
        };
    }
    if let Some(error) = turn_error {
        if tracker_cleanup_failed {
            let error = match shutdown_result {
                Ok(()) => error,
                Err(cleanup) => format!("{error}; agent cleanup failed: {cleanup}"),
            };
            return WorkerOutcome::CleanupFailed { error };
        }
        return match shutdown_result {
            Err(cleanup) => WorkerOutcome::CleanupFailed {
                error: format!("{error}; agent cleanup failed: {cleanup}"),
            },
            Ok(()) if was_cancelled || context.cancel.load(Ordering::SeqCst) => {
                WorkerOutcome::Cancelled
            }
            Ok(()) => WorkerOutcome::Failed { error },
        };
    }
    if let Err(error) = shutdown_result {
        return WorkerOutcome::CleanupFailed {
            error: format!("agent cleanup failed after completed turn: {error}"),
        };
    }
    let Some(last_turn) = last_turn else {
        return WorkerOutcome::Failed {
            error: "agent session ended without a completed turn".to_string(),
        };
    };
    WorkerOutcome::Succeeded {
        thread_id: last_turn.thread_id,
        turn_id: last_turn.turn_id,
        continue_after_exit,
        journal_completion,
        update_completed_state,
        cleanup_workspace,
    }
}

const CONTINUATION_PROMPT: &str = "Continue working on the tracker issue in the current workspace. Review the current state, finish any remaining work, and update the tracker when the task is complete.";
const CONTINUATION_TASK_PROMPT: &str = "Continue work on this previously started task. Use the existing workspace state and preserve completed work. The previous Codex thread was not resumed, so the task context is included below.";

fn effective_turn_cap(config: &OrchestratorConfig) -> Duration {
    Duration::from_secs(
        config
            .agent
            .max_turn_duration_seconds
            .unwrap_or(config.scheduler.default_timeout_seconds),
    )
}

fn priority_rank(priority: Option<i64>) -> i64 {
    match priority {
        Some(value) if (1..=4).contains(&value) => value,
        _ => 5,
    }
}

fn retry_delay(initial_ms: u64, max_ms: u64, attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1);
    let multiplier = 1u64.checked_shl(exponent).unwrap_or(u64::MAX);
    let delay = initial_ms.saturating_mul(multiplier).min(max_ms);
    Duration::from_millis(delay.max(1))
}

/// Derives a deterministic, safe workspace key for an issue.
pub fn workspace_key(issue: &TrackerIssue) -> String {
    let mut sanitized = String::new();
    for ch in issue.identifier.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
        if sanitized.len() >= 48 {
            break;
        }
    }
    if sanitized.is_empty() || sanitized == "." || sanitized == ".." {
        sanitized = "issue".to_string();
    }
    let digest = Sha256::digest(issue.id.as_bytes());
    let mut hash = String::with_capacity(32);
    for byte in digest.iter().take(16) {
        use std::fmt::Write as _;
        let _ = write!(hash, "{byte:02x}");
    }
    let key = format!("{sanitized}-{hash}");
    if validate_workspace_key(&key).is_err() {
        format!("issue-{hash}")
    } else {
        key
    }
}

fn workspace_key_for_scope(scope: &str, issue: &TrackerIssue) -> String {
    let mut scoped_issue = issue.clone();
    scoped_issue.id = format!("{}:{scope}{}", scope.len(), issue.id);
    workspace_key(&scoped_issue)
}

/// Parses a configured hook command into argv without invoking a shell.
///
/// Supports single quotes, double quotes and backslash escapes outside single
/// quotes. Rejects unterminated quotes or empty commands.
pub fn parse_hook_command(command: &str) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut started = false;
    let mut quote: Option<char> = None;
    let mut chars = command.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(active) => {
                if ch == active {
                    quote = None;
                } else if ch == '\\' && active == '"' {
                    match chars.next() {
                        Some(escaped) => current.push(escaped),
                        None => return Err("trailing escape in double-quoted string".to_string()),
                    }
                } else {
                    current.push(ch);
                }
                started = true;
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    started = true;
                }
                '\\' => match chars.next() {
                    Some(escaped) => {
                        current.push(escaped);
                        started = true;
                    }
                    None => return Err("trailing escape".to_string()),
                },
                c if c.is_whitespace() => {
                    if started {
                        parts.push(std::mem::take(&mut current));
                        started = false;
                    }
                }
                c => {
                    current.push(c);
                    started = true;
                }
            },
        }
    }
    if quote.is_some() {
        return Err("unterminated quote".to_string());
    }
    if started {
        parts.push(current);
    }
    if parts.is_empty() {
        return Err("command is empty".to_string());
    }
    Ok(parts)
}

/// Renders the configured prompt template with issue and attempt fields.
///
/// Placeholders are replaced in a single pass over the template, so text
/// coming from issue fields cannot introduce or expand additional
/// placeholders.
pub fn render_prompt(template: &str, issue: &TrackerIssue, attempt: u32) -> String {
    let description = issue.description.as_deref().unwrap_or("");
    let url = issue.url.as_deref().unwrap_or("");
    let attempt_text = attempt.to_string();
    let replacements: [(&str, &str); 7] = [
        ("{{issue.identifier}}", &issue.identifier),
        ("{{issue.title}}", &issue.title),
        ("{{issue.description}}", description),
        ("{{issue.state}}", &issue.state),
        ("{{issue.id}}", &issue.id),
        ("{{issue.url}}", url),
        ("{{attempt}}", &attempt_text),
    ];
    let mut rendered = String::with_capacity(template.len());
    let mut rest = template;
    while !rest.is_empty() {
        let next = replacements
            .iter()
            .filter_map(|(placeholder, value)| {
                rest.find(placeholder)
                    .map(|index| (index, *placeholder, *value))
            })
            .min_by(|left, right| {
                left.0
                    .cmp(&right.0)
                    .then_with(|| right.1.len().cmp(&left.1.len()))
            });
        match next {
            Some((index, placeholder, value)) => {
                rendered.push_str(&rest[..index]);
                rendered.push_str(value);
                rest = &rest[index + placeholder.len()..];
            }
            None => {
                rendered.push_str(rest);
                break;
            }
        }
    }
    rendered
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AgentConfig, SchedulerConfig, TrackerConfig, WorkspaceConfig};
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    struct ManualClock(Mutex<Instant>);

    impl ManualClock {
        fn new() -> Self {
            Self(Mutex::new(Instant::now()))
        }

        fn now(&self) -> Instant {
            *self.0.lock().expect("manual clock lock")
        }

        fn advance(&self, duration: Duration) {
            let mut now = self.0.lock().expect("manual clock lock");
            *now = now.checked_add(duration).expect("manual clock advance");
        }
    }

    impl RuntimeClock for ManualClock {
        fn now(&self) -> Instant {
            Self::now(self)
        }
    }

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        let mut permissions = fs::metadata(&path).expect("metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod");
        path
    }

    fn success_script(marker: &str) -> String {
        format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' "$line" >> "{marker}.prompts"
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      printf '%s\n' 'done' > "{marker}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"completed"}}}}}}'
      ;;
  esac
done
"#
        )
    }

    fn base_config(dir: &Path, tracker_path: &Path, agent_script: &Path) -> OrchestratorConfig {
        let ws_root = dir.join("workspaces");
        fs::create_dir_all(&ws_root).expect("workspace root");
        OrchestratorConfig {
            scheduler: SchedulerConfig {
                max_concurrent_tasks: 2,
                poll_interval_ms: 25,
                max_retries: 2,
                initial_backoff_ms: 10,
                max_backoff_ms: 40,
                ..SchedulerConfig::default()
            },
            workspace: WorkspaceConfig {
                root: ws_root,
                ..WorkspaceConfig::default()
            },
            tracker: TrackerConfig {
                enabled: true,
                provider: "local".to_string(),
                path: Some(tracker_path.display().to_string()),
                active_states: vec!["todo".to_string(), "in progress".to_string()],
                terminal_states: vec!["done".to_string(), "closed".to_string()],
                completed_state: Some("done".to_string()),
                ..TrackerConfig::default()
            },
            agent: AgentConfig {
                command: "/bin/sh".to_string(),
                args: vec![agent_script.display().to_string()],
                startup_timeout_seconds: 5,
                turn_timeout_seconds: 5,
                max_turns: 1,
                ..AgentConfig::default()
            },
            ..OrchestratorConfig::default()
        }
    }

    fn test_runtime(config: OrchestratorConfig) -> Result<OrchestratorRuntime, RuntimeError> {
        let state_root = config
            .tracker
            .path
            .as_deref()
            .and_then(|path| Path::new(path).parent())
            .expect("test tracker path has a parent")
            .join("runtime-state");
        OrchestratorRuntime::from_config_with_state_root(config, Some(&state_root))
    }

    fn write_issues(path: &Path, issues: &serde_json::Value) {
        fs::write(path, serde_json::to_string_pretty(issues).expect("json")).expect("write issues");
    }

    #[test]
    fn run_once_dispatches_agent_updates_tracker_and_cleans_terminal_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let marker = dir.path().join("turn-started");
        let after_marker = dir.path().join("hook-ran");
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&marker.display().to_string()),
        );
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "101",
                    "identifier": "APP-1",
                    "title": "First issue",
                    "description": "Do the thing",
                    "state": "todo",
                    "labels": ["ready"],
                    "dispatchable": true
                },
                {
                    "id": "102",
                    "identifier": "APP-2",
                    "title": "Not ready",
                    "state": "todo",
                    "labels": [],
                    "dispatchable": false
                }
            ]),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.required_labels = vec!["ready".to_string()];
        config.workspace.after_create =
            Some(format!("sh -c 'printf hook > {}'", after_marker.display()));
        let mut runtime = test_runtime(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.cycles, 1, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert!(marker.exists(), "agent turn request was not received");
        assert!(after_marker.exists(), "after_create hook did not run");
        let issues: Vec<serde_json::Value> =
            serde_json::from_str(&fs::read_to_string(&tracker_path).expect("issues"))
                .expect("json");
        assert_eq!(issues[0]["state"], "done");
        assert_eq!(issues[1]["state"], "todo");
        let ws_root = dir.path().join("workspaces");
        let remaining = fs::read_dir(&ws_root).expect("read root").count();
        assert_eq!(remaining, 0, "terminal workspace should be removed");
        // A second run reconciles the already-terminal issue without work.
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("second run");
        assert_eq!(report.completed, 0);
        assert_eq!(report.cycles, 1);

        let blocked_mirror = dir.path().join("blocked-legacy-mirror.json");
        fs::create_dir(&blocked_mirror).expect("create blocked mirror path");
        runtime.state_store.legacy_journals.push(LegacyJournal {
            identity: runtime.state_store.identity.clone(),
            path: blocked_mirror,
        });
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "101",
                "identifier": "APP-1",
                "title": "First issue",
                "description": "Do the thing",
                "state": "todo",
                "labels": ["ready"],
                "dispatchable": true
            }]),
        );
        fs::remove_file(&marker).expect("remove first run marker");
        let error = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect_err("reused runtime must fail closed when the barrier cannot sync");
        assert!(
            matches!(error, RuntimeError::RuntimeState { .. }),
            "{error}"
        );
        assert!(
            runtime
                .state_store
                .rollback_barrier_active
                .load(Ordering::SeqCst)
        );
        assert!(
            !marker.exists(),
            "the later invocation must not dispatch before barrier synchronization"
        );
    }

    #[test]
    fn issue_deleted_during_turn_cleans_workspace() {
        struct DeletedIssueStore {
            issue: TrackerIssue,
        }
        impl IssueStore for DeletedIssueStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(None)
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                panic!("a deleted issue must not receive a state update")
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let marker = dir.path().join("turn-started");
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id":"190", "identifier":"APP-190", "title":"Deleted in flight", "state":"todo"
            }]),
        );
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&marker.display().to_string()),
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(DeletedIssueStore {
            issue: TrackerIssue::new("190", "APP-190", "Deleted in flight", "todo"),
        });

        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run deleted issue");

        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert!(marker.exists(), "agent did not complete its turn");
        let workspaces = dir.path().join("workspaces");
        assert_eq!(
            fs::read_dir(workspaces).expect("workspace root").count(),
            0,
            "workspace for a deleted issue must be removed"
        );
    }

    #[test]
    fn reconciliation_cancellation_after_issue_disappears_cleans_workspace() {
        struct RemovedWhileRefreshingStore {
            issue: TrackerIssue,
            list_calls: std::sync::atomic::AtomicUsize,
            removed_marker: PathBuf,
            refresh_marker: PathBuf,
            cancel_marker: PathBuf,
        }
        impl IssueStore for RemovedWhileRefreshingStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                match self.list_calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Ok(vec![self.issue.clone()]),
                    1 => {
                        let deadline = Instant::now() + Duration::from_secs(5);
                        while !self.refresh_marker.exists() && Instant::now() < deadline {
                            thread::sleep(Duration::from_millis(5));
                        }
                        let mut issue = self.issue.clone();
                        issue.dispatchable = false;
                        Ok(vec![issue])
                    }
                    _ => {
                        fs::write(&self.removed_marker, b"removed").expect("write removal marker");
                        Ok(Vec::new())
                    }
                }
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(None)
            }
            fn get_issue_cancellable(
                &self,
                _id: &str,
                cancel: &AtomicBool,
            ) -> Result<Option<TrackerIssue>, TrackerError> {
                fs::write(&self.refresh_marker, b"started").expect("write refresh marker");
                while !cancel.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(5));
                }
                fs::write(&self.cancel_marker, b"cancelled").expect("write cancel marker");
                thread::sleep(Duration::from_millis(100));
                Err(TrackerError::Cancelled)
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                panic!("a removed issue must not receive a state update")
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let turn_marker = dir.path().join("turn-started");
        let removed_marker = dir.path().join("issue-removed");
        let refresh_marker = dir.path().join("refresh-started");
        let cancel_marker = dir.path().join("refresh-cancelled");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&turn_marker.display().to_string()),
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(RemovedWhileRefreshingStore {
            issue: TrackerIssue::new("191", "APP-191", "Removed during refresh", "todo"),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
            removed_marker: removed_marker.clone(),
            refresh_marker: refresh_marker.clone(),
            cancel_marker: cancel_marker.clone(),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let runner_shutdown = Arc::clone(&shutdown);
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(runner_shutdown),
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while (!refresh_marker.exists() || !cancel_marker.exists() || !removed_marker.exists())
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(turn_marker.exists(), "agent did not complete its turn");
        assert!(
            removed_marker.exists(),
            "poll did not observe issue deletion"
        );
        assert!(
            cancel_marker.exists(),
            "worker did not observe reconciliation"
        );
        shutdown.store(true, Ordering::SeqCst);
        let report = runner.join().expect("runtime thread").expect("run");
        assert_eq!(report.cancelled, 1, "{}", report.summary());
        assert_eq!(
            fs::read_dir(dir.path().join("workspaces"))
                .expect("workspace root")
                .count(),
            0,
            "workspace for an issue removed during refresh must be removed"
        );
    }

    #[test]
    fn issue_removed_cleanup_hook_runs_once_when_refresh_finishes_with_none() {
        struct RemovedReturningNoneStore {
            issue: TrackerIssue,
            list_calls: std::sync::atomic::AtomicUsize,
            refresh_marker: PathBuf,
            cancel_marker: PathBuf,
        }
        impl IssueStore for RemovedReturningNoneStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                if self.list_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Ok(vec![self.issue.clone()])
                } else {
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while !self.refresh_marker.exists() && Instant::now() < deadline {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Ok(Vec::new())
                }
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(None)
            }
            fn get_issue_cancellable(
                &self,
                _id: &str,
                cancel: &AtomicBool,
            ) -> Result<Option<TrackerIssue>, TrackerError> {
                fs::write(&self.refresh_marker, b"started").expect("write refresh marker");
                while !cancel.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(5));
                }
                fs::write(&self.cancel_marker, b"cancelled").expect("write cancel marker");
                Ok(None)
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                panic!("a removed issue must not receive a state update")
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let turn_marker = dir.path().join("turn-started");
        let refresh_marker = dir.path().join("refresh-started");
        let cancel_marker = dir.path().join("refresh-cancelled");
        let hook_marker = dir.path().join("before-remove-count");
        let hook = write_script(
            dir.path(),
            "before-remove.sh",
            &format!(
                "#!/bin/sh\nprintf x >> '{}'\nexit 1\n",
                hook_marker.display()
            ),
        );
        write_issues(&tracker_path, &serde_json::json!([]));
        let app_server = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&turn_marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &app_server);
        config.workspace.before_remove = Some(hook.display().to_string());
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(RemovedReturningNoneStore {
            issue: TrackerIssue::new("193", "APP-193", "Removal hook count", "todo"),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
            refresh_marker: refresh_marker.clone(),
            cancel_marker: cancel_marker.clone(),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let runner_shutdown = Arc::clone(&shutdown);
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(runner_shutdown),
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !cancel_marker.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(turn_marker.exists(), "agent did not complete its turn");
        assert!(
            cancel_marker.exists(),
            "worker did not observe reconciliation"
        );
        shutdown.store(true, Ordering::SeqCst);
        let error = runner
            .join()
            .expect("runtime thread")
            .expect_err("failed workspace cleanup must fail the run");
        assert!(
            matches!(error, RuntimeError::WorkerCleanupFailed { ref source } if source.contains("before_remove hook failed")),
            "{error}"
        );
        assert_eq!(
            fs::read_to_string(&hook_marker)
                .expect("read hook call count")
                .len(),
            1,
            "failed before_remove hook must not run twice"
        );
        assert_eq!(
            fs::read_dir(dir.path().join("workspaces"))
                .expect("workspace root")
                .count(),
            1,
            "workspace remains after its before_remove hook fails"
        );
    }

    #[test]
    fn continuous_mode_schedules_continuation_for_active_issue_without_completion_state() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&marker.display().to_string()),
        );
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "150",
                    "identifier": "APP-50",
                    "title": "No completion state",
                    "state": "todo"
                }
            ]),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.poll_interval_ms = 500;
        config.tracker.completed_state = None;
        let mut runtime = test_runtime(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                max_cycles: Some(2),
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(report.cycles, 2, "{}", report.summary());
        assert!(marker.exists());
    }

    #[test]
    fn continuation_retry_rechecks_tracker_and_dispatches_a_fresh_worker() {
        struct ContinuationStore {
            refreshes: Arc<std::sync::atomic::AtomicUsize>,
            issue: TrackerIssue,
        }
        impl IssueStore for ContinuationStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                let mut issue = self.issue.clone();
                if self.refreshes.load(Ordering::SeqCst) >= 3 {
                    issue.state = "done".to_string();
                }
                Ok(vec![issue])
            }

            fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                if id != self.issue.id {
                    return Ok(None);
                }
                let count = self.refreshes.fetch_add(1, Ordering::SeqCst) + 1;
                let mut issue = self.issue.clone();
                if count >= 3 {
                    issue.state = "done".to_string();
                }
                Ok(Some(issue))
            }

            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "continuation-worker.sh",
            &success_script(&marker.display().to_string()),
        );
        let tracker_path = dir.path().join("unused.json");
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.poll_interval_ms = 1_500;
        config.agent.max_turns = 1;
        config.tracker.completed_state = None;
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let workspace =
            WorkspaceManager::new(&config.workspace.root, &supervisor).expect("workspace manager");
        let state_root = dir.path().join("runtime-state");
        let state_store = RuntimeStateStore::open(&config, workspace.root(), Some(&state_root))
            .expect("state store");
        let journal = state_store.load().expect("journal");
        let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let shutdown = Arc::new(AtomicBool::new(false));
        let prompt_path = PathBuf::from(format!("{}.prompts", marker.display()));
        let watcher_shutdown = Arc::clone(&shutdown);
        let prompt_watcher = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if fs::read_to_string(&prompt_path)
                    .is_ok_and(|prompts| prompts.lines().count() >= 2)
                {
                    watcher_shutdown.store(true, Ordering::SeqCst);
                    return true;
                }
                thread::sleep(Duration::from_millis(5));
            }
            watcher_shutdown.store(true, Ordering::SeqCst);
            false
        });
        let issue = TrackerIssue::new("170", "APP-70", "Continue active issue", "todo");
        let mut runtime = OrchestratorRuntime {
            config,
            supervisor,
            workspace,
            tracker: Arc::new(ContinuationStore {
                refreshes: Arc::clone(&refreshes),
                issue,
            }),
            clock: Arc::new(SystemRuntimeClock),
            state_store,
            journal,
        };

        let report = runtime
            .run(RuntimeOptions {
                shutdown: Some(shutdown),
                ..RuntimeOptions::default()
            })
            .expect("runtime completes continuation and reconciliation");
        assert!(prompt_watcher.join().expect("prompt watcher"));

        assert_eq!(report.dispatched, 2, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(
            report.completed + report.cancelled,
            2,
            "{}",
            report.summary()
        );
        assert!(refreshes.load(Ordering::SeqCst) >= 2);
        let prompt_log = format!("{}.prompts", marker.display());
        let prompts = fs::read_to_string(prompt_log).expect("read turn prompts");
        let prompts: Vec<&str> = prompts.lines().collect();
        assert_eq!(prompts.len(), 2, "expected one prompt per worker");
        let continuation_request: serde_json::Value =
            serde_json::from_str(prompts[1]).expect("parse continuation request");
        let continuation_prompt = continuation_request
            .pointer("/params/input/0/text")
            .and_then(serde_json::Value::as_str)
            .expect("continuation prompt text");
        assert!(continuation_prompt.contains("Continue work on this previously started task"));
        assert!(continuation_prompt.contains("APP-70"));
        assert!(continuation_prompt.contains("Continue active issue"));
    }

    #[test]
    fn exhausted_continuation_is_not_requeued_by_reconciliation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "171",
                "identifier": "APP-71",
                "title": "Exhausted continuation",
                "state": "todo"
            }]),
        );
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.journal.entries.insert(
            "171".to_string(),
            CompletionEntry {
                identifier: "APP-71".to_string(),
                workspace_key: "APP-71-171".to_string(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: false,
                continue_after_refresh: false,
                continuation_pending: true,
            },
        );
        let (tx, _rx) = mpsc::channel();
        let mut state = RunState::new(&runtime.config);
        state.exhausted.insert("171".to_string());

        runtime
            .poll_cycle(&tx, &mut state)
            .expect("reconciliation cycle");

        assert!(state.retries.is_empty());
        assert!(state.running.is_empty());
        assert_eq!(state.report.dispatched, 0);
    }

    #[test]
    fn reconciliation_defers_continuation_workspace_cleanup_while_worker_runs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let cleanup_marker = dir.path().join("cleanup-ran");
        let hook = write_script(
            dir.path(),
            "before-remove.sh",
            &format!("#!/bin/sh\ntouch '{}'\n", cleanup_marker.display()),
        );
        let agent = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut config = base_config(dir.path(), &tracker_path, &agent);
        config.workspace.before_remove = Some(hook.display().to_string());
        let mut runtime = test_runtime(config).expect("runtime");
        let issue_id = "172".to_string();
        let workspace_key = "APP-72-172".to_string();
        let workspace_path = runtime
            .workspace
            .create_named(&workspace_key)
            .expect("continuation workspace");
        runtime.journal.entries.insert(
            issue_id.clone(),
            CompletionEntry {
                identifier: "APP-72".to_string(),
                workspace_key: workspace_key.clone(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: false,
                continue_after_refresh: false,
                continuation_pending: true,
            },
        );

        let mut state = RunState::new(&runtime.config);
        let task_id = TaskId::new(1);
        state
            .scheduler
            .enqueue(task_id)
            .expect("enqueue running task");
        let (slot_id, claimed_task) = state.scheduler.claim_next().expect("claim task");
        assert_eq!(claimed_task, task_id);
        let cancel = Arc::new(AtomicBool::new(false));
        state.running.insert(
            issue_id.clone(),
            RunningTask {
                slot_id,
                task_id,
                cancel: Arc::clone(&cancel),
                cancel_reason: CancelReason::None,
                identifier: "APP-72".to_string(),
                workspace_key,
                activity: Arc::new(Mutex::new(Instant::now())),
                stall_detection_active: Arc::new(AtomicBool::new(true)),
                handle: None,
            },
        );

        let (tx, _rx) = mpsc::channel();
        runtime
            .poll_cycle(&tx, &mut state)
            .expect("reconcile removed issue");

        assert!(cancel.load(Ordering::SeqCst));
        assert_eq!(
            state.running[&issue_id].cancel_reason,
            CancelReason::IssueRemoved
        );
        assert!(workspace_path.exists());
        assert!(!cleanup_marker.exists());
        assert!(runtime.journal.entries.contains_key(&issue_id));
    }

    #[test]
    fn worker_runs_multiple_turns_on_one_thread_until_tracker_changes() {
        struct TurnRefreshStore {
            refreshes: Arc<std::sync::atomic::AtomicUsize>,
            issue: TrackerIssue,
        }
        impl IssueStore for TurnRefreshStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                let mut issue = self.issue.clone();
                if self.refreshes.load(Ordering::SeqCst) >= 2 {
                    issue.state = "done".to_string();
                }
                Ok(vec![issue])
            }

            fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                if id != self.issue.id {
                    return Ok(None);
                }
                let count = self.refreshes.fetch_add(1, Ordering::SeqCst) + 1;
                let mut issue = self.issue.clone();
                if count >= 2 {
                    issue.state = "done".to_string();
                }
                Ok(Some(issue))
            }

            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let turn_requests = dir.path().join("turn-requests.jsonl");
        let script = write_script(
            dir.path(),
            "same-thread-worker.sh",
            &format!(
                r#"#!/bin/sh
turn=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      turn=$((turn + 1))
      printf '%s\n' "$line" >> "{}"
      id=$((turn + 2))
      printf '{{"jsonrpc":"2.0","id":%s,"result":{{"turn":{{"id":"turn-%s"}}}}}}\n' "$id" "$turn"
      printf '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-%s","status":"completed"}}}}}}\n' "$turn"
      ;;
  esac
done
"#,
                turn_requests.display()
            ),
        );
        let tracker_path = dir.path().join("unused.json");
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.poll_interval_ms = 500;
        config.agent.max_turns = 2;
        config.tracker.completed_state = None;
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let workspace =
            WorkspaceManager::new(&config.workspace.root, &supervisor).expect("workspace manager");
        let state_root = dir.path().join("runtime-state");
        let state_store = RuntimeStateStore::open(&config, workspace.root(), Some(&state_root))
            .expect("state store");
        let journal = state_store.load().expect("journal");
        let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let issue = TrackerIssue::new("171", "APP-71", "Continue same thread", "todo");
        let mut runtime = OrchestratorRuntime {
            config,
            supervisor,
            workspace,
            tracker: Arc::new(TurnRefreshStore {
                refreshes: Arc::clone(&refreshes),
                issue,
            }),
            clock: Arc::new(SystemRuntimeClock),
            state_store,
            journal,
        };

        let report = runtime
            .run(RuntimeOptions {
                max_cycles: Some(2),
                ..RuntimeOptions::default()
            })
            .expect("runtime completes same-thread turns and reconciliation");

        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 0, "{}", report.summary());
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
        let requests = fs::read_to_string(turn_requests).expect("read turn requests");
        assert_eq!(requests.lines().count(), 2);
        assert!(requests.lines().all(|line| line.contains("thr-1")));
    }

    #[test]
    fn issue_with_blockers_is_not_dispatched_even_if_adapter_marks_it_dispatchable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&marker.display().to_string()),
        );
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "151",
                "identifier": "APP-51",
                "title": "Blocked task",
                "state": "todo",
                "blocked_by": ["150"]
            }]),
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.dispatched, 0, "{}", report.summary());
        assert_eq!(report.completed, 0, "{}", report.summary());
        assert!(!marker.exists());
    }

    #[test]
    fn newly_blocked_running_issue_is_cancelled_during_reconciliation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "152",
                "identifier": "APP-52",
                "title": "Became blocked while running",
                "state": "todo",
                "blocked_by": ["151"]
            }]),
        );
        let config = base_config(dir.path(), &tracker_path, Path::new("unused"));
        let mut runtime = test_runtime(config.clone()).expect("runtime");
        let mut state = RunState::new(&config);
        let cancel = Arc::new(AtomicBool::new(false));
        state.running.insert(
            "152".to_string(),
            RunningTask {
                slot_id: 0,
                task_id: TaskId::new(1),
                cancel: Arc::clone(&cancel),
                cancel_reason: CancelReason::None,
                identifier: "APP-52".to_string(),
                workspace_key: "APP-52".to_string(),
                activity: Arc::new(Mutex::new(Instant::now())),
                stall_detection_active: Arc::new(AtomicBool::new(false)),
                handle: None,
            },
        );
        let (tx, _rx) = mpsc::channel();

        runtime
            .poll_cycle(&tx, &mut state)
            .expect("reconcile changed issue eligibility");

        assert!(
            cancel.load(Ordering::SeqCst),
            "a running issue with a newly discovered open blocker must stop"
        );
        assert_eq!(
            state.running["152"].cancel_reason,
            CancelReason::Reconciliation
        );
    }

    #[test]
    fn failing_attempt_retries_then_succeeds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let counter = dir.path().join("counter");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "201",
                    "identifier": "APP-3",
                    "title": "Retry issue",
                    "state": "todo"
                }
            ]),
        );
        let script_body = format!(
            r#"#!/bin/sh
count_file="{}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      count=0
      if [ -f "$count_file" ]; then count=$(cat "$count_file"); fi
      count=$((count + 1))
      printf '%s' "$count" > "$count_file"
      if [ "$count" -eq 1 ]; then
        printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"failed","error":{{"message":"first attempt fails"}}}}}}}}'
      else
        printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"completed"}}}}}}'
      fi
      ;;
  esac
done
"#,
            counter.display()
        );
        let script = write_script(dir.path(), "flaky.sh", &script_body);
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.failed_attempts, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(fs::read_to_string(&counter).expect("counter"), "2");
    }

    #[test]
    fn max_cycles_cancels_slow_worker_and_drains() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "301",
                    "identifier": "APP-4",
                    "title": "Slow issue",
                    "state": "todo"
                }
            ]),
        );
        let script = write_script(
            dir.path(),
            "slow.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      sleep 30
      ;;
  esac
done
"#,
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        let started = Instant::now();
        let report = runtime
            .run(RuntimeOptions {
                max_cycles: Some(1),
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "cancellation took too long: {:?}",
            started.elapsed()
        );
        assert_eq!(report.completed, 0, "{}", report.summary());
        assert_eq!(report.cancelled, 1, "{}", report.summary());
    }

    #[test]
    fn external_shutdown_cancels_active_worker_and_drains() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let started_marker = dir.path().join("turn-started");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "401",
                    "identifier": "APP-5",
                    "title": "Slow issue",
                    "state": "todo"
                }
            ]),
        );
        // Keep the mock server blocked on the protocol pipe without spawning
        // a nested sleep child; cancellation still exercises process-group
        // termination, while descendant cleanup is covered by other tests.
        let script = write_script(
            dir.path(),
            "slow.sh",
            &format!(
                r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      printf '%s\n' started > "{}"
      ;;
  esac
done
"#,
                started_marker.display()
            ),
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_thread = Arc::clone(&shutdown);
        let started = Instant::now();
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(shutdown_thread),
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !started_marker.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(started_marker.exists(), "worker did not start in time");
        shutdown.store(true, Ordering::SeqCst);
        let report = runner.join().expect("runtime thread").expect("run");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "shutdown drain took too long: {:?}",
            started.elapsed()
        );
        assert_eq!(report.cancelled, 1, "{}", report.summary());
    }

    #[test]
    fn shutdown_cancels_blocked_github_refresh_and_reaps_cli_process() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let app_server_marker = dir.path().join("turn-started");
        let refresh_marker = dir.path().join("refresh-started");
        let refresh_pid = dir.path().join("refresh-pid");
        write_issues(&tracker_path, &serde_json::json!([]));
        let app_server = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&app_server_marker.display().to_string()),
        );
        let gh = write_script(
            dir.path(),
            "gh.sh",
            &format!(
                r#"#!/bin/sh
query=
for arg in "$@"; do
  case "$arg" in
    query=*) query=${{arg#query=}} ;;
  esac
done
case "$query" in
  *'issues(first: 100'*)
    printf '%s\n' '{{"number":42,"title":"Cancelable refresh","body":"","state":"OPEN","created_at":"2026-01-01T00:00:00Z","url":"https://github.com/acme/project/issues/42","labels":[],"labelsHasNextPage":false,"blockedBy":[],"blockedByHasNextPage":false}}'
    ;;
  *'issue(number: $number)'*)
    printf '%s\n' "$$" > "{}"
    printf '%s\n' started > "{}"
    exec sleep 30
    ;;
esac
"#,
                refresh_pid.display(),
                refresh_marker.display()
            ),
        );
        let mut config = base_config(dir.path(), &tracker_path, &app_server);
        config.tracker.provider = "github-cli".to_string();
        config.tracker.repo = Some("acme/project".to_string());
        config.tracker.active_states = vec!["open".to_string()];
        config.tracker.completed_state = None;
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(
            crate::tracker::GitHubCliIssueStore::new("acme/project")
                .with_gh_executable(gh.display().to_string())
                .with_command_timeout(Duration::from_secs(30))
                .with_supervisor(runtime.supervisor.clone()),
        );
        let shutdown = Arc::new(AtomicBool::new(false));
        let runner_shutdown = Arc::clone(&shutdown);
        let started = Instant::now();
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(runner_shutdown),
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !refresh_marker.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(
            refresh_marker.exists(),
            "post-turn GitHub issue refresh did not start"
        );
        shutdown.store(true, Ordering::SeqCst);
        let report = runner.join().expect("runtime thread").expect("run");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "shutdown waited for the GitHub command timeout: {:?}",
            started.elapsed()
        );
        assert_eq!(report.pending_after_drain, 0, "{}", report.summary());
        assert_eq!(report.cancelled, 1, "{}", report.summary());
        let pid: u32 = fs::read_to_string(refresh_pid)
            .expect("read GitHub CLI process ID")
            .trim()
            .parse()
            .expect("parse GitHub CLI process ID");
        let alive = std::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("check GitHub CLI process");
        assert!(!alive.success(), "GitHub CLI process was not reaped");
    }

    #[test]
    fn github_refresh_cleanup_failure_is_reported_during_shutdown() {
        struct CleanupFailureStore {
            issue: TrackerIssue,
            refresh_marker: PathBuf,
        }
        impl IssueStore for CleanupFailureStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(Some(self.issue.clone()))
            }
            fn get_issue_cancellable(
                &self,
                _id: &str,
                cancel: &AtomicBool,
            ) -> Result<Option<TrackerIssue>, TrackerError> {
                fs::write(&self.refresh_marker, b"started").expect("write refresh marker");
                while !cancel.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(TrackerError::IoError {
                    operation: "clean up gh process group".to_string(),
                    source: "injected cleanup failure".to_string(),
                })
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                panic!("issue state update is not expected")
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let refresh_marker = dir.path().join("refresh-started");
        let turn_marker = dir.path().join("turn-started");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&turn_marker.display().to_string()),
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(CleanupFailureStore {
            issue: TrackerIssue::new("192", "APP-192", "Cleanup failure", "todo"),
            refresh_marker: refresh_marker.clone(),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let runner_shutdown = Arc::clone(&shutdown);
        let started = Instant::now();
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(runner_shutdown),
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !refresh_marker.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(refresh_marker.exists(), "post-turn refresh did not start");
        shutdown.store(true, Ordering::SeqCst);
        let error = runner
            .join()
            .expect("runtime thread")
            .expect_err("cleanup failure must fail the run");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "shutdown exceeded its expected cleanup bound: {:?}",
            started.elapsed()
        );
        assert!(
            matches!(error, RuntimeError::WorkerCleanupFailed { ref source } if source.contains("injected cleanup failure")),
            "{error}"
        );
    }

    #[test]
    fn github_refresh_cleanup_failure_survives_cancellation_during_app_shutdown() {
        struct CleanupFailureStore {
            issue: TrackerIssue,
        }
        impl IssueStore for CleanupFailureStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(Some(self.issue.clone()))
            }
            fn get_issue_cancellable(
                &self,
                _id: &str,
                _cancel: &AtomicBool,
            ) -> Result<Option<TrackerIssue>, TrackerError> {
                Err(TrackerError::IoError {
                    operation: "clean up gh process group".to_string(),
                    source: "injected cleanup failure before cancellation".to_string(),
                })
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                panic!("issue state update is not expected")
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let turn_marker = dir.path().join("turn-started");
        let shutdown_marker = dir.path().join("app-shutdown-started");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script_body = format!(
            "{}touch \"{}\"\nsleep 0.3\n",
            success_script(&turn_marker.display().to_string()),
            shutdown_marker.display()
        );
        let script = write_script(dir.path(), "codex.sh", &script_body);
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(CleanupFailureStore {
            issue: TrackerIssue::new("193", "APP-193", "Cleanup timing", "todo"),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let runner_shutdown = Arc::clone(&shutdown);
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(runner_shutdown),
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !shutdown_marker.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            shutdown_marker.exists(),
            "App Server shutdown did not start"
        );
        shutdown.store(true, Ordering::SeqCst);
        let error = runner
            .join()
            .expect("runtime thread")
            .expect_err("GitHub cleanup failure must remain fatal");
        assert!(
            matches!(error, RuntimeError::WorkerCleanupFailed { ref source } if source.contains("injected cleanup failure before cancellation")),
            "{error}"
        );
    }

    #[test]
    fn stalled_worker_is_cancelled_and_fails() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "501",
                    "identifier": "APP-6",
                    "title": "Stalling issue",
                    "state": "todo"
                }
            ]),
        );
        let script = write_script(
            dir.path(),
            "stall.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      sleep 30
      ;;
  esac
done
"#,
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 0;
        config.scheduler.stall_timeout_seconds = 1;
        let mut runtime = test_runtime(config).expect("runtime");
        let started = Instant::now();
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "stall cancellation took too long: {:?}",
            started.elapsed()
        );
        assert_eq!(report.stalls_detected, 1, "{}", report.summary());
        assert_eq!(report.failed_attempts, 1, "{}", report.summary());
        assert_eq!(report.terminal_failures, 1, "{}", report.summary());
    }

    #[test]
    fn successful_turn_is_not_marked_stalled_during_tracker_refresh() {
        struct SlowRefreshStore {
            issue: TrackerIssue,
        }
        impl IssueStore for SlowRefreshStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                thread::sleep(Duration::from_millis(1200));
                Ok(Some(self.issue.clone()))
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.stall_timeout_seconds = 1;
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(SlowRefreshStore {
            issue: TrackerIssue::new("503", "APP-503", "Slow refresh", "todo"),
        });

        let report = runtime
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("run");

        assert_eq!(report.stalls_detected, 0, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
    }

    #[test]
    fn active_turn_progress_resets_stall_timeout() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "502",
                "identifier": "APP-7",
                "title": "Long but active issue",
                "state": "todo"
            }]),
        );
        let script = write_script(
            dir.path(),
            "active-progress.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      i=0
      while [ "$i" -lt 5 ]; do
        sleep 0.3
        printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"thr-1","turnId":"turn-1","delta":"step"}}'
        i=$((i + 1))
      done
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 0;
        config.scheduler.stall_timeout_seconds = 1;
        let mut runtime = test_runtime(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.stalls_detected, 0, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
    }

    #[test]
    fn max_concurrent_tasks_is_enforced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let lock_dir = dir.path().join("busy");
        let overlap_marker = dir.path().join("overlap");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {"id": "601", "identifier": "APP-7", "title": "One", "state": "todo"},
                {"id": "602", "identifier": "APP-8", "title": "Two", "state": "todo"}
            ]),
        );
        let script = write_script(
            dir.path(),
            "exclusive.sh",
            &format!(
                r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      if ! mkdir "{}" 2>/dev/null; then
        touch "{}"
      fi
      sleep 0.02
      rmdir "{}" 2>/dev/null || true
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"completed"}}}}}}'
      ;;
  esac
done
"#,
                lock_dir.display(),
                overlap_marker.display(),
                lock_dir.display()
            ),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_concurrent_tasks = 1;
        config.scheduler.poll_interval_ms = 10;
        let mut runtime = test_runtime(config).expect("runtime");
        let shutdown = Arc::new(AtomicBool::new(false));
        let run_shutdown = Arc::clone(&shutdown);
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(run_shutdown),
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            let issues: Vec<serde_json::Value> =
                serde_json::from_str(&fs::read_to_string(&tracker_path).expect("issues"))
                    .expect("json");
            if issues.iter().all(|issue| issue["state"] == "done") {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        shutdown.store(true, Ordering::SeqCst);
        let report = runner.join().expect("runtime thread").expect("run");
        assert_eq!(report.completed, 2, "{}", report.summary());
        assert_eq!(report.pending_after_drain, 0, "{}", report.summary());
        assert!(
            !overlap_marker.exists(),
            "concurrent tasks overlapped despite max_concurrent_tasks=1"
        );
    }

    #[test]
    fn hook_command_parser_supports_quotes_and_rejects_malformed() {
        let parts = parse_hook_command("sh -c 'printf hello'").expect("parse");
        assert_eq!(parts, vec!["sh", "-c", "printf hello"]);
        assert!(parse_hook_command("sh 'unterminated").is_err());
        assert!(parse_hook_command("   ").is_err());
    }

    #[test]
    fn prompt_rendering_replaces_issue_fields() {
        let mut issue = TrackerIssue::new("9", "APP-9", "Title", "todo");
        issue.description = Some("Body".to_string());
        let rendered = render_prompt(
            "{{issue.identifier}} {{issue.title}} {{issue.state}} {{attempt}}: {{issue.description}}",
            &issue,
            2,
        );
        assert_eq!(rendered, "APP-9 Title todo 2: Body");
    }

    #[test]
    fn prompt_rendering_does_not_expand_placeholders_from_issue_fields() {
        let issue = TrackerIssue::new("9", "APP-9", "{{issue.description}}", "todo");
        let rendered = render_prompt(
            "title={{issue.title}} desc={{issue.description}} attempt={{attempt}}",
            &issue,
            u32::MAX,
        );
        assert_eq!(
            rendered,
            "title={{issue.description}} desc= attempt=4294967295"
        );
    }

    #[test]
    fn scheduler_timeout_is_the_default_turn_cap_and_agent_can_override_it() {
        let mut config = OrchestratorConfig::default();
        assert_eq!(effective_turn_cap(&config), Duration::from_secs(300));
        config.agent.max_turn_duration_seconds = Some(42);
        assert_eq!(effective_turn_cap(&config), Duration::from_secs(42));
    }

    #[test]
    fn workspace_keys_are_deterministic_and_safe() {
        let issue = TrackerIssue::new("9", "../weird identifier#1", "Title", "todo");
        let key = workspace_key(&issue);
        assert!(validate_workspace_key(&key).is_ok());
        assert_eq!(key, workspace_key(&issue));
        assert_ne!(
            key,
            workspace_key(&TrackerIssue::new(
                "10",
                "../weird identifier#1",
                "Title",
                "todo"
            ))
        );
    }

    #[test]
    fn workspace_keys_include_tracker_scope() {
        let issue = TrackerIssue::new("42", "#42", "Issue", "open");
        let first = workspace_key_for_scope("github.com/acme/one", &issue);
        let second = workspace_key_for_scope("github.com/acme/two", &issue);

        assert!(validate_workspace_key(&first).is_ok());
        assert!(validate_workspace_key(&second).is_ok());
        assert_ne!(first, second);
        assert_eq!(
            first,
            workspace_key_for_scope("github.com/acme/one", &issue)
        );
    }

    #[test]
    fn app_server_start_cleanup_failure_wins_over_cancellation() {
        let outcome = app_server_start_failure(
            AppServerError::CleanupFailed {
                source: "injected startup cleanup failure".to_string(),
            },
            true,
        );

        assert!(
            matches!(outcome, WorkerOutcome::CleanupFailed { error } if error.contains("injected startup cleanup failure")),
            "cleanup failure must not be reduced to cancellation"
        );
        assert!(matches!(
            app_server_start_failure(AppServerError::Cancelled, true),
            WorkerOutcome::Cancelled
        ));
    }

    #[test]
    fn from_config_rejects_disabled_invalid_and_non_isolated_configuration() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "1",
                "identifier": "APP-1",
                "title": "One",
                "state": "todo"
            }]),
        );

        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.enabled = false;
        assert!(matches!(
            test_runtime(config).expect_err("disabled"),
            RuntimeError::TrackerDisabled
        ));

        let missing_tracker = dir.path().join("missing.json");
        let config = base_config(dir.path(), &missing_tracker, &script);
        assert!(matches!(
            test_runtime(config).expect_err("missing tracker"),
            RuntimeError::Tracker(_)
        ));

        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.workspace.isolate_per_issue = false;
        assert!(matches!(
            test_runtime(config).expect_err("isolation required"),
            RuntimeError::Config(ConfigError::ValidationError { .. })
        ));

        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.workspace.after_create = Some("/bin/sh 'unterminated".to_string());
        assert!(matches!(
            test_runtime(config).expect_err("malformed hook"),
            RuntimeError::InvalidHook { .. }
        ));

        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.provider = "unknown".to_string();
        assert!(matches!(
            test_runtime(config).expect_err("bad provider"),
            RuntimeError::Config(ConfigError::ValidationError { .. })
        ));
    }

    #[test]
    fn after_create_hook_failure_cleans_workspace_and_exhausts_retries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "701",
                "identifier": "APP-70",
                "title": "Hook fails",
                "state": "todo"
            }]),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 1;
        config.scheduler.initial_backoff_ms = 5;
        config.scheduler.max_backoff_ms = 10;
        config.workspace.after_create = Some("/bin/sh -c 'exit 7'".to_string());
        let mut runtime = test_runtime(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.completed, 0, "{}", report.summary());
        assert_eq!(report.failed_attempts, 2, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(report.terminal_failures, 1, "{}", report.summary());
        assert!(!marker.exists(), "agent must not start after hook failure");
        let ws_root = dir.path().join("workspaces");
        assert_eq!(
            fs::read_dir(&ws_root).expect("read root").count(),
            0,
            "failed hook workspace must be removed"
        );
    }

    #[test]
    fn pending_workspace_setup_is_discarded_before_agent_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let turn_marker = dir.path().join("turn-started");
        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "702",
                "identifier": "APP-702",
                "title": "Recover incomplete workspace",
                "state": "todo"
            }]),
        );
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&turn_marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.completed_state = None;
        config.workspace.after_create =
            Some("/bin/sh -c 'printf initialized > initialized'".to_string());
        let mut runtime = test_runtime(config).expect("runtime");
        let issue = TrackerIssue::new("702", "APP-702", "Recover incomplete workspace", "todo");
        let key = runtime.workspace_key_for_issue(&issue);
        let marker_path = runtime.state_store.workspace_setup_marker_path(&key);
        let workspace_path = runtime
            .workspace
            .create_named(&key)
            .expect("create incomplete workspace");
        fs::write(workspace_path.join("stale-init-output"), b"partial")
            .expect("write stale setup output");
        write_workspace_setup_marker(&marker_path, WorkspaceSetupStatus::Pending)
            .expect("persist incomplete setup marker");

        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("recover and run");

        assert_eq!(report.completed, 1, "{}", report.summary());
        assert!(
            turn_marker.exists(),
            "agent should start after setup recovery"
        );
        assert!(!workspace_path.join("stale-init-output").exists());
        assert!(workspace_path.join("initialized").exists());
        assert_eq!(
            read_workspace_setup_marker(&marker_path).expect("read setup marker"),
            Some(WorkspaceSetupStatus::Complete)
        );
        assert_eq!(
            fs::metadata(&marker_path)
                .expect("marker permissions")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[test]
    fn reconciliation_cancels_terminal_issue_and_cleans_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let started_marker = dir.path().join("turn-started");
        let issue = serde_json::json!([{
            "id": "801",
            "identifier": "APP-80",
            "title": "Reconcile",
            "state": "todo"
        }]);
        write_issues(&tracker_path, &issue);
        let script = write_script(
            dir.path(),
            "slow.sh",
            &format!(
                r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      printf '%s\n' started > "{}"
      sleep 30
      ;;
  esac
done
"#,
                started_marker.display()
            ),
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = test_runtime(config).expect("runtime");
        let shutdown = Arc::new(AtomicBool::new(false));
        let run_shutdown = Arc::clone(&shutdown);
        let runner = thread::spawn(move || {
            runtime.run(RuntimeOptions {
                shutdown: Some(run_shutdown),
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !started_marker.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(started_marker.exists(), "worker did not start");

        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id": "801",
                "identifier": "APP-80",
                "title": "Reconcile",
                "state": "done"
            }]),
        );
        let ws_root = dir.path().join("workspaces");
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            if fs::read_dir(&ws_root)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false)
            {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        shutdown.store(true, Ordering::SeqCst);
        let report = runner.join().expect("runtime thread").expect("run");
        assert_eq!(report.completed, 0, "{}", report.summary());
        assert_eq!(report.cancelled, 1, "{}", report.summary());
        assert_eq!(report.pending_after_drain, 0, "{}", report.summary());
        assert_eq!(
            fs::read_dir(&ws_root).expect("read root").count(),
            0,
            "terminal issue workspace must be cleaned"
        );
    }

    #[test]
    fn retry_refresh_errors_are_bounded_in_once_mode() {
        struct RefreshErrorStore {
            issues: Vec<TrackerIssue>,
        }
        impl IssueStore for RefreshErrorStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(self.issues.clone())
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Err(TrackerError::IoError {
                    operation: "test refresh".to_string(),
                    source: "simulated refresh failure".to_string(),
                })
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let ws_root = dir.path().join("workspaces");
        fs::create_dir_all(&ws_root).expect("workspace root");
        let script = write_script(
            dir.path(),
            "failing.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"failed"}}}'
      ;;
  esac
done
"#,
        );
        let mut config = base_config(dir.path(), &dir.path().join("unused.json"), &script);
        config.scheduler.max_retries = 1;
        config.scheduler.initial_backoff_ms = 5;
        config.scheduler.max_backoff_ms = 10;
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let workspace = WorkspaceManager::new(&ws_root, &supervisor).expect("workspace");
        let state_store = RuntimeStateStore::open(
            &config,
            workspace.root(),
            Some(&dir.path().join("runtime-state")),
        )
        .expect("state store");
        let journal = state_store.load().expect("journal");
        let issue = TrackerIssue::new("901", "APP-90", "Refresh fails", "todo");
        let mut runtime = OrchestratorRuntime {
            config,
            supervisor,
            workspace,
            tracker: Arc::new(RefreshErrorStore {
                issues: vec![issue],
            }),
            clock: Arc::new(SystemRuntimeClock),
            state_store,
            journal,
        };
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.failed_attempts, 1, "{}", report.summary());
        assert_eq!(report.tracker_errors, 1, "{}", report.summary());
        assert_eq!(report.terminal_failures, 1, "{}", report.summary());
        assert_eq!(report.pending_after_drain, 0, "{}", report.summary());
    }

    #[test]
    fn successful_turn_refresh_retry_does_not_dispatch_the_agent_again() {
        struct RefreshFailsOnceStore {
            issue: TrackerIssue,
            reads: std::sync::atomic::AtomicUsize,
            updates: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl IssueStore for RefreshFailsOnceStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(TrackerError::IoError {
                        operation: "test refresh".to_string(),
                        source: "simulated transient refresh failure".to_string(),
                    });
                }
                Ok(Some(self.issue.clone()))
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                if self.updates.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(TrackerError::IoError {
                        operation: "test update".to_string(),
                        source: "simulated transient update failure".to_string(),
                    })
                } else {
                    Ok(())
                }
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.initial_backoff_ms = 5;
        config.scheduler.max_backoff_ms = 10;
        let mut runtime = test_runtime(config).expect("runtime");
        let updates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        runtime.tracker = Arc::new(RefreshFailsOnceStore {
            issue: TrackerIssue::new("902", "APP-902", "Refresh recovery", "todo"),
            reads: std::sync::atomic::AtomicUsize::new(0),
            updates: Arc::clone(&updates),
        });

        let report = runtime
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("run");

        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.tracker_errors, 2, "{}", report.summary());
        assert_eq!(report.state_update_failures, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 2, "{}", report.summary());
        let entry = &runtime.journal.entries["902"];
        assert!(!entry.refresh_pending);
        assert!(!entry.state_update_pending);
        assert_eq!(updates.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn pending_completed_turn_refresh_recovers_after_restart_without_replaying_agent() {
        struct RefreshAlwaysFailsStore {
            issue: TrackerIssue,
        }
        impl IssueStore for RefreshAlwaysFailsStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Err(TrackerError::IoError {
                    operation: "test refresh".to_string(),
                    source: "tracker unavailable".to_string(),
                })
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }
        struct RefreshSucceedsStore {
            issue: TrackerIssue,
        }
        impl IssueStore for RefreshSucceedsStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(Some(self.issue.clone()))
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 1;
        config.scheduler.initial_backoff_ms = 5;
        config.scheduler.max_backoff_ms = 10;
        let issue = TrackerIssue::new("903", "APP-903", "Refresh recovery", "todo");
        let mut runtime = test_runtime(config.clone()).expect("runtime");
        runtime.tracker = Arc::new(RefreshAlwaysFailsStore {
            issue: issue.clone(),
        });

        let first = runtime
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("first run");
        assert_eq!(first.dispatched, 1, "{}", first.summary());
        assert_eq!(first.completed, 0, "{}", first.summary());
        drop(runtime);

        let mut recovered = test_runtime(config).expect("runtime after restart");
        recovered.tracker = Arc::new(RefreshSucceedsStore { issue });
        let second = recovered
            .run(RuntimeOptions {
                once: true,
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("recovery run");

        assert_eq!(second.dispatched, 0, "{}", second.summary());
        assert_eq!(second.completed, 1, "{}", second.summary());
    }

    #[test]
    fn exhausted_completed_turn_refresh_stays_pending_without_poll_requeue() {
        struct RefreshAlwaysFailsStore {
            issue: TrackerIssue,
            reads: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl IssueStore for RefreshAlwaysFailsStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                self.reads.fetch_add(1, Ordering::SeqCst);
                Err(TrackerError::IoError {
                    operation: "test refresh".to_string(),
                    source: "tracker unavailable".to_string(),
                })
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 1;
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(RefreshAlwaysFailsStore {
            issue: TrackerIssue::new("904", "APP-904", "Exhausted refresh", "todo"),
            reads: Arc::clone(&reads),
        });
        runtime.journal.entries.insert(
            "904".to_string(),
            CompletionEntry {
                identifier: "APP-904".to_string(),
                workspace_key: "APP-904-904".to_string(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: true,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );
        let mut state = RunState::new(&runtime.config);

        runtime
            .retry_completed_turn_refresh("904", 1, &mut state)
            .expect("ordinary refresh failure remains recoverable");
        assert!(state.exhausted.contains("904"));
        assert_eq!(state.report.terminal_failures, 1);
        assert!(state.retries.is_empty());
        assert!(runtime.journal.entries["904"].refresh_pending);

        let (tx, _rx) = mpsc::channel();
        runtime
            .poll_cycle(&tx, &mut state)
            .expect("reconciliation after exhaustion");

        assert!(state.retries.is_empty());
        assert!(state.running.is_empty());
        assert!(runtime.journal.entries["904"].refresh_pending);
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn completed_turn_refresh_propagates_tracker_process_cleanup_failure() {
        struct CleanupFailureStore {
            issue: TrackerIssue,
        }
        impl IssueStore for CleanupFailureStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Err(TrackerError::IoError {
                    operation: "clean up gh process group".to_string(),
                    source: "injected cleanup failure".to_string(),
                })
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut runtime =
            test_runtime(base_config(dir.path(), &tracker_path, &script)).expect("runtime");
        runtime.tracker = Arc::new(CleanupFailureStore {
            issue: TrackerIssue::new("905", "APP-905", "Cleanup recovery", "todo"),
        });
        runtime.journal.entries.insert(
            "905".to_string(),
            CompletionEntry {
                identifier: "APP-905".to_string(),
                workspace_key: "APP-905-905".to_string(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: true,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );
        let mut state = RunState::new(&runtime.config);

        let error = runtime
            .retry_completed_turn_refresh("905", 1, &mut state)
            .expect_err("tracker process cleanup failure is fatal");

        assert!(
            matches!(error, RuntimeError::WorkerCleanupFailed { ref source } if source.contains("injected cleanup failure")),
            "{error}"
        );
        assert!(state.retries.is_empty());
        assert!(runtime.journal.entries["905"].refresh_pending);
    }

    #[test]
    fn completed_turn_refresh_retry_budget_is_bounded_per_active_interval() {
        struct BlockedRefreshStore {
            issue: Mutex<TrackerIssue>,
            fail_get: AtomicBool,
            reads: std::sync::atomic::AtomicUsize,
        }
        impl IssueStore for BlockedRefreshStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.lock().expect("issue lock").clone()])
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                self.reads.fetch_add(1, Ordering::SeqCst);
                if self.fail_get.load(Ordering::SeqCst) {
                    Err(TrackerError::IoError {
                        operation: "get issue".to_string(),
                        source: "injected read failure".to_string(),
                    })
                } else {
                    Ok(Some(self.issue.lock().expect("issue lock").clone()))
                }
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 1;
        config.scheduler.poll_interval_ms = 1;
        config.scheduler.initial_backoff_ms = 10;
        config.scheduler.max_backoff_ms = 40;
        let mut issue = TrackerIssue::new("907", "APP-907", "Blocked refresh", "todo");
        issue.dispatchable = false;
        let store = Arc::new(BlockedRefreshStore {
            issue: Mutex::new(issue),
            fail_get: AtomicBool::new(false),
            reads: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut runtime = test_runtime(config).expect("runtime");
        let clock = Arc::new(ManualClock::new());
        runtime.clock = Arc::clone(&clock) as Arc<dyn RuntimeClock>;
        runtime.tracker = Arc::clone(&store) as Arc<dyn IssueStore>;
        runtime.journal.entries.insert(
            "907".to_string(),
            CompletionEntry {
                identifier: "APP-907".to_string(),
                workspace_key: "APP-907-907".to_string(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: true,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );
        let mut state = RunState::new(&runtime.config);
        state.retries.insert(
            "907".to_string(),
            RetryEntry {
                attempt: 1,
                due_at: clock.now() + Duration::from_secs(60),
                kind: RetryKind::CompletedTurnRefresh,
            },
        );
        let (tx, _rx) = mpsc::channel();

        runtime
            .poll_cycle(&tx, &mut state)
            .expect("blocked issue reconciliation");
        assert_eq!(state.retries["907"].attempt, 1);

        clock.advance(Duration::from_secs(60));
        runtime
            .dispatch_due_retries(&tx, &mut state)
            .expect("blocked refresh remains pending");
        assert_eq!(state.retries["907"].attempt, 1);
        assert_eq!(
            state.retries["907"].due_at,
            clock.now() + Duration::from_millis(1)
        );
        assert_eq!(store.reads.load(Ordering::SeqCst), 1);

        {
            let mut issue = store.issue.lock().expect("issue lock");
            issue.state = "backlog".to_string();
            issue.dispatchable = true;
        }
        runtime
            .poll_cycle(&tx, &mut state)
            .expect("inactive issue reconciliation");
        assert!(state.retries.is_empty());
        assert!(!state.exhausted.contains("907"));

        {
            let mut issue = store.issue.lock().expect("issue lock");
            issue.state = "todo".to_string();
            issue.dispatchable = false;
        }
        runtime
            .poll_cycle(&tx, &mut state)
            .expect("reactivated issue reconciliation");
        assert_eq!(state.retries["907"].attempt, 0);

        store.fail_get.store(true, Ordering::SeqCst);
        runtime
            .dispatch_due_retries(&tx, &mut state)
            .expect("first retry is scheduled");
        assert_eq!(state.retries["907"].attempt, 1);
        assert_eq!(
            state.retries["907"].due_at,
            clock.now() + Duration::from_millis(10)
        );
        assert_eq!(store.reads.load(Ordering::SeqCst), 2);

        clock.advance(Duration::from_millis(9));
        runtime
            .dispatch_due_retries(&tx, &mut state)
            .expect("retry does not run before its backoff expires");
        assert_eq!(state.retries["907"].attempt, 1);
        assert_eq!(store.reads.load(Ordering::SeqCst), 2);

        clock.advance(Duration::from_millis(1));
        runtime
            .dispatch_due_retries(&tx, &mut state)
            .expect("retry exhaustion is reported in state");
        assert_eq!(store.reads.load(Ordering::SeqCst), 3);
        assert!(state.exhausted.contains("907"));
        assert!(state.retries.is_empty());

        runtime
            .poll_cycle(&tx, &mut state)
            .expect("exhausted refresh is not requeued");
        assert!(state.exhausted.contains("907"));
        assert!(state.retries.is_empty());
    }

    #[test]
    fn recovered_state_update_propagates_tracker_process_cleanup_failure() {
        struct CleanupFailureStore;
        impl IssueStore for CleanupFailureStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(Vec::new())
            }
            fn get_issue(&self, _id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(None)
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Err(TrackerError::IoError {
                    operation: "clean up gh process group".to_string(),
                    source: "injected cleanup failure".to_string(),
                })
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut runtime =
            test_runtime(base_config(dir.path(), &tracker_path, &script)).expect("runtime");
        runtime.tracker = Arc::new(CleanupFailureStore);
        let mut state = RunState::new(&runtime.config);
        state.state_update_retries.insert(
            "906".to_string(),
            StateUpdateRetry {
                attempt: 0,
                due_at: Instant::now(),
                identifier: "APP-906".to_string(),
                workspace_key: "APP-906-906".to_string(),
                completed_state: "done".to_string(),
            },
        );

        let error = runtime
            .retry_state_updates(&mut state)
            .expect_err("tracker process cleanup failure is fatal");

        assert!(
            matches!(error, RuntimeError::WorkerCleanupFailed { ref source } if source.contains("injected cleanup failure")),
            "{error}"
        );
        assert_eq!(state.report.state_update_failures, 0);
    }

    #[test]
    fn completed_state_update_failure_is_reported() {
        struct UpdateFailsStore {
            issues: Vec<TrackerIssue>,
        }
        impl IssueStore for UpdateFailsStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(self.issues.clone())
            }
            fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(self.issues.iter().find(|issue| issue.id == id).cloned())
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                Err(TrackerError::IoError {
                    operation: "test update".to_string(),
                    source: "simulated update failure".to_string(),
                })
            }
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let ws_root = dir.path().join("workspaces");
        fs::create_dir_all(&ws_root).expect("workspace root");
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let config = base_config(dir.path(), &dir.path().join("unused.json"), &script);
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let workspace = WorkspaceManager::new(&ws_root, &supervisor).expect("workspace");
        let state_store = RuntimeStateStore::open(
            &config,
            workspace.root(),
            Some(&dir.path().join("runtime-state")),
        )
        .expect("state store");
        let journal = state_store.load().expect("journal");
        let issue = TrackerIssue::new("951", "APP-95", "Update fails", "todo");
        let mut runtime = OrchestratorRuntime {
            config,
            supervisor,
            workspace,
            tracker: Arc::new(UpdateFailsStore {
                issues: vec![issue],
            }),
            clock: Arc::new(SystemRuntimeClock),
            state_store,
            journal,
        };
        let report = runtime
            .run(RuntimeOptions {
                max_cycles: Some(100),
                drain_timeout_seconds: 5,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.tracker_errors, 3, "{}", report.summary());
        assert_eq!(report.state_update_failures, 3, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 2, "{}", report.summary());
        assert_eq!(report.terminal_failures, 1, "{}", report.summary());
        assert_eq!(report.pending_after_drain, 0, "{}", report.summary());
        assert!(marker.exists());

        let next_run = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("report durable state update failure");
        assert_eq!(next_run.dispatched, 0, "{}", next_run.summary());
        assert_eq!(next_run.tracker_errors, 1, "{}", next_run.summary());
        assert_eq!(next_run.state_update_failures, 1, "{}", next_run.summary());
        assert_eq!(next_run.terminal_failures, 1, "{}", next_run.summary());
    }

    #[test]
    fn once_mode_retries_transient_completion_state_update_before_exiting() {
        struct FailOnceStore {
            issues: Vec<TrackerIssue>,
            updates: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl IssueStore for FailOnceStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(self.issues.clone())
            }
            fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(self.issues.iter().find(|issue| issue.id == id).cloned())
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                if self.updates.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(TrackerError::IoError {
                        operation: "test update".to_string(),
                        source: "transient update failure".to_string(),
                    })
                } else {
                    Ok(())
                }
            }
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([{"id":"960","identifier":"APP-96","title":"Retry state","state":"todo"}]),
        );
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.initial_backoff_ms = 5;
        config.scheduler.max_backoff_ms = 10;
        let updates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(FailOnceStore {
            issues: vec![TrackerIssue::new("960", "APP-96", "Retry state", "todo")],
            updates: Arc::clone(&updates),
        });

        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("one-shot run retries state update");

        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.state_update_failures, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(updates.load(Ordering::SeqCst), 2);
        assert!(!runtime.journal.entries["960"].state_update_pending);
        assert!(marker.exists());
    }

    #[test]
    fn pending_state_update_recovers_after_runtime_restart_without_replaying_turn() {
        struct SharedFailOnceStore {
            shared: Arc<Mutex<(Vec<TrackerIssue>, usize)>>,
            shutdown: Option<Arc<AtomicBool>>,
        }
        impl IssueStore for SharedFailOnceStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(self.shared.lock().expect("store lock").0.clone())
            }
            fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok(self
                    .shared
                    .lock()
                    .expect("store lock")
                    .0
                    .iter()
                    .find(|issue| issue.id == id)
                    .cloned())
            }
            fn set_issue_state(&self, id: &str, state: &str) -> Result<(), TrackerError> {
                let mut store = self.shared.lock().expect("store lock");
                store.1 += 1;
                if store.1 == 1 {
                    if let Some(shutdown) = &self.shutdown {
                        shutdown.store(true, Ordering::SeqCst);
                    }
                    return Err(TrackerError::IoError {
                        operation: "test update".to_string(),
                        source: "simulated crash-window failure".to_string(),
                    });
                }
                let Some(issue) = store.0.iter_mut().find(|issue| issue.id == id) else {
                    return Err(TrackerError::InvalidId {
                        raw: id.to_string(),
                    });
                };
                issue.state = state.to_string();
                Ok(())
            }
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([{"id":"970","identifier":"APP-97","title":"Recover state","state":"todo"}]),
        );
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.initial_backoff_ms = 5;
        config.scheduler.max_backoff_ms = 10;
        let shared = Arc::new(Mutex::new((
            vec![TrackerIssue::new("970", "APP-97", "Recover state", "todo")],
            0,
        )));
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut first = test_runtime(config.clone()).expect("first runtime");
        first.tracker = Arc::new(SharedFailOnceStore {
            shared: Arc::clone(&shared),
            shutdown: Some(Arc::clone(&shutdown)),
        });
        let first_report = first
            .run(RuntimeOptions {
                shutdown: Some(Arc::clone(&shutdown)),
                ..RuntimeOptions::default()
            })
            .expect("first shutdown run");
        assert_eq!(first_report.completed, 1, "{}", first_report.summary());
        assert_eq!(first_report.state_update_failures, 1);
        assert!(first.journal.entries["970"].state_update_pending);
        assert_eq!(
            first.journal.entries["970"].state_update_target.as_deref(),
            Some("done")
        );
        drop(first);

        config.tracker.completed_state = None;
        let mut recovered = test_runtime(config).expect("recovered runtime");
        recovered.tracker = Arc::new(SharedFailOnceStore {
            shared: Arc::clone(&shared),
            shutdown: None,
        });
        let recovered_report = recovered
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("recovery run");

        assert_eq!(
            recovered_report.dispatched,
            0,
            "{}",
            recovered_report.summary()
        );
        assert_eq!(
            recovered_report.completed,
            0,
            "{}",
            recovered_report.summary()
        );
        assert_eq!(shared.lock().expect("store lock").1, 2);
        assert!(!recovered.journal.entries["970"].state_update_pending);
        assert!(marker.exists());
    }

    #[test]
    fn recovery_attempts_pending_initial_state_update_before_retry_budget() {
        struct FailOnceStore {
            issue: TrackerIssue,
            updates: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl IssueStore for FailOnceStore {
            fn list_issues(&self) -> Result<Vec<TrackerIssue>, TrackerError> {
                Ok(vec![self.issue.clone()])
            }
            fn get_issue(&self, id: &str) -> Result<Option<TrackerIssue>, TrackerError> {
                Ok((id == self.issue.id).then(|| self.issue.clone()))
            }
            fn set_issue_state(&self, _id: &str, _state: &str) -> Result<(), TrackerError> {
                if self.updates.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(TrackerError::IoError {
                        operation: "test update".to_string(),
                        source: "simulated transient update failure".to_string(),
                    })
                } else {
                    Ok(())
                }
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.scheduler.max_retries = 1;
        config.scheduler.initial_backoff_ms = 1;
        config.scheduler.max_backoff_ms = 2;
        let updates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut runtime = test_runtime(config).expect("runtime");
        runtime.tracker = Arc::new(FailOnceStore {
            issue: TrackerIssue::new("971", "APP-971", "Recover pending state", "todo"),
            updates: Arc::clone(&updates),
        });
        runtime.journal.entries.insert(
            "971".to_string(),
            CompletionEntry {
                identifier: "APP-971".to_string(),
                workspace_key: "APP-971-971".to_string(),
                state_update_target: Some("done".to_string()),
                state_update_pending: true,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: false,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );
        runtime
            .persist_journal()
            .expect("persist pending state update");

        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("recovery run");

        assert_eq!(report.dispatched, 0, "{}", report.summary());
        assert_eq!(report.state_update_failures, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(report.terminal_failures, 0, "{}", report.summary());
        assert_eq!(updates.load(Ordering::SeqCst), 2);
        assert!(!runtime.journal.entries["971"].state_update_pending);
    }

    #[test]
    fn completed_tombstone_survives_temporary_ineligibility() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let issue = serde_json::json!({
            "id":"980", "identifier":"APP-98", "title":"Do once", "state":"todo", "dispatchable":true
        });
        write_issues(&tracker_path, &serde_json::json!([issue]));
        let marker = dir.path().join("turn-started");
        let script = write_script(
            dir.path(),
            "success.sh",
            &success_script(&marker.display().to_string()),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.completed_state = None;
        let mut runtime = test_runtime(config).expect("runtime");
        let first = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("first run");
        assert_eq!(first.dispatched, 1);

        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id":"980", "identifier":"APP-98", "title":"Do once", "state":"todo", "dispatchable":false
            }]),
        );
        let blocked = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("blocked poll");
        assert_eq!(blocked.dispatched, 0);
        assert!(runtime.journal.entries.contains_key("980"));

        write_issues(
            &tracker_path,
            &serde_json::json!([{
                "id":"980", "identifier":"APP-98", "title":"Do once", "state":"todo", "dispatchable":true
            }]),
        );
        let eligible_again = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("unblocked poll");
        assert_eq!(eligible_again.dispatched, 0);
        assert!(marker.exists());
    }

    #[test]
    fn second_runtime_for_same_tracker_workspace_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "idle.sh", "#!/bin/sh\ncat >/dev/null\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let first = test_runtime(config.clone()).expect("first runtime");

        let second = test_runtime(config.clone());

        assert!(matches!(second, Err(RuntimeError::AlreadyRunning { .. })));

        let mut other_workspace_config = config;
        other_workspace_config.workspace.root = dir.path().join("other-workspaces");
        fs::create_dir_all(&other_workspace_config.workspace.root).expect("other workspace root");
        let different_workspace = test_runtime(other_workspace_config);
        assert!(
            matches!(
                &different_workspace,
                Err(RuntimeError::AlreadyRunning { .. })
            ),
            "{different_workspace:?}"
        );
        drop(first);
    }

    #[test]
    fn worker_lock_guard_keeps_scope_locked_after_runtime_state_store_drop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = config.workspace.root.clone();
        let state_root = dir.path().join("runtime-state");
        let store = RuntimeStateStore::open(&config, &workspace_root, Some(&state_root))
            .expect("open state store");
        let worker_guard = Arc::clone(&store._locks);
        drop(store);

        let while_worker_alive =
            RuntimeStateStore::open(&config, &workspace_root, Some(&state_root));
        assert!(matches!(
            while_worker_alive,
            Err(RuntimeError::AlreadyRunning { .. })
        ));

        drop(worker_guard);
        RuntimeStateStore::open(&config, &workspace_root, Some(&state_root))
            .expect("lock is released after worker guard drops");
    }

    #[test]
    fn state_root_parent_symlink_alias_is_canonicalized_before_locking() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let state_root = dir.path().join("state-parent").join("runtime-state");
        fs::create_dir_all(state_root.parent().expect("state parent"))
            .expect("state parent directory");
        let alias = dir.path().join("state-parent-alias");
        std::os::unix::fs::symlink(state_root.parent().expect("state parent"), &alias)
            .expect("state parent symlink");

        RuntimeStateStore::open_with_paths(
            &config,
            &config.workspace.root,
            state_root,
            vec![alias.join("runtime-state")],
        )
        .expect("canonical aliases must not duplicate lock acquisition");
    }

    #[test]
    fn retry_delay_reaches_configured_cap_after_large_attempts() {
        assert_eq!(retry_delay(1, 10_000, 12), Duration::from_millis(2048));
        assert_eq!(retry_delay(1, 10_000, 15), Duration::from_millis(10_000));
    }

    #[test]
    fn github_tracker_scope_includes_normalized_host_and_repository() {
        let mut config = OrchestratorConfig::default();
        config.tracker.provider = "github-cli".to_string();
        config.tracker.repo = Some("ExampleOrg/Project".to_string());

        let public_host = tracker_scope(&config, None).expect("public host scope");
        let enterprise_host =
            tracker_scope(&config, Some("GHE.Example.COM ")).expect("enterprise host scope");

        assert_eq!(public_host, "github.com/exampleorg/project");
        assert_eq!(enterprise_host, "ghe.example.com/exampleorg/project");
        assert_ne!(public_host, enterprise_host);
    }

    #[test]
    fn github_tracker_host_defaults_to_public_and_normalizes_explicit_host() {
        assert_eq!(effective_github_host_from(None), "github.com");
        assert_eq!(
            effective_github_host_from(Some("  GHE.Example.COM ")),
            "ghe.example.com"
        );
        assert_eq!(effective_github_host_from(Some("  ")), "github.com");
    }

    #[test]
    fn local_tracker_scope_trims_path_like_the_adapter() {
        let mut config = OrchestratorConfig::default();
        config.tracker.provider = "local".to_string();
        config.tracker.path = Some(" /tmp/rejentt-issues.json ".to_string());

        assert_eq!(
            tracker_scope(&config, None).expect("trimmed local tracker scope"),
            PathBuf::from("/tmp/rejentt-issues.json")
                .display()
                .to_string()
        );
    }

    #[test]
    fn legacy_state_path_and_scope_migrate_completion_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let old_root = dir.path().join("old-state");
        let new_root = dir.path().join("new-state");
        fs::create_dir_all(&old_root).expect("legacy state root");
        fs::set_permissions(&old_root, fs::Permissions::from_mode(0o700))
            .expect("secure legacy state root");
        let other_old_root = dir.path().join("other-old-state");
        fs::create_dir_all(&other_old_root).expect("second legacy state root");
        fs::set_permissions(&other_old_root, fs::Permissions::from_mode(0o700))
            .expect("secure second legacy state root");

        let provider = config.tracker.provider.trim().to_ascii_lowercase();
        let old_scope = legacy_tracker_scope(&config).expect("legacy scope");
        let legacy_identity = format!(
            "version=1\nprovider={provider}\ntracker={old_scope}\nworkspace={}",
            workspace_root.display()
        );
        let legacy_path = old_root.join(format!("runtime-{}.json", state_key(&legacy_identity)));
        let mut entries = BTreeMap::new();
        entries.insert(
            "issue-1".to_string(),
            CompletionEntry {
                identifier: "APP-1".to_string(),
                workspace_key: "APP-1-deadbeef".to_string(),
                state_update_target: Some("done".to_string()),
                state_update_pending: true,
                state_update_attempts: 2,
                state_update_exhausted: false,
                refresh_pending: false,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );
        write_journal_at(
            &legacy_path,
            &CompletionJournal {
                version: 1,
                identity: legacy_identity.clone(),
                entries,
            },
        )
        .expect("write old journal");
        let other_legacy_path =
            other_old_root.join(format!("runtime-{}.json", state_key(&legacy_identity)));
        let mut other_entries = BTreeMap::new();
        other_entries.insert(
            "issue-2".to_string(),
            CompletionEntry {
                identifier: "APP-2".to_string(),
                workspace_key: "APP-2-cafefeed".to_string(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: false,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );
        write_journal_at(
            &other_legacy_path,
            &CompletionJournal {
                version: 1,
                identity: legacy_identity.clone(),
                entries: other_entries,
            },
        )
        .expect("write second old journal");

        let store = RuntimeStateStore::open_with_paths(
            &config,
            &workspace_root,
            new_root,
            vec![old_root.clone(), other_old_root.clone()],
        )
        .expect("new state store");
        let migrated = store.load().expect("migrate journal");

        assert_eq!(migrated.identity, store.identity);
        assert_eq!(migrated.entries["issue-1"].identifier, "APP-1");
        assert_eq!(migrated.entries["issue-2"].identifier, "APP-2");
        assert_eq!(
            migrated.entries["issue-1"].state_update_target.as_deref(),
            Some("done")
        );
        assert!(store.journal_path.exists(), "new journal must be durable");
        let old_mirror: CompletionJournal =
            serde_json::from_slice(&fs::read(&legacy_path).expect("read compatibility journal"))
                .expect("legacy journal remains readable");
        assert_eq!(old_mirror.identity, legacy_identity);
        assert_eq!(old_mirror.entries["issue-1"].state_update_attempts, 2);
        assert_eq!(old_mirror.entries["issue-2"].identifier, "APP-2");
        let other_mirror: CompletionJournal = serde_json::from_slice(
            &fs::read(&other_legacy_path).expect("read second compatibility journal"),
        )
        .expect("second legacy journal remains readable");
        assert_eq!(other_mirror.entries["issue-1"].identifier, "APP-1");
        assert_eq!(other_mirror.entries["issue-2"].identifier, "APP-2");
    }

    #[test]
    fn current_journal_is_authoritative_when_legacy_mirrors_conflict() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let first_root = dir.path().join("first-old-state");
        let second_root = dir.path().join("second-old-state");
        for root in [&first_root, &second_root] {
            fs::create_dir_all(root).expect("legacy state root");
            fs::set_permissions(root, fs::Permissions::from_mode(0o700))
                .expect("secure legacy state root");
        }
        let provider = config.tracker.provider.trim().to_ascii_lowercase();
        let old_scope = legacy_tracker_scope(&config).expect("legacy scope");
        let identity = format!(
            "version=1\nprovider={provider}\ntracker={old_scope}\nworkspace={}",
            workspace_root.display()
        );
        let first_path = first_root.join(format!("runtime-{}.json", state_key(&identity)));
        let second_path = second_root.join(format!("runtime-{}.json", state_key(&identity)));
        let first_entry = CompletionEntry {
            identifier: "APP-1".to_string(),
            workspace_key: "APP-1-deadbeef".to_string(),
            state_update_target: Some("done".to_string()),
            state_update_pending: true,
            state_update_attempts: 2,
            state_update_exhausted: false,
            refresh_pending: false,
            continue_after_refresh: false,
            continuation_pending: false,
        };
        let mut conflicting_entry = first_entry.clone();
        conflicting_entry.state_update_attempts = 3;
        for (path, entry) in [
            (&first_path, first_entry),
            (&second_path, conflicting_entry),
        ] {
            let mut entries = BTreeMap::new();
            entries.insert("issue-1".to_string(), entry);
            write_journal_at(
                path,
                &CompletionJournal {
                    version: 1,
                    identity: identity.clone(),
                    entries,
                },
            )
            .expect("write old journal");
        }

        let store = RuntimeStateStore::open_with_paths(
            &config,
            &workspace_root,
            dir.path().join("new-state"),
            vec![first_root, second_root],
        )
        .expect("new state store");
        let mut current_entries = BTreeMap::new();
        let current_entry = CompletionEntry {
            identifier: "APP-1".to_string(),
            workspace_key: "APP-1-deadbeef".to_string(),
            state_update_target: Some("done".to_string()),
            state_update_pending: true,
            state_update_attempts: 1,
            state_update_exhausted: false,
            refresh_pending: false,
            continue_after_refresh: false,
            continuation_pending: false,
        };
        current_entries.insert("issue-1".to_string(), current_entry.clone());
        write_journal_at(
            &store.journal_path,
            &CompletionJournal {
                version: 1,
                identity: store.identity.clone(),
                entries: current_entries,
            },
        )
        .expect("write current journal");
        let loaded = store.load().expect("current journal is authoritative");
        assert_eq!(loaded.entries["issue-1"].state_update_attempts, 1);
        for path in [&first_path, &second_path] {
            let journal: CompletionJournal =
                serde_json::from_slice(&fs::read(path).expect("read original journal"))
                    .expect("original journal remains valid");
            assert_eq!(journal.entries["issue-1"].state_update_attempts, 1);
        }
        let current: CompletionJournal =
            serde_json::from_slice(&fs::read(&store.journal_path).expect("read current journal"))
                .expect("current journal remains valid");
        assert_eq!(current.entries["issue-1"].state_update_attempts, 1);
    }

    #[test]
    fn stale_compatibility_mirror_is_retried_and_updated() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let old_root = dir.path().join("old-state");
        fs::create_dir(&old_root).expect("legacy state root");
        fs::set_permissions(&old_root, fs::Permissions::from_mode(0o700))
            .expect("secure legacy state root");
        let store = RuntimeStateStore::open_with_paths(
            &config,
            &config.workspace.root,
            dir.path().join("new-state"),
            vec![old_root],
        )
        .expect("open state store");
        let mirror_path = store.legacy_journals[0].path.clone();
        fs::create_dir(&mirror_path).expect("make compatibility journal unwritable");
        let journal = CompletionJournal {
            version: 1,
            identity: store.identity.clone(),
            entries: BTreeMap::from([(
                "908".to_string(),
                CompletionEntry {
                    identifier: "APP-908".to_string(),
                    workspace_key: "APP-908-908".to_string(),
                    state_update_target: None,
                    state_update_pending: false,
                    state_update_attempts: 0,
                    state_update_exhausted: false,
                    refresh_pending: false,
                    continue_after_refresh: false,
                    continuation_pending: false,
                },
            )]),
        };

        store
            .save(&journal)
            .expect("the current journal remains committed");
        assert!(store.compatibility_mirrors_stale.load(Ordering::SeqCst));
        assert!(store.retry_stale_compatibility_mirrors(&journal).is_err());

        fs::remove_dir(&mirror_path).expect("remove blocking directory");
        store
            .retry_stale_compatibility_mirrors(&journal)
            .expect("retry compatibility mirror");
        assert!(!store.compatibility_mirrors_stale.load(Ordering::SeqCst));
        let mirror: CompletionJournal = serde_json::from_slice(
            &fs::read(&mirror_path).expect("read refreshed compatibility journal"),
        )
        .expect("parse compatibility journal");
        assert_eq!(mirror.version, 3, "active runtime must block older readers");
        assert!(mirror.entries.contains_key("908"));

        store
            .finish_compatibility_sync(&journal)
            .expect("finish and release rollback barrier");
        let finished: CompletionJournal = serde_json::from_slice(
            &fs::read(&mirror_path).expect("read finished compatibility journal"),
        )
        .expect("parse finished compatibility journal");
        assert_eq!(finished.version, 1);
    }

    #[test]
    fn compatibility_barrier_stays_active_when_current_journal_is_not_durable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let legacy_root = dir.path().join("old-state");
        fs::create_dir_all(&legacy_root).expect("legacy state root");
        fs::set_permissions(&legacy_root, fs::Permissions::from_mode(0o700))
            .expect("secure legacy state root");
        let store = RuntimeStateStore::open_with_paths(
            &config,
            &workspace_root,
            dir.path().join("new-state"),
            vec![legacy_root],
        )
        .expect("state store");
        let journal = store.load().expect("load empty journal");
        store.save(&journal).expect("persist empty journal");
        let mirror_path = store.legacy_journals[0].path.clone();

        fs::remove_file(&store.journal_path).expect("remove current journal");
        fs::create_dir(&store.journal_path).expect("block current journal path");
        let mut uncommitted = journal;
        uncommitted.entries.insert(
            "909".to_string(),
            CompletionEntry {
                identifier: "APP-909".to_string(),
                workspace_key: "APP-909-909".to_string(),
                state_update_target: None,
                state_update_pending: false,
                state_update_attempts: 0,
                state_update_exhausted: false,
                refresh_pending: false,
                continue_after_refresh: false,
                continuation_pending: false,
            },
        );

        assert!(store.save(&uncommitted).is_err());
        assert!(store.finish_compatibility_sync(&uncommitted).is_err());
        assert!(store.rollback_barrier_active.load(Ordering::SeqCst));
        let mirror: CompletionJournal =
            serde_json::from_slice(&fs::read(mirror_path).expect("read compatibility barrier"))
                .expect("parse compatibility barrier");
        assert_eq!(mirror.version, ROLLBACK_BARRIER_JOURNAL_VERSION);
        assert!(!mirror.entries.contains_key("909"));
    }

    #[test]
    fn existing_current_journal_ignores_disjoint_legacy_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let old_root = dir.path().join("old-state");
        fs::create_dir_all(&old_root).expect("legacy state root");
        fs::set_permissions(&old_root, fs::Permissions::from_mode(0o700))
            .expect("secure legacy state root");
        let store = RuntimeStateStore::open_with_paths(
            &config,
            &workspace_root,
            dir.path().join("new-state"),
            vec![old_root.clone()],
        )
        .expect("new state store");
        let old_scope = legacy_tracker_scope(&config).expect("legacy scope");
        let old_identity = format!(
            "version=1\nprovider={}\ntracker={old_scope}\nworkspace={}",
            config.tracker.provider.trim().to_ascii_lowercase(),
            workspace_root.display()
        );
        let old_path = old_root.join(format!("runtime-{}.json", state_key(&old_identity)));
        let current_entry = CompletionEntry {
            identifier: "APP-1".to_string(),
            workspace_key: "APP-1-deadbeef".to_string(),
            state_update_target: None,
            state_update_pending: false,
            state_update_attempts: 0,
            state_update_exhausted: false,
            refresh_pending: false,
            continue_after_refresh: false,
            continuation_pending: false,
        };
        let legacy_entry = CompletionEntry {
            identifier: "APP-2".to_string(),
            workspace_key: "APP-2-cafefeed".to_string(),
            state_update_target: Some("done".to_string()),
            state_update_pending: true,
            state_update_attempts: 2,
            state_update_exhausted: false,
            refresh_pending: false,
            continue_after_refresh: false,
            continuation_pending: false,
        };
        write_journal_at(
            &store.journal_path,
            &CompletionJournal {
                version: 1,
                identity: store.identity.clone(),
                entries: BTreeMap::from([("issue-1".to_string(), current_entry)]),
            },
        )
        .expect("write current journal");
        write_journal_at(
            &old_path,
            &CompletionJournal {
                version: 1,
                identity: old_identity,
                entries: BTreeMap::from([("issue-2".to_string(), legacy_entry)]),
            },
        )
        .expect("write legacy journal");

        let loaded = store.load().expect("load current journal");

        assert_eq!(loaded.entries["issue-1"].identifier, "APP-1");
        assert!(!loaded.entries.contains_key("issue-2"));
        let persisted: CompletionJournal =
            serde_json::from_slice(&fs::read(&store.journal_path).expect("read current journal"))
                .expect("parse current journal");
        assert_eq!(persisted.entries.len(), 1);
    }

    #[test]
    fn pending_turn_journal_version_prevents_older_runtime_false_completion() {
        #[derive(serde::Deserialize)]
        struct PreviousCompletionEntry {
            identifier: String,
            workspace_key: String,
            state_update_target: Option<String>,
            state_update_pending: bool,
            state_update_attempts: u32,
            state_update_exhausted: bool,
        }
        #[derive(serde::Deserialize)]
        struct PreviousCompletionJournal {
            version: u32,
            identity: String,
            entries: BTreeMap<String, PreviousCompletionEntry>,
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let state_root = dir.path().join("state");
        let legacy_root = dir.path().join("legacy");
        fs::create_dir_all(&legacy_root).expect("legacy state root");
        fs::set_permissions(&legacy_root, fs::Permissions::from_mode(0o700))
            .expect("secure legacy state root");
        let store = RuntimeStateStore::open_with_paths(
            &config,
            &workspace_root,
            state_root,
            vec![legacy_root],
        )
        .expect("state store");
        let journal = CompletionJournal {
            version: 1,
            identity: store.identity.clone(),
            entries: BTreeMap::from([(
                "issue-1".to_string(),
                CompletionEntry {
                    identifier: "APP-1".to_string(),
                    workspace_key: "APP-1-1".to_string(),
                    state_update_target: None,
                    state_update_pending: false,
                    state_update_attempts: 0,
                    state_update_exhausted: false,
                    refresh_pending: true,
                    continue_after_refresh: false,
                    continuation_pending: false,
                },
            )]),
        };

        write_journal_at(&store.journal_path, &journal).expect("write prior-format journal");
        let upgraded = store.load().expect("upgrade pending turn journal");
        assert_eq!(upgraded.version, 2);
        assert!(upgraded.entries["issue-1"].refresh_pending);

        let current: CompletionJournal =
            serde_json::from_slice(&fs::read(&store.journal_path).expect("read current journal"))
                .expect("parse current journal");
        assert_eq!(current.version, 2);
        assert!(current.entries["issue-1"].refresh_pending);
        let legacy_path = &store.legacy_journals[0].path;
        let mirror: CompletionJournal =
            serde_json::from_slice(&fs::read(legacy_path).expect("read compatibility mirror"))
                .expect("parse compatibility mirror");
        assert_eq!(mirror.version, 3);
        assert!(mirror.entries["issue-1"].refresh_pending);

        let older_view: PreviousCompletionJournal =
            serde_json::from_slice(&fs::read(legacy_path).expect("read older-reader view"))
                .expect("old struct ignores unknown fields before checking version");
        assert_eq!(older_view.version, 3);
        assert_ne!(older_view.version, 1, "older runtime rejects this version");
        assert_eq!(older_view.identity, mirror.identity);
        assert_eq!(older_view.entries["issue-1"].identifier, "APP-1");
        assert_eq!(older_view.entries["issue-1"].workspace_key, "APP-1-1");
        assert_eq!(older_view.entries["issue-1"].state_update_target, None);
        assert!(!older_view.entries["issue-1"].state_update_pending);
        assert_eq!(older_view.entries["issue-1"].state_update_attempts, 0);
        assert!(!older_view.entries["issue-1"].state_update_exhausted);

        let reloaded = store
            .load()
            .expect("current runtime accepts and refreshes the rollback barrier");
        assert!(reloaded.entries["issue-1"].refresh_pending);
    }

    #[test]
    fn legacy_github_journal_without_host_fails_closed_when_current_exists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.provider = "github-cli".to_string();
        config.tracker.repo = Some("ExampleOrg/Project".to_string());
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let old_root = dir.path().join("old-state");
        fs::create_dir_all(&old_root).expect("legacy state root");
        fs::set_permissions(&old_root, fs::Permissions::from_mode(0o700))
            .expect("secure legacy state root");
        let provider = config.tracker.provider.trim().to_ascii_lowercase();
        let old_scope = legacy_tracker_scope(&config).expect("legacy scope");
        let old_identity = format!(
            "version=1\nprovider={provider}\ntracker={old_scope}\nworkspace={}",
            workspace_root.display()
        );
        let old_path = old_root.join(format!("runtime-{}.json", state_key(&old_identity)));
        write_journal_at(
            &old_path,
            &CompletionJournal {
                version: 1,
                identity: old_identity,
                entries: BTreeMap::new(),
            },
        )
        .expect("write ambiguous legacy journal");

        let store = RuntimeStateStore::open_with_paths_and_host(
            &config,
            &workspace_root,
            dir.path().join("new-state"),
            vec![old_root],
            Some("github.com".to_string()),
        )
        .expect("new state store");
        write_journal_at(
            &store.journal_path,
            &CompletionJournal {
                version: 1,
                identity: store.identity.clone(),
                entries: BTreeMap::new(),
            },
        )
        .expect("write current journal");
        let error = store
            .load()
            .expect_err("host-ambiguous legacy journal must block startup");
        assert!(
            matches!(error, RuntimeError::RuntimeState { ref source } if source.contains("cannot safely migrate host-ambiguous GitHub journal")),
            "{error}"
        );
    }

    #[test]
    fn legacy_state_path_rejects_shared_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(&tracker_path, &serde_json::json!([]));
        let script = write_script(dir.path(), "unused.sh", "#!/bin/sh\nexit 0\n");
        let config = base_config(dir.path(), &tracker_path, &script);
        let workspace_root = dir.path().join("workspaces");
        fs::create_dir_all(&workspace_root).expect("workspace root");
        let old_root = dir.path().join("old-state");
        fs::create_dir_all(&old_root).expect("legacy state root");
        fs::set_permissions(&old_root, fs::Permissions::from_mode(0o755))
            .expect("make legacy state root shared");

        let result = RuntimeStateStore::open_with_paths(
            &config,
            &workspace_root,
            dir.path().join("new-state"),
            vec![old_root],
        );
        let error = match result {
            Ok(_) => panic!("shared legacy state must not be read or written"),
            Err(error) => error,
        };

        assert!(
            matches!(error, RuntimeError::RuntimeState { ref source } if source.contains("must be owned by the runtime user and private")),
            "{error}"
        );
    }
}
