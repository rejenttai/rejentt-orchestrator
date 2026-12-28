//! Isolated workspace lifecycle and hooks for Rejentt Orchestrator.
//!
//! Provides deterministic, collision-resistant workspace creation under a
//! canonical root, with symlink rejection, root-containment enforcement,
//! and bounded hook execution with guaranteed cleanup.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::process::{ProcessReaper, ProcessSupervisor, ProcessTermination};

/// Typed identifier for an isolated workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct WorkspaceId(u64);

impl WorkspaceId {
    /// Creates a new workspace identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed error domain for workspace operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceError {
    /// The workspace root does not exist or is not a directory.
    InvalidRoot {
        /// The root path that failed validation.
        root: PathBuf,
    },
    /// A symlink component was detected in the path.
    SymlinkDetected {
        /// The path containing the symlink.
        path: PathBuf,
    },
    /// The workspace already exists.
    AlreadyExists {
        /// The workspace identifier that collided.
        id: WorkspaceId,
    },
    /// The workspace does not exist.
    NotFound {
        /// The missing workspace identifier.
        id: WorkspaceId,
    },
    /// The workspace directory could not be created.
    IoError {
        /// The path that failed.
        path: PathBuf,
        /// The underlying IO error message.
        source: String,
    },
    /// Hook execution timed out.
    HookTimeout {
        /// The command that exceeded its timeout.
        command: String,
    },
    /// Hook execution failed with a non-zero exit status.
    HookFailed {
        /// The command that failed.
        command: String,
        /// The exit code, if the process terminated with one.
        exit_code: Option<i32>,
    },
    /// Hook executable resolves inside the agent-writable workspace.
    UnsafeHookExecutable {
        /// The resolved executable path.
        path: PathBuf,
    },
    /// Hook execution was cancelled through the supplied cancellation flag.
    HookCancelled {
        /// The command that was cancelled.
        command: String,
    },
    /// Hook process-group cleanup failed.
    ///
    /// The hook leader may already have exited, including successfully, before
    /// cleanup failed. Callers must not treat this error as evidence that the
    /// hook had no effect or blindly replay non-idempotent hooks; descendants
    /// in the process group may still be running. When group signaling fails,
    /// cleanup kills only the leader directly and quarantines the workspace
    /// until callers resolve the cleanup failure and explicitly confirm group
    /// cleanup via
    /// [`ProcessSupervisor::confirm_workspace_group_cleanup`]; acknowledging
    /// an unrelated deferred leader does not clear that quarantine.
    ProcessGroupCleanupFailed {
        /// The command whose process group could not be cleaned up.
        command: String,
        /// Underlying cleanup failure details.
        source: String,
    },
    /// Linux process-state observation required for supervision is unavailable.
    ProcessObservationUnavailable {
        /// Underlying observation failure details.
        source: String,
    },
    /// A deferred hook leader cleanup for this workspace has not yet been
    /// confirmed exited by the shared reaper.
    WorkspaceCleanupPending {
        /// The workspace path whose previous cleanup is still pending.
        path: PathBuf,
    },
    /// A named workspace key is not safe as a single path component.
    InvalidKey {
        /// The rejected key.
        key: String,
    },
    /// A named workspace already exists.
    AlreadyExistsKey {
        /// The colliding key.
        key: String,
    },
    /// A named workspace does not exist.
    NotFoundKey {
        /// The missing key.
        key: String,
    },
}

impl std::fmt::Display for WorkspaceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorkspaceError::InvalidRoot { root } => {
                write!(
                    f,
                    "workspace root is invalid or not a directory: {}",
                    root.display()
                )
            }
            WorkspaceError::SymlinkDetected { path } => {
                write!(f, "symlink component detected: {}", path.display())
            }
            WorkspaceError::AlreadyExists { id } => {
                write!(f, "workspace already exists: {}", id.value())
            }
            WorkspaceError::NotFound { id } => {
                write!(f, "workspace not found: {}", id.value())
            }
            WorkspaceError::IoError { path, source } => {
                write!(f, "workspace IO error at {}: {}", path.display(), source)
            }
            WorkspaceError::HookTimeout { command } => {
                write!(f, "hook execution timed out: {command}")
            }
            WorkspaceError::HookFailed { command, exit_code } => match exit_code {
                Some(code) => write!(f, "hook execution failed with exit code {code}: {command}"),
                None => write!(f, "hook execution failed: {command}"),
            },
            WorkspaceError::UnsafeHookExecutable { path } => write!(
                f,
                "hook executable is inside the agent-writable workspace: {}",
                path.display()
            ),
            WorkspaceError::HookCancelled { command } => {
                write!(f, "hook execution cancelled: {command}")
            }
            WorkspaceError::ProcessGroupCleanupFailed { command, source } => {
                write!(
                    f,
                    "hook process-group cleanup failed for {command}: {source}"
                )
            }
            WorkspaceError::ProcessObservationUnavailable { source } => {
                write!(f, "process state observation unavailable: {source}")
            }
            WorkspaceError::WorkspaceCleanupPending { path } => {
                write!(
                    f,
                    "workspace cleanup is still pending for {}",
                    path.display()
                )
            }
            WorkspaceError::InvalidKey { key } => {
                write!(f, "invalid workspace key: {key:?}")
            }
            WorkspaceError::AlreadyExistsKey { key } => {
                write!(f, "workspace already exists for key: {key}")
            }
            WorkspaceError::NotFoundKey { key } => {
                write!(f, "workspace not found for key: {key}")
            }
        }
    }
}

impl std::error::Error for WorkspaceError {}

/// Deterministic workspace directory path under `root` for `id`.
///
/// Path: `<root>/<id.value()>` — collision-resistant because `WorkspaceId`
/// values are unique per workspace. Since `root` is canonical and `id` is a
/// plain decimal string with no `..` components, the result is always
/// contained within `root`.
fn workspace_dir(root: &Path, id: WorkspaceId) -> PathBuf {
    root.join(id.value().to_string())
}

/// Validates a named workspace key so it maps to exactly one path component.
///
/// Keys must be 1..=128 bytes of ASCII letters, digits, `.`, `_` or `-`, and
/// must not be `.` or `..`. This rejects path separators and traversal.
pub fn validate_workspace_key(key: &str) -> Result<(), WorkspaceError> {
    if key.is_empty() || key.len() > 128 || key == "." || key == ".." {
        return Err(WorkspaceError::InvalidKey {
            key: key.to_string(),
        });
    }
    if !key
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        return Err(WorkspaceError::InvalidKey {
            key: key.to_string(),
        });
    }
    Ok(())
}

/// Returns true if any existing path component from `base` to `path` is a
/// symlink, or when containment cannot be verified (fail-closed).
///
/// Relative inputs are resolved against the current working directory before
/// comparison. Components below the canonical `base` are inspected without
/// resolving the components being checked.
pub fn has_symlink_in_path(base: &Path, path: &Path) -> bool {
    let Ok(base_canon) = base.canonicalize() else {
        return true;
    };
    let absolute = |candidate: &Path| -> Option<PathBuf> {
        if candidate.is_absolute() {
            Some(candidate.to_path_buf())
        } else {
            std::env::current_dir().ok().map(|cwd| cwd.join(candidate))
        }
    };
    let (Some(abs_base), Some(abs_path)) = (absolute(base), absolute(path)) else {
        return true;
    };

    let relative = if let Ok(diff) = abs_path.strip_prefix(&base_canon) {
        diff.to_path_buf()
    } else if let Ok(diff) = abs_path.strip_prefix(&abs_base) {
        diff.to_path_buf()
    } else {
        return true;
    };

    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            std::path::Component::Normal(part) => parts.push(part),
            std::path::Component::CurDir => continue,
            std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => return true,
        }
    }

    let mut current = base_canon;
    for part in parts {
        current.push(part);
        match current.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() => return true,
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => return false,
            Err(_) => return true,
        }
    }
    false
}

/// Manages isolated workspace lifecycle: create, resolve, remove, cleanup.
#[derive(Debug, Clone)]
pub struct WorkspaceManager {
    /// Canonical root directory under which all workspaces are created.
    root: PathBuf,
    /// Owned reaper shared by clones for abandoned hook cleanup handles.
    reaper: ProcessReaper,
}

impl WorkspaceManager {
    /// Creates a new manager for `root`. The root must exist and be a
    /// directory; it is canonicalized immediately. Deferred hook cleanup is
    /// owned by `supervisor`, which must outlive the manager: while it remains
    /// alive, dropping the manager only drops its borrowed reaper handle. If
    /// `supervisor` was already dropped, dropping the manager drops the last
    /// reaper handle and may join the worker while deferred hook children
    /// finish. Deployments must also ensure untrusted workers cannot modify
    /// the canonical root, its ancestors, or workspace leaves (including
    /// unlinking or replacing a leaf); containment checks and pathname
    /// operations are not bound to an open directory handle, so that
    /// deployment prerequisite (and its residual TOCTOU race, CWE-367) is not
    /// verified by the manager.
    ///
    /// When hook cleanup defers a live leader to the shared reaper, the
    /// workspace path is quarantined until the reaper confirms the leader
    /// exited; lifecycle operations on that path return
    /// [`WorkspaceError::WorkspaceCleanupPending`] while the quarantine holds.
    /// A failed process-group signal also quarantines the workspace until the
    /// caller confirms group cleanup after independently verifying no
    /// same-group process remains. Admission and lifecycle operations are
    /// serialized per workspace through a lifecycle lease shared with
    /// [`crate::codex_runner::CodexRunner::start`] and cleanup deferral
    /// publication; all components managing a workspace must share one
    /// [`ProcessSupervisor`].
    pub fn new(root: &Path, supervisor: &ProcessSupervisor) -> Result<Self, WorkspaceError> {
        let canonical = root
            .canonicalize()
            .map_err(|_e| WorkspaceError::InvalidRoot {
                root: root.to_path_buf(),
            })?;
        if !canonical.is_dir() {
            return Err(WorkspaceError::InvalidRoot {
                root: root.to_path_buf(),
            });
        }
        Ok(Self {
            root: canonical,
            reaper: supervisor.reaper(),
        })
    }

    /// Returns the canonical root path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Returns the deterministic workspace directory for `id`.
    pub fn workspace_dir(&self, id: WorkspaceId) -> PathBuf {
        workspace_dir(&self.root, id)
    }

    /// Re-verifies that the stored canonical root still resolves to itself.
    fn validate_root(&self) -> Result<(), WorkspaceError> {
        match std::fs::canonicalize(&self.root) {
            Ok(canonical) if canonical == self.root && canonical.is_dir() => Ok(()),
            _ => Err(WorkspaceError::InvalidRoot {
                root: self.root.clone(),
            }),
        }
    }

    /// Creates a workspace directory for `id`.
    ///
    /// Fails with `AlreadyExists` if the directory already exists, or with
    /// `WorkspaceCleanupPending` while a deferred hook leader for the same
    /// path has not been confirmed exited by the shared reaper.
    /// All path components are verified to stay within `root` and free of
    /// symlinks. The workspace leaf is claimed atomically with `create_dir`.
    pub fn create(&self, id: WorkspaceId) -> Result<PathBuf, WorkspaceError> {
        self.create_with_hook(id, || {})
    }

    fn create_with_hook<F>(
        &self,
        id: WorkspaceId,
        after_admission: F,
    ) -> Result<PathBuf, WorkspaceError>
    where
        F: FnOnce(),
    {
        self.validate_root()?;
        let dir = self.workspace_dir(id);
        let _workspace_lease = self.reaper.workspace_lease(&dir);
        if self.reaper.is_workspace_cleanup_pending(&dir) {
            return Err(WorkspaceError::WorkspaceCleanupPending { path: dir });
        }

        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }
        after_admission();

        match std::fs::create_dir(&dir) {
            Ok(()) => Ok(dir),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                Err(WorkspaceError::AlreadyExists { id })
            }
            Err(e) => Err(WorkspaceError::IoError {
                path: dir,
                source: e.to_string(),
            }),
        }
    }

    /// Removes the workspace directory for `id` and all its contents.
    ///
    /// Fails with `NotFound` if no workspace exists for `id`, or with
    /// `WorkspaceCleanupPending` while a deferred hook leader for the same
    /// path has not been confirmed exited by the shared reaper.
    pub fn remove(&self, id: WorkspaceId) -> Result<PathBuf, WorkspaceError> {
        self.remove_with_hook(id, || {})
    }

    fn remove_with_hook<F>(
        &self,
        id: WorkspaceId,
        after_admission: F,
    ) -> Result<PathBuf, WorkspaceError>
    where
        F: FnOnce(),
    {
        self.validate_root()?;
        let dir = self.workspace_dir(id);
        let _workspace_lease = self.reaper.workspace_lease(&dir);
        if self.reaper.is_workspace_cleanup_pending(&dir) {
            return Err(WorkspaceError::WorkspaceCleanupPending { path: dir });
        }

        if !dir.exists() {
            return Err(WorkspaceError::NotFound { id });
        }

        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }
        after_admission();

        std::fs::remove_dir_all(&dir).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                WorkspaceError::NotFound { id }
            } else {
                WorkspaceError::IoError {
                    path: dir.clone(),
                    source: e.to_string(),
                }
            }
        })?;

        Ok(dir)
    }

    /// Returns the deterministic workspace directory for a validated named
    /// key.
    pub fn workspace_dir_named(&self, key: &str) -> Result<PathBuf, WorkspaceError> {
        validate_workspace_key(key)?;
        Ok(self.root.join(key))
    }

    /// Creates a named workspace directory under the canonical root.
    ///
    /// Fails with `InvalidKey` for unsafe keys, `AlreadyExistsKey` if the
    /// directory already exists, and `WorkspaceCleanupPending` while the same
    /// path is quarantined. Containment and symlink checks match
    /// [`WorkspaceManager::create`].
    pub fn create_named(&self, key: &str) -> Result<PathBuf, WorkspaceError> {
        validate_workspace_key(key)?;
        self.validate_root()?;
        let dir = self.root.join(key);
        let _workspace_lease = self.reaper.workspace_lease(&dir);
        if self.reaper.is_workspace_cleanup_pending(&dir) {
            return Err(WorkspaceError::WorkspaceCleanupPending { path: dir });
        }
        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }
        match std::fs::create_dir(&dir) {
            Ok(()) => Ok(dir),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                Err(WorkspaceError::AlreadyExistsKey {
                    key: key.to_string(),
                })
            }
            Err(e) => Err(WorkspaceError::IoError {
                path: dir,
                source: e.to_string(),
            }),
        }
    }

    /// Removes a named workspace and all its contents.
    ///
    /// Fails with `InvalidKey` for unsafe keys, `NotFoundKey` if absent, and
    /// `WorkspaceCleanupPending` while the path is quarantined.
    pub fn remove_named(&self, key: &str) -> Result<PathBuf, WorkspaceError> {
        validate_workspace_key(key)?;
        self.validate_root()?;
        let dir = self.root.join(key);
        let _workspace_lease = self.reaper.workspace_lease(&dir);
        if self.reaper.is_workspace_cleanup_pending(&dir) {
            return Err(WorkspaceError::WorkspaceCleanupPending { path: dir });
        }
        if !dir.exists() {
            return Err(WorkspaceError::NotFoundKey {
                key: key.to_string(),
            });
        }
        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }
        std::fs::remove_dir_all(&dir).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                WorkspaceError::NotFoundKey {
                    key: key.to_string(),
                }
            } else {
                WorkspaceError::IoError {
                    path: dir.clone(),
                    source: e.to_string(),
                }
            }
        })?;
        Ok(dir)
    }

    /// Runs a hook inside a named workspace with the same supervision and
    /// cancellation semantics as [`WorkspaceManager::run_hook_cancellable`].
    pub fn run_hook_named_cancellable(
        &self,
        key: &str,
        command: &str,
        args: &[&str],
        timeout: Duration,
        cancel: &AtomicBool,
    ) -> Result<(), WorkspaceError> {
        validate_workspace_key(key)?;
        let dir = self.root.join(key);
        self.run_hook_in_dir(
            &dir,
            command,
            args,
            timeout,
            cancel,
            WorkspaceError::NotFoundKey {
                key: key.to_string(),
            },
        )
    }

    /// Runs a hook inside a named workspace (non-cancellable wrapper).
    pub fn run_hook_named(
        &self,
        key: &str,
        command: &str,
        args: &[&str],
        timeout: Duration,
    ) -> Result<(), WorkspaceError> {
        self.run_hook_named_cancellable(key, command, args, timeout, &AtomicBool::new(false))
    }

    /// Runs `command` with `args` inside the workspace for `id`, bounded by
    /// `timeout`. The working directory is the workspace directory. All
    /// stdio is discarded; no shell is invoked, so untrusted input cannot
    /// perform shell interpolation. The hook runs in its own process group
    /// with a sanitized environment. Cleanup signals the whole process group
    /// and attempts a bounded reap of the hook leader on completion, timeout,
    /// cancellation, or error; cleanup failures are reported rather than
    /// ignored. If the reap deadline expires, the live leader is transferred
    /// to the shared reaper and cleanup returns `ProcessGroupCleanupFailed`
    /// before the leader is reaped, with the workspace quarantined until the
    /// reaper confirms exit. If group signaling fails, cleanup attempts to
    /// kill only the leader directly; same-group descendants may remain
    /// unsignaled, and the workspace is quarantined until callers resolve the
    /// failure and explicitly confirm group cleanup. Cleanup does not wait
    /// for same-group descendants to exit: background work left in the group
    /// is signaled before returning but may still be shutting down. Reaping
    /// the leader does not confirm descendant exit. An integration that needs
    /// background work to finish must join it inside the hook or transfer
    /// ownership to a separately managed service. Operations are rejected
    /// with `WorkspaceCleanupPending` while this workspace remains
    /// quarantined.
    pub fn run_hook(
        &self,
        id: WorkspaceId,
        command: &str,
        args: &[&str],
        timeout: Duration,
    ) -> Result<(), WorkspaceError> {
        self.run_hook_cancellable(id, command, args, timeout, &AtomicBool::new(false))
    }

    /// Runs a workspace hook like [`WorkspaceManager::run_hook`], checking
    /// `cancel` before spawning and between bounded polling intervals.
    /// Cancellation terminates the hook's process group and returns
    /// [`WorkspaceError::HookCancelled`]; an already-set flag avoids starting
    /// the hook at all. The same group-lifetime policy applies: cleanup
    /// attempts group signaling and a bounded leader reap, may return
    /// `ProcessGroupCleanupFailed` before the leader is reaped when the reap
    /// deadline expires (transferring the leader to the reaper and keeping
    /// the workspace quarantined until acknowledgment), and on group-signal
    /// failure kills only the leader directly and quarantines the workspace
    /// until the failure is explicitly resolved. Cleanup signals background
    /// work left in the hook's process group before returning but does not
    /// wait for descendants to exit.
    pub fn run_hook_cancellable(
        &self,
        id: WorkspaceId,
        command: &str,
        args: &[&str],
        timeout: Duration,
        cancel: &AtomicBool,
    ) -> Result<(), WorkspaceError> {
        self.validate_root()?;
        let dir = self.workspace_dir(id);
        self.run_hook_in_dir(
            &dir,
            command,
            args,
            timeout,
            cancel,
            WorkspaceError::NotFound { id },
        )
    }

    fn run_hook_in_dir(
        &self,
        dir: &Path,
        command: &str,
        args: &[&str],
        timeout: Duration,
        cancel: &AtomicBool,
        not_found: WorkspaceError,
    ) -> Result<(), WorkspaceError> {
        self.validate_root()?;
        let dir = dir.to_path_buf();
        let _workspace_lease = self.reaper.workspace_lease(&dir);
        if self.reaper.is_workspace_cleanup_pending(&dir) {
            return Err(WorkspaceError::WorkspaceCleanupPending { path: dir });
        }

        if !dir.exists() {
            return Err(not_found);
        }

        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }
        let resolved_commands = resolve_hook_executable_candidates(command, &dir)?;
        if resolved_commands.is_empty() {
            return Err(WorkspaceError::IoError {
                path: PathBuf::from(command),
                source: "hook executable was not found or is not executable".to_string(),
            });
        }

        if cancel.load(Ordering::Relaxed) {
            return Err(WorkspaceError::HookCancelled {
                command: command.to_string(),
            });
        }

        if let Err(source) = crate::process::ensure_process_observation() {
            return Err(WorkspaceError::ProcessObservationUnavailable {
                source: source.to_string(),
            });
        }

        let spawned = spawn_hook_candidate(&resolved_commands, command, |resolved_command| {
            let mut process = Command::new(resolved_command);
            process
                .args(args)
                .current_dir(&dir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            crate::process::start_process_group(&mut process);
            crate::process::apply_sanitized_env(&mut process);
            process.spawn()
        })?;
        let pid = spawned.id();
        let mut child = Some(spawned);
        let start = Instant::now();

        loop {
            if cancel.load(Ordering::Relaxed) {
                let termination = terminate_hook_child(&mut child, &self.reaper, &dir);
                if let Some(source) = termination.cleanup_error {
                    return Err(WorkspaceError::ProcessGroupCleanupFailed {
                        command: command.to_string(),
                        source: format!("hook cancelled but cleanup failed: {source}"),
                    });
                }
                return Err(WorkspaceError::HookCancelled {
                    command: command.to_string(),
                });
            }

            match crate::process::unreaped_child_exited(pid) {
                Ok(true) => {
                    // The leader is an unreaped zombie, so its PID and process
                    // group remain reserved while the group is signaled.
                    let termination = terminate_hook_child(&mut child, &self.reaper, &dir);
                    if let Some(source) = termination.cleanup_error {
                        return Err(WorkspaceError::ProcessGroupCleanupFailed {
                            command: command.to_string(),
                            source,
                        });
                    }
                    let Some(status) = termination.status else {
                        return Err(WorkspaceError::IoError {
                            path: PathBuf::from(command),
                            source: "hook child status unavailable after wait".to_string(),
                        });
                    };
                    if status.success() {
                        return Ok(());
                    }
                    return Err(WorkspaceError::HookFailed {
                        command: command.to_string(),
                        exit_code: status.code(),
                    });
                }
                Ok(false) => {
                    if start.elapsed() >= timeout {
                        let termination = terminate_hook_child(&mut child, &self.reaper, &dir);
                        if let Some(source) = termination.cleanup_error {
                            return Err(WorkspaceError::ProcessGroupCleanupFailed {
                                command: command.to_string(),
                                source: format!("hook timed out but cleanup failed: {source}"),
                            });
                        }
                        return Err(WorkspaceError::HookTimeout {
                            command: command.to_string(),
                        });
                    }
                    thread::sleep(Duration::from_millis(20));
                }
                Err(error) => {
                    let termination = terminate_hook_child(&mut child, &self.reaper, &dir);
                    if let Some(cleanup_error) = termination.cleanup_error {
                        return Err(WorkspaceError::ProcessGroupCleanupFailed {
                            command: command.to_string(),
                            source: format!(
                                "hook observation failed: {error}; cleanup failed: {cleanup_error}"
                            ),
                        });
                    }
                    return Err(WorkspaceError::IoError {
                        path: PathBuf::from(command),
                        source: format!("failed to observe hook process: {error}"),
                    });
                }
            }
        }
    }
}

/// Terminates a hook leader and transfers late reaping to the manager reaper.
fn terminate_hook_child(
    child: &mut Option<Child>,
    reaper: &ProcessReaper,
    workspace: &Path,
) -> ProcessTermination {
    match child.take() {
        Some(owned) => {
            crate::process::terminate_child_process_for_workspace(owned, reaper, Some(workspace))
        }
        None => ProcessTermination {
            status: None,
            cleanup_error: Some("hook child handle was already consumed".to_string()),
        },
    }
}

fn resolve_hook_executable_candidates(
    command: &str,
    workspace: &Path,
) -> Result<Vec<PathBuf>, WorkspaceError> {
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    resolve_hook_executable_candidates_from(command, workspace, &path_var)
}

fn resolve_hook_executable_candidates_from(
    command: &str,
    workspace: &Path,
    path_var: &std::ffi::OsStr,
) -> Result<Vec<PathBuf>, WorkspaceError> {
    let workspace = workspace
        .canonicalize()
        .map_err(|error| WorkspaceError::IoError {
            path: workspace.to_path_buf(),
            source: format!("failed to resolve hook workspace: {error}"),
        })?;
    let command_path = Path::new(command);
    let candidates: Vec<PathBuf> = if command_path.is_absolute() {
        vec![command_path.to_path_buf()]
    } else if command_path.components().count() > 1 {
        vec![workspace.join(command_path)]
    } else {
        std::env::split_paths(path_var)
            .map(|entry| {
                let entry = if entry.is_absolute() {
                    entry
                } else {
                    workspace.join(entry)
                };
                entry.join(command_path)
            })
            .collect()
    };

    let mut resolved_candidates = Vec::new();
    for candidate in candidates {
        let Ok(resolved) = candidate.canonicalize() else {
            continue;
        };
        let Ok(metadata) = resolved.metadata() else {
            continue;
        };
        if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
            continue;
        }
        if resolved.starts_with(&workspace) {
            if resolved_candidates.is_empty() {
                return Err(WorkspaceError::UnsafeHookExecutable { path: resolved });
            }
            break;
        }
        resolved_candidates.push(resolved);
    }
    Ok(resolved_candidates)
}

fn should_fallback_hook_spawn(error: &std::io::Error, candidate_count: usize) -> bool {
    candidate_count > 1
        && matches!(
            error.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
        )
}

fn spawn_hook_candidate(
    candidates: &[PathBuf],
    command: &str,
    mut spawn: impl FnMut(&Path) -> Result<Child, std::io::Error>,
) -> Result<Child, WorkspaceError> {
    let mut last_spawn_error = None;
    for candidate in candidates {
        match spawn(candidate) {
            Ok(child) => return Ok(child),
            Err(error) if should_fallback_hook_spawn(&error, candidates.len()) => {
                last_spawn_error = Some(error);
            }
            Err(error) => {
                return Err(WorkspaceError::IoError {
                    path: PathBuf::from(command),
                    source: error.to_string(),
                });
            }
        }
    }
    Err(WorkspaceError::IoError {
        path: PathBuf::from(command),
        source: last_spawn_error.map_or_else(
            || "hook executable could not be started".to_string(),
            |error| error.to_string(),
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::Arc;
    use std::time::Duration;

    fn temp_root() -> PathBuf {
        std::env::temp_dir().join(format!("orc-workspace-test-{}", std::process::id()))
    }

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        let mut permissions = fs::metadata(&path).expect("script metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("make script executable");
        path
    }

    fn wait_for_file(path: &Path, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if path.exists() {
                return true;
            }
            thread::sleep(Duration::from_millis(10));
        }
        path.exists()
    }

    fn read_pid_file(path: &Path) -> u32 {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(text) = fs::read_to_string(path)
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                return pid;
            }
            assert!(
                Instant::now() < deadline,
                "pid file was not populated: {}",
                path.display()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_for_process_exit(pid: u32, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            match crate::process::process_status(pid) {
                Ok(
                    crate::process::ProcessStatus::Exited | crate::process::ProcessStatus::Missing,
                ) => {
                    return true;
                }
                Ok(crate::process::ProcessStatus::Running) | Err(_) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

    #[test]
    fn create_and_remove_workspace() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        assert!(dir.exists());
        assert_eq!(dir, manager.workspace_dir(id));

        manager.remove(id).unwrap();
        assert!(!dir.exists());
    }

    #[test]
    fn create_duplicate_workspace_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let id = WorkspaceId::new(2);
        manager.create(id).unwrap();
        let result = manager.create(id);
        assert!(matches!(result, Err(WorkspaceError::AlreadyExists { .. })));
    }

    #[test]
    fn path_traversal_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let _manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        // Path that would escape the root — canonicalize fails because it
        // doesn't exist, but workspace_dir is always under root by
        // construction, so this test verifies the invariant holds via
        // create with a normal id.
        let id = WorkspaceId::new(3);
        let dir = WorkspaceManager::new(&root, &supervisor)
            .unwrap()
            .create(id)
            .unwrap();
        assert!(dir.starts_with(&root));
        WorkspaceManager::new(&root, &supervisor)
            .unwrap()
            .remove(id)
            .unwrap();
    }

    #[test]
    fn symlink_component_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let _manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let target = temp_root().join("outside_target");
        fs::create_dir_all(&target).unwrap();

        let link = root.join("evil_link");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        // Creating a workspace whose path goes through the symlink should fail.
        // Workspace paths are always root.join(id), so verify the shared guard
        // rejects the symlink component directly.
        assert!(has_symlink_in_path(&root, &link));
        assert!(has_symlink_in_path(&root, &link.join("some_workspace")));
    }

    #[test]
    fn has_symlink_in_path_handles_absolute_and_cwd_relative_paths() {
        let base_dir = tempfile::tempdir().expect("temp base fixture");
        let target_dir = tempfile::tempdir().expect("temp target fixture");
        let base = base_dir.path().join("base");
        fs::create_dir_all(&base).unwrap();
        let link = base.join("link");
        std::os::unix::fs::symlink(target_dir.path(), &link).unwrap();
        assert!(has_symlink_in_path(&base, &link));
        assert!(has_symlink_in_path(&base, &link.join("child")));
        assert!(!has_symlink_in_path(&base, &base.join("missing")));
        assert!(has_symlink_in_path(
            &base,
            &base.join("missing").join("..").join("child")
        ));

        let cwd_fixture = tempfile::Builder::new()
            .prefix("orc-workspace-rel-")
            .tempdir_in(".")
            .expect("temp cwd fixture");
        let cwd = std::env::current_dir().expect("current working directory");
        let rel_base = match cwd_fixture.path().strip_prefix(&cwd) {
            Ok(relative) => relative.to_path_buf(),
            Err(_) => cwd_fixture.path().to_path_buf(),
        };
        assert!(rel_base.is_relative());
        let rel_link = rel_base.join("link");
        std::os::unix::fs::symlink(target_dir.path(), &rel_link).unwrap();
        assert!(has_symlink_in_path(&rel_base, &rel_link));
        assert!(has_symlink_in_path(&rel_base, &rel_link.join("child")));
        assert!(!has_symlink_in_path(&rel_base, &rel_base.join("missing")));
        assert!(has_symlink_in_path(
            &rel_base,
            &rel_base.join("missing").join("..").join("child")
        ));
    }

    #[test]
    fn workspace_under_root_is_allowed() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let id = WorkspaceId::new(4);
        let dir = manager.create(id).unwrap();
        assert!(dir.starts_with(&root));
        manager.remove(id).unwrap();
    }

    #[test]
    fn remove_missing_workspace_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let result = manager.remove(WorkspaceId::new(999));
        assert!(matches!(result, Err(WorkspaceError::NotFound { .. })));
    }

    #[test]
    fn hook_runs_and_succeeds() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let id = WorkspaceId::new(5);
        manager.create(id).unwrap();

        let marker = manager.workspace_dir(id).join("marker.txt");

        let result = manager.run_hook(
            id,
            "sh",
            &["-c", "echo hello > marker.txt"],
            Duration::from_secs(5),
        );
        assert!(result.is_ok());
        assert!(marker.exists());

        manager.remove(id).unwrap();
    }

    #[test]
    fn workspace_local_hook_executable_is_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("create root");
        let manager = WorkspaceManager::new(root.path(), &supervisor).expect("manager");
        let id = WorkspaceId::new(8);
        let workspace = manager.create(id).expect("workspace");
        let hook = workspace.join("cleanup.sh");
        fs::write(&hook, "#!/bin/sh\ntouch escaped-hook-ran\n").expect("hook");
        let mut permissions = fs::metadata(&hook).expect("hook metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&hook, permissions).expect("hook permissions");

        let result = manager.run_hook(
            id,
            hook.to_str().expect("UTF-8 hook path"),
            &[],
            Duration::from_secs(2),
        );
        assert!(
            matches!(result, Err(WorkspaceError::UnsafeHookExecutable { .. })),
            "workspace-local executable should be rejected: {result:?}"
        );
        assert!(!workspace.join("escaped-hook-ran").exists());
    }

    #[test]
    fn hook_resolution_keeps_later_path_candidate_after_missing_interpreter() {
        let dir = tempfile::tempdir().expect("tempdir");
        let workspace = dir.path().join("workspace");
        let first = dir.path().join("first-bin");
        let second = dir.path().join("second-bin");
        fs::create_dir_all(&workspace).expect("workspace");
        fs::create_dir_all(&first).expect("first PATH directory");
        fs::create_dir_all(&second).expect("second PATH directory");
        let broken = write_script(&first, "hook", "#!/rejentt-missing-interpreter\nexit 0\n");
        let valid = write_script(&second, "hook", "#!/bin/sh\nexit 0\n");
        let path = std::env::join_paths([&first, &second]).expect("PATH value");

        let candidates = resolve_hook_executable_candidates_from("hook", &workspace, &path)
            .expect("resolve PATH candidates");

        assert_eq!(candidates, vec![broken, valid.clone()]);
        let error = Command::new(&candidates[0])
            .spawn()
            .expect_err("missing interpreter prevents the first candidate from starting");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        let status = Command::new(&candidates[1])
            .status()
            .expect("later candidate starts");
        assert!(status.success());
    }

    #[test]
    fn hook_spawn_falls_back_after_candidate_permission_denial() {
        let dir = tempfile::tempdir().expect("tempdir");
        let valid = write_script(dir.path(), "valid-hook", "#!/bin/sh\nexit 0\n");
        let denied = dir.path().join("permission-denied-hook");
        let candidates = vec![denied.clone(), valid.clone()];
        let mut attempted = Vec::new();

        let mut child = spawn_hook_candidate(&candidates, "hook", |candidate| {
            attempted.push(candidate.to_path_buf());
            if candidate == denied {
                Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
            } else {
                Command::new(candidate).spawn()
            }
        })
        .expect("a permission-denied candidate must not hide a later usable candidate");

        assert_eq!(attempted, candidates);
        assert!(child.wait().expect("wait for fallback hook").success());
    }

    #[test]
    fn trusted_hook_path_candidate_ignores_later_workspace_candidate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let workspace = dir.path().join("workspaces/issue");
        let trusted = dir.path().join("trusted-bin");
        fs::create_dir_all(&workspace).expect("workspace");
        fs::create_dir_all(&trusted).expect("trusted PATH directory");
        let trusted_hook = write_script(&trusted, "hook", "#!/bin/sh\nexit 0\n");
        write_script(&workspace, "hook", "#!/bin/sh\nexit 99\n");
        let path = std::env::join_paths([&trusted, &workspace]).expect("PATH value");

        let candidates = resolve_hook_executable_candidates_from("hook", &workspace, &path)
            .expect("a later workspace candidate must not reject an earlier trusted candidate");

        assert_eq!(candidates, vec![trusted_hook]);
    }

    #[test]
    fn workspace_hook_path_candidate_blocks_later_trusted_candidate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let workspace = dir.path().join("workspaces/issue");
        let trusted = dir.path().join("trusted-bin");
        fs::create_dir_all(&workspace).expect("workspace");
        fs::create_dir_all(&trusted).expect("trusted PATH directory");
        write_script(&workspace, "hook", "#!/bin/sh\nexit 99\n");
        write_script(&trusted, "hook", "#!/bin/sh\nexit 0\n");
        let path = std::env::join_paths([&workspace, &trusted]).expect("PATH value");

        let result = resolve_hook_executable_candidates_from("hook", &workspace, &path);

        assert!(
            matches!(result, Err(WorkspaceError::UnsafeHookExecutable { .. })),
            "workspace-local command must not be bypassed: {result:?}"
        );
    }

    #[test]
    fn hook_timeout_detected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let id = WorkspaceId::new(6);
        manager.create(id).unwrap();

        // `sleep 10` should exceed a 1-second timeout.
        let result = manager.run_hook(id, "sleep", &["10"], Duration::from_secs(1));
        assert!(matches!(result, Err(WorkspaceError::HookTimeout { .. })));

        manager.remove(id).unwrap();
    }

    #[test]
    fn hook_cleanup_after_timeout() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

        let id = WorkspaceId::new(7);
        manager.create(id).unwrap();

        // Start a long-running hook, let it time out, then verify the
        // workspace directory still exists and can be cleaned up.
        let _ = manager.run_hook(id, "sleep", &["10"], Duration::from_secs(1));

        // Workspace should still be intact and removable.
        let dir = manager.workspace_dir(id);
        assert!(dir.exists());
        manager.remove(id).unwrap();
        assert!(!dir.exists());
    }

    #[test]
    fn hook_drains_high_volume_stdout_and_stderr() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root().join("high-volume");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        manager.create(id).unwrap();

        let result = manager.run_hook(
            id,
            "/bin/sh",
            &[
                "-c",
                "head -c 1048576 /dev/zero; head -c 1048576 /dev/zero >&2",
            ],
            Duration::from_secs(5),
        );
        assert!(result.is_ok(), "high-volume hook failed: {result:?}");
        manager.remove(id).unwrap();
    }

    #[test]
    fn hook_already_cancelled_does_not_spawn() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        let cancel = AtomicBool::new(true);

        let result = manager.run_hook_cancellable(
            id,
            "/bin/sh",
            &["-c", "echo ran > marker.txt"],
            Duration::from_secs(1),
            &cancel,
        );
        assert!(matches!(result, Err(WorkspaceError::HookCancelled { .. })));
        assert!(
            !dir.join("marker.txt").exists(),
            "already-cancelled hook should not spawn"
        );
    }

    #[test]
    fn hook_timeout_terminates_process_group_descendants() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf started > started.txt
sleep 5
"#;

        let manager_thread = manager.clone();
        let handle = thread::spawn(move || {
            manager_thread.run_hook(id, "/bin/sh", &["-c", script], Duration::from_millis(1200))
        });
        assert!(
            wait_for_file(&dir.join("started.txt"), Duration::from_secs(2)),
            "hook descendant should start before timeout"
        );
        let leader_pid = read_pid_file(&dir.join("leader.pid"));
        let descendant_pid = read_pid_file(&dir.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the hook leader"
        );
        assert!(
            crate::process::process_is_running(descendant_pid),
            "descendant should be running before hook timeout"
        );

        let result = handle.join().expect("hook thread should not panic");
        assert!(matches!(result, Err(WorkspaceError::HookTimeout { .. })));
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived hook timeout"
        );
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "hook leader survived timeout cleanup"
        );
    }

    #[test]
    fn hook_cancellation_terminates_process_group_descendants() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf started > started.txt
sleep 5
"#;

        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_thread = Arc::clone(&cancel);
        let manager_thread = manager.clone();
        let handle = thread::spawn(move || {
            manager_thread.run_hook_cancellable(
                id,
                "/bin/sh",
                &["-c", script],
                Duration::from_secs(10),
                &cancel_thread,
            )
        });
        assert!(
            wait_for_file(&dir.join("started.txt"), Duration::from_secs(2)),
            "hook descendant should start before cancellation"
        );
        let leader_pid = read_pid_file(&dir.join("leader.pid"));
        let descendant_pid = read_pid_file(&dir.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the hook leader"
        );
        assert!(
            crate::process::process_is_running(descendant_pid),
            "descendant should be running before cancellation"
        );

        cancel.store(true, Ordering::SeqCst);
        let result = handle.join().expect("hook thread should not panic");
        assert!(matches!(result, Err(WorkspaceError::HookCancelled { .. })));
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived hook cancellation"
        );
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "hook leader survived cancellation cleanup"
        );
    }

    #[test]
    fn hook_completion_terminates_process_group_descendants() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
exit 0
"#;

        manager
            .run_hook(id, "/bin/sh", &["-c", script], Duration::from_secs(3))
            .expect("hook should complete");
        let leader_pid = read_pid_file(&dir.join("leader.pid"));
        let descendant_pid = read_pid_file(&dir.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the hook leader"
        );
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived hook completion"
        );
    }

    #[test]
    fn root_replaced_by_symlink_after_init_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root().join("root-replaced");
        let backup = temp_root().join("root-replaced-backup");
        let outside = temp_root().join("root-replaced-outside");
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&backup);
        let _ = fs::remove_dir_all(&outside);
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        manager.create(id).unwrap();

        fs::rename(&root, &backup).unwrap();
        fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, &root).unwrap();

        assert!(matches!(
            manager.create(WorkspaceId::new(2)),
            Err(WorkspaceError::InvalidRoot { .. })
        ));
        assert!(!outside.join("2").exists());
        assert!(matches!(
            manager.remove(id),
            Err(WorkspaceError::InvalidRoot { .. })
        ));
        assert!(matches!(
            manager.run_hook(id, "/bin/true", &[], Duration::from_secs(1)),
            Err(WorkspaceError::InvalidRoot { .. })
        ));

        fs::remove_file(&root).unwrap();
        let _ = fs::remove_dir_all(&outside);
        let _ = fs::remove_dir_all(&backup);
    }

    #[test]
    fn concurrent_create_same_id_allows_one_success() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = temp_root().join("concurrent");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root, &supervisor).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let manager = manager.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                manager.create(WorkspaceId::new(1))
            }));
        }
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().expect("thread should not panic"))
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(WorkspaceError::AlreadyExists { .. })))
                .count(),
            1
        );
    }

    #[test]
    fn dropping_manager_keeps_supervisor_reaper_alive() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let (child, gate) =
            crate::process::spawn_release_gated_test_child().expect("release-gated child");
        let pid = child.id();
        supervisor.reaper().defer(child);

        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let manager_drop = thread::spawn(move || {
            drop(manager);
            let _ = dropped_tx.send(());
        });
        dropped_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("dropping a manager must not join the shared reaper while child is held");
        manager_drop
            .join()
            .expect("manager drop thread should not panic");
        assert!(
            matches!(
                crate::process::process_status(pid),
                Ok(crate::process::ProcessStatus::Running)
            ),
            "deferred child should remain held while the supervisor survives"
        );

        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let shutdown = thread::spawn(move || {
            drop(supervisor);
            let _ = shutdown_tx.send(());
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            shutdown_rx.try_recv().is_err(),
            "supervisor shutdown should wait for the held child"
        );
        gate.release();
        shutdown_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("supervisor shutdown should return after reaping the deferred child");
        shutdown
            .join()
            .expect("supervisor drop thread should not panic");
        assert!(
            matches!(
                crate::process::process_status(pid),
                Ok(crate::process::ProcessStatus::Missing)
            ),
            "deferred child should be reaped before supervisor shutdown returns"
        );
    }

    #[test]
    fn deferred_leader_quarantines_workspace_until_reaped() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        let (child, gate) =
            crate::process::spawn_release_gated_test_child().expect("release-gated child");
        manager.reaper.defer_for_workspace(child, &dir);

        assert!(matches!(
            manager.create(id),
            Err(WorkspaceError::WorkspaceCleanupPending { .. })
        ));
        assert!(matches!(
            manager.remove(id),
            Err(WorkspaceError::WorkspaceCleanupPending { .. })
        ));
        assert!(matches!(
            manager.run_hook(id, "/bin/true", &[], Duration::from_secs(1)),
            Err(WorkspaceError::WorkspaceCleanupPending { .. })
        ));

        gate.release();
        assert!(
            supervisor
                .wait_for_workspace_cleanup(&dir, Duration::from_secs(2), None)
                .expect("workspace identity should resolve"),
            "reaper should acknowledge deferred cleanup"
        );
        manager
            .remove(id)
            .expect("workspace should be reusable after acknowledgement");
    }

    #[test]
    fn workspace_admission_is_serialized_with_cleanup_deferral() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        let id = WorkspaceId::new(9);
        let dir = manager.create(id).expect("create workspace");
        let (child, gate) =
            crate::process::spawn_release_gated_test_child().expect("release-gated child");

        let reaper = supervisor.reaper();
        let defer_dir = dir.clone();
        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let (attempt_tx, attempt_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let defer_thread = thread::spawn(move || {
            start_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("test should start deferral");
            attempt_tx
                .send(())
                .expect("test should observe deferral attempt");
            reaper.defer_for_workspace(child, &defer_dir);
            let _ = done_tx.send(());
        });

        let removed = manager
            .remove_with_hook(id, move || {
                start_tx.send(()).expect("start deferral thread");
                attempt_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("cleanup thread should reach deferral publication");
                assert!(
                    done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
                    "deferral publication must wait for the admission lease"
                );
            })
            .expect("removal should complete while holding the lifecycle lease");
        assert_eq!(removed, dir);
        defer_thread
            .join()
            .expect("deferral thread should not panic after lease release");
        assert!(
            supervisor.is_workspace_cleanup_pending(&dir),
            "deferral published after removal should quarantine the workspace"
        );
        assert!(matches!(
            manager.create(id),
            Err(WorkspaceError::WorkspaceCleanupPending { .. })
        ));

        gate.release();
        assert!(
            supervisor
                .wait_for_workspace_cleanup(&dir, Duration::from_secs(2), None)
                .expect("workspace identity should resolve"),
            "reaper should acknowledge deferred cleanup"
        );
        manager
            .create(id)
            .expect("workspace should be reusable after cleanup acknowledgment");
    }

    #[test]
    fn invalid_root_rejected() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let missing = temp_root().join("does_not_exist");
        let result = WorkspaceManager::new(&missing, &supervisor);
        assert!(matches!(result, Err(WorkspaceError::InvalidRoot { .. })));
    }
    #[test]
    fn named_workspace_lifecycle_validation_and_hooks() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let root = tempfile::tempdir().expect("temp root fixture");
        let manager = WorkspaceManager::new(root.path(), &supervisor).unwrap();
        assert!(matches!(
            manager.create_named("../escape"),
            Err(WorkspaceError::InvalidKey { .. })
        ));
        assert!(matches!(
            manager.create_named("."),
            Err(WorkspaceError::InvalidKey { .. })
        ));
        assert!(matches!(
            manager.workspace_dir_named("a/b"),
            Err(WorkspaceError::InvalidKey { .. })
        ));

        let dir = manager.create_named("issue-1_ok").expect("create named");
        assert_eq!(
            dir,
            manager
                .workspace_dir_named("issue-1_ok")
                .expect("named path")
        );
        assert!(matches!(
            manager.create_named("issue-1_ok"),
            Err(WorkspaceError::AlreadyExistsKey { .. })
        ));
        manager
            .run_hook_named(
                "issue-1_ok",
                "/bin/sh",
                &["-c", "printf hook > marker"],
                Duration::from_secs(2),
            )
            .expect("named hook");
        assert_eq!(
            fs::read_to_string(dir.join("marker")).expect("marker"),
            "hook"
        );

        let cancelled = AtomicBool::new(true);
        assert!(matches!(
            manager.run_hook_named_cancellable(
                "issue-1_ok",
                "/bin/sh",
                &["-c", "touch should-not-exist"],
                Duration::from_secs(1),
                &cancelled,
            ),
            Err(WorkspaceError::HookCancelled { .. })
        ));
        assert!(!dir.join("should-not-exist").exists());

        manager.remove_named("issue-1_ok").expect("remove named");
        assert!(!dir.exists());
        assert!(matches!(
            manager.remove_named("issue-1_ok"),
            Err(WorkspaceError::NotFoundKey { .. })
        ));

        let outside = tempfile::tempdir().expect("outside fixture");
        std::os::unix::fs::symlink(outside.path(), root.path().join("linked")).expect("symlink");
        assert!(matches!(
            manager.create_named("linked"),
            Err(WorkspaceError::SymlinkDetected { .. })
        ));
        assert!(matches!(
            manager.remove_named("linked"),
            Err(WorkspaceError::SymlinkDetected { .. })
        ));
        assert!(
            outside.path().exists(),
            "symlink target must not be removed"
        );
    }
}
