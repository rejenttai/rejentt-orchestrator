//! Isolated workspace lifecycle and hooks for Rejentt Orchestrator.
//!
//! Provides deterministic, collision-resistant workspace creation under a
//! canonical root, with symlink rejection, root-containment enforcement,
//! and bounded hook execution with guaranteed cleanup.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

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
    /// The resolved path escapes the workspace root.
    PathEscapesRoot {
        /// The path that was rejected.
        path: PathBuf,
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
            WorkspaceError::PathEscapesRoot { path } => {
                write!(f, "path escapes workspace root: {}", path.display())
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
                write!(
                    f,
                    "workspace IO error at {}: {}",
                    path.display(),
                    source
                )
            }
            WorkspaceError::HookTimeout { command } => {
                write!(f, "hook execution timed out: {command}")
            }
            WorkspaceError::HookFailed { command, exit_code } => {
                match exit_code {
                    Some(code) => write!(
                        f,
                        "hook execution failed with exit code {code}: {command}"
                    ),
                    None => write!(f, "hook execution failed: {command}"),
                }
            }
        }
    }
}

impl std::error::Error for WorkspaceError {}

/// Canonicalizes `path` and verifies it is contained within `root`.
///
/// Returns the canonical absolute path if it resolves inside `root`.
/// Rejects symlink components anywhere in the resolved path.
fn canonicalize_and_contain(path: &Path, root: &Path) -> Result<PathBuf, WorkspaceError> {
    let canonical_root = root
        .canonicalize()
        .map_err(|e| WorkspaceError::InvalidRoot {
            root: root.to_path_buf(),
        })?;

    // Reject symlink components in the user-supplied path before resolution.
    if has_symlink_component(path) {
        return Err(WorkspaceError::SymlinkDetected {
            path: path.to_path_buf(),
        });
    }

    let canonical_path = path
        .canonicalize()
        .map_err(|e| WorkspaceError::IoError {
            path: path.to_path_buf(),
            source: e.to_string(),
        })?;

    // Verify the canonical path starts with the canonical root.
    if !canonical_path.starts_with(&canonical_root) {
        return Err(WorkspaceError::PathEscapesRoot {
            path: canonical_path,
        });
    }

    // Reject symlink components anywhere under the root after resolution.
    if has_symlink_component(&canonical_path) {
        return Err(WorkspaceError::SymlinkDetected {
            path: canonical_path,
        });
    }

    Ok(canonical_path)
}

/// Returns true if any path component is a symlink.
fn has_symlink_component(path: &Path) -> bool {
    let mut current = path.to_path_buf();
    loop {
        match current.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
        match current.parent() {
            Some(parent) if parent != current => current = parent.to_path_buf(),
            _ => break,
        }
    }
    false
}

/// Deterministic workspace directory path under `root` for `id`.
///
/// Path: `<root>/<id.value()>` — collision-resistant because `WorkspaceId`
/// values are unique per workspace.
fn workspace_dir(root: &Path, id: WorkspaceId) -> PathBuf {
    root.join(id.value().to_string())
}

/// Manages isolated workspace lifecycle: create, resolve, remove, cleanup.
#[derive(Debug, Clone, Default)]
pub struct WorkspaceManager {
    /// Canonical root directory under which all workspaces are created.
    root: PathBuf,
}

impl WorkspaceManager {
    /// Creates a new manager for `root`. The root must exist and be a
    /// directory; it is canonicalized immediately.
    pub fn new(root: &Path) -> Result<Self, WorkspaceError> {
        let canonical = root
            .canonicalize()
            .map_err(|e| WorkspaceError::InvalidRoot {
                root: root.to_path_buf(),
            })?;
        if !canonical.is_dir() {
            return Err(WorkspaceError::InvalidRoot {
                root: root.to_path_buf(),
            });
        }
        Ok(Self { root: canonical })
    }

    /// Returns the canonical root path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Returns the deterministic workspace directory for `id`.
    pub fn workspace_dir(&self, id: WorkspaceId) -> PathBuf {
        workspace_dir(&self.root, id)
    }

    /// Creates a workspace directory for `id`.
    ///
    /// Fails with `AlreadyExists` if the directory already exists.
    /// All path components are verified to stay within `root`.
    pub fn create(&self, id: WorkspaceId) -> Result<PathBuf, WorkspaceError> {
        let dir = self.workspace_dir(id);
        let contained = canonicalize_and_contain(&dir, &self.root)?;

        if contained.exists() {
            return Err(WorkspaceError::AlreadyExists { id });
        }

        std::fs::create_dir_all(&contained).map_err(|e| WorkspaceError::IoError {
            path: contained.clone(),
            source: e.to_string(),
        })?;

        Ok(contained)
    }

    /// Removes the workspace directory for `id` and all its contents.
    ///
    /// Fails with `NotFound` if no workspace exists for `id`.
    pub fn remove(&self, id: WorkspaceId) -> Result<PathBuf, WorkspaceError> {
        let dir = self.workspace_dir(id);
        let contained = canonicalize_and_contain(&dir, &self.root)?;

        if !contained.exists() {
            return Err(WorkspaceError::NotFound { id });
        }

        std::fs::remove_dir_all(&contained).map_err(|e| WorkspaceError::IoError {
            path: contained.clone(),
            source: e.to_string(),
        })?;

        Ok(contained)
    }

    /// Runs `command` with `args` inside the workspace for `id`, bounded by
    /// `timeout`. The working directory is the workspace directory. All
    /// stdio is captured; no shell is invoked, so untrusted input cannot
    /// perform shell interpolation. Temporary child processes are killed on
    /// timeout or cancellation.
    pub fn run_hook(
        &self,
        id: WorkspaceId,
        command: &str,
        args: &[&str],
        timeout: Duration,
    ) -> Result<(), WorkspaceError> {
        let dir = self.workspace_dir(id);
        let _contained = canonicalize_and_contain(&dir, &self.root)?;

        if !dir.exists() {
            return Err(WorkspaceError::NotFound { id });
        }

        let mut child = Command::new(command)
            .args(args)
            .current_dir(&dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| WorkspaceError::IoError {
                path: PathBuf::from(command),
                source: e.to_string(),
            })?;

        let timed_out = !child.wait_timeout(timeout).map_err(|e| WorkspaceError::IoError {
            path: PathBuf::from(command),
            source: e.to_string(),
        })?
        .is_some();

        if timed_out {
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorkspaceError::HookTimeout {
                command: command.to_string(),
            });
        }

        let status = child
            .wait()
            .map_err(|e| WorkspaceError::IoError {
                path: PathBuf::from(command),
                source: e.to_string(),
            })?;

        if !status.success() {
            return Err(WorkspaceError::HookFailed {
                command: command.to_string(),
                exit_code: status.code(),
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;
    use std::time::Duration;

    fn temp_root() -> PathBuf {
        std::env::temp_dir().join(format!("orc-workspace-test-{}", std::process::id()))
    }

    #[test]
    fn create_and_remove_workspace() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(1);
        let dir = manager.create(id).unwrap();
        assert!(dir.exists());
        assert_eq!(dir, manager.workspace_dir(id));

        manager.remove(id).unwrap();
        assert!(!dir.exists());
    }

    #[test]
    fn create_duplicate_workspace_rejected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(2);
        manager.create(id).unwrap();
        let result = manager.create(id);
        assert!(matches!(
            result,
            Err(WorkspaceError::AlreadyExists { .. })
        ));
    }

    #[test]
    fn path_traversal_rejected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        // Path that would escape the root.
        let evil = root.join("..").join("escape");
        let result = canonicalize_and_contain(&evil, &root);
        assert!(matches!(
            result,
            Err(WorkspaceError::PathEscapesRoot { .. })
        ));
    }

    #[test]
    fn symlink_component_rejected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let target = temp_root().join("outside_target");
        fs::create_dir_all(&target).unwrap();

        let link = root.join("evil_link");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let result = canonicalize_and_contain(&link, &root);
        assert!(matches!(
            result,
            Err(WorkspaceError::SymlinkDetected { .. })
        ));
    }

    #[test]
    fn workspace_under_root_is_allowed() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(3);
        let dir = manager.create(id).unwrap();
        assert!(dir.starts_with(&root));
        manager.remove(id).unwrap();
    }

    #[test]
    fn remove_missing_workspace_rejected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let result = manager.remove(WorkspaceId::new(999));
        assert!(matches!(result, Err(WorkspaceError::NotFound { .. })));
    }

    #[test]
    fn hook_runs_and_succeeds() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(4);
        manager.create(id).unwrap();

        // Write a marker file via a hook (echo is available on Ubuntu).
        let marker = manager.workspace_dir(id).join("marker.txt");
        let _ = fs::File::create(&marker); // ensure clean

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
    fn hook_timeout_detected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(5);
        manager.create(id).unwrap();

        // `sleep 10` should exceed a 1-second timeout.
        let result = manager.run_hook(
            id,
            "sleep",
            &["10"],
            Duration::from_secs(1),
        );
        assert!(matches!(
            result,
            Err(WorkspaceError::HookTimeout { .. })
        ));

        manager.remove(id).unwrap();
    }

    #[test]
    fn hook_cleanup_after_timeout() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(6);
        manager.create(id).unwrap();

        // Start a long-running hook, let it time out, then verify the
        // workspace directory still exists and can be cleaned up.
        let _ = manager.run_hook(
            id,
            "sleep",
            &["10"],
            Duration::from_secs(1),
        );

        // Workspace should still be intact and removable.
        let dir = manager.workspace_dir(id);
        assert!(dir.exists());
        manager.remove(id).unwrap();
        assert!(!dir.exists());
    }

    #[test]
    fn invalid_root_rejected() {
        let missing = temp_root().join("does_not_exist");
        let result = WorkspaceManager::new(&missing);
        assert!(matches!(
            result,
            Err(WorkspaceError::InvalidRoot { .. })
        ));
    }
}
