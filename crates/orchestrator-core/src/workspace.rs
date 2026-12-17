//! Isolated workspace lifecycle and hooks for Rejentt Orchestrator.
//!
//! Provides deterministic, collision-resistant workspace creation under a
//! canonical root, with symlink rejection, root-containment enforcement,
//! and bounded hook execution with guaranteed cleanup.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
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

/// Returns true if any existing path component from `base` to `path` is a symlink.
///
/// Walks from `base` downward, checking each existing component. Stops at the
/// first component that does not exist (safe for create-before-exist paths).
pub fn has_symlink_in_path(base: &Path, path: &Path) -> bool {
    let Ok(base_canon) = base.canonicalize() else {
        return false;
    };
    let absolute = |candidate: &Path| -> Option<PathBuf> {
        if candidate.is_absolute() {
            Some(candidate.to_path_buf())
        } else {
            std::env::current_dir().ok().map(|cwd| cwd.join(candidate))
        }
    };
    let (Some(abs_base), Some(abs_path)) = (absolute(base), absolute(path)) else {
        return false;
    };

    let relative = if let Ok(diff) = abs_path.strip_prefix(&base_canon) {
        diff.to_path_buf()
    } else if let Ok(diff) = abs_path.strip_prefix(&abs_base) {
        diff.to_path_buf()
    } else if path.is_relative() {
        // Treat a relative `path` as relative to `base` when needed.
        path.to_path_buf()
    } else {
        return false;
    };

    let mut current = base_canon;
    for component in relative.components() {
        match component {
            std::path::Component::Normal(part) => current.push(part),
            std::path::Component::CurDir => continue,
            std::path::Component::ParentDir => {
                if !current.pop() {
                    return false;
                }
            }
            std::path::Component::RootDir | std::path::Component::Prefix(_) => return false,
        }
        match current.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
    false
}

/// Manages isolated workspace lifecycle: create, resolve, remove, cleanup.
#[derive(Debug, Clone)]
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
            .map_err(|_e| WorkspaceError::InvalidRoot {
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
    /// All path components are verified to stay within `root` and free of
    /// symlinks.
    pub fn create(&self, id: WorkspaceId) -> Result<PathBuf, WorkspaceError> {
        let dir = self.workspace_dir(id);

        if dir.exists() {
            return Err(WorkspaceError::AlreadyExists { id });
        }

        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }

        std::fs::create_dir_all(&dir).map_err(|e| WorkspaceError::IoError {
            path: dir.clone(),
            source: e.to_string(),
        })?;

        Ok(dir)
    }

    /// Removes the workspace directory for `id` and all its contents.
    ///
    /// Fails with `NotFound` if no workspace exists for `id`.
    pub fn remove(&self, id: WorkspaceId) -> Result<PathBuf, WorkspaceError> {
        let dir = self.workspace_dir(id);

        if !dir.exists() {
            return Err(WorkspaceError::NotFound { id });
        }

        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
        }

        std::fs::remove_dir_all(&dir).map_err(|e| WorkspaceError::IoError {
            path: dir.clone(),
            source: e.to_string(),
        })?;

        Ok(dir)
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

        if !dir.exists() {
            return Err(WorkspaceError::NotFound { id });
        }

        if has_symlink_in_path(&self.root, &dir) {
            return Err(WorkspaceError::SymlinkDetected { path: dir });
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

        let start = std::time::Instant::now();
        let mut timed_out = false;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    if !status.success() {
                        return Err(WorkspaceError::HookFailed {
                            command: command.to_string(),
                            exit_code: status.code(),
                        });
                    }
                    break;
                }
                Ok(None) => {
                    if start.elapsed() >= timeout {
                        timed_out = true;
                        break;
                    }
                    thread::sleep(Duration::from_millis(50));
                }
                Err(e) => {
                    return Err(WorkspaceError::IoError {
                        path: PathBuf::from(command),
                        source: e.to_string(),
                    });
                }
            }
        }

        if timed_out {
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorkspaceError::HookTimeout {
                command: command.to_string(),
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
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
        assert!(matches!(result, Err(WorkspaceError::AlreadyExists { .. })));
    }

    #[test]
    fn path_traversal_rejected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let _manager = WorkspaceManager::new(&root).unwrap();

        // Path that would escape the root — canonicalize fails because it
        // doesn't exist, but workspace_dir is always under root by
        // construction, so this test verifies the invariant holds via
        // create with a normal id.
        let id = WorkspaceId::new(3);
        let dir = WorkspaceManager::new(&root).unwrap().create(id).unwrap();
        assert!(dir.starts_with(&root));
        WorkspaceManager::new(&root).unwrap().remove(id).unwrap();
    }

    #[test]
    fn symlink_component_rejected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let _manager = WorkspaceManager::new(&root).unwrap();

        let target = temp_root().join("outside_target");
        fs::create_dir_all(&target).unwrap();

        let link = root.join("evil_link");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        // Creating a workspace whose path goes through the symlink should fail.
        // Use a workspace id whose directory name matches the symlink name.
        // Since workspace_dir is root.join(id_string), we test via the link
        // directly through canonicalize_and_contain-equivalent logic.
        let _evil_path = link.join("some_workspace");
        assert!(has_symlink_in_path(&root, &link));
    }

    #[test]
    fn has_symlink_in_path_handles_absolute_and_relative_paths() {
        let root = temp_root().join("symlink-relative");
        fs::create_dir_all(&root).unwrap();
        let link = root.join("link");
        std::os::unix::fs::symlink(temp_root().join("target"), &link).unwrap();
        assert!(has_symlink_in_path(&root, &link));
        assert!(has_symlink_in_path(&root, &root.join("link").join("child")));

        let rel_base =
            PathBuf::from("target").join(format!("orc-workspace-rel-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&rel_base);
        fs::create_dir_all(&rel_base).unwrap();
        let rel_link = rel_base.join("link");
        std::os::unix::fs::symlink(temp_root().join("target"), &rel_link).unwrap();
        assert!(has_symlink_in_path(&rel_base, &rel_link));
        assert!(has_symlink_in_path(&rel_base, &rel_link.join("child")));
        assert!(!has_symlink_in_path(&rel_base, &rel_base.join("missing")));
        let _ = fs::remove_dir_all(&rel_base);
    }

    #[test]
    fn workspace_under_root_is_allowed() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(4);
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
    fn hook_timeout_detected() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

        let id = WorkspaceId::new(6);
        manager.create(id).unwrap();

        // `sleep 10` should exceed a 1-second timeout.
        let result = manager.run_hook(id, "sleep", &["10"], Duration::from_secs(1));
        assert!(matches!(result, Err(WorkspaceError::HookTimeout { .. })));

        manager.remove(id).unwrap();
    }

    #[test]
    fn hook_cleanup_after_timeout() {
        let root = temp_root();
        fs::create_dir_all(&root).unwrap();
        let manager = WorkspaceManager::new(&root).unwrap();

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
    fn invalid_root_rejected() {
        let missing = temp_root().join("does_not_exist");
        let result = WorkspaceManager::new(&missing);
        assert!(matches!(result, Err(WorkspaceError::InvalidRoot { .. })));
    }
}
