//! Shared child-process sandboxing helpers.
//!
//! Provides an explicit environment allowlist, process-group creation,
//! process-state observation without reaping, and bounded process-group
//! termination for supervised child processes. Safe Rust only.

use std::ffi::OsString;
use std::io::{self, Read};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Environment variables forwarded to supervised worker child processes.
pub(crate) const WORKER_ENV_ALLOWLIST: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TERM",
];

/// Upper bound on how long the internal `kill` helper may run.
const KILL_HELPER_TIMEOUT: Duration = Duration::from_millis(500);

/// Poll interval while waiting for the bounded `kill` helper to exit.
const HELPER_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Filters environment pairs down to the explicit worker allowlist.
pub(crate) fn sanitized_env_from<I>(vars: I) -> Vec<(OsString, OsString)>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    vars.into_iter()
        .filter(|(key, _)| {
            key.to_str()
                .is_some_and(|name| WORKER_ENV_ALLOWLIST.contains(&name))
        })
        .collect()
}

/// Clears the child environment and applies only allowlisted variables.
pub(crate) fn apply_sanitized_env(command: &mut Command) {
    command
        .env_clear()
        .envs(sanitized_env_from(std::env::vars_os()));
}

/// Starts the command in its own process group (pgid equals child pid).
pub(crate) fn start_process_group(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
}

/// Outcome of signaling a supervised child's process group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GroupSignalResult {
    /// The signal was delivered to the process group.
    Signaled,
    /// The process group no longer exists.
    AlreadyExited,
    /// The helper could not run or failed to deliver the signal.
    Failed(String),
}

enum HelperOutcome {
    Exited(ExitStatus, String),
    TimedOut,
}

/// Runs the system `kill` utility with a bounded wait and captured stderr.
fn run_kill_helper(program: &str, target: &str) -> io::Result<HelperOutcome> {
    let mut helper = Command::new(program)
        .args(["-KILL", "--", target])
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stderr = helper
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("kill helper stderr unavailable"))?;
    let deadline = Instant::now() + KILL_HELPER_TIMEOUT;
    loop {
        match helper.try_wait() {
            Ok(Some(status)) => {
                let mut bytes = Vec::new();
                let _ = stderr.by_ref().take(1024).read_to_end(&mut bytes);
                return Ok(HelperOutcome::Exited(
                    status,
                    String::from_utf8_lossy(&bytes).into_owned(),
                ));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = helper.kill();
                    let _ = helper.wait();
                    return Ok(HelperOutcome::TimedOut);
                }
                thread::sleep(HELPER_POLL_INTERVAL);
            }
            Err(error) => {
                let _ = helper.kill();
                let _ = helper.wait();
                return Err(error);
            }
        }
    }
}

/// Sends SIGKILL to the process group led by `pid`.
///
/// The wait for the helper is bounded. A missing group is reported as
/// `AlreadyExited`; helper failures are reported as `Failed` so callers do not
/// silently treat surviving descendants as cleaned up.
pub(crate) fn kill_process_group(pid: u32) -> GroupSignalResult {
    let target = format!("-{pid}");
    let mut last_spawn_error = None;
    for program in ["/usr/bin/kill", "/bin/kill", "kill"] {
        match run_kill_helper(program, &target) {
            Ok(HelperOutcome::Exited(status, _)) if status.success() => {
                return GroupSignalResult::Signaled;
            }
            Ok(HelperOutcome::Exited(status, stderr)) => {
                let message = stderr.trim().to_string();
                if message.to_ascii_lowercase().contains("no such process") {
                    return GroupSignalResult::AlreadyExited;
                }
                return GroupSignalResult::Failed(format!(
                    "{program} exited with {status}: {message}"
                ));
            }
            Ok(HelperOutcome::TimedOut) => {
                return GroupSignalResult::Failed(format!(
                    "{program} timed out after {KILL_HELPER_TIMEOUT:?}"
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                last_spawn_error = Some(error);
            }
            Err(error) => {
                return GroupSignalResult::Failed(format!("failed to run {program}: {error}"));
            }
        }
    }
    GroupSignalResult::Failed(format!(
        "kill utility not found: {}",
        last_spawn_error
            .map(|error| error.to_string())
            .unwrap_or_else(|| "unknown error".to_string())
    ))
}

/// Observed process termination details.
pub(crate) struct ProcessTermination {
    /// Exit status reported by `wait`, when available.
    pub(crate) status: Option<ExitStatus>,
    /// Cleanup failures, when group signaling, fallback kill, or wait failed.
    pub(crate) cleanup_error: Option<String>,
}

/// Terminates a child process and its process group, then reaps the leader.
///
/// The child handle must not have been reaped yet: an unreaped zombie keeps
/// the PID and process-group ID reserved until the group signal is issued.
pub(crate) fn terminate_child_process(child: &mut Child) -> ProcessTermination {
    let pid = child.id();
    let mut errors = Vec::new();
    match kill_process_group(pid) {
        GroupSignalResult::Signaled => {}
        GroupSignalResult::AlreadyExited => {
            // Confirm the leader actually exited; otherwise fall back to a
            // direct kill so wait cannot block on a live process.
            if !matches!(unreaped_child_exited(pid), Ok(true))
                && let Err(error) = child.kill()
            {
                errors.push(format!("direct child kill failed: {error}"));
            }
        }
        GroupSignalResult::Failed(error) => {
            errors.push(format!("process group signal failed: {error}"));
            if let Err(kill_error) = child.kill() {
                errors.push(format!("direct child kill failed: {kill_error}"));
            }
        }
    }
    let status = match child.wait() {
        Ok(status) => Some(status),
        Err(error) => {
            errors.push(format!("child wait failed: {error}"));
            None
        }
    };
    ProcessTermination {
        status,
        cleanup_error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
    }
}

/// Returns true when an unreaped child has exited and is waiting to be reaped.
///
/// Reads Linux `/proc/<pid>/stat` without reaping the child so that its PID
/// and process-group ID stay reserved until the group has been signaled.
pub(crate) fn unreaped_child_exited(pid: u32) -> io::Result<bool> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let after_comm = stat.rfind(')').ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed /proc process stat entry",
        )
    })?;
    let state = stat[after_comm + 1..]
        .trim_start()
        .chars()
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing /proc process state"))?;
    Ok(matches!(state, 'Z' | 'X' | 'x'))
}

/// Test helper: true when a process exists and has not exited or become a zombie.
#[cfg(test)]
pub(crate) fn process_is_running(pid: u32) -> bool {
    matches!(unreaped_child_exited(pid), Ok(false))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_env_from_keeps_allowlist_and_drops_secrets() {
        let vars = vec![
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (OsString::from("HOME"), OsString::from("/home/worker")),
            (OsString::from("GITHUB_TOKEN"), OsString::from("secret")),
            (OsString::from("GH_PAT"), OsString::from("secret")),
            (
                OsString::from("DATABASE_URL"),
                OsString::from("postgres://pass"),
            ),
            (OsString::from("AWS_ACCESS_KEY_ID"), OsString::from("key")),
            (OsString::from("SSH_AUTH_SOCK"), OsString::from("/tmp/sock")),
        ];

        let filtered = sanitized_env_from(vars);
        assert_eq!(
            filtered,
            vec![
                (OsString::from("PATH"), OsString::from("/usr/bin")),
                (OsString::from("HOME"), OsString::from("/home/worker")),
            ]
        );
    }

    #[test]
    fn sanitized_environment_reaches_subprocess_without_secrets() {
        let vars = vec![
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (
                OsString::from("GITHUB_TOKEN"),
                OsString::from("secret-token"),
            ),
            (OsString::from("GH_PAT"), OsString::from("secret-pat")),
        ];
        let output = Command::new("/bin/sh")
            .args([
                "-c",
                "printf '%s|%s|%s' \"$GITHUB_TOKEN\" \"$GH_PAT\" \"$PATH\"",
            ])
            .env_clear()
            .envs(sanitized_env_from(vars))
            .output()
            .expect("shell should start");
        assert!(output.status.success());
        assert_eq!(String::from_utf8_lossy(&output.stdout), "||/usr/bin");
    }

    #[test]
    fn sanitized_env_from_handles_non_unicode_keys() {
        use std::os::unix::ffi::OsStringExt;
        let vars = vec![
            (
                OsString::from_vec(vec![0xff, 0xfe]),
                OsString::from("secret"),
            ),
            (OsString::from("PATH"), OsString::from("/usr/bin")),
        ];
        let filtered = sanitized_env_from(vars);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].0, OsString::from("PATH"));
    }

    #[test]
    fn unreaped_exit_observation_and_termination_keep_group_valid() {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exit 7"]);
        start_process_group(&mut command);
        let mut child = command.spawn().expect("child should spawn");
        let pid = child.id();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut saw_exit = false;
        while Instant::now() < deadline {
            if unreaped_child_exited(pid).expect("process state should be readable") {
                saw_exit = true;
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert!(saw_exit, "unreaped child should reach zombie state");
        let termination = terminate_child_process(&mut child);
        assert_eq!(termination.cleanup_error, None);
        assert_eq!(termination.status.and_then(|status| status.code()), Some(7));
        assert!(!process_is_running(pid));
    }

    #[test]
    fn missing_process_group_is_reported_as_already_exited() {
        assert_eq!(
            kill_process_group(4_000_000_000),
            GroupSignalResult::AlreadyExited
        );
    }
}
