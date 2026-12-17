//! Shared child-process sandboxing helpers.
//!
//! Provides an explicit environment allowlist, process-group creation,
//! process-state observation without reaping, and bounded process-group
//! termination for supervised child processes. Safe Rust only.

use std::ffi::OsString;
use std::io::{self, Read};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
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

/// Maximum diagnostics read from the bounded `kill` helper.
const HELPER_DIAGNOSTIC_LIMIT: usize = 1024;

/// Overall bound for reading `kill` helper diagnostics after it exits.
const HELPER_DIAGNOSTIC_TIMEOUT: Duration = Duration::from_millis(50);

/// Bound for reaping the `kill` helper after forcing termination.
const HELPER_REAP_TIMEOUT: Duration = Duration::from_millis(100);

/// Ordered candidates for the system `kill` utility.
const KILL_PROGRAMS: &[&str] = &["/usr/bin/kill", "/bin/kill", "kill"];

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
    let (stderr_parent, stderr_child) = UnixStream::pair()?;
    let mut helper = Command::new(program)
        .args(["-KILL", "--", target])
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(OwnedFd::from(stderr_child)))
        .spawn()?;
    let deadline = Instant::now() + KILL_HELPER_TIMEOUT;
    loop {
        match helper.try_wait() {
            Ok(Some(status)) => {
                let bytes = read_helper_diagnostics(stderr_parent);
                return Ok(HelperOutcome::Exited(
                    status,
                    String::from_utf8_lossy(&bytes).into_owned(),
                ));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    kill_and_reap_helper(&mut helper, HELPER_REAP_TIMEOUT);
                    return Ok(HelperOutcome::TimedOut);
                }
                thread::sleep(HELPER_POLL_INTERVAL);
            }
            Err(error) => {
                kill_and_reap_helper(&mut helper, HELPER_REAP_TIMEOUT);
                return Err(error);
            }
        }
    }
}

/// Reads bounded helper diagnostics without waiting indefinitely for EOF.
fn read_helper_diagnostics(mut stream: UnixStream) -> Vec<u8> {
    let deadline = Instant::now() + HELPER_DIAGNOSTIC_TIMEOUT;
    let mut bytes = Vec::new();
    let mut buffer = [0u8; 256];
    while bytes.len() < HELPER_DIAGNOSTIC_LIMIT {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        if stream
            .set_read_timeout(Some(remaining.min(Duration::from_millis(10))))
            .is_err()
        {
            break;
        }
        let limit = buffer.len().min(HELPER_DIAGNOSTIC_LIMIT - bytes.len());
        match stream.read(&mut buffer[..limit]) {
            Ok(0) => break,
            Ok(count) => bytes.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        }
    }
    bytes
}

/// Forces the helper down and waits only for the bounded reap interval.
fn kill_and_reap_helper(helper: &mut Child, timeout: Duration) {
    let _ = helper.kill();
    let deadline = Instant::now() + timeout;
    loop {
        match helper.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) if Instant::now() < deadline => thread::sleep(HELPER_POLL_INTERVAL),
            _ => return,
        }
    }
}

/// Sends SIGKILL to the process group led by `pid`.
///
/// The wait for the helper is bounded. A missing group is reported as
/// `AlreadyExited`; helper failures are reported as `Failed` so callers do not
/// silently treat surviving descendants as cleaned up.
#[cfg(test)]
pub(crate) fn kill_process_group(pid: u32) -> GroupSignalResult {
    kill_process_group_with(pid, KILL_PROGRAMS)
}

fn kill_process_group_with(pid: u32, programs: &[&str]) -> GroupSignalResult {
    let target = format!("-{pid}");
    let mut last_spawn_error = None;
    for program in programs.iter().copied() {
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
    terminate_child_process_with_programs(child, KILL_PROGRAMS)
}

fn terminate_child_process_with_programs(
    child: &mut Child,
    programs: &[&str],
) -> ProcessTermination {
    let pid = child.id();
    let mut errors = Vec::new();
    match kill_process_group_with(pid, programs) {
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
/// Reads Linux `/proc/<pid>/stat` without decoding the executable name or
/// reaping the child so that its PID and process-group ID stay reserved until
/// the group has been signaled.
pub(crate) fn unreaped_child_exited(pid: u32) -> io::Result<bool> {
    let stat = std::fs::read(format!("/proc/{pid}/stat"))?;
    let state = parse_proc_stat_state(&stat)?;
    Ok(matches!(state, b'Z' | b'X' | b'x'))
}

/// Extracts the process state byte from a raw `/proc/<pid>/stat` record.
fn parse_proc_stat_state(stat: &[u8]) -> io::Result<u8> {
    let after_comm = stat.iter().rposition(|&byte| byte == b')').ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed /proc process stat entry",
        )
    })?;
    stat.get(after_comm + 1..)
        .and_then(|suffix| {
            suffix
                .iter()
                .find(|byte| !byte.is_ascii_whitespace())
                .copied()
        })
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing /proc process state"))
}

/// Verifies that Linux process-state observation is readable before spawning.
///
/// The supervisor uses `/proc/<pid>/stat` to observe child exit without
/// reaping; failing closed before spawn keeps a restricted host from applying
/// hook effects before discovering the observation prerequisite.
pub(crate) fn ensure_process_observation() -> io::Result<()> {
    unreaped_child_exited(std::process::id()).map(|_| ())
}

/// Test helper classification for a process PID.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcessStatus {
    /// The process exists and has not exited.
    Running,
    /// The process exists as an unreaped exit or zombie.
    Exited,
    /// The process no longer exists on the host.
    Missing,
}

/// Test helper: returns the observed process status, distinguishing a missing
/// process from an observation error.
#[cfg(test)]
pub(crate) fn process_status(pid: u32) -> io::Result<ProcessStatus> {
    match unreaped_child_exited(pid) {
        Ok(true) => Ok(ProcessStatus::Exited),
        Ok(false) => Ok(ProcessStatus::Running),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(ProcessStatus::Missing),
        Err(error) => Err(error),
    }
}

/// Test helper: true only when the process is confirmed present and running.
#[cfg(test)]
pub(crate) fn process_is_running(pid: u32) -> bool {
    matches!(process_status(pid), Ok(ProcessStatus::Running))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};

    fn wait_for_process_exit(pid: u32, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            match process_status(pid) {
                Ok(ProcessStatus::Exited | ProcessStatus::Missing) => return true,
                Ok(ProcessStatus::Running) | Err(_) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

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
        assert!(matches!(
            process_status(pid),
            Ok(ProcessStatus::Exited | ProcessStatus::Missing)
        ));
    }

    #[test]
    fn proc_stat_state_parses_non_utf8_comm_and_parentheses() {
        assert_eq!(
            parse_proc_stat_state(b"1234 (bad\xffname) Z 1 2 3").expect("state"),
            b'Z'
        );
        assert_eq!(
            parse_proc_stat_state(b"1234 (name with ) paren) R 1 2 3").expect("state"),
            b'R'
        );
        assert!(parse_proc_stat_state(b"1234 (unterminated").is_err());
        assert!(parse_proc_stat_state(b"1234 (name) ").is_err());
    }

    #[test]
    fn helper_diagnostics_read_is_bounded_when_peer_stays_open() {
        use std::io::Write;

        let (parent, mut peer) = UnixStream::pair().expect("socket pair");
        peer.write_all(b"No such process")
            .expect("write diagnostics");
        let start = Instant::now();
        let bytes = read_helper_diagnostics(parent);
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "diagnostic read should be bounded while peer holds the socket open"
        );
        assert_eq!(String::from_utf8_lossy(&bytes), "No such process");
        drop(peer);
    }

    #[test]
    fn missing_process_group_is_reported_as_already_exited() {
        assert_eq!(
            kill_process_group(4_000_000_000),
            GroupSignalResult::AlreadyExited
        );
    }

    #[test]
    fn helper_launch_failure_is_reported_and_leader_reaped() {
        let mut command = Command::new("/bin/sh");
        command
            .args([
                "-c",
                "(exec sleep 5) &\ndescendant=$!\nprintf '%s\\n' \"$descendant\"\nprintf started > started.txt\nsleep 5\n",
            ])
            .stdout(Stdio::piped());
        let workdir = tempfile::tempdir().expect("temp workdir");
        command.current_dir(workdir.path());
        start_process_group(&mut command);
        let mut child = command.spawn().expect("shell should spawn");
        let child_pid = child.id();
        let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut line = String::new();
        stdout.read_line(&mut line).expect("descendant pid line");
        let descendant_pid: u32 = line.trim().parse().expect("numeric descendant pid");
        assert_ne!(child_pid, descendant_pid);
        assert!(
            process_is_running(descendant_pid),
            "descendant should be running before cleanup"
        );

        let termination =
            terminate_child_process_with_programs(&mut child, &["/nonexistent/orc-kill-helper"]);
        assert!(termination.status.is_some(), "leader should be reaped");
        let cleanup_error = termination
            .cleanup_error
            .expect("helper launch failure must be reported");
        assert!(
            cleanup_error.contains("process group signal failed")
                && cleanup_error.contains("kill utility not found"),
            "unexpected cleanup error: {cleanup_error}"
        );
        assert!(
            process_is_running(descendant_pid),
            "failed group signaling leaves same-group descendants running"
        );

        assert_eq!(kill_process_group(child_pid), GroupSignalResult::Signaled);
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "test cleanup should stop descendant"
        );
    }
}
