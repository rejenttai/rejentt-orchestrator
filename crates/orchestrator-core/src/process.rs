//! Shared child-process sandboxing helpers.
//!
//! Provides an explicit environment allowlist, process-group creation,
//! process-state observation without reaping, and bounded process-group
//! termination for supervised child processes. Safe Rust only.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::io::{self, Read};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

/// Environment variables forwarded to supervised worker child processes.
pub(crate) const WORKER_ENV_ALLOWLIST: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TERM",
];

/// Upper bound on how long the internal `kill` helper may run.
const KILL_HELPER_TIMEOUT: Duration = Duration::from_millis(500);

/// Poll interval while waiting for supervised children to exit.
const REAP_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Bound for reaping a supervised child leader after termination.
const CHILD_REAP_TIMEOUT: Duration = Duration::from_millis(250);

/// Maximum diagnostics read from the bounded `kill` helper.
const HELPER_DIAGNOSTIC_LIMIT: usize = 1024;

/// Overall bound for reading `kill` helper diagnostics after it exits.
const HELPER_DIAGNOSTIC_TIMEOUT: Duration = Duration::from_millis(50);

/// Bound for reaping the `kill` helper after forcing termination.
const HELPER_REAP_TIMEOUT: Duration = Duration::from_millis(100);

/// Ordered candidates for the system `kill` utility.
const KILL_PROGRAMS: &[&str] = &["/usr/bin/kill", "/bin/kill"];

struct PendingChild {
    child: Child,
    workspace: Option<PathBuf>,
}

struct ReaperShared {
    pending: Mutex<VecDeque<PendingChild>>,
    quarantined_workspaces: Mutex<HashMap<PathBuf, usize>>,
    wake: Condvar,
    shutdown: AtomicBool,
}

struct ReaperInner {
    shared: Arc<ReaperShared>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}

/// Owned background reaper for child handles that outlived cleanup bounds.
///
/// Clones share one worker thread. The last clone dropped marks shutdown,
/// keeps reaping every pending child until it exits, and joins the worker.
/// Deferred leaders tagged with a workspace quarantine that workspace until
/// the reaper confirms the leader exited.
#[derive(Clone)]
pub(crate) struct ProcessReaper {
    inner: Arc<ReaperInner>,
}

impl std::fmt::Debug for ProcessReaper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcessReaper").finish_non_exhaustive()
    }
}

/// Owns the shared background reaper used by supervised runtime components.
///
/// A supervisor must outlive every [`crate::codex_runner::CodexRunner`] and
/// [`crate::workspace::WorkspaceManager`] that borrows its reaper handle.
/// While the supervisor remains alive, dropping a failed or finished
/// component drops only its borrowed handle, so the drop returns after bounded
/// foreground cleanup instead of joining the worker. Dropping the last reaper
/// handle—whether the last supervisor handle or a component dropped after its
/// supervisor—marks shutdown, keeps reaping every deferred child until it
/// exits, and then joins the worker thread. The deferred-child queue is not
/// capacity-bounded; callers must limit process admission and expect final
/// shutdown to wait until all deferred children exit.
///
/// When cleanup defers a leader that belongs to a workspace, the supervisor
/// quarantines that workspace path. [`ProcessSupervisor::is_workspace_cleanup_pending`]
/// reports the quarantine and [`ProcessSupervisor::wait_for_workspace_cleanup`]
/// acknowledges when the deferred leader has been reaped. Workspace reuse
/// through [`crate::workspace::WorkspaceManager`] and
/// [`crate::codex_runner::CodexRunner::start`] is rejected while the
/// quarantine is active.
#[derive(Clone, Debug)]
pub struct ProcessSupervisor {
    reaper: ProcessReaper,
}

impl ProcessSupervisor {
    /// Creates a supervisor and starts its shared reaping worker.
    pub fn new() -> Result<Self, ProcessSupervisorError> {
        ProcessReaper::new()
            .map(|reaper| Self { reaper })
            .map_err(|error| ProcessSupervisorError {
                source: error.to_string(),
            })
    }

    pub(crate) fn reaper(&self) -> ProcessReaper {
        self.reaper.clone()
    }

    /// Returns true while a deferred leader attributed to `workspace` has not
    /// yet been confirmed exited and reaped by the shared reaper.
    pub fn is_workspace_cleanup_pending(&self, workspace: &Path) -> bool {
        self.reaper.is_workspace_cleanup_pending(workspace)
    }

    /// Waits up to `timeout` for deferred cleanup attributed to `workspace`
    /// to be acknowledged by the reaper.
    ///
    /// Returns `true` once no deferred leader remains for `workspace`, or
    /// `false` if the timeout expires first.
    pub fn wait_for_workspace_cleanup(&self, workspace: &Path, timeout: Duration) -> bool {
        let deadline = Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(Instant::now);
        loop {
            if !self.is_workspace_cleanup_pending(workspace) {
                return true;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            thread::sleep(REAP_POLL_INTERVAL.min(remaining));
        }
    }
}

/// Error returned when the process supervisor worker cannot be started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSupervisorError {
    source: String,
}

impl std::fmt::Display for ProcessSupervisorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "failed to start process reaper: {}", self.source)
    }
}

impl std::error::Error for ProcessSupervisorError {}

impl ProcessReaper {
    /// Spawns the owned reaping worker thread.
    pub(crate) fn new() -> io::Result<Self> {
        let shared = Arc::new(ReaperShared {
            pending: Mutex::new(VecDeque::new()),
            quarantined_workspaces: Mutex::new(HashMap::new()),
            wake: Condvar::new(),
            shutdown: AtomicBool::new(false),
        });
        let worker_shared = Arc::clone(&shared);
        let thread = thread::Builder::new()
            .name("orc-process-reaper".to_string())
            .spawn(move || reaper_loop(worker_shared))?;
        Ok(Self {
            inner: Arc::new(ReaperInner {
                shared,
                thread: Mutex::new(Some(thread)),
            }),
        })
    }

    /// Transfers ownership of `child` to the reaper worker.
    ///
    /// Pending deferred children are not capacity-bounded; callers must limit
    /// process admission while cleanup timeouts can accumulate live children.
    pub(crate) fn defer(&self, child: Child) {
        self.enqueue_pending(PendingChild {
            child,
            workspace: None,
        });
    }

    /// Transfers `child` to the reaper and quarantines `workspace` until the
    /// reaper confirms the child exited.
    pub(crate) fn defer_for_workspace(&self, child: Child, workspace: &Path) {
        let mut quarantined = lock_quarantined(&self.inner.shared);
        let count = quarantined.entry(workspace.to_path_buf()).or_insert(0usize);
        *count = count.saturating_add(1);
        drop(quarantined);
        self.enqueue_pending(PendingChild {
            child,
            workspace: Some(workspace.to_path_buf()),
        });
    }

    fn enqueue_pending(&self, pending_child: PendingChild) {
        let mut pending = lock_pending(&self.inner.shared);
        pending.push_back(pending_child);
        self.inner.shared.wake.notify_one();
    }

    pub(crate) fn is_workspace_cleanup_pending(&self, workspace: &Path) -> bool {
        lock_quarantined(&self.inner.shared)
            .get(workspace)
            .is_some_and(|&count| count > 0)
    }
}

impl Drop for ReaperInner {
    fn drop(&mut self) {
        self.shared.shutdown.store(true, Ordering::SeqCst);
        {
            let _pending = lock_pending(&self.shared);
            self.shared.wake.notify_all();
        }
        let handle = match self.thread.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

fn lock_pending(shared: &ReaperShared) -> MutexGuard<'_, VecDeque<PendingChild>> {
    match shared.pending.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn lock_quarantined(shared: &ReaperShared) -> MutexGuard<'_, HashMap<PathBuf, usize>> {
    match shared.quarantined_workspaces.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn wait_pending<'a>(
    condvar: &Condvar,
    guard: MutexGuard<'a, VecDeque<PendingChild>>,
) -> MutexGuard<'a, VecDeque<PendingChild>> {
    match condvar.wait(guard) {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn wait_pending_timeout<'a>(
    condvar: &Condvar,
    guard: MutexGuard<'a, VecDeque<PendingChild>>,
    timeout: Duration,
) -> MutexGuard<'a, VecDeque<PendingChild>> {
    match condvar.wait_timeout(guard, timeout) {
        Ok((guard, _)) => guard,
        Err(poisoned) => poisoned.into_inner().0,
    }
}

fn release_workspace_quarantine(shared: &ReaperShared, workspace: Option<&Path>) {
    let Some(workspace) = workspace else {
        return;
    };
    let mut quarantined = lock_quarantined(shared);
    if let Some(count) = quarantined.get_mut(workspace) {
        if *count <= 1 {
            quarantined.remove(workspace);
        } else {
            *count -= 1;
        }
    }
}

fn reaper_loop(shared: Arc<ReaperShared>) {
    let mut pending: VecDeque<PendingChild> = VecDeque::new();
    loop {
        {
            let mut queued = lock_pending(&shared);
            pending.append(&mut queued);
            if pending.is_empty() {
                if shared.shutdown.load(Ordering::SeqCst) {
                    return;
                }
                let _guard = wait_pending(&shared.wake, queued);
                continue;
            }
        }
        let mut still_running = VecDeque::new();
        for mut pending_child in pending.drain(..) {
            match pending_child.child.try_wait() {
                Ok(Some(_)) => {
                    release_workspace_quarantine(&shared, pending_child.workspace.as_deref());
                }
                Ok(None) => still_running.push_back(pending_child),
                Err(_) => {
                    // The wait error prevents confirming exit; keep any
                    // workspace quarantine in place rather than permitting
                    // reuse of a workspace that may still be accessed.
                }
            }
        }
        pending = still_running;
        if pending.is_empty() {
            continue;
        }
        let queued = lock_pending(&shared);
        let mut queued = wait_pending_timeout(&shared.wake, queued, REAP_POLL_INTERVAL);
        pending.append(&mut queued);
    }
}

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

/// Builds the isolated command used to signal a process group.
fn kill_helper_command(program: &str, target: &str, stderr_child: OwnedFd) -> Command {
    let mut command = Command::new(program);
    command
        .args(["-KILL", "--", target])
        .env_clear()
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_child));
    command
}

/// Runs the system `kill` utility with a bounded wait and captured stderr.
fn run_kill_helper(
    program: &str,
    target: &str,
    reaper: &ProcessReaper,
) -> io::Result<HelperOutcome> {
    if !std::path::Path::new(program).is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("kill helper path must be absolute: {program}"),
        ));
    }
    let (stderr_parent, stderr_child) = UnixStream::pair()?;
    let mut helper = kill_helper_command(program, target, OwnedFd::from(stderr_child)).spawn()?;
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
                    defer_abandoned_helper(helper, reaper);
                    return Ok(HelperOutcome::TimedOut);
                }
                thread::sleep(REAP_POLL_INTERVAL);
            }
            Err(error) => {
                defer_abandoned_helper(helper, reaper);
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

/// Waits up to `timeout` for a child to exit, returning the handle if still live.
fn reap_child_within(mut child: Child, timeout: Duration) -> Result<(), Child> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(child);
                }
                thread::sleep(REAP_POLL_INTERVAL.min(remaining));
            }
            Err(_) => return Err(child),
        }
    }
}

/// Test helper that leaves a live child unsignaled so it is deferred to the
/// shared reaper after a short reap deadline, optionally quarantining its
/// workspace until the reaper confirms exit.
#[cfg(test)]
pub(crate) fn defer_live_child_for_test(
    child: Child,
    reaper: &ProcessReaper,
    workspace: Option<&Path>,
) -> ProcessTermination {
    terminate_child_process_with_programs_workspace(
        child,
        &["/bin/true"],
        Duration::from_millis(50),
        reaper,
        workspace,
    )
}

/// Forces a timed-out helper down, deferring ownership if it outlives the bound.
fn defer_abandoned_helper(mut helper: Child, reaper: &ProcessReaper) {
    let _ = helper.kill();
    if let Err(abandoned) = reap_child_within(helper, HELPER_REAP_TIMEOUT) {
        reaper.defer(abandoned);
    }
}

/// Sends SIGKILL to the process group led by `pid`.
///
/// The wait for the helper is bounded. A missing group is reported as
/// `AlreadyExited`; helper failures are reported as `Failed` so callers do not
/// silently treat surviving descendants as cleaned up.
#[cfg(test)]
pub(crate) fn kill_process_group(pid: u32, reaper: &ProcessReaper) -> GroupSignalResult {
    kill_process_group_with(pid, KILL_PROGRAMS, reaper)
}

fn kill_process_group_with(
    pid: u32,
    programs: &[&str],
    reaper: &ProcessReaper,
) -> GroupSignalResult {
    let target = format!("-{pid}");
    let mut last_spawn_error = None;
    for program in programs.iter().copied() {
        match run_kill_helper(program, &target, reaper) {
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

/// Terminates a child process and its process group, then reaps the leader
/// within a bounded deadline.
///
/// The child handle must not have been reaped yet: an unreaped zombie keeps
/// the PID and process-group ID reserved until the group signal is issued.
/// If the leader outlives the reap deadline, its handle is transferred to
/// `reaper`, a cleanup error is reported, and reaping completes once it exits.
#[cfg(test)]
pub(crate) fn terminate_child_process(child: Child, reaper: &ProcessReaper) -> ProcessTermination {
    terminate_child_process_with_programs(child, KILL_PROGRAMS, CHILD_REAP_TIMEOUT, reaper)
}

/// Terminates a child process and its process group like
/// `terminate_child_process`, quarantining `workspace` in `reaper` until a
/// deferred leader is confirmed exited.
pub(crate) fn terminate_child_process_for_workspace(
    child: Child,
    reaper: &ProcessReaper,
    workspace: Option<&Path>,
) -> ProcessTermination {
    terminate_child_process_with_programs_workspace(
        child,
        KILL_PROGRAMS,
        CHILD_REAP_TIMEOUT,
        reaper,
        workspace,
    )
}

#[cfg(test)]
fn terminate_child_process_with_programs(
    child: Child,
    programs: &[&str],
    reap_timeout: Duration,
    reaper: &ProcessReaper,
) -> ProcessTermination {
    terminate_child_process_with_programs_workspace(child, programs, reap_timeout, reaper, None)
}

fn terminate_child_process_with_programs_workspace(
    mut child: Child,
    programs: &[&str],
    reap_timeout: Duration,
    reaper: &ProcessReaper,
    workspace: Option<&Path>,
) -> ProcessTermination {
    let pid = child.id();
    let mut errors = Vec::new();
    match kill_process_group_with(pid, programs, reaper) {
        GroupSignalResult::Signaled => {}
        GroupSignalResult::AlreadyExited => {
            // Confirm the leader actually exited; otherwise fall back to a
            // direct kill so reaping cannot wait on a live process.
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
    let (status, reap_error) = reap_child_with_deadline(child, reap_timeout, reaper, workspace);
    if let Some(error) = reap_error {
        errors.push(error);
    }
    ProcessTermination {
        status,
        cleanup_error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
    }
}

fn reap_child_with_deadline(
    mut child: Child,
    timeout: Duration,
    reaper: &ProcessReaper,
    workspace: Option<&Path>,
) -> (Option<ExitStatus>, Option<String>) {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return (Some(status), None),
            Ok(None) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let pid = child.id();
                    if let Some(workspace) = workspace {
                        reaper.defer_for_workspace(child, workspace);
                    } else {
                        reaper.defer(child);
                    }
                    return (
                        None,
                        Some(format!(
                            "child process {pid} did not exit within {timeout:?} reap deadline; deferred reaping"
                        )),
                    );
                }
                thread::sleep(REAP_POLL_INTERVAL.min(remaining));
            }
            Err(error) => {
                let pid = child.id();
                if let Some(workspace) = workspace {
                    reaper.defer_for_workspace(child, workspace);
                } else {
                    reaper.defer(child);
                }
                return (
                    None,
                    Some(format!(
                        "child process {pid} wait failed: {error}; deferred reaping"
                    )),
                );
            }
        }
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

/// Unwind-safe release gate for polling test children.
///
/// The child blocks on its stdin pipe until the test writes `release` or the
/// gate is dropped, which closes the last writer and gives the child EOF.
#[cfg(test)]
pub(crate) struct ReleaseGate {
    writer: Option<UnixStream>,
}

#[cfg(test)]
impl ReleaseGate {
    /// Creates a gate paired with the child-side stdin stream.
    pub(crate) fn pair() -> io::Result<(Self, UnixStream)> {
        let (writer, reader) = UnixStream::pair()?;
        Ok((
            Self {
                writer: Some(writer),
            },
            reader,
        ))
    }

    /// Releases the child explicitly and closes the writer.
    pub(crate) fn release(mut self) {
        use std::io::Write;
        if let Some(mut writer) = self.writer.take() {
            let _ = writer.write_all(b"release\n");
        }
    }
}

#[cfg(test)]
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        let _ = self.writer.take();
    }
}

/// Shell loop that exits on an explicit `release` line or stdin EOF.
#[cfg(test)]
pub(crate) const RELEASE_GATE_SCRIPT: &str = r#"while IFS= read -r line; do
if [ "$line" = "release" ]; then exit 0; fi
done
exit 0
"#;

/// Spawns a release-gated test child whose gate closes on drop/unwind.
#[cfg(test)]
pub(crate) fn spawn_release_gated_test_child() -> io::Result<(Child, ReleaseGate)> {
    let (gate, reader) = ReleaseGate::pair()?;
    let child = Command::new("/bin/sh")
        .args(["-c", RELEASE_GATE_SCRIPT])
        .stdin(Stdio::from(OwnedFd::from(reader)))
        .spawn()?;
    Ok((child, gate))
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

    fn wait_for_process_reaped(pid: u32, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if matches!(process_status(pid), Ok(ProcessStatus::Missing)) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(10));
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
        let reaper = ProcessReaper::new().expect("create process reaper");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exit 7"]);
        start_process_group(&mut command);
        let child = command.spawn().expect("child should spawn");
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
        let start = Instant::now();
        let termination = terminate_child_process(child, &reaper);
        assert_eq!(termination.cleanup_error, None);
        assert_eq!(termination.status.and_then(|status| status.code()), Some(7));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "prompt exit should reap within the bound"
        );
        assert!(matches!(
            process_status(pid),
            Ok(ProcessStatus::Exited | ProcessStatus::Missing)
        ));
    }

    #[test]
    fn prompt_exit_cleanup_reaps_child_within_bound() {
        let reaper = ProcessReaper::new().expect("create process reaper");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exit 5"]);
        start_process_group(&mut command);
        let child = command.spawn().expect("child should spawn");
        let pid = child.id();
        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < wait_deadline {
            if unreaped_child_exited(pid).expect("process state should be readable") {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            unreaped_child_exited(pid).expect("process state should be readable"),
            "child should exit before cleanup begins"
        );
        let start = Instant::now();
        let termination = terminate_child_process(child, &reaper);
        assert_eq!(termination.cleanup_error, None);
        assert_eq!(termination.status.and_then(|status| status.code()), Some(5));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(wait_for_process_reaped(pid, Duration::from_secs(1)));
    }

    #[test]
    fn delayed_child_exit_is_deferred_and_reaped_with_cleanup_failure() {
        let reaper = ProcessReaper::new().expect("create process reaper");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "sleep 0.5; exit 9"]);
        start_process_group(&mut command);
        let child = command.spawn().expect("child should spawn");
        let pid = child.id();
        let start = Instant::now();
        // /bin/true succeeds without signaling the group, so the leader stays
        // alive past the reap deadline and must be handed to the reaper.
        let termination = terminate_child_process_with_programs(
            child,
            &["/bin/true"],
            Duration::from_millis(50),
            &reaper,
        );
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "cleanup must return within its reap bound"
        );
        assert_eq!(termination.status, None);
        let cleanup_error = termination
            .cleanup_error
            .expect("delayed exit should report a cleanup failure");
        assert!(
            cleanup_error.contains("reap deadline"),
            "unexpected cleanup error: {cleanup_error}"
        );
        assert!(
            matches!(
                process_status(pid),
                Ok(ProcessStatus::Running | ProcessStatus::Exited)
            ),
            "child should stay tracked after the reap deadline"
        );
        assert!(
            wait_for_process_reaped(pid, Duration::from_secs(2)),
            "deferred child should be reaped after it exits"
        );
    }

    #[test]
    fn abandoned_helper_is_owned_by_reaper_and_reaped_after_exit() {
        let reaper = ProcessReaper::new().expect("create process reaper");
        let child = Command::new("/bin/sh")
            .args(["-c", "sleep 0.4; exit 0"])
            .spawn()
            .expect("helper child should spawn");
        let pid = child.id();
        let start = Instant::now();
        let abandoned = reap_child_within(child, HELPER_REAP_TIMEOUT)
            .expect_err("helper should outlive the reap window");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "abandonment must not block past the caller's bound"
        );
        assert!(
            matches!(
                process_status(pid),
                Ok(ProcessStatus::Running | ProcessStatus::Exited)
            ),
            "helper should remain alive past the reap window"
        );
        reaper.defer(abandoned);
        assert!(
            wait_for_process_reaped(pid, Duration::from_secs(2)),
            "abandoned helper should be reaped after it exits"
        );
    }

    #[test]
    fn dropping_reaper_handle_does_not_join_until_supervisor_shutdown() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let component_reaper = supervisor.reaper();
        let (child, gate) = spawn_release_gated_test_child().expect("release-gated child");
        let pid = child.id();
        supervisor.reaper().defer(child);

        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let drop_handle = thread::spawn(move || {
            drop(component_reaper);
            let _ = dropped_tx.send(());
        });
        dropped_rx.recv_timeout(Duration::from_secs(2)).expect(
            "dropping a component handle must not join the shared worker while child is held",
        );
        drop_handle
            .join()
            .expect("component drop thread should not panic");
        assert!(
            matches!(process_status(pid), Ok(ProcessStatus::Running)),
            "deferred child should remain held while the supervisor survives"
        );

        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let shutdown_handle = thread::spawn(move || {
            drop(supervisor);
            let _ = shutdown_tx.send(());
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            shutdown_rx.try_recv().is_err(),
            "supervisor shutdown should wait while the deferred child is held"
        );
        gate.release();
        shutdown_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("supervisor shutdown should return after the child is released and reaped");
        shutdown_handle
            .join()
            .expect("supervisor drop thread should not panic");
        assert!(
            matches!(process_status(pid), Ok(ProcessStatus::Missing)),
            "deferred child should be reaped before supervisor shutdown returns"
        );
    }

    #[test]
    fn kill_helper_uses_absolute_program_and_cleared_environment() {
        assert!(
            KILL_PROGRAMS
                .iter()
                .all(|program| std::path::Path::new(program).is_absolute()),
            "kill helpers must not resolve through host PATH"
        );
        let (parent, child) = UnixStream::pair().expect("socket pair");
        let command = kill_helper_command("/usr/bin/kill", "-123", OwnedFd::from(child));
        assert_eq!(command.get_program(), std::ffi::OsStr::new("/usr/bin/kill"));
        let envs: Vec<_> = command.get_envs().collect();
        assert_eq!(envs.len(), 1);
        assert_eq!(envs[0].0, std::ffi::OsStr::new("LC_ALL"));
        assert_eq!(envs[0].1, Some(std::ffi::OsStr::new("C")));
        drop(parent);

        let reaper = ProcessReaper::new().expect("create process reaper");
        assert!(matches!(
            run_kill_helper("kill", "-1", &reaper),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));

        const FIXTURE_ENV: &str = "ORC_KILL_HELPER_FIXTURE";
        const DUMMY_ENV: &str = "ORC_KILL_HELPER_FIXTURE_SECRET";
        if std::env::var_os(FIXTURE_ENV).is_some() {
            let fixture_dir = std::env::current_dir().expect("fixture current directory");
            let probe = fixture_dir.join("probe.sh");
            let outcome = run_kill_helper(
                probe.to_str().expect("probe path should be UTF-8"),
                "-123",
                &ProcessReaper::new().expect("create process reaper"),
            )
            .expect("fixture helper should launch");
            match outcome {
                HelperOutcome::Exited(status, stderr) => {
                    assert!(status.success(), "fixture helper failed: {stderr}");
                    assert!(stderr.is_empty(), "unexpected helper stderr: {stderr}");
                }
                HelperOutcome::TimedOut => panic!("fixture helper timed out"),
            }
            let env = std::fs::read_to_string(fixture_dir.join("env.out"))
                .expect("helper should write its environment");
            assert!(
                env.lines().any(|line| line == "LC_ALL=C"),
                "helper should receive LC_ALL=C, got: {env}"
            );
            assert!(
                !env.lines().any(|line| line.starts_with("PATH=")),
                "helper must not inherit host PATH, got: {env}"
            );
            assert!(
                !env.lines()
                    .any(|line| line.starts_with(&format!("{DUMMY_ENV}="))),
                "helper must not inherit fixture dummy variable, got: {env}"
            );
            return;
        }

        use std::os::unix::fs::PermissionsExt;
        let fixture = tempfile::tempdir().expect("temp fixture");
        let probe = fixture.path().join("probe.sh");
        std::fs::write(&probe, "#!/bin/sh\n/usr/bin/env > env.out\n")
            .expect("write fixture helper");
        std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o755))
            .expect("make fixture helper executable");
        let status = Command::new(std::env::current_exe().expect("current test executable"))
            .args([
                "--exact",
                "process::tests::kill_helper_uses_absolute_program_and_cleared_environment",
                "--nocapture",
            ])
            .current_dir(fixture.path())
            .env(FIXTURE_ENV, "1")
            .env(DUMMY_ENV, "fixture-secret")
            .status()
            .expect("launch fixture test process");
        assert!(status.success(), "fixture test process should pass");
        assert!(
            fixture.path().join("env.out").exists(),
            "nested fixture test must produce env.out; a stale --exact selector could run zero tests"
        );
    }

    #[test]
    fn dropping_reaper_joins_worker_until_deferred_child_is_reaped() {
        let reaper = ProcessReaper::new().expect("create process reaper");
        let (child, gate) = spawn_release_gated_test_child().expect("release-gated child");
        let pid = child.id();
        reaper.defer(child);

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = thread::spawn(move || {
            drop(reaper);
            let _ = done_tx.send(());
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            done_rx.try_recv().is_err(),
            "shutdown should wait while the deferred child is held"
        );
        assert!(
            matches!(process_status(pid), Ok(ProcessStatus::Running)),
            "child should stay pending while release is held"
        );
        gate.release();
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("shutdown should join the reaper until the released child exits");
        handle.join().expect("reaper drop thread should not panic");
        assert!(
            matches!(process_status(pid), Ok(ProcessStatus::Missing)),
            "deferred child should already be reaped when shutdown returns"
        );
    }

    #[test]
    fn deferred_workspace_child_quarantines_workspace_until_reaped() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let fixture = tempfile::tempdir().expect("temp workspace fixture");
        let workspace = fixture.path().join("workspace");
        std::fs::create_dir_all(&workspace).expect("create workspace");
        let (child, gate) = spawn_release_gated_test_child().expect("release-gated child");
        let pid = child.id();
        supervisor.reaper().defer_for_workspace(child, &workspace);
        assert!(
            supervisor.is_workspace_cleanup_pending(&workspace),
            "deferred leader should quarantine its workspace"
        );
        assert!(
            !supervisor.wait_for_workspace_cleanup(&workspace, Duration::from_millis(30)),
            "quarantine should remain while the deferred child is held"
        );
        assert!(
            matches!(process_status(pid), Ok(ProcessStatus::Running)),
            "release-gated child should stay live until released"
        );
        gate.release();
        assert!(
            supervisor.wait_for_workspace_cleanup(&workspace, Duration::from_secs(2)),
            "reaper should acknowledge cleanup after reaping the deferred child"
        );
        assert!(!supervisor.is_workspace_cleanup_pending(&workspace));
        assert!(
            wait_for_process_reaped(pid, Duration::from_secs(2)),
            "deferred workspace child should be reaped"
        );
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
        let reaper = ProcessReaper::new().expect("create process reaper");
        assert_eq!(
            kill_process_group(4_000_000_000, &reaper),
            GroupSignalResult::AlreadyExited
        );
    }

    #[test]
    fn helper_launch_failure_is_reported_and_leader_reaped() {
        let reaper = ProcessReaper::new().expect("create process reaper");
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

        let termination = terminate_child_process_with_programs(
            child,
            &["/nonexistent/orc-kill-helper"],
            CHILD_REAP_TIMEOUT,
            &reaper,
        );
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

        assert_eq!(
            kill_process_group(child_pid, &reaper),
            GroupSignalResult::Signaled
        );
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "test cleanup should stop descendant"
        );
    }
}
