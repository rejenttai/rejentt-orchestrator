//! Codex app-server runner and protocol for Rejentt Orchestrator.
//!
//! Starts and manages the Codex app-server as a supervised child process,
//! speaks the pinned protocol over stdio, enforces deadlines and cancellation,
//! sanitizes the environment so no tracker secrets reach the child, and
//! records telemetry events. Includes supervised I/O threads, process-group
//! cleanup, and mock transcript tests for differential comparison.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use crate::process::{ProcessReaper, ProcessSupervisor};
use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Pinned Codex protocol version.
pub const CODEX_PROTOCOL_VERSION: &str = "1.0.0";

/// Timeout applied to standalone outbound message writes.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum accepted inbound protocol line length, including its delimiter.
const MAX_INBOUND_LINE_BYTES: usize = 1_048_576;

/// Bounded prefix retained from an oversized frame for classification.
const OVERSIZED_CLASSIFICATION_PREFIX_BYTES: usize = 4096;

/// Maximum number of telemetry events retained in the runner's event history.
const MAX_TELEMETRY_EVENTS: usize = 256;

/// Capacity of the supervised stdout event queue.
const READER_QUEUE_CAPACITY: usize = 64;

/// Timeout for each supervised socket read/write slice and shutdown check.
const IO_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Maximum cumulative bytes retained for non-completion messages in a turn.
const MAX_TURN_TRANSCRIPT_BYTES: usize = 8 * 1024 * 1024;

/// Typed identifier for a Codex thread/session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
pub struct ThreadId(u64);

impl ThreadId {
    /// Creates a new thread identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed identifier for a turn within a thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
pub struct TurnId(u64);

impl TurnId {
    /// Creates a new turn identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed error domain for Codex runner operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexError {
    /// The Codex app-server executable was not found.
    ExecutableNotFound {
        /// The path that was searched.
        path: String,
    },
    /// The child process could not be started.
    StartError {
        /// The underlying error message.
        source: String,
    },
    /// The protocol version reported by the server does not match the pinned version.
    ProtocolMismatch {
        /// The pinned version.
        expected: String,
        /// The version reported by the server.
        actual: String,
    },
    /// A message could not be serialized or deserialized.
    MessageError {
        /// The underlying error message.
        source: String,
    },
    /// An inbound frame exceeded framing limits without establishing that its
    /// type is safe to omit, or otherwise violated framing constraints.
    FramingError {
        /// The underlying framing failure detail.
        source: String,
    },
    /// Child process cleanup failed.
    CleanupFailed {
        /// The underlying cleanup failure detail.
        source: String,
    },
    /// An outbound message named a workspace other than the runner's launch workspace.
    WorkspaceMismatch {
        /// Canonical workspace selected at startup.
        expected: String,
        /// Caller-supplied workspace in the outbound message.
        actual: String,
    },
    /// An operation exceeded its deadline.
    Timeout {
        /// The operation that timed out.
        operation: String,
    },
    /// The child process exited unexpectedly.
    ProcessExited {
        /// The exit code, if available.
        code: Option<i32>,
    },
    /// Cancellation was requested before completion.
    Cancelled,
    /// An unsupported tool was requested.
    UnsupportedTool {
        /// The tool name that was rejected.
        tool: String,
    },
    /// The workspace path is quarantined while a deferred cleanup leader is
    /// not yet confirmed exited by the shared reaper.
    WorkspaceCleanupPending {
        /// The workspace path whose previous cleanup is still pending.
        workspace: String,
    },
}

impl std::fmt::Display for CodexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CodexError::ExecutableNotFound { path } => {
                write!(f, "Codex executable not found: {path}")
            }
            CodexError::StartError { source } => {
                write!(f, "failed to start Codex app-server: {source}")
            }
            CodexError::ProtocolMismatch { expected, actual } => {
                write!(f, "protocol mismatch: expected {expected}, got {actual}")
            }
            CodexError::MessageError { source } => {
                write!(f, "Codex message error: {source}")
            }
            CodexError::FramingError { source } => {
                write!(f, "Codex framing error: {source}")
            }
            CodexError::CleanupFailed { source } => {
                write!(f, "Codex child cleanup failed: {source}")
            }
            CodexError::WorkspaceMismatch { expected, actual } => {
                write!(
                    f,
                    "outbound workspace {actual} does not match runner workspace {expected}"
                )
            }
            CodexError::Timeout { operation } => {
                write!(f, "Codex operation timed out: {operation}")
            }
            CodexError::ProcessExited { code } => match code {
                Some(c) => write!(f, "Codex process exited with code {c}"),
                None => write!(f, "Codex process exited"),
            },
            CodexError::Cancelled => {
                write!(f, "Codex operation cancelled")
            }
            CodexError::UnsupportedTool { tool } => {
                write!(f, "unsupported tool: {tool}")
            }
            CodexError::WorkspaceCleanupPending { workspace } => {
                write!(f, "workspace cleanup is still pending: {workspace}")
            }
        }
    }
}

impl std::error::Error for CodexError {}

/// A message in the Codex protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexMessage {
    /// Protocol message type.
    pub r#type: String,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Turn identifier (optional for thread-level messages).
    pub turn_id: Option<TurnId>,
    /// Message payload (JSON-serializable).
    pub payload: serde_json::Value,
}

/// Protocol messages the runner can send.
#[derive(Debug, Clone, serde::Serialize)]
pub enum OutboundMessage {
    /// Initialize a thread with the pinned protocol version.
    Initialize {
        /// The thread identifier to initialize.
        thread_id: ThreadId,
        /// Canonical workspace assigned to the thread.
        workspace: String,
    },
    /// Start a turn within a thread.
    StartTurn {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier to start.
        turn_id: TurnId,
        /// Canonical workspace assigned to the turn.
        workspace: String,
    },
    /// Submit user input for a turn.
    UserInput {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
        /// Canonical workspace assigned to the turn.
        workspace: String,
        /// The user input text.
        input: String,
    },
    /// Cancel a running turn.
    CancelTurn {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier to cancel.
        turn_id: TurnId,
    },
    /// Approve a pending tool action.
    ApproveTool {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
        /// The tool call identifier to approve.
        tool_call_id: String,
    },
    /// Reject a pending tool action.
    RejectTool {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
        /// The tool call identifier to reject.
        tool_call_id: String,
    },
}

/// Protocol messages the runner can receive.
#[derive(Debug, Clone)]
pub enum InboundMessage {
    /// Server ready with protocol version.
    Ready {
        /// The protocol version reported by the server.
        version: String,
    },
    /// Turn started.
    TurnStarted {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
    },
    /// Turn completed successfully.
    TurnCompleted {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
    },
    /// Tool approval requested.
    ApprovalRequested {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
        /// The tool call identifier requesting approval.
        tool_call_id: String,
        /// The tool name requesting approval.
        tool: String,
    },
    /// Telemetry event.
    Telemetry {
        /// The telemetry event name.
        event: String,
    },
    /// Error from the server.
    Error {
        /// The error message.
        message: String,
    },
}

/// Telemetry event emitted by the runner.
#[derive(Debug, Clone)]
pub enum TelemetryEvent {
    /// Runner started the Codex process.
    Started,
    /// Runner received a message from the server.
    MessageReceived,
    /// Runner sent a message to the server.
    MessageSent,
    /// A turn was started.
    TurnStarted,
    /// A turn was completed.
    TurnCompleted,
    /// A tool approval was requested.
    ApprovalRequested,
    /// An unsupported tool was blocked.
    UnsupportedToolBlocked,
}

/// Result of running a turn through the Codex runner.
#[derive(Debug, Clone)]
pub struct TurnResult {
    /// The thread identifier.
    pub thread_id: ThreadId,
    /// The turn identifier.
    pub turn_id: TurnId,
    /// Inbound messages retained during the turn.
    ///
    /// Non-completion messages are retained until the cumulative transcript
    /// byte budget is exhausted; a matching completion within the inbound line
    /// limit is always retained.
    pub messages: Vec<InboundMessage>,
    /// Number of non-completion messages omitted from `messages` because the
    /// transcript budget was exhausted or because an oversized inbound
    /// telemetry frame was safely classified and skipped.
    pub omitted_messages: usize,
    /// Number of matching approval requests omitted from `messages` by the
    /// transcript budget.
    ///
    /// Oversized frames whose bounded classification does not establish them
    /// as safe-to-omit telemetry terminate the session with `FramingError`
    /// instead of reporting a turn result. When this is non-zero, the caller
    /// has incomplete approval records for the turn and must not treat the
    /// transcript as complete for approval decisions.
    pub omitted_approval_requests: usize,
}

enum WriterRequest {
    Line {
        line: String,
        done: mpsc::Sender<Result<(), String>>,
    },
}

enum ReaderEvent {
    Line(String),
    Oversized(Vec<u8>),
    Eof,
    IoError(String),
}

type WriterTx = mpsc::SyncSender<WriterRequest>;
type ReaderRx = mpsc::Receiver<ReaderEvent>;

/// Supervised Codex app-server child process.
pub struct CodexRunner {
    child: Option<Child>,
    writer_tx: Option<WriterTx>,
    reader_rx: Option<ReaderRx>,
    reader_thread: Option<thread::JoinHandle<()>>,
    writer_thread: Option<thread::JoinHandle<()>>,
    shutdown: Arc<AtomicBool>,
    reaper: ProcessReaper,
    telemetry: Vec<TelemetryEvent>,
    telemetry_dropped: usize,
    omitted_inbound_frames: usize,
    cancelled: bool,
    cleanup_failure: Option<String>,
    workspace_path: PathBuf,
    workspace_protocol: String,
    active_turn: Option<(ThreadId, TurnId)>,
    cancel_flag: Arc<AtomicBool>,
    #[cfg(test)]
    receive_wait_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

struct GuardParts {
    child: Option<Child>,
    writer_tx: Option<WriterTx>,
    reader_rx: Option<ReaderRx>,
    reader_thread: Option<thread::JoinHandle<()>>,
    writer_thread: Option<thread::JoinHandle<()>>,
    shutdown: Arc<AtomicBool>,
}

struct ChildGuard {
    child: Option<Child>,
    writer_tx: Option<WriterTx>,
    reader_rx: Option<ReaderRx>,
    reader_thread: Option<thread::JoinHandle<()>>,
    writer_thread: Option<thread::JoinHandle<()>>,
    shutdown: Arc<AtomicBool>,
    reaper: ProcessReaper,
    workspace: PathBuf,
}

impl ChildGuard {
    fn new(
        child: Child,
        shutdown: Arc<AtomicBool>,
        reaper: ProcessReaper,
        workspace: PathBuf,
    ) -> Self {
        Self {
            child: Some(child),
            writer_tx: None,
            reader_rx: None,
            reader_thread: None,
            writer_thread: None,
            shutdown,
            reaper,
            workspace,
        }
    }

    fn terminate(&mut self) -> Result<Option<ExitStatus>, String> {
        let reaper = self.reaper.clone();
        let workspace = self.workspace.clone();
        terminate_resources_with(
            &mut self.child,
            &self.shutdown,
            &mut self.writer_tx,
            &mut self.reader_rx,
            &mut self.reader_thread,
            &mut self.writer_thread,
            |owned| {
                crate::process::terminate_child_process_for_workspace(
                    owned,
                    &reaper,
                    Some(&workspace),
                )
            },
        )
    }

    #[cfg(test)]
    fn terminate_deferring_live_child(&mut self) -> Result<Option<ExitStatus>, String> {
        self.shutdown.store(true, Ordering::SeqCst);
        let status = match self.child.take() {
            Some(child) => {
                let termination = crate::process::defer_live_child_for_test(
                    child,
                    &self.reaper,
                    Some(&self.workspace),
                );
                if let Some(error) = termination.cleanup_error {
                    return Err(error);
                }
                termination.status
            }
            None => None,
        };
        Ok(status)
    }

    fn disarm(mut self) -> GuardParts {
        GuardParts {
            child: self.child.take(),
            writer_tx: self.writer_tx.take(),
            reader_rx: self.reader_rx.take(),
            reader_thread: self.reader_thread.take(),
            writer_thread: self.writer_thread.take(),
            shutdown: Arc::clone(&self.shutdown),
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.child.is_some()
            || self.writer_tx.is_some()
            || self.reader_rx.is_some()
            || self.reader_thread.is_some()
            || self.writer_thread.is_some()
        {
            let _ = self.terminate();
        }
    }
}

fn terminate_resources_with<F>(
    child: &mut Option<Child>,
    shutdown: &Arc<AtomicBool>,
    writer_tx: &mut Option<WriterTx>,
    reader_rx: &mut Option<ReaderRx>,
    reader_thread: &mut Option<thread::JoinHandle<()>>,
    writer_thread: &mut Option<thread::JoinHandle<()>>,
    terminate_child: F,
) -> Result<Option<ExitStatus>, String>
where
    F: FnOnce(Child) -> crate::process::ProcessTermination,
{
    shutdown.store(true, Ordering::SeqCst);
    *writer_tx = None;
    let mut errors = Vec::new();
    let status = if let Some(child) = child.take() {
        let termination = terminate_child(child);
        if let Some(error) = termination.cleanup_error {
            errors.push(error);
        }
        termination.status
    } else {
        None
    };
    *reader_rx = None;
    if let Some(handle) = reader_thread.take()
        && handle.join().is_err()
    {
        errors.push("stdout reader thread panicked".to_string());
    }
    if let Some(handle) = writer_thread.take()
        && handle.join().is_err()
    {
        errors.push("stdin writer thread panicked".to_string());
    }
    if errors.is_empty() {
        Ok(status)
    } else {
        Err(errors.join("; "))
    }
}

impl CodexRunner {
    /// Supported list of tools allowed by the orchestrator policy.
    const SUPPORTED_TOOLS: [&str; 4] = ["read", "write", "edit", "grep"];

    /// Creates a new runner and starts the Codex app-server child process.
    ///
    /// `executable` is resolved against the caller's working directory and
    /// the allowlisted host `PATH` before the child changes into `workspace`,
    /// and only an absolute pathname selected from that host lookup is
    /// launched. Resolving before changing directory prevents lookup from
    /// implicitly using the child's working directory, but it does not exclude
    /// task-controlled executables: callers must supply a trusted host working
    /// directory, `PATH`, and executable location outside task-controlled
    /// locations. Metadata checks do not establish a trusted location or pin
    /// executable identity; the selected value is an absolute pathname, not a
    /// pinned executable identity. Bare commands inspect and attempt `PATH`
    /// candidates in order, continue past candidates that cannot be inspected
    /// or launched (including scripts with missing interpreters), and stop
    /// inspecting `PATH` as soon as one launches; an explicitly named broken
    /// executable returns `StartError` without substituting another candidate.
    /// Workspace admission and launch are serialized with workspace lifecycle
    /// operations and cleanup deferral publication through a shared
    /// per-workspace lifecycle lease. `args`
    /// are passed as separate arguments (for example `app-server`). The child
    /// runs in the validated `workspace` directory and its environment is
    /// replaced with an explicit non-secret allowlist so tracker credentials
    /// cannot reach it. `stderr` is discarded to prevent pipe backpressure
    /// from blocking the child. Deferred child cleanup is owned by
    /// `supervisor`, which must remain alive for the runner's lifetime so
    /// failed startup and component teardown do not join the shared reaper.
    /// Startup fails with `WorkspaceCleanupPending` while the shared
    /// supervisor quarantines `workspace` after deferring an earlier leader
    /// or after failed process-group signaling;
    /// [`ProcessSupervisor::wait_for_workspace_cleanup`] acknowledges deferred
    /// leader cleanup, while
    /// [`ProcessSupervisor::confirm_workspace_group_cleanup`] clears a
    /// resolved group-signal failure quarantine.
    pub fn start(
        executable: &str,
        args: &[&str],
        workspace: &Path,
        startup_timeout: Duration,
        supervisor: &ProcessSupervisor,
    ) -> Result<Self, CodexError> {
        Self::start_with_post_spawn_hook(
            executable,
            args,
            workspace,
            startup_timeout,
            supervisor,
            |_| Ok(()),
        )
    }

    fn start_with_post_spawn_hook<F>(
        executable: &str,
        args: &[&str],
        workspace: &Path,
        startup_timeout: Duration,
        supervisor: &ProcessSupervisor,
        post_spawn: F,
    ) -> Result<Self, CodexError>
    where
        F: FnOnce(&mut ChildGuard) -> Result<(), CodexError>,
    {
        let workspace = workspace
            .canonicalize()
            .map_err(|e| CodexError::StartError {
                source: format!("invalid workspace {}: {e}", workspace.display()),
            })?;
        if !workspace.is_dir() {
            return Err(CodexError::StartError {
                source: format!("workspace is not a directory: {}", workspace.display()),
            });
        }
        let workspace_protocol = workspace
            .to_str()
            .ok_or_else(|| CodexError::StartError {
                source: format!("workspace path is not valid UTF-8: {}", workspace.display()),
            })?
            .to_string();
        let reaper = supervisor.reaper();
        let _startup_lease = reaper.workspace_lease(&workspace);
        if supervisor.is_workspace_cleanup_pending(&workspace) {
            return Err(CodexError::WorkspaceCleanupPending {
                workspace: workspace_protocol,
            });
        }

        if let Err(error) = crate::process::ensure_process_observation() {
            return Err(CodexError::StartError {
                source: format!("process state observation unavailable: {error}"),
            });
        }

        let (stdin_parent, stdin_child) =
            UnixStream::pair().map_err(|error| start_io_error("stdin socket", error))?;
        let (stdout_parent, stdout_child) =
            UnixStream::pair().map_err(|error| start_io_error("stdout socket", error))?;
        configure_io_stream(&stdin_parent)
            .map_err(|error| start_io_error("stdin socket timeout", error))?;
        configure_io_stream(&stdout_parent)
            .map_err(|error| start_io_error("stdout socket timeout", error))?;

        if executable.is_empty() {
            return Err(CodexError::ExecutableNotFound {
                path: executable.to_string(),
            });
        }
        let host_cwd = std::env::current_dir().map_err(|error| CodexError::StartError {
            source: format!("current directory unavailable for executable lookup: {error}"),
        })?;
        let mut child: Option<Child> = None;
        if executable.contains('/') {
            let candidate = resolve_explicit_codex_candidate(executable, &host_cwd)?;
            let spawned =
                spawn_codex_candidate(&candidate, args, &workspace, &stdin_child, &stdout_child)
                    .map_err(|source| CodexError::StartError { source })?;
            child = Some(spawned);
        } else {
            let path_var = std::env::var_os("PATH");
            launch_bare_codex_command(
                executable,
                &host_cwd,
                path_var.as_deref(),
                should_attempt_path_candidate,
                |candidate| {
                    let spawned = spawn_codex_candidate(
                        candidate,
                        args,
                        &workspace,
                        &stdin_child,
                        &stdout_child,
                    )?;
                    child = Some(spawned);
                    Ok(())
                },
            )?;
        }
        drop(stdin_child);
        drop(stdout_child);
        let child = child.ok_or_else(|| CodexError::StartError {
            source: "executable launch produced no child process".to_string(),
        })?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let mut guard = ChildGuard::new(
            child,
            Arc::clone(&shutdown),
            reaper.clone(),
            workspace.clone(),
        );
        post_spawn(&mut guard)?;

        let (writer_tx, writer_rx) = mpsc::sync_channel::<WriterRequest>(1);
        guard.writer_tx = Some(writer_tx);
        let writer_shutdown = Arc::clone(&shutdown);
        match thread::Builder::new()
            .name("codex-stdin-writer".to_string())
            .spawn(move || writer_loop(stdin_parent, writer_rx, writer_shutdown))
        {
            Ok(handle) => guard.writer_thread = Some(handle),
            Err(error) => {
                let cleanup = guard.terminate();
                return Err(start_error_with_cleanup(
                    format!("failed to spawn stdin writer thread: {error}"),
                    cleanup,
                ));
            }
        }

        let (reader_tx, reader_rx) = mpsc::sync_channel::<ReaderEvent>(READER_QUEUE_CAPACITY);
        guard.reader_rx = Some(reader_rx);
        let reader_shutdown = Arc::clone(&shutdown);
        match thread::Builder::new()
            .name("codex-stdout-reader".to_string())
            .spawn(move || reader_loop(stdout_parent, reader_tx, reader_shutdown))
        {
            Ok(handle) => guard.reader_thread = Some(handle),
            Err(error) => {
                let cleanup = guard.terminate();
                return Err(start_error_with_cleanup(
                    format!("failed to spawn stdout reader thread: {error}"),
                    cleanup,
                ));
            }
        }

        let parts = guard.disarm();
        let mut runner = Self {
            child: parts.child,
            writer_tx: parts.writer_tx,
            reader_rx: parts.reader_rx,
            reader_thread: parts.reader_thread,
            writer_thread: parts.writer_thread,
            shutdown: parts.shutdown,
            reaper,
            telemetry: vec![TelemetryEvent::Started],
            telemetry_dropped: 0,
            omitted_inbound_frames: 0,
            cancelled: false,
            cleanup_failure: None,
            workspace_path: workspace,
            workspace_protocol,
            active_turn: None,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            receive_wait_hook: None,
        };

        if let Err(error) = runner.wait_for_message(startup_timeout) {
            return Err(runner.terminate_with_error(error));
        }

        Ok(runner)
    }

    /// Returns whether cancellation has been requested or completed.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled || self.cancel_flag.load(Ordering::SeqCst)
    }

    /// Returns a shared flag that requests cancellation when set to `true`.
    ///
    /// The flag can be set from another thread while a send, receive, or
    /// active turn is blocked. In-flight operations observe it within a
    /// bounded polling interval, terminate the supervised child process
    /// group, record cancellation, and return `CodexError::Cancelled` (or
    /// `CleanupFailed` if termination also fails).
    pub fn cancellation_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel_flag)
    }

    fn cancel_if_requested(&mut self) -> Result<(), CodexError> {
        if self.cancelled {
            return Err(CodexError::Cancelled);
        }
        if self.cancel_flag.load(Ordering::SeqCst) {
            self.cancelled = true;
            self.active_turn = None;
            return Err(self.terminate_with_error(CodexError::Cancelled));
        }
        Ok(())
    }

    /// Requests cancellation and stops/reaps the supervised child process.
    ///
    /// The runner is left in a cancelled state; subsequent operations return
    /// `CodexError::Cancelled`. Repeated calls are safe. A cleanup failure
    /// recorded by any earlier teardown path is retained and reported again on
    /// later `cancel` calls rather than being replaced by success; successful
    /// cleanup reports `Ok(())` afterwards.
    pub fn cancel(&mut self) -> Result<(), CodexError> {
        if self.cancelled {
            return self.cleanup_result();
        }
        if let Some((thread_id, turn_id)) = self.active_turn {
            let _ = self.send_until(
                OutboundMessage::CancelTurn { thread_id, turn_id },
                deadline_from(Duration::from_millis(100)),
                "cancel",
            );
        }
        self.cancel_flag.store(true, Ordering::SeqCst);
        self.cancelled = true;
        self.active_turn = None;
        let _ = self.terminate_child();
        self.cleanup_result()
    }

    fn record_telemetry(&mut self, event: TelemetryEvent) {
        if self.telemetry.len() >= MAX_TELEMETRY_EVENTS {
            self.telemetry_dropped = self.telemetry_dropped.saturating_add(1);
        } else {
            self.telemetry.push(event);
        }
    }

    /// Returns the number of telemetry events dropped after the retained
    /// event history reached its capacity.
    pub fn telemetry_dropped(&self) -> usize {
        self.telemetry_dropped
    }

    /// Returns the cumulative number of oversized inbound frames that were
    /// safely classified as telemetry, drained, and skipped without tearing
    /// down the session.
    pub fn omitted_inbound_frames(&self) -> usize {
        self.omitted_inbound_frames
    }

    fn cleanup_result(&self) -> Result<(), CodexError> {
        match self.cleanup_failure.as_deref() {
            Some(source) => Err(CodexError::CleanupFailed {
                source: source.to_string(),
            }),
            None => Ok(()),
        }
    }

    /// Returns telemetry events recorded so far.
    pub fn telemetry(&self) -> &[TelemetryEvent] {
        &self.telemetry
    }

    /// Sends an outbound message to the Codex server within a bounded timeout.
    ///
    /// A pending cancellation is observed first and stops the supervised child
    /// before returning `Cancelled`. Otherwise, messages carrying a workspace
    /// selector must name this runner's canonical launch workspace; other
    /// workspaces are rejected with `WorkspaceMismatch` before serialization or
    /// I/O.
    pub fn send(&mut self, msg: OutboundMessage) -> Result<(), CodexError> {
        self.cancel_if_requested()?;
        self.validate_message_workspace(&msg)?;
        self.send_until(msg, deadline_from(DEFAULT_SEND_TIMEOUT), "send")
    }

    fn validate_message_workspace(&self, msg: &OutboundMessage) -> Result<(), CodexError> {
        let workspace = match msg {
            OutboundMessage::Initialize { workspace, .. }
            | OutboundMessage::StartTurn { workspace, .. }
            | OutboundMessage::UserInput { workspace, .. } => workspace,
            OutboundMessage::CancelTurn { .. }
            | OutboundMessage::ApproveTool { .. }
            | OutboundMessage::RejectTool { .. } => return Ok(()),
        };
        if workspace == &self.workspace_protocol {
            Ok(())
        } else {
            Err(CodexError::WorkspaceMismatch {
                expected: self.workspace_protocol.clone(),
                actual: workspace.clone(),
            })
        }
    }

    /// Sends an outbound message before `deadline`; terminates the child on expiry.
    fn send_until(
        &mut self,
        msg: OutboundMessage,
        deadline: Instant,
        operation: &str,
    ) -> Result<(), CodexError> {
        self.cancel_if_requested()?;
        let line = serde_json::to_string(&msg).map_err(|e| CodexError::MessageError {
            source: e.to_string(),
        })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let error = CodexError::Timeout {
                operation: operation.to_string(),
            };
            return Err(self.terminate_with_error(error));
        }
        let writer_tx = match self.writer_tx.as_ref() {
            Some(writer_tx) => writer_tx.clone(),
            None => {
                return Err(CodexError::MessageError {
                    source: "stdin writer unavailable".to_string(),
                });
            }
        };
        let (done_tx, done_rx) = mpsc::channel();
        if writer_tx
            .send(WriterRequest::Line {
                line,
                done: done_tx,
            })
            .is_err()
        {
            let error = CodexError::MessageError {
                source: "stdin writer unavailable".to_string(),
            };
            return Err(self.terminate_with_error(error));
        }
        drop(writer_tx);
        loop {
            self.cancel_if_requested()?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let error = CodexError::Timeout {
                    operation: operation.to_string(),
                };
                return Err(self.terminate_with_error(error));
            }
            let wait = remaining.min(IO_POLL_INTERVAL);
            match done_rx.recv_timeout(wait) {
                Ok(Ok(())) => {
                    self.record_telemetry(TelemetryEvent::MessageSent);
                    return Ok(());
                }
                Ok(Err(source)) => {
                    let error = CodexError::MessageError { source };
                    return Err(self.terminate_with_error(error));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let error = CodexError::MessageError {
                        source: "stdin writer disconnected".to_string(),
                    };
                    return Err(self.terminate_with_error(error));
                }
            }
        }
    }

    /// Receives one inbound message from the Codex server within `timeout`.
    ///
    /// A timeout returns `CodexError::Timeout` without terminating the child
    /// or discarding transport state, so callers can poll again and receive a
    /// late reply. A cancellation request observed in the timeout path stops
    /// the child and returns `CodexError::Cancelled`. Protocol errors and
    /// transport closure still retire the child.
    pub fn receive(&mut self, timeout: Duration) -> Result<InboundMessage, CodexError> {
        self.receive_until(deadline_from(timeout), "receive", false)
    }

    /// Receives one inbound message before `deadline`.
    ///
    /// When `terminate_on_timeout` is true (startup and turn operations), an
    /// expired deadline stops the supervised child; otherwise the session is
    /// left running for a later bounded receive.
    fn receive_until(
        &mut self,
        deadline: Instant,
        operation: &str,
        terminate_on_timeout: bool,
    ) -> Result<InboundMessage, CodexError> {
        loop {
            self.cancel_if_requested()?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let error = CodexError::Timeout {
                    operation: operation.to_string(),
                };
                return Err(if terminate_on_timeout {
                    self.terminate_with_error(error)
                } else {
                    error
                });
            }
            let wait = remaining.min(IO_POLL_INTERVAL);
            #[cfg(test)]
            if let Some(hook) = &self.receive_wait_hook {
                hook();
            }
            let event = {
                let receiver = self
                    .reader_rx
                    .as_ref()
                    .ok_or_else(|| CodexError::MessageError {
                        source: "stdout reader unavailable".to_string(),
                    })?;
                receiver.recv_timeout(wait)
            };
            match event {
                Ok(ReaderEvent::Line(line)) => {
                    self.cancel_if_requested()?;
                    self.record_telemetry(TelemetryEvent::MessageReceived);
                    return match self.parse_inbound(&line) {
                        Ok(message) => Ok(message),
                        Err(error) => Err(self.terminate_with_error(error)),
                    };
                }
                Ok(ReaderEvent::Oversized(prefix)) => {
                    self.cancel_if_requested()?;
                    match classify_oversized_frame(&prefix) {
                        OversizedClassification::SafeToOmit => {
                            self.omitted_inbound_frames =
                                self.omitted_inbound_frames.saturating_add(1);
                            continue;
                        }
                        OversizedClassification::Unsafe(source) => {
                            return Err(
                                self.terminate_with_error(CodexError::FramingError { source })
                            );
                        }
                    }
                }
                Ok(ReaderEvent::Eof) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.cancel_if_requested()?;
                    return Err(self.transport_closed_error(deadline));
                }
                Ok(ReaderEvent::IoError(source)) => {
                    self.cancel_if_requested()?;
                    return match self.terminate_child() {
                        Ok(_) => Err(CodexError::MessageError { source }),
                        Err(cleanup) => Err(CodexError::CleanupFailed {
                            source: format!("{source}; cleanup failed: {cleanup}"),
                        }),
                    };
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    self.cancel_if_requested()?;
                    if Instant::now() < deadline {
                        continue;
                    }
                    if self.child_exited_unreaped() {
                        return match self.terminate_child() {
                            Ok(Some(status)) => Err(CodexError::ProcessExited {
                                code: status.code(),
                            }),
                            Ok(None) => Err(CodexError::MessageError {
                                source: "child exited without a wait status".to_string(),
                            }),
                            Err(source) => Err(CodexError::CleanupFailed { source }),
                        };
                    }
                    if terminate_on_timeout {
                        let error = CodexError::Timeout {
                            operation: operation.to_string(),
                        };
                        return Err(self.terminate_with_error(error));
                    }
                    return Err(CodexError::Timeout {
                        operation: operation.to_string(),
                    });
                }
            }
        }
    }

    fn child_exited_unreaped(&self) -> bool {
        self.child.as_ref().is_some_and(|child| {
            matches!(crate::process::unreaped_child_exited(child.id()), Ok(true))
        })
    }

    fn child_exited_with_grace(&self, deadline: Instant) -> io::Result<bool> {
        let Some(child) = self.child.as_ref() else {
            return Ok(true);
        };
        wait_for_child_exit_with_grace(child.id(), deadline)
    }

    fn transport_closed_error(&mut self, deadline: Instant) -> CodexError {
        match self.child_exited_with_grace(deadline) {
            Ok(true) => match self.terminate_child() {
                Ok(Some(status)) => CodexError::ProcessExited {
                    code: status.code(),
                },
                Ok(None) => CodexError::MessageError {
                    source: "child transport closed without an exit status".to_string(),
                },
                Err(source) => CodexError::CleanupFailed { source },
            },
            Ok(false) => match self.terminate_child() {
                Ok(_) => CodexError::MessageError {
                    source: "child transport closed while process still running".to_string(),
                },
                Err(source) => CodexError::CleanupFailed {
                    source: format!(
                        "child transport closed while process still running; cleanup failed: {source}"
                    ),
                },
            },
            Err(error) => {
                let base = format!("child transport closed and process state unavailable: {error}");
                match self.terminate_child() {
                    Ok(_) => CodexError::MessageError { source: base },
                    Err(source) => CodexError::CleanupFailed {
                        source: format!("{base}; cleanup failed: {source}"),
                    },
                }
            }
        }
    }

    fn terminate_with_error(&mut self, error: CodexError) -> CodexError {
        match self.terminate_child() {
            Ok(_) => error,
            Err(source) => CodexError::CleanupFailed {
                source: format!("{error}; cleanup failed: {source}"),
            },
        }
    }

    /// Waits for the initial `Ready` message within `timeout`.
    fn wait_for_message(&mut self, timeout: Duration) -> Result<(), CodexError> {
        let deadline = deadline_from(timeout);
        loop {
            match self.receive_until(deadline, "startup", true)? {
                InboundMessage::Ready { version } => {
                    if version != CODEX_PROTOCOL_VERSION {
                        return Err(CodexError::ProtocolMismatch {
                            expected: CODEX_PROTOCOL_VERSION.to_string(),
                            actual: version,
                        });
                    }
                    return Ok(());
                }
                _ => continue,
            }
        }
    }

    /// Parses a raw line into an InboundMessage, validating required fields.
    fn parse_inbound(&self, line: &str) -> Result<InboundMessage, CodexError> {
        let value: serde_json::Value =
            serde_json::from_str(line).map_err(|e| CodexError::MessageError {
                source: e.to_string(),
            })?;

        let msg_type = required_str(&value, "type")?;

        match msg_type {
            "ready" => Ok(InboundMessage::Ready {
                version: required_str(&value, "version")?.to_string(),
            }),
            "turn_started" => Ok(InboundMessage::TurnStarted {
                thread_id: ThreadId::new(required_u64(&value, "thread_id")?),
                turn_id: TurnId::new(required_u64(&value, "turn_id")?),
            }),
            "turn_completed" => Ok(InboundMessage::TurnCompleted {
                thread_id: ThreadId::new(required_u64(&value, "thread_id")?),
                turn_id: TurnId::new(required_u64(&value, "turn_id")?),
            }),
            "approval_requested" => Ok(InboundMessage::ApprovalRequested {
                thread_id: ThreadId::new(required_u64(&value, "thread_id")?),
                turn_id: TurnId::new(required_u64(&value, "turn_id")?),
                tool_call_id: required_nonempty_str(&value, "tool_call_id")?.to_string(),
                tool: required_nonempty_str(&value, "tool")?.to_string(),
            }),
            "telemetry" => Ok(InboundMessage::Telemetry {
                event: required_str(&value, "event")?.to_string(),
            }),
            "error" => Ok(InboundMessage::Error {
                message: required_str(&value, "message")?.to_string(),
            }),
            _ => Err(CodexError::MessageError {
                source: format!("unknown message type: {msg_type}"),
            }),
        }
    }

    fn workspace_string(&self) -> &str {
        &self.workspace_protocol
    }

    /// Initializes a thread on the server.
    pub fn initialize_thread(&mut self, thread_id: ThreadId) -> Result<(), CodexError> {
        self.send(OutboundMessage::Initialize {
            thread_id,
            workspace: self.workspace_string().to_string(),
        })
    }

    /// Starts a turn within a thread.
    pub fn start_turn(&mut self, thread_id: ThreadId, turn_id: TurnId) -> Result<(), CodexError> {
        self.send(OutboundMessage::StartTurn {
            thread_id,
            turn_id,
            workspace: self.workspace_string().to_string(),
        })
    }

    /// Submits user input for a turn.
    pub fn user_input(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: String,
    ) -> Result<(), CodexError> {
        self.send(OutboundMessage::UserInput {
            thread_id,
            turn_id,
            workspace: self.workspace_string().to_string(),
            input,
        })
    }

    /// Cancels a running turn.
    pub fn cancel_turn(&mut self, thread_id: ThreadId, turn_id: TurnId) -> Result<(), CodexError> {
        self.send(OutboundMessage::CancelTurn { thread_id, turn_id })
    }

    /// Approves a pending tool action.
    pub fn approve_tool(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        tool_call_id: String,
    ) -> Result<(), CodexError> {
        self.send(OutboundMessage::ApproveTool {
            thread_id,
            turn_id,
            tool_call_id,
        })
    }

    /// Rejects a pending tool action.
    pub fn reject_tool(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        tool_call_id: String,
    ) -> Result<(), CodexError> {
        self.send(OutboundMessage::RejectTool {
            thread_id,
            turn_id,
            tool_call_id,
        })
    }

    /// Checks whether a tool is supported by orchestrator policy.
    pub fn is_tool_supported(tool: &str) -> bool {
        Self::SUPPORTED_TOOLS.contains(&tool)
    }

    /// Rejects an unsupported tool, recording telemetry.
    pub fn reject_unsupported_tool(&mut self, tool: &str) -> Result<(), CodexError> {
        if Self::is_tool_supported(tool) {
            return Ok(());
        }
        self.record_telemetry(TelemetryEvent::UnsupportedToolBlocked);
        Err(CodexError::UnsupportedTool {
            tool: tool.to_string(),
        })
    }

    /// Runs a complete turn: initialize, start, input, wait for completion.
    ///
    /// The deadline covers outbound writes and inbound reads. Non-completion
    /// messages are retained until the cumulative transcript budget is
    /// reached; later over-budget messages and safely classified oversized
    /// telemetry frames are counted in `TurnResult` instead of stopping the
    /// session. An oversized frame is skipped only when bounded classification
    /// establishes its type as telemetry; any other oversized or unclassified
    /// frame returns a typed `FramingError` after retiring the session. A
    /// matching completion is returned when it arrives within the inbound line
    /// limit; an oversized completion cannot be recovered and produces a
    /// framing error instead. Unrelated completion messages do not finish the
    /// turn. Approval requests are recorded without an automatic decision, and
    /// `TurnResult` reports when matching approval records were omitted so
    /// callers do not treat the transcript as complete. Server errors return a
    /// typed `MessageError` after the child session is stopped. Any error
    /// stops the supervised child so a later call cannot overlap an unfinished
    /// turn.
    pub fn run_turn(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: &str,
        timeout: Duration,
    ) -> Result<TurnResult, CodexError> {
        self.run_turn_with_limit(
            thread_id,
            turn_id,
            input,
            timeout,
            MAX_TURN_TRANSCRIPT_BYTES,
        )
    }

    fn run_turn_with_limit(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: &str,
        timeout: Duration,
        transcript_limit: usize,
    ) -> Result<TurnResult, CodexError> {
        self.cancel_if_requested()?;
        self.active_turn = Some((thread_id, turn_id));
        let result = self.run_turn_until(
            thread_id,
            turn_id,
            input,
            deadline_from(timeout),
            transcript_limit,
        );
        self.active_turn = None;
        match result {
            Ok(turn) => Ok(turn),
            Err(error) => Err(self.terminate_with_error(error)),
        }
    }

    fn run_turn_until(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: &str,
        deadline: Instant,
        transcript_limit: usize,
    ) -> Result<TurnResult, CodexError> {
        let workspace = self.workspace_string().to_string();
        self.send_until(
            OutboundMessage::Initialize {
                thread_id,
                workspace: workspace.clone(),
            },
            deadline,
            "run_turn",
        )?;
        self.send_until(
            OutboundMessage::StartTurn {
                thread_id,
                turn_id,
                workspace: workspace.clone(),
            },
            deadline,
            "run_turn",
        )?;
        self.send_until(
            OutboundMessage::UserInput {
                thread_id,
                turn_id,
                workspace,
                input: input.to_string(),
            },
            deadline,
            "run_turn",
        )?;

        let mut messages = Vec::new();
        let mut retained_bytes = 0usize;
        let mut omitted_messages = 0usize;
        let mut omitted_approval_requests = 0usize;
        loop {
            let before_receive = self.omitted_inbound_frames;
            let message = self.receive_until(deadline, "run_turn", true)?;
            let skipped_oversized = self.omitted_inbound_frames.saturating_sub(before_receive);
            if skipped_oversized > 0 {
                omitted_messages = omitted_messages.saturating_add(skipped_oversized);
            }
            match message {
                InboundMessage::TurnCompleted {
                    thread_id: completed_thread,
                    turn_id: completed_turn,
                } => {
                    let matched = completed_thread == thread_id && completed_turn == turn_id;
                    let completed = InboundMessage::TurnCompleted {
                        thread_id: completed_thread,
                        turn_id: completed_turn,
                    };
                    // The matching completion is authoritative for this turn.
                    // Return it even when retaining it crosses the transcript
                    // budget; prior retained messages were already bounded.
                    if matched {
                        messages.push(completed);
                        return Ok(TurnResult {
                            thread_id,
                            turn_id,
                            messages,
                            omitted_messages,
                            omitted_approval_requests,
                        });
                    }
                    if retain_transcript_message(&mut retained_bytes, transcript_limit, &completed)
                    {
                        messages.push(completed);
                    } else {
                        omitted_messages = omitted_messages.saturating_add(1);
                    }
                }
                InboundMessage::ApprovalRequested {
                    thread_id: request_thread,
                    turn_id: request_turn,
                    tool_call_id,
                    tool,
                } => {
                    let matching = request_thread == thread_id && request_turn == turn_id;
                    let request = InboundMessage::ApprovalRequested {
                        thread_id: request_thread,
                        turn_id: request_turn,
                        tool_call_id,
                        tool,
                    };
                    let retained =
                        retain_transcript_message(&mut retained_bytes, transcript_limit, &request);
                    if matching {
                        self.record_telemetry(TelemetryEvent::ApprovalRequested);
                    }
                    if retained {
                        messages.push(request);
                    } else {
                        omitted_messages = omitted_messages.saturating_add(1);
                        if matching {
                            omitted_approval_requests = omitted_approval_requests.saturating_add(1);
                        }
                    }
                }
                InboundMessage::Error { message } => {
                    return Err(CodexError::MessageError {
                        source: format!("server error: {message}"),
                    });
                }
                other => {
                    if retain_transcript_message(&mut retained_bytes, transcript_limit, &other) {
                        messages.push(other);
                    } else {
                        omitted_messages = omitted_messages.saturating_add(1);
                    }
                }
            }
        }
    }

    fn has_supervised_resources(&self) -> bool {
        self.child.is_some()
            || self.writer_tx.is_some()
            || self.reader_rx.is_some()
            || self.reader_thread.is_some()
            || self.writer_thread.is_some()
    }

    fn terminate_child(&mut self) -> Result<Option<ExitStatus>, String> {
        let reaper = self.reaper.clone();
        let workspace = self.workspace_path.clone();
        let _lease = reaper.workspace_lease(&workspace);
        self.terminate_child_with(move |child| {
            crate::process::terminate_child_process_for_workspace(child, &reaper, Some(&workspace))
        })
    }

    fn terminate_child_with<F>(&mut self, terminate: F) -> Result<Option<ExitStatus>, String>
    where
        F: FnOnce(Child) -> crate::process::ProcessTermination,
    {
        if !self.has_supervised_resources() {
            return Ok(None);
        }
        match terminate_resources_with(
            &mut self.child,
            &self.shutdown,
            &mut self.writer_tx,
            &mut self.reader_rx,
            &mut self.reader_thread,
            &mut self.writer_thread,
            terminate,
        ) {
            Ok(status) => {
                self.cleanup_failure = None;
                Ok(status)
            }
            Err(source) => {
                let stored = match self.cleanup_failure.take() {
                    Some(existing) => format!("{existing}; {source}"),
                    None => source.clone(),
                };
                self.cleanup_failure = Some(stored);
                Err(source)
            }
        }
    }
}

impl Drop for CodexRunner {
    fn drop(&mut self) {
        if let Err(source) = self.terminate_child() {
            let _ = writeln!(
                io::stderr(),
                "codex runner cleanup failed during drop: {source}"
            );
        }
    }
}

fn deadline_from(timeout: Duration) -> Instant {
    Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(Instant::now)
}

fn wait_for_child_exit_with_grace(pid: u32, deadline: Instant) -> io::Result<bool> {
    wait_for_child_exit_with_grace_limit(pid, deadline, Duration::from_millis(100))
}

fn wait_for_child_exit_with_grace_limit(
    pid: u32,
    deadline: Instant,
    max_grace: Duration,
) -> io::Result<bool> {
    let grace_deadline = deadline.min(Instant::now() + max_grace);
    loop {
        if crate::process::unreaped_child_exited(pid)? {
            return Ok(true);
        }
        let remaining = grace_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(false);
        }
        thread::sleep(Duration::from_millis(5).min(remaining));
    }
}

/// Resolves an explicit host-relative or absolute executable candidate.
fn resolve_explicit_codex_candidate(
    executable: &str,
    host_cwd: &Path,
) -> Result<PathBuf, CodexError> {
    let path = Path::new(executable);
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        host_cwd.join(path)
    };
    match std::fs::metadata(&candidate) {
        Ok(_) => Ok(candidate),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Err(CodexError::ExecutableNotFound {
                path: executable.to_string(),
            })
        }
        Err(_) => Ok(candidate),
    }
}

/// Returns whether a host-absolute `PATH` candidate should be attempted.
fn should_attempt_path_candidate(candidate: &Path) -> bool {
    match std::fs::metadata(candidate) {
        Ok(metadata) => metadata.is_file(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(_) => true,
    }
}

/// Resolves and attempts bare-command `PATH` candidates in order.
///
/// Inspection and launch are interleaved so a successful launch stops all
/// further `PATH` inspection, while candidate-specific failures continue to
/// later entries.
fn launch_bare_codex_command<M, L>(
    executable: &str,
    host_cwd: &Path,
    path_var: Option<&OsStr>,
    mut should_attempt: M,
    mut launch: L,
) -> Result<(), CodexError>
where
    M: FnMut(&Path) -> bool,
    L: FnMut(&Path) -> Result<(), String>,
{
    let path_var = path_var.unwrap_or_else(|| OsStr::new("/bin:/usr/bin"));
    let mut launch_errors = Vec::new();
    for entry in std::env::split_paths(path_var) {
        let base = if entry.as_os_str().is_empty() {
            host_cwd.to_path_buf()
        } else if entry.is_absolute() {
            entry
        } else {
            host_cwd.join(entry)
        };
        let candidate = base.join(executable);
        if !should_attempt(&candidate) {
            continue;
        }
        match launch(&candidate) {
            Ok(()) => return Ok(()),
            Err(error) => launch_errors.push(error),
        }
    }
    if launch_errors.is_empty() {
        Err(CodexError::ExecutableNotFound {
            path: executable.to_string(),
        })
    } else {
        Err(CodexError::StartError {
            source: launch_errors.join("; "),
        })
    }
}

/// Spawns one Codex candidate connected to the supervised protocol sockets.
fn spawn_codex_candidate(
    candidate: &Path,
    args: &[&str],
    workspace: &Path,
    stdin_child: &UnixStream,
    stdout_child: &UnixStream,
) -> Result<Child, String> {
    let stdin_child = stdin_child
        .try_clone()
        .map_err(|error| format!("stdin socket clone: {error}"))?;
    let stdout_child = stdout_child
        .try_clone()
        .map_err(|error| format!("stdout socket clone: {error}"))?;
    let mut command = Command::new(candidate);
    command
        .args(args)
        .current_dir(workspace)
        .stdin(Stdio::from(OwnedFd::from(stdin_child)))
        .stdout(Stdio::from(OwnedFd::from(stdout_child)))
        .stderr(Stdio::null());
    crate::process::start_process_group(&mut command);
    crate::process::apply_sanitized_env(&mut command);
    command
        .spawn()
        .map_err(|error| format!("failed to launch {}: {error}", candidate.display()))
}

fn start_io_error(context: &str, error: io::Error) -> CodexError {
    CodexError::StartError {
        source: format!("{context}: {error}"),
    }
}

fn start_error_with_cleanup(
    message: String,
    cleanup: Result<Option<ExitStatus>, String>,
) -> CodexError {
    match cleanup {
        Ok(_) => CodexError::StartError { source: message },
        Err(cleanup_error) => CodexError::CleanupFailed {
            source: format!("{message}; cleanup failed: {cleanup_error}"),
        },
    }
}

fn configure_io_stream(stream: &UnixStream) -> io::Result<()> {
    stream.set_read_timeout(Some(IO_POLL_INTERVAL))?;
    stream.set_write_timeout(Some(IO_POLL_INTERVAL))?;
    Ok(())
}

fn inbound_message_bytes(message: &InboundMessage) -> usize {
    let heap_bytes = match message {
        InboundMessage::Ready { version } => version.len(),
        InboundMessage::TurnStarted { .. } | InboundMessage::TurnCompleted { .. } => 0,
        InboundMessage::ApprovalRequested {
            tool_call_id, tool, ..
        } => tool_call_id.len().saturating_add(tool.len()),
        InboundMessage::Telemetry { event } => event.len(),
        InboundMessage::Error { message } => message.len(),
    };
    std::mem::size_of::<InboundMessage>().saturating_add(heap_bytes)
}

fn retain_transcript_message(
    retained_bytes: &mut usize,
    limit: usize,
    message: &InboundMessage,
) -> bool {
    let next = retained_bytes.saturating_add(inbound_message_bytes(message));
    if next > limit {
        return false;
    }
    *retained_bytes = next;
    true
}

fn writer_loop(
    mut stdin: UnixStream,
    rx: mpsc::Receiver<WriterRequest>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::Relaxed) {
        let request = match rx.recv_timeout(IO_POLL_INTERVAL) {
            Ok(request) => request,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let WriterRequest::Line { line, done } = request;
        let result = write_line_interruptible(&mut stdin, &line, &shutdown);
        let failed = result.is_err();
        let _ = done.send(result);
        if failed || shutdown.load(Ordering::Relaxed) {
            break;
        }
    }
}

fn write_line_interruptible(
    stream: &mut UnixStream,
    line: &str,
    shutdown: &AtomicBool,
) -> Result<(), String> {
    write_all_interruptible(stream, line.as_bytes(), shutdown)?;
    write_all_interruptible(stream, b"\n", shutdown)
}

fn write_all_interruptible(
    stream: &mut UnixStream,
    bytes: &[u8],
    shutdown: &AtomicBool,
) -> Result<(), String> {
    let mut offset = 0;
    while offset < bytes.len() {
        if shutdown.load(Ordering::Relaxed) {
            return Err("stdin writer shut down".to_string());
        }
        match stream.write(&bytes[offset..]) {
            Ok(0) => return Err("stdin write returned zero bytes".to_string()),
            Ok(written) => offset += written,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(())
}

fn reader_loop(stdout: UnixStream, tx: mpsc::SyncSender<ReaderEvent>, shutdown: Arc<AtomicBool>) {
    let mut reader = InterruptibleLineReader::new(stdout, MAX_INBOUND_LINE_BYTES);
    loop {
        match reader.next_line(&shutdown) {
            LineRead::Shutdown => break,
            LineRead::Eof => {
                if !shutdown.load(Ordering::Relaxed) {
                    let _ = tx.send(ReaderEvent::Eof);
                }
                break;
            }
            LineRead::Error(source) => {
                if !shutdown.load(Ordering::Relaxed) {
                    let _ = tx.send(ReaderEvent::IoError(source));
                }
                break;
            }
            LineRead::Oversized(prefix) => {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
                if tx.send(ReaderEvent::Oversized(prefix)).is_err() {
                    break;
                }
            }
            LineRead::Line(bytes) => {
                let line = match String::from_utf8(bytes) {
                    Ok(line) => line,
                    Err(error) => {
                        if !shutdown.load(Ordering::Relaxed) {
                            let _ = tx.send(ReaderEvent::IoError(format!(
                                "invalid UTF-8 from child: {error}"
                            )));
                        }
                        break;
                    }
                };
                let trimmed = line.trim_end();
                if !trimmed.is_empty()
                    && !shutdown.load(Ordering::Relaxed)
                    && tx.send(ReaderEvent::Line(trimmed.to_string())).is_err()
                {
                    break;
                }
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
            }
        }
    }
}

enum LineRead {
    Line(Vec<u8>),
    Oversized(Vec<u8>),
    Eof,
    Shutdown,
    Error(String),
}

struct InterruptibleLineReader {
    stream: UnixStream,
    buffered: Vec<u8>,
    start: usize,
    limit: usize,
}

impl InterruptibleLineReader {
    fn new(stream: UnixStream, limit: usize) -> Self {
        Self {
            stream,
            buffered: Vec::new(),
            start: 0,
            limit,
        }
    }

    fn advance_buffered(&mut self, count: usize) {
        self.start = self.start.saturating_add(count);
        if self.start >= self.buffered.len() {
            self.buffered.clear();
            self.start = 0;
        }
    }

    fn next_line(&mut self, shutdown: &AtomicBool) -> LineRead {
        let mut line = Vec::new();
        let mut prefix = Vec::new();
        let mut discarding = false;
        loop {
            if shutdown.load(Ordering::Relaxed) {
                return LineRead::Shutdown;
            }
            if self.start < self.buffered.len() {
                let newline = self.buffered[self.start..]
                    .iter()
                    .position(|&byte| byte == b'\n');
                if discarding {
                    match newline {
                        Some(position) => {
                            append_classification_prefix(
                                &mut prefix,
                                &self.buffered[self.start..self.start + position],
                            );
                            self.advance_buffered(position + 1);
                            return LineRead::Oversized(prefix);
                        }
                        None => {
                            append_classification_prefix(&mut prefix, &self.buffered[self.start..]);
                            self.buffered.clear();
                            self.start = 0;
                            continue;
                        }
                    }
                }
                match newline {
                    Some(position) => {
                        let take = position + 1;
                        if line.len().saturating_add(take) > self.limit {
                            append_classification_prefix(&mut prefix, &line);
                            append_classification_prefix(
                                &mut prefix,
                                &self.buffered[self.start..self.start + position],
                            );
                            self.advance_buffered(take);
                            return LineRead::Oversized(prefix);
                        }
                        line.extend_from_slice(&self.buffered[self.start..self.start + take]);
                        self.advance_buffered(take);
                        return LineRead::Line(line);
                    }
                    None => {
                        let available_len = self.buffered.len() - self.start;
                        if line.len().saturating_add(available_len) > self.limit {
                            // The line can no longer fit within the limit even
                            // before its delimiter; retain only a bounded
                            // prefix for classification and discard through
                            // the newline.
                            append_classification_prefix(&mut prefix, &line);
                            append_classification_prefix(&mut prefix, &self.buffered[self.start..]);
                            line.clear();
                            discarding = true;
                            self.buffered.clear();
                            self.start = 0;
                            continue;
                        }
                        line.extend_from_slice(&self.buffered[self.start..]);
                        self.buffered.clear();
                        self.start = 0;
                        continue;
                    }
                }
            }
            let mut chunk = [0u8; 8192];
            match self.stream.read(&mut chunk) {
                Ok(0) => {
                    if discarding {
                        return LineRead::Oversized(prefix);
                    }
                    return if line.is_empty() {
                        LineRead::Eof
                    } else {
                        LineRead::Line(line)
                    };
                }
                Ok(count) => self.buffered.extend_from_slice(&chunk[..count]),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(error) => return LineRead::Error(error.to_string()),
            }
        }
    }
}

fn append_classification_prefix(prefix: &mut Vec<u8>, bytes: &[u8]) {
    let remaining = OVERSIZED_CLASSIFICATION_PREFIX_BYTES.saturating_sub(prefix.len());
    if remaining > 0 {
        let take = remaining.min(bytes.len());
        prefix.extend_from_slice(&bytes[..take]);
    }
}

enum OversizedClassification {
    SafeToOmit,
    Unsafe(String),
}

fn classify_oversized_frame(prefix: &[u8]) -> OversizedClassification {
    match extract_top_level_json_string_field(prefix, "type") {
        Some(value) if value == "telemetry" => OversizedClassification::SafeToOmit,
        Some(value) => OversizedClassification::Unsafe(format!(
            "oversized inbound frame has unsupported type: {value}"
        )),
        None => OversizedClassification::Unsafe(
            "oversized inbound frame type could not be established within bounded prefix"
                .to_string(),
        ),
    }
}

fn skip_json_whitespace(bytes: &[u8], pos: &mut usize) {
    while bytes
        .get(*pos)
        .is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r'))
    {
        *pos += 1;
    }
}

fn parse_json_string_token(bytes: &[u8], pos: &mut usize) -> Option<String> {
    if bytes.get(*pos) != Some(&b'"') {
        return None;
    }
    let start = *pos;
    let mut index = *pos + 1;
    while index < bytes.len() {
        match bytes[index] {
            b'\\' => {
                index = index.checked_add(2)?;
            }
            b'"' => {
                let end = index + 1;
                let decoded = serde_json::from_slice::<String>(&bytes[start..end]).ok()?;
                *pos = end;
                return Some(decoded);
            }
            _ => index += 1,
        }
    }
    None
}

fn skip_json_value(bytes: &[u8], pos: &mut usize, depth: usize) -> Option<()> {
    if depth > 64 {
        return None;
    }
    skip_json_whitespace(bytes, pos);
    match *bytes.get(*pos)? {
        b'"' => {
            parse_json_string_token(bytes, pos)?;
            Some(())
        }
        b'{' => {
            *pos += 1;
            skip_json_whitespace(bytes, pos);
            if bytes.get(*pos) == Some(&b'}') {
                *pos += 1;
                return Some(());
            }
            loop {
                skip_json_whitespace(bytes, pos);
                parse_json_string_token(bytes, pos)?;
                skip_json_whitespace(bytes, pos);
                if bytes.get(*pos) != Some(&b':') {
                    return None;
                }
                *pos += 1;
                skip_json_value(bytes, pos, depth + 1)?;
                skip_json_whitespace(bytes, pos);
                match bytes.get(*pos)? {
                    b',' => {
                        *pos += 1;
                    }
                    b'}' => {
                        *pos += 1;
                        return Some(());
                    }
                    _ => return None,
                }
            }
        }
        b'[' => {
            *pos += 1;
            skip_json_whitespace(bytes, pos);
            if bytes.get(*pos) == Some(&b']') {
                *pos += 1;
                return Some(());
            }
            loop {
                skip_json_value(bytes, pos, depth + 1)?;
                skip_json_whitespace(bytes, pos);
                match bytes.get(*pos)? {
                    b',' => {
                        *pos += 1;
                    }
                    b']' => {
                        *pos += 1;
                        return Some(());
                    }
                    _ => return None,
                }
            }
        }
        b't' => {
            if bytes.get(*pos..*pos + 4) == Some(b"true") {
                *pos += 4;
                Some(())
            } else {
                None
            }
        }
        b'f' => {
            if bytes.get(*pos..*pos + 5) == Some(b"false") {
                *pos += 5;
                Some(())
            } else {
                None
            }
        }
        b'n' => {
            if bytes.get(*pos..*pos + 4) == Some(b"null") {
                *pos += 4;
                Some(())
            } else {
                None
            }
        }
        b'-' | b'0'..=b'9' => {
            while bytes
                .get(*pos)
                .is_some_and(|byte| matches!(byte, b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9'))
            {
                *pos += 1;
            }
            Some(())
        }
        _ => None,
    }
}

fn extract_top_level_json_string_field(bytes: &[u8], field: &str) -> Option<String> {
    let mut pos = 0;
    skip_json_whitespace(bytes, &mut pos);
    if bytes.get(pos) != Some(&b'{') {
        return None;
    }
    pos += 1;
    loop {
        skip_json_whitespace(bytes, &mut pos);
        match bytes.get(pos)? {
            b'}' => return None,
            b'"' => {}
            _ => return None,
        }
        let key = parse_json_string_token(bytes, &mut pos)?;
        skip_json_whitespace(bytes, &mut pos);
        if bytes.get(pos) != Some(&b':') {
            return None;
        }
        pos += 1;
        skip_json_whitespace(bytes, &mut pos);
        if key == field {
            if bytes.get(pos) != Some(&b'"') {
                return None;
            }
            return parse_json_string_token(bytes, &mut pos);
        }
        skip_json_value(bytes, &mut pos, 0)?;
        skip_json_whitespace(bytes, &mut pos);
        match bytes.get(pos)? {
            b',' => pos += 1,
            b'}' => return None,
            _ => return None,
        }
    }
}

fn required_u64(value: &serde_json::Value, field: &str) -> Result<u64, CodexError> {
    value
        .get(field)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| CodexError::MessageError {
            source: format!("missing or invalid {field}"),
        })
}

fn required_str<'a>(value: &'a serde_json::Value, field: &str) -> Result<&'a str, CodexError> {
    value
        .get(field)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| CodexError::MessageError {
            source: format!("missing or invalid {field}"),
        })
}

fn required_nonempty_str<'a>(
    value: &'a serde_json::Value,
    field: &str,
) -> Result<&'a str, CodexError> {
    let parsed = required_str(value, field)?;
    if parsed.is_empty() {
        return Err(CodexError::MessageError {
            source: format!("empty {field}"),
        });
    }
    Ok(parsed)
}

/// Returns true if the environment variable key looks like a secret.
pub fn is_secret_key(key: &str) -> bool {
    let upper = key.to_uppercase();
    upper.contains("TOKEN")
        || upper.contains("SECRET")
        || upper.contains("API_KEY")
        || upper.contains("PASSWORD")
        || upper.contains("CREDENTIAL")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    fn idle_runner(cancelled: bool) -> CodexRunner {
        CodexRunner {
            child: None,
            writer_tx: None,
            reader_rx: None,
            reader_thread: None,
            writer_thread: None,
            shutdown: Arc::new(AtomicBool::new(false)),
            reaper: ProcessReaper::new().expect("create test process reaper"),
            telemetry: Vec::new(),
            telemetry_dropped: 0,
            omitted_inbound_frames: 0,
            cancelled,
            cleanup_failure: None,
            workspace_path: PathBuf::new(),
            workspace_protocol: String::new(),
            active_turn: None,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            receive_wait_hook: None,
        }
    }

    fn temp_workspace(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "orc-codex-runner-test-{}-{name}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp workspace");
        dir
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
    fn thread_id_round_trip() {
        let id = ThreadId::new(7);
        assert_eq!(id.value(), 7);
    }

    #[test]
    fn turn_id_round_trip() {
        let id = TurnId::new(42);
        assert_eq!(id.value(), 42);
    }

    #[test]
    fn protocol_version_is_pinned() {
        assert_eq!(CODEX_PROTOCOL_VERSION, "1.0.0");
    }

    #[test]
    fn supported_tools_list() {
        assert!(CodexRunner::is_tool_supported("read"));
        assert!(CodexRunner::is_tool_supported("write"));
        assert!(CodexRunner::is_tool_supported("edit"));
        assert!(CodexRunner::is_tool_supported("grep"));
        assert!(!CodexRunner::is_tool_supported("rm"));
        assert!(!CodexRunner::is_tool_supported("sudo"));
    }

    #[test]
    fn reject_unsupported_tool_records_telemetry() {
        let mut runner = idle_runner(false);
        let result = runner.reject_unsupported_tool("rm");
        assert!(matches!(result, Err(CodexError::UnsupportedTool { .. })));
        assert!(
            runner
                .telemetry()
                .iter()
                .any(|e| matches!(e, TelemetryEvent::UnsupportedToolBlocked))
        );
    }

    #[test]
    fn supported_tool_no_telemetry() {
        let mut runner = idle_runner(false);
        let result = runner.reject_unsupported_tool("read");
        assert!(result.is_ok());
        assert!(
            !runner
                .telemetry()
                .iter()
                .any(|e| matches!(e, TelemetryEvent::UnsupportedToolBlocked))
        );
    }

    #[test]
    fn cancel_prevents_operations() {
        let mut runner = idle_runner(true);
        let result = runner.send(OutboundMessage::Initialize {
            thread_id: ThreadId::new(1),
            workspace: "/tmp/ws".to_string(),
        });
        assert!(matches!(result, Err(CodexError::Cancelled)));
    }

    #[test]
    fn parse_inbound_rejects_missing_or_invalid_identifiers() {
        let runner = idle_runner(false);
        assert!(matches!(
            runner.parse_inbound(r#"{"type":"turn_completed"}"#),
            Err(CodexError::MessageError { .. })
        ));
        assert!(matches!(
            runner.parse_inbound(r#"{"type":"turn_completed","thread_id":"1","turn_id":2}"#),
            Err(CodexError::MessageError { .. })
        ));
        assert!(matches!(
            runner.parse_inbound(
                r#"{"type":"approval_requested","thread_id":1,"turn_id":2,"tool_call_id":"","tool":"read"}"#
            ),
            Err(CodexError::MessageError { .. })
        ));
        assert!(matches!(
            runner.parse_inbound(r#"{"type":"ready"}"#),
            Err(CodexError::MessageError { .. })
        ));
        let parsed = runner
            .parse_inbound(r#"{"type":"turn_completed","thread_id":1,"turn_id":2}"#)
            .expect("valid completion should parse");
        assert!(matches!(
            parsed,
            InboundMessage::TurnCompleted {
                thread_id,
                turn_id
            } if thread_id.value() == 1 && turn_id.value() == 2
        ));
    }

    #[test]
    fn is_secret_key_detects_credentials() {
        assert!(is_secret_key("GITHUB_TOKEN"));
        assert!(is_secret_key("API_KEY"));
        assert!(is_secret_key("SECRET"));
        assert!(is_secret_key("PASSWORD"));
        assert!(is_secret_key("CREDENTIAL"));
        assert!(!is_secret_key("PATH"));
        assert!(!is_secret_key("HOME"));
        assert!(!is_secret_key("USER"));
    }

    #[test]
    fn run_turn_structure() {
        let result = TurnResult {
            thread_id: ThreadId::new(1),
            turn_id: TurnId::new(2),
            messages: vec![InboundMessage::TurnCompleted {
                thread_id: ThreadId::new(1),
                turn_id: TurnId::new(2),
            }],
            omitted_messages: 0,
            omitted_approval_requests: 0,
        };
        assert_eq!(result.thread_id.value(), 1);
        assert_eq!(result.turn_id.value(), 2);
        assert_eq!(result.messages.len(), 1);
        assert_eq!(result.omitted_messages, 0);
        assert_eq!(result.omitted_approval_requests, 0);
    }

    #[test]
    fn message_serialization_round_trip() {
        let msg = OutboundMessage::UserInput {
            thread_id: ThreadId::new(1),
            turn_id: TurnId::new(2),
            workspace: "/tmp/ws".to_string(),
            input: "hello".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        let user_input = parsed.get("UserInput").expect("UserInput field");
        assert_eq!(
            user_input.get("input").and_then(|v| v.as_str()),
            Some("hello")
        );
        assert_eq!(
            user_input.get("workspace").and_then(|v| v.as_str()),
            Some("/tmp/ws")
        );
    }

    #[test]
    fn start_resolves_path_executable_uses_args_workspace_and_cwd() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("start-cwd");
        let script = r#"pwd > cwd.txt
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 0.2
"#;
        let runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("PATH executable with args should start");
        let cwd = fs::read_to_string(workspace.join("cwd.txt")).expect("cwd.txt");
        assert_eq!(
            PathBuf::from(cwd.trim()).canonicalize().unwrap(),
            workspace.canonicalize().unwrap()
        );
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn executable_resolution_anchors_paths_and_stops_after_launch() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = tempfile::tempdir().expect("temp fixture");
        let host_cwd = fixture.path().join("host");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(host_cwd.join("relbin")).expect("create host relbin");
        fs::create_dir_all(workspace.join("relbin")).expect("create workspace relbin");
        let host_tool = host_cwd.join("relbin").join("codex");
        let workspace_tool = workspace.join("relbin").join("codex");
        fs::write(&host_tool, "#!/bin/sh\n").expect("write host tool");
        fs::write(&workspace_tool, "#!/bin/sh\n").expect("write workspace tool");
        fs::set_permissions(&host_tool, fs::Permissions::from_mode(0o755))
            .expect("make host tool executable");
        fs::set_permissions(&workspace_tool, fs::Permissions::from_mode(0o755))
            .expect("make workspace tool executable");

        let relative = resolve_explicit_codex_candidate("relbin/codex", &host_cwd)
            .expect("relative executable path should resolve");
        assert_eq!(relative, host_tool);
        assert_ne!(relative, workspace_tool);
        assert!(matches!(
            resolve_explicit_codex_candidate("relbin/missing", &host_cwd),
            Err(CodexError::ExecutableNotFound { .. })
        ));
        assert!(matches!(
            resolve_explicit_codex_candidate("/nonexistent/orc-missing-codex", &host_cwd),
            Err(CodexError::ExecutableNotFound { .. })
        ));

        // Relative PATH entries anchor to host cwd and a later entry is never
        // inspected once an earlier candidate launches.
        let mut inspected = Vec::new();
        let selected = launch_bare_codex_command(
            "codex",
            &host_cwd,
            Some(OsStr::new("relbin:later")),
            |candidate| {
                inspected.push(candidate.to_path_buf());
                should_attempt_path_candidate(candidate)
            },
            |candidate| {
                if candidate == host_tool {
                    Ok(())
                } else {
                    Err(format!("unexpected launch: {}", candidate.display()))
                }
            },
        );
        assert!(selected.is_ok(), "host-relative PATH entry should launch");
        assert_eq!(inspected, vec![host_tool.clone()]);
        assert!(inspected.iter().all(|candidate| candidate.is_absolute()));

        // Candidate-specific failures continue to later entries; blocked entry
        // metadata errors and broken interpreters remain launch errors.
        fs::write(host_cwd.join("blocked"), b"not a directory").expect("write blocked entry");
        let broken_dir = host_cwd.join("broken");
        fs::create_dir_all(&broken_dir).expect("create broken dir");
        let broken_tool = broken_dir.join("codex");
        fs::write(&broken_tool, "#!/nonexistent/orc-interpreter\n").expect("write broken tool");
        fs::set_permissions(&broken_tool, fs::Permissions::from_mode(0o755))
            .expect("make broken tool executable");
        let good_dir = host_cwd.join("good");
        fs::create_dir_all(&good_dir).expect("create good dir");
        let good_tool = good_dir.join("codex");
        fs::write(&good_tool, "#!/bin/sh\n").expect("write good tool");
        fs::set_permissions(&good_tool, fs::Permissions::from_mode(0o755))
            .expect("make good tool executable");
        let mut inspected = Vec::new();
        let mut launches = Vec::new();
        let result = launch_bare_codex_command(
            "codex",
            &host_cwd,
            Some(OsStr::new("blocked:broken:good")),
            |candidate| {
                inspected.push(candidate.to_path_buf());
                should_attempt_path_candidate(candidate)
            },
            |candidate| {
                launches.push(candidate.to_path_buf());
                if candidate == good_tool {
                    Ok(())
                } else {
                    Err(format!("failed to launch {}", candidate.display()))
                }
            },
        );
        assert!(result.is_ok(), "later usable PATH candidate should launch");
        assert_eq!(
            inspected,
            vec![
                host_cwd.join("blocked").join("codex"),
                broken_tool.clone(),
                good_tool.clone()
            ]
        );
        assert_eq!(inspected, launches);

        let mut inspected_missing = Vec::new();
        let missing = launch_bare_codex_command(
            "__orc_missing_binary__",
            &host_cwd,
            Some(OsStr::new("relbin")),
            |candidate| {
                inspected_missing.push(candidate.to_path_buf());
                should_attempt_path_candidate(candidate)
            },
            |_| Ok(()),
        );
        assert!(matches!(
            missing,
            Err(CodexError::ExecutableNotFound { .. })
        ));
        assert_eq!(
            inspected_missing,
            vec![host_cwd.join("relbin").join("__orc_missing_binary__")]
        );
    }

    #[test]
    fn start_resolves_relative_executable_and_relative_path_from_host_cwd() {
        const FIXTURE_ENV: &str = "REJENTT_CODEX_EXECUTABLE_FIXTURE_WORKSPACE";
        if let Some(workspace) = std::env::var_os(FIXTURE_ENV) {
            let workspace = PathBuf::from(workspace);
            let supervisor = ProcessSupervisor::new().expect("create supervisor");
            for executable in ["relbin/codex", "codex"] {
                let runner = CodexRunner::start(
                    executable,
                    &[],
                    &workspace,
                    Duration::from_secs(2),
                    &supervisor,
                )
                .expect("host-relative executable should start without selecting workspace");
                drop(runner);
            }
            return;
        }

        use std::os::unix::fs::PermissionsExt;
        let fixture = tempfile::tempdir().expect("temp fixture");
        let host = fixture.path().join("host");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(host.join("relbin")).expect("create host relbin");
        fs::create_dir_all(workspace.join("relbin")).expect("create workspace relbin");
        let write_script = |dir: &Path, label: &str| {
            let path = dir.join("relbin").join("codex");
            let body = format!(
                "#!/bin/sh\nprintf '{label}' > {label}.marker\nprintf '{{\"type\":\"ready\",\"version\":\"1.0.0\"}}\\n'\n/bin/sleep 0.1\n"
            );
            fs::write(&path, body).expect("write fixture tool");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755))
                .expect("make fixture tool executable");
        };
        write_script(&host, "host-ran");
        write_script(&workspace, "workspace-ran");

        let status = Command::new(std::env::current_exe().expect("current test executable"))
            .args([
                "--exact",
                "codex_runner::tests::start_resolves_relative_executable_and_relative_path_from_host_cwd",
                "--nocapture",
            ])
            .env(FIXTURE_ENV, &workspace)
            .env("PATH", "relbin")
            .current_dir(&host)
            .status()
            .expect("launch fixture test process");
        assert!(status.success(), "fixture test process should pass");
        assert!(
            workspace.join("host-ran.marker").exists(),
            "host-relative executable should run in the task workspace"
        );
        assert!(
            !workspace.join("workspace-ran.marker").exists(),
            "task workspace executable must not be selected"
        );
    }

    #[test]
    fn start_bare_command_continues_past_unusable_path_candidates() {
        const FIXTURE_ENV: &str = "REJENTT_CODEX_PATH_FIXTURE_WORKSPACE";
        if let Some(workspace) = std::env::var_os(FIXTURE_ENV) {
            let workspace = PathBuf::from(workspace);
            let supervisor = ProcessSupervisor::new().expect("create supervisor");
            let runner = CodexRunner::start(
                "codex",
                &[],
                &workspace,
                Duration::from_secs(2),
                &supervisor,
            )
            .expect("bare command should launch a later usable PATH candidate");
            drop(runner);
            return;
        }

        use std::os::unix::fs::PermissionsExt;
        let fixture = tempfile::tempdir().expect("temp fixture");
        let host = fixture.path().join("host");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(&host).expect("create host dir");
        fs::create_dir_all(&workspace).expect("create workspace dir");
        fs::write(host.join("blocked"), b"not a directory").expect("write blocked PATH entry");
        let broken_dir = host.join("broken");
        fs::create_dir_all(&broken_dir).expect("create broken dir");
        let broken_tool = broken_dir.join("codex");
        fs::write(&broken_tool, "#!/nonexistent/orc-interpreter\n").expect("write broken script");
        fs::set_permissions(&broken_tool, fs::Permissions::from_mode(0o755))
            .expect("make broken script executable");
        let good_dir = host.join("good");
        fs::create_dir_all(&good_dir).expect("create good dir");
        let good_tool = good_dir.join("codex");
        fs::write(
            &good_tool,
            "#!/bin/sh\nprintf 'path-ran' > path.marker\nprintf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\\n'\n/bin/sleep 0.1\n",
        )
        .expect("write good script");
        fs::set_permissions(&good_tool, fs::Permissions::from_mode(0o755))
            .expect("make good script executable");

        let status = Command::new(std::env::current_exe().expect("current test executable"))
            .args([
                "--exact",
                "codex_runner::tests::start_bare_command_continues_past_unusable_path_candidates",
                "--nocapture",
            ])
            .env(FIXTURE_ENV, &workspace)
            .env("PATH", "blocked:broken:good")
            .current_dir(&host)
            .status()
            .expect("launch fixture test process");
        assert!(status.success(), "fixture test process should pass");
        assert!(
            workspace.join("path.marker").exists(),
            "later usable PATH candidate should run in the task workspace"
        );
    }

    #[test]
    fn start_reports_existing_script_with_missing_interpreter_as_start_error() {
        use std::os::unix::fs::PermissionsExt;
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let fixture = tempfile::tempdir().expect("temp fixture");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        let script = fixture.path().join("broken-codex");
        fs::write(&script, "#!/nonexistent/orc-codex-interpreter\n").expect("write broken script");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755))
            .expect("make broken script executable");
        let result = CodexRunner::start(
            script.to_str().expect("script path should be UTF-8"),
            &[],
            &workspace,
            Duration::from_millis(200),
            &supervisor,
        );
        assert!(matches!(result, Err(CodexError::StartError { .. })));
    }

    #[test]
    fn start_rejects_non_utf8_workspace_before_spawning() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        use std::os::unix::ffi::OsStringExt;
        let root = tempfile::tempdir().expect("temp root fixture");
        let workspace = root
            .path()
            .join(std::ffi::OsString::from_vec(vec![b'w', 0xff]));
        fs::create_dir(&workspace).expect("create non-UTF-8 workspace");
        let result = CodexRunner::start(
            "sh",
            &[
                "-c",
                "printf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\n'",
            ],
            &workspace,
            Duration::from_millis(200),
            &supervisor,
        );
        assert!(matches!(
            result,
            Err(CodexError::StartError { source }) if source.contains("UTF-8")
        ));
    }

    struct ReleaseFifoGuard {
        writer: Option<fs::File>,
    }

    impl ReleaseFifoGuard {
        fn new(path: &Path) -> Self {
            let status = Command::new("mkfifo")
                .arg(path)
                .status()
                .expect("spawn mkfifo for release gate");
            assert!(status.success(), "mkfifo should create the release gate");
            let writer = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .expect("open release gate writer");
            Self {
                writer: Some(writer),
            }
        }

        fn release(&mut self) {
            self.writer.take();
        }
    }

    impl Drop for ReleaseFifoGuard {
        fn drop(&mut self) {
            self.release();
        }
    }

    const DEFERRED_STARTUP_SCRIPT: &str = r#"echo $$ > leader.pid
while IFS= read -r line < "$1"; do :; done
exit 0
"#;

    #[test]
    fn failed_startup_returns_while_supervisor_owns_deferred_reaper_work() {
        let fixture = tempfile::tempdir().expect("temp fixture");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        let release = fixture.path().join("release.fifo");
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let mut release_guard = ReleaseFifoGuard::new(&release);
        let release_arg = release.to_str().expect("release path UTF-8").to_string();
        let workspace_for_start = workspace.clone();
        let supervisor_for_start = supervisor.clone();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let start_thread = thread::spawn(move || {
            let result = CodexRunner::start_with_post_spawn_hook(
                "sh",
                &["-c", DEFERRED_STARTUP_SCRIPT, "sh", &release_arg],
                &workspace_for_start,
                Duration::from_millis(200),
                &supervisor_for_start,
                |guard| {
                    let Err(source) = guard.terminate_deferring_live_child() else {
                        panic!("release-gated child should outlive the reap deadline");
                    };
                    Err(CodexError::StartError { source })
                },
            )
            .map(|_| ());
            let _ = result_tx.send(result);
        });
        let result = result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("failed startup must return without joining the supervisor reaper");
        assert!(matches!(result, Err(CodexError::StartError { .. })));
        start_thread
            .join()
            .expect("startup thread should not panic");
        let pid = read_pid_file(&workspace.join("leader.pid"));
        assert!(
            matches!(
                crate::process::process_status(pid),
                Ok(crate::process::ProcessStatus::Running)
            ),
            "deferred startup child should remain held by the supervisor"
        );
        assert!(
            supervisor.is_workspace_cleanup_pending(&workspace),
            "deferred startup leader should quarantine the workspace"
        );
        let blocked = CodexRunner::start(
            "sh",
            &[
                "-c",
                "printf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\n'; sleep 0.1",
            ],
            &workspace,
            Duration::from_millis(200),
            &supervisor,
        );
        assert!(matches!(
            blocked,
            Err(CodexError::WorkspaceCleanupPending { .. })
        ));

        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let shutdown_thread = thread::spawn(move || {
            drop(supervisor);
            let _ = shutdown_tx.send(());
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            shutdown_rx.try_recv().is_err(),
            "supervisor shutdown should wait for the held startup child"
        );
        release_guard.release();
        shutdown_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("supervisor shutdown should return after reaping the startup child");
        shutdown_thread
            .join()
            .expect("supervisor drop thread should not panic");
        assert!(
            matches!(
                crate::process::process_status(pid),
                Ok(crate::process::ProcessStatus::Missing)
            ),
            "failed startup child should be reaped by supervisor shutdown"
        );
    }

    #[test]
    fn deferred_codex_cleanup_quarantines_workspace_until_acknowledged() {
        let fixture = tempfile::tempdir().expect("temp fixture");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        let release = fixture.path().join("release.fifo");
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let mut release_guard = ReleaseFifoGuard::new(&release);
        let release_arg = release.to_str().expect("release path UTF-8").to_string();
        let start_result = CodexRunner::start_with_post_spawn_hook(
            "sh",
            &["-c", DEFERRED_STARTUP_SCRIPT, "sh", &release_arg],
            &workspace,
            Duration::from_millis(200),
            &supervisor,
            |guard| {
                let Err(source) = guard.terminate_deferring_live_child() else {
                    panic!("release-gated child should outlive the reap deadline");
                };
                Err(CodexError::StartError { source })
            },
        )
        .map(|_| ());
        assert!(matches!(start_result, Err(CodexError::StartError { .. })));
        assert!(supervisor.is_workspace_cleanup_pending(&workspace));
        assert!(matches!(
            CodexRunner::start(
                "sh",
                &[
                    "-c",
                    "printf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\n'; sleep 0.1",
                ],
                &workspace,
                Duration::from_millis(200),
                &supervisor,
            ),
            Err(CodexError::WorkspaceCleanupPending { .. })
        ));
        assert!(
            !supervisor
                .wait_for_workspace_cleanup(&workspace, Duration::from_millis(20), None)
                .expect("workspace identity should resolve"),
            "quarantine must remain until the deferred leader exits"
        );
        release_guard.release();
        assert!(
            supervisor
                .wait_for_workspace_cleanup(&workspace, Duration::from_secs(2), None)
                .expect("workspace identity should resolve"),
            "reaper should acknowledge deferred workspace cleanup"
        );
        let reusable = CodexRunner::start(
            "sh",
            &[
                "-c",
                "printf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\n'; sleep 0.1",
            ],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("workspace should be reusable after cleanup acknowledgment");
        drop(reusable);
    }

    #[test]
    fn deferred_startup_quarantine_uses_relative_and_canonical_identity() {
        let cwd = std::env::current_dir()
            .expect("current directory")
            .canonicalize()
            .expect("canonical current directory");
        let fixture = tempfile::Builder::new()
            .prefix("orc-codex-relative-workspace-")
            .tempdir_in(&cwd)
            .expect("temp fixture under cwd");
        let fixture_root = fixture.path().canonicalize().expect("canonical fixture");
        let workspace = fixture_root.join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        let relative_workspace = workspace
            .strip_prefix(&cwd)
            .expect("fixture workspace should be under cwd")
            .to_path_buf();
        assert!(relative_workspace.is_relative());
        let release = fixture_root.join("release.fifo");
        let mut release_guard = ReleaseFifoGuard::new(&release);
        let release_arg = release.to_str().expect("release path UTF-8").to_string();
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let start_result = CodexRunner::start_with_post_spawn_hook(
            "sh",
            &["-c", DEFERRED_STARTUP_SCRIPT, "sh", &release_arg],
            &relative_workspace,
            Duration::from_millis(200),
            &supervisor,
            |guard| {
                let Err(source) = guard.terminate_deferring_live_child() else {
                    panic!("release-gated child should outlive the reap deadline");
                };
                Err(CodexError::StartError { source })
            },
        )
        .map(|_| ());
        assert!(matches!(start_result, Err(CodexError::StartError { .. })));
        assert!(
            supervisor.is_workspace_cleanup_pending(&relative_workspace),
            "relative query should observe the quarantine"
        );
        assert!(
            supervisor.is_workspace_cleanup_pending(&workspace),
            "canonical query should observe the quarantine"
        );
        assert!(
            !supervisor
                .wait_for_workspace_cleanup(&relative_workspace, Duration::from_millis(20), None)
                .expect("relative identity should resolve"),
            "relative query must not acknowledge while the leader is held"
        );
        assert!(
            !supervisor
                .wait_for_workspace_cleanup(&workspace, Duration::from_millis(20), None)
                .expect("canonical identity should resolve"),
            "canonical query must not acknowledge while the leader is held"
        );
        assert!(matches!(
            CodexRunner::start(
                "sh",
                &[
                    "-c",
                    "printf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\n'; sleep 0.1",
                ],
                &relative_workspace,
                Duration::from_millis(200),
                &supervisor,
            ),
            Err(CodexError::WorkspaceCleanupPending { .. })
        ));
        release_guard.release();
        assert!(
            supervisor
                .wait_for_workspace_cleanup(&relative_workspace, Duration::from_secs(2), None)
                .expect("relative identity should resolve"),
            "relative query should acknowledge after reaping"
        );
        assert!(
            supervisor
                .wait_for_workspace_cleanup(&workspace, Duration::from_secs(2), None)
                .expect("canonical identity should resolve"),
            "canonical query should acknowledge after reaping"
        );
        assert!(!supervisor.is_workspace_cleanup_pending(&relative_workspace));
        assert!(!supervisor.is_workspace_cleanup_pending(&workspace));
        let reusable = CodexRunner::start(
            "sh",
            &[
                "-c",
                "printf '{\"type\":\"ready\",\"version\":\"1.0.0\"}\n'; sleep 0.1",
            ],
            &relative_workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("workspace should be reusable after cleanup acknowledgment");
        drop(reusable);
    }

    #[test]
    fn deferred_startup_gate_releases_child_when_test_unwinds_early() {
        let fixture = tempfile::tempdir().expect("temp fixture");
        let workspace = fixture.path().join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        let release = fixture.path().join("release.fifo");
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ReleaseFifoGuard::new(&release);
            let release_arg = release.to_str().expect("release path UTF-8").to_string();
            let start_result = CodexRunner::start_with_post_spawn_hook(
                "sh",
                &["-c", DEFERRED_STARTUP_SCRIPT, "sh", &release_arg],
                &workspace,
                Duration::from_millis(200),
                &supervisor,
                |guard| {
                    let Err(source) = guard.terminate_deferring_live_child() else {
                        panic!("release-gated child should outlive the reap deadline");
                    };
                    Err(CodexError::StartError { source })
                },
            )
            .map(|_| ());
            assert!(matches!(start_result, Err(CodexError::StartError { .. })));
            panic!("simulated early assertion failure");
        }));
        assert!(unwind.is_err());
        let pid = read_pid_file(&workspace.join("leader.pid"));
        let shutdown_start = Instant::now();
        drop(supervisor);
        assert!(
            shutdown_start.elapsed() < Duration::from_secs(2),
            "unwind must close the release gate so supervisor shutdown can join"
        );
        assert!(
            wait_for_process_exit(pid, Duration::from_secs(2)),
            "deferred startup child should exit after gate closes on unwind"
        );
    }

    #[test]
    fn start_reports_missing_executable() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("missing-exec");
        let result = CodexRunner::start(
            "__orc_missing_codex_binary__",
            &[],
            &workspace,
            Duration::from_millis(200),
            &supervisor,
        );
        assert!(matches!(result, Err(CodexError::ExecutableNotFound { .. })));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn start_discards_large_stderr_without_blocking() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("stderr");
        let script = r#"head -c 1048576 /dev/zero >&2
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 0.2
"#;
        let result = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        );
        assert!(result.is_ok(), "stderr output should not block startup");
        drop(result);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn startup_deadline_is_enforced_and_descendant_is_stopped() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("startup-timeout");
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf started > started.txt
sleep 5
"#;
        let thread_workspace = workspace.clone();
        let start = Instant::now();
        let handle = thread::spawn(move || {
            CodexRunner::start(
                "sh",
                &["-c", script],
                &thread_workspace,
                Duration::from_millis(1200),
                &supervisor,
            )
            .map(|_| ())
        });
        assert!(
            wait_for_file(&workspace.join("started.txt"), Duration::from_secs(2)),
            "descendant should start before startup timeout"
        );
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let descendant_pid = read_pid_file(&workspace.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the runner leader"
        );
        assert!(
            crate::process::process_is_running(descendant_pid),
            "descendant should be running before startup timeout cleanup"
        );
        let result = handle.join().expect("startup thread should not panic");
        assert!(matches!(result, Err(CodexError::Timeout { .. })));
        assert!(start.elapsed() < Duration::from_secs(3));
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived startup timeout cleanup"
        );
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "runner leader survived startup timeout cleanup"
        );
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn standalone_receive_timeout_keeps_session_for_late_result() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("receive-timeout");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
printf '{"type":"turn_compl'
sleep 0.3
printf 'eted","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("starting server should succeed");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let start = Instant::now();
        let expired = runner.receive(Duration::ZERO);
        assert!(matches!(expired, Err(CodexError::Timeout { .. })));
        assert!(start.elapsed() < Duration::from_secs(1));
        let timed_out = runner.receive(Duration::from_millis(50));
        assert!(matches!(timed_out, Err(CodexError::Timeout { .. })));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(
            crate::process::process_is_running(leader_pid),
            "standalone receive timeout must not stop the child"
        );
        let late = runner
            .receive(Duration::from_secs(2))
            .expect("late message should arrive after timeout");
        assert!(matches!(
            late,
            InboundMessage::TurnCompleted {
                thread_id,
                turn_id
            } if thread_id.value() == 1 && turn_id.value() == 2
        ));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn standalone_receive_cancellation_in_final_timeout_slice_stops_child() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("receive-cancel-timeout");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let cancel_flag = runner.cancellation_flag();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = std::sync::Mutex::new(release_rx);
        runner.receive_wait_hook = Some(Arc::new(move || {
            if entered_tx.send(()).is_err() {
                return;
            }
            if let Ok(receiver) = release_rx.lock() {
                let _ = receiver.recv_timeout(Duration::from_secs(2));
            }
        }));
        let (done_tx, done_rx) = mpsc::channel();
        let receive_thread = thread::spawn(move || {
            let result = runner.receive(Duration::from_millis(20));
            let _ = done_tx.send((result, runner));
        });
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("receive should reach its timeout wait after initial cancellation check");
        cancel_flag.store(true, Ordering::SeqCst);
        release_tx
            .send(())
            .expect("release injected receive wait after cancellation is set");
        let (result, mut runner) = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("receive should return after observing cancellation");
        receive_thread
            .join()
            .expect("receive thread should not panic");
        assert!(matches!(result, Err(CodexError::Cancelled)));
        assert!(runner.is_cancelled());
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "cancellation during the timeout slice must stop the child"
        );
        assert!(matches!(
            runner.receive(Duration::from_millis(50)),
            Err(CodexError::Cancelled)
        ));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn receive_malformed_message_terminates_child() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("malformed");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
printf 'not-json\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("starting server should succeed");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let result = runner.receive(Duration::from_secs(1));
        assert!(matches!(result, Err(CodexError::MessageError { .. })));
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "malformed inbound message should stop the child"
        );
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn send_rejects_workspace_other_than_launch_workspace() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("send-workspace");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line
printf '%s\n' "$line" > received.txt.tmp
mv received.txt.tmp received.txt
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let canonical = workspace.canonicalize().expect("canonical workspace");
        let canonical_str = canonical
            .to_str()
            .expect("workspace should be UTF-8")
            .to_string();
        let mismatched_workspace = "/tmp/other-workspace".to_string();
        let rejected = [
            OutboundMessage::Initialize {
                thread_id: ThreadId::new(1),
                workspace: mismatched_workspace.clone(),
            },
            OutboundMessage::StartTurn {
                thread_id: ThreadId::new(1),
                turn_id: TurnId::new(2),
                workspace: mismatched_workspace.clone(),
            },
            OutboundMessage::UserInput {
                thread_id: ThreadId::new(1),
                turn_id: TurnId::new(2),
                workspace: mismatched_workspace,
                input: "blocked".to_string(),
            },
        ];
        for message in rejected {
            let result = runner.send(message);
            assert!(matches!(result, Err(CodexError::WorkspaceMismatch { .. })));
            assert!(
                crate::process::process_is_running(leader_pid),
                "rejected workspace must not stop the child"
            );
        }
        thread::sleep(Duration::from_millis(50));
        assert!(
            !workspace.join("received.txt").exists(),
            "mismatched workspace must not be sent to the server"
        );
        runner
            .send(OutboundMessage::UserInput {
                thread_id: ThreadId::new(1),
                turn_id: TurnId::new(2),
                workspace: canonical_str.clone(),
                input: "ok".to_string(),
            })
            .expect("matching workspace should send");
        assert!(wait_for_file(
            &workspace.join("received.txt"),
            Duration::from_secs(2)
        ));
        let received =
            fs::read_to_string(workspace.join("received.txt")).expect("read received.txt");
        assert!(
            received.contains(&canonical_str) && received.contains("\"ok\""),
            "unexpected received message: {received}"
        );
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn send_observes_pending_cancellation_before_workspace_validation() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("send-cancel-workspace");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        runner.cancellation_flag().store(true, Ordering::SeqCst);
        let result = runner.send(OutboundMessage::Initialize {
            thread_id: ThreadId::new(1),
            workspace: "/tmp/other-workspace".to_string(),
        });
        assert!(matches!(result, Err(CodexError::Cancelled)));
        assert!(runner.is_cancelled());
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "pending cancellation must stop the child even when workspace validation fails"
        );
        assert!(matches!(
            runner.send(OutboundMessage::Initialize {
                thread_id: ThreadId::new(1),
                workspace: "any".to_string(),
            }),
            Err(CodexError::Cancelled)
        ));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn start_error_with_cleanup_reports_cleanup_failure_as_cleanup_failed() {
        let start = start_error_with_cleanup("worker spawn failed".to_string(), Ok(None));
        assert!(matches!(
            start,
            CodexError::StartError { ref source } if source.contains("worker spawn failed")
        ));
        let cleanup = start_error_with_cleanup(
            "worker spawn failed".to_string(),
            Err("process group signal failed".to_string()),
        );
        assert!(matches!(
            cleanup,
            CodexError::CleanupFailed { ref source }
                if source.contains("worker spawn failed")
                    && source.contains("process group signal failed")
        ));
    }

    #[test]
    fn run_turn_includes_workspace_and_matches_completion() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("run-turn");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '%s\n' "$line1" > initialize.txt
printf '{"type":"turn_started","thread_id":1,"turn_id":2}\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":99}\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 0.2
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let result = runner
            .run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
            )
            .expect("turn should complete despite stale completion");
        assert_eq!(result.thread_id.value(), 1);
        assert_eq!(result.turn_id.value(), 2);
        assert_eq!(result.messages.len(), 3);
        let initialize = fs::read_to_string(workspace.join("initialize.txt")).unwrap();
        assert!(
            initialize.contains(
                &workspace
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            )
        );
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_records_approval_requests_without_deciding() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("approval-record");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"approval_requested","thread_id":1,"turn_id":2,"tool_call_id":"call-1","tool":"rm"}\n'
printf '{"type":"approval_requested","thread_id":1,"turn_id":2,"tool_call_id":"call-2","tool":"read"}\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 0.2
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let result = runner
            .run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
            )
            .expect("turn should complete with approval requests retained");
        assert_eq!(result.messages.len(), 3);
        assert!(matches!(
            result.messages[0],
            InboundMessage::ApprovalRequested { .. }
        ));
        assert!(matches!(
            result.messages[1],
            InboundMessage::ApprovalRequested { .. }
        ));
        assert!(
            runner
                .telemetry()
                .iter()
                .filter(|event| matches!(event, TelemetryEvent::ApprovalRequested))
                .count()
                == 2
        );
        assert!(
            !runner
                .telemetry()
                .iter()
                .any(|event| matches!(event, TelemetryEvent::UnsupportedToolBlocked))
        );
        assert_eq!(result.omitted_messages, 0);
        assert_eq!(result.omitted_approval_requests, 0);
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_reports_omitted_approval_requests() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("approval-omitted");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"approval_requested","thread_id":1,"turn_id":2,"tool_call_id":"call-1","tool":"rm"}\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let result = runner
            .run_turn_with_limit(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
                1,
            )
            .expect("turn should complete while reporting omitted approval records");
        assert_eq!(result.messages.len(), 1);
        assert!(matches!(
            result.messages.last(),
            Some(InboundMessage::TurnCompleted {
                thread_id,
                turn_id,
            }) if thread_id.value() == 1 && turn_id.value() == 2
        ));
        assert_eq!(result.omitted_messages, 1);
        assert_eq!(result.omitted_approval_requests, 1);
        assert!(
            runner
                .telemetry()
                .iter()
                .any(|event| matches!(event, TelemetryEvent::ApprovalRequested)),
            "matching approval request telemetry should still be recorded"
        );
        assert!(
            crate::process::process_is_running(leader_pid),
            "session should remain running while reporting omitted approvals"
        );
        drop(runner);
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn telemetry_history_is_bounded_for_omitted_frames() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("telemetry-bound");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
i=0
while [ "$i" -lt 300 ]; do
  printf '{"type":"telemetry","event":"abc"}\n'
  i=$((i + 1))
done
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let result = runner
            .run_turn_with_limit(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
                1,
            )
            .expect("turn should complete with bounded telemetry");
        assert_eq!(result.omitted_messages, 300);
        assert_eq!(result.omitted_approval_requests, 0);
        assert_eq!(runner.telemetry().len(), MAX_TELEMETRY_EVENTS);
        assert!(
            runner.telemetry_dropped() > 0,
            "events beyond the telemetry cap should be counted as dropped"
        );
        assert!(matches!(
            result.messages.last(),
            Some(InboundMessage::TurnCompleted {
                thread_id,
                turn_id,
            }) if thread_id.value() == 1 && turn_id.value() == 2
        ));
        assert!(
            crate::process::process_is_running(leader_pid),
            "session should remain running after high-volume omitted frames"
        );
        drop(runner);
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_surfaces_server_error_and_terminates_child() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("server-error");
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"error","message":"boom"}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let descendant_pid = read_pid_file(&workspace.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the runner leader"
        );
        assert!(
            crate::process::process_is_running(descendant_pid),
            "descendant should be running before server error cleanup"
        );
        let start = Instant::now();
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            "hello",
            Duration::from_secs(2),
        );
        assert!(matches!(result, Err(CodexError::MessageError { .. })));
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        assert!(wait_for_process_exit(
            descendant_pid,
            Duration::from_secs(2)
        ));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_deadline_bounds_blocking_stdin_write_and_cleans_group() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("stdin-timeout");
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let descendant_pid = read_pid_file(&workspace.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the runner leader"
        );
        assert!(
            crate::process::process_is_running(descendant_pid),
            "descendant should be running before blocked-write timeout cleanup"
        );
        let large_input = "x".repeat(1_048_576);
        let start = Instant::now();
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            &large_input,
            Duration::from_millis(200),
        );
        assert!(matches!(result, Err(CodexError::Timeout { .. })));
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        assert!(wait_for_process_exit(
            descendant_pid,
            Duration::from_secs(2)
        ));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn turn_transcript_budget_drops_over_budget_messages_and_returns_completion() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("transcript-budget");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"telemetry","event":"abc"}\n'
printf '{"type":"telemetry","event":"def"}\n'
printf '{"type":"telemetry","event":"ghi"}\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let limit = std::mem::size_of::<InboundMessage>() * 2 + 6;
        let result = runner
            .run_turn_with_limit(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
                limit,
            )
            .expect("over-budget transcript messages should be dropped without stopping the turn");
        assert_eq!(result.messages.len(), 3);
        assert!(matches!(
            &result.messages[0],
            InboundMessage::Telemetry { event } if event == "abc"
        ));
        assert!(matches!(
            &result.messages[1],
            InboundMessage::Telemetry { event } if event == "def"
        ));
        assert!(matches!(
            result.messages.last(),
            Some(InboundMessage::TurnCompleted {
                thread_id,
                turn_id
            }) if thread_id.value() == 1 && turn_id.value() == 2
        ));
        assert_eq!(result.omitted_messages, 1);
        assert_eq!(result.omitted_approval_requests, 0);
        assert!(
            crate::process::process_is_running(leader_pid),
            "session should remain running after transcript overflow"
        );
        drop(runner);
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn oversized_inbound_frame_is_skipped_and_completion_is_returned() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("oversized-frame");
        let huge_event = "x".repeat(MAX_INBOUND_LINE_BYTES);
        let oversized = format!("{{\"type\":\"telemetry\",\"event\":\"{huge_event}\"}}");
        fs::write(workspace.join("oversized.frame"), oversized).expect("write oversized frame");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
cat oversized.frame
printf '\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let result = runner
            .run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
            )
            .expect("oversized inbound frame should not tear down the session");
        assert_eq!(result.messages.len(), 1);
        assert!(matches!(
            result.messages.last(),
            Some(InboundMessage::TurnCompleted {
                thread_id,
                turn_id,
            }) if thread_id.value() == 1 && turn_id.value() == 2
        ));
        assert_eq!(result.omitted_messages, 1);
        assert_eq!(
            result.omitted_approval_requests, 0,
            "safely classified oversized telemetry cannot hide approval requests"
        );
        assert_eq!(runner.omitted_inbound_frames(), 1);
        assert!(
            crate::process::process_is_running(leader_pid),
            "session should remain running after skipping oversized telemetry"
        );
        drop(runner);
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn oversized_non_telemetry_frames_return_framing_error_and_retire_session() {
        let oversized_cases = [
            (
                "error",
                format!(
                    "{{\"type\":\"error\",\"message\":\"{}\"}}",
                    "e".repeat(MAX_INBOUND_LINE_BYTES)
                ),
            ),
            (
                "completion",
                format!(
                    "{{\"type\":\"turn_completed\",\"thread_id\":1,\"turn_id\":2,\"extra\":\"{}\"}}",
                    "c".repeat(MAX_INBOUND_LINE_BYTES)
                ),
            ),
            (
                "unclassified",
                format!("{{\"padding\":\"{}\"}}", "u".repeat(MAX_INBOUND_LINE_BYTES)),
            ),
        ];
        for (label, oversized) in oversized_cases {
            let supervisor = ProcessSupervisor::new().expect("create supervisor");
            let workspace = temp_workspace(&format!("oversized-{label}"));
            fs::write(workspace.join("oversized.frame"), &oversized)
                .expect("write oversized frame");
            let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
cat oversized.frame
printf '\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
            let mut runner = CodexRunner::start(
                "sh",
                &["-c", script],
                &workspace,
                Duration::from_secs(2),
                &supervisor,
            )
            .expect("mock server should start");
            let leader_pid = read_pid_file(&workspace.join("leader.pid"));
            let result = runner.run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
            );
            assert!(
                matches!(result, Err(CodexError::FramingError { .. })),
                "oversized {label} frame should return FramingError, got {result:?}"
            );
            assert_eq!(
                runner.omitted_inbound_frames(),
                0,
                "unsafe oversized frame must not be counted as safely omitted"
            );
            assert!(
                wait_for_process_exit(leader_pid, Duration::from_secs(2)),
                "oversized {label} frame should retire the child session"
            );
            drop(runner);
            let _ = fs::remove_dir_all(&workspace);
        }
    }

    #[test]
    fn oversized_telemetry_with_late_fields_is_classified_within_bound() {
        let oversized = format!(
            "{{\"type\":\"telemetry\",\"event\":\"{}\"}}",
            "t".repeat(MAX_INBOUND_LINE_BYTES)
        );
        assert!(matches!(
            classify_oversized_frame(oversized.as_bytes()),
            OversizedClassification::SafeToOmit
        ));
        let wrong = format!(
            "{{\"type\":\"approval_requested\",\"thread_id\":1,\"turn_id\":2,\"tool_call_id\":\"c\",\"tool\":\"read\",\"extra\":\"{}\"}}",
            "a".repeat(MAX_INBOUND_LINE_BYTES)
        );
        assert!(matches!(
            classify_oversized_frame(wrong.as_bytes()),
            OversizedClassification::Unsafe(_)
        ));
        let missing_type = format!("{{\"event\":\"{}\"}}", "m".repeat(MAX_INBOUND_LINE_BYTES));
        assert!(matches!(
            classify_oversized_frame(missing_type.as_bytes()),
            OversizedClassification::Unsafe(_)
        ));
    }

    #[test]
    fn matching_completion_returns_result_when_retention_crosses_budget() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("transcript-completion");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"telemetry","event":"abc"}\n'
printf '{"type":"telemetry","event":"def"}\n'
printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let limit = std::mem::size_of::<InboundMessage>() * 2 + 6;
        let result = runner
            .run_turn_with_limit(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
                limit,
            )
            .expect("matching completion must be returned even if it crosses transcript budget");
        assert_eq!(result.messages.len(), 3);
        assert!(matches!(
            result.messages.last(),
            Some(InboundMessage::TurnCompleted {
                thread_id,
                turn_id
            }) if thread_id.value() == 1 && turn_id.value() == 2
        ));
        assert_eq!(result.omitted_messages, 0);
        assert_eq!(result.omitted_approval_requests, 0);
        assert!(
            crate::process::process_is_running(leader_pid),
            "session should remain running after an accepted completion"
        );
        drop(runner);
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn transport_close_while_child_live_reports_error_and_terminates() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("transport-close");
        let script = r#"echo $$ > leader.pid
printf '{"type":"ready","version":"1.0.0"}\n'
exec 1>&-
exec sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let start = Instant::now();
        let result = runner.receive(Duration::from_secs(1));
        assert!(matches!(
            result,
            Err(CodexError::MessageError { source }) if source.contains("transport closed")
        ));
        assert!(start.elapsed() < Duration::from_secs(1));
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        assert!(wait_for_process_exit(leader_pid, Duration::from_secs(2)));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn eof_grace_is_capped_by_caller_timeout() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("eof-deadline");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
exec 1>&-
exec sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        thread::sleep(Duration::from_millis(20));
        let start = Instant::now();
        let result = runner.receive(Duration::from_millis(500));
        let elapsed = start.elapsed();
        assert!(matches!(
            result,
            Err(CodexError::MessageError { source }) if source.contains("transport closed")
        ));
        assert!(
            elapsed < Duration::from_secs(1),
            "bounded receive should settle promptly, took {elapsed:?}"
        );
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn child_exit_grace_is_capped_by_caller_deadline() {
        let mut child = Command::new("/bin/sh")
            .args(["-c", "sleep 5"])
            .spawn()
            .expect("long-running child should spawn");
        let pid = child.id();
        let start = Instant::now();
        let deadline = start + Duration::from_millis(10);
        // A large grace window makes an uncapped implementation wait seconds,
        // while the caller deadline must still return promptly under load.
        let exited = wait_for_child_exit_with_grace_limit(pid, deadline, Duration::from_secs(5))
            .expect("process state should remain observable");
        let elapsed = start.elapsed();
        assert!(!exited, "child should still be running at the deadline");
        assert!(
            elapsed < Duration::from_secs(1),
            "exit grace must be capped by the caller deadline, took {elapsed:?}"
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn process_exit_reports_exit_code() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("process-exit");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
exit 7
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let result = runner.receive(Duration::from_secs(2));
        assert!(matches!(
            result,
            Err(CodexError::ProcessExited { code: Some(7) })
        ));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn drop_terminates_process_group_descendants_and_settles() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("process-group");
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let descendant_pid = read_pid_file(&workspace.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the runner leader"
        );
        assert!(
            crate::process::process_is_running(descendant_pid),
            "descendant should be running before drop"
        );
        let start = Instant::now();
        drop(runner);
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived runner drop"
        );
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "runner leader survived drop"
        );
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn drop_settles_while_escaped_process_holds_stdout_open() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("escaped-pipe");
        let script = r#"setsid sh -c 'echo $$ > escaped.pid; exec sleep 5' &
while [ ! -s escaped.pid ]; do sleep 0.01; done
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        assert!(
            wait_for_file(&workspace.join("escaped.pid"), Duration::from_secs(2)),
            "escaped process should start"
        );
        let escaped_pid = read_pid_file(&workspace.join("escaped.pid"));
        assert!(crate::process::process_is_running(escaped_pid));
        let start = Instant::now();
        drop(runner);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "cleanup should settle while escaped process holds stdout"
        );
        assert!(
            crate::process::process_is_running(escaped_pid),
            "escaped process should still hold stdout after drop"
        );
        let status = Command::new("kill")
            .args(["-KILL", &escaped_pid.to_string()])
            .status()
            .expect("kill escaped process");
        assert!(status.success());
        assert!(wait_for_process_exit(escaped_pid, Duration::from_secs(2)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn writer_loop_stops_while_peer_never_reads() {
        let (blocked, peer) = UnixStream::pair().expect("socket pair");
        configure_io_stream(&blocked).expect("configure socket");
        let (tx, rx) = mpsc::sync_channel(1);
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = Arc::clone(&shutdown);
        let handle = thread::Builder::new()
            .name("writer-test".to_string())
            .spawn(move || writer_loop(blocked, rx, thread_shutdown))
            .expect("spawn writer thread");
        let (done_tx, done_rx) = mpsc::channel();
        tx.send(WriterRequest::Line {
            line: "x".repeat(1_048_576),
            done: done_tx,
        })
        .expect("queue writer request");
        thread::sleep(Duration::from_millis(100));
        let start = Instant::now();
        shutdown.store(true, Ordering::SeqCst);
        drop(tx);
        handle.join().expect("writer thread should stop");
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(done_rx.recv_timeout(Duration::from_secs(1)).is_ok());
        drop(peer);
    }

    #[test]
    fn cancel_stops_child_and_prevents_further_operations() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("cancel");
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let descendant_pid = read_pid_file(&workspace.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the runner leader"
        );
        assert!(crate::process::process_is_running(descendant_pid));
        let start = Instant::now();
        runner.cancel().expect("cancel should clean up");
        assert!(runner.is_cancelled());
        assert!(runner.cancel().is_ok(), "repeated cancel should stay ok");
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived cancellation"
        );
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "runner leader survived cancellation"
        );
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            "hello",
            Duration::from_secs(1),
        );
        assert!(matches!(result, Err(CodexError::Cancelled)));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn active_turn_cancellation_flag_stops_child_and_returns_cancelled() {
        let supervisor = ProcessSupervisor::new().expect("create supervisor");
        let workspace = temp_workspace("active-turn-cancel");
        let script = r#"echo $$ > leader.pid
(exec sleep 5) &
descendant=$!
printf '%s\n' "$descendant" > descendant.pid
printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf received > received.txt
sleep 5
"#;
        let mut runner = CodexRunner::start(
            "sh",
            &["-c", script],
            &workspace,
            Duration::from_secs(2),
            &supervisor,
        )
        .expect("mock server should start");
        let leader_pid = read_pid_file(&workspace.join("leader.pid"));
        let descendant_pid = read_pid_file(&workspace.join("descendant.pid"));
        assert_ne!(
            leader_pid, descendant_pid,
            "descendant must be a distinct process from the runner leader"
        );
        let cancel_flag = runner.cancellation_flag();
        let handle = thread::spawn(move || {
            let result = runner.run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(5),
            );
            (result, runner)
        });
        assert!(
            wait_for_file(&workspace.join("received.txt"), Duration::from_secs(2)),
            "server should receive turn input before cancellation"
        );
        let cancel_start = Instant::now();
        cancel_flag.store(true, Ordering::SeqCst);
        let (result, runner) = handle.join().expect("turn thread should not panic");
        assert!(matches!(result, Err(CodexError::Cancelled)));
        assert!(cancel_start.elapsed() < Duration::from_secs(2));
        assert!(runner.is_cancelled());
        assert!(
            wait_for_process_exit(leader_pid, Duration::from_secs(2)),
            "runner leader survived active-turn cancellation"
        );
        assert!(
            wait_for_process_exit(descendant_pid, Duration::from_secs(2)),
            "descendant survived active-turn cancellation"
        );
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn repeated_cancel_preserves_cleanup_failure() {
        let mut runner = idle_runner(false);
        let child = Command::new("sh")
            .args(["-c", "sleep 5"])
            .spawn()
            .expect("spawn test child");
        runner.child = Some(child);
        let first = runner.terminate_child_with(|mut child: Child| {
            let _ = child.kill();
            let status = child.wait().ok();
            crate::process::ProcessTermination {
                status,
                cleanup_error: Some("simulated process group signal failure".to_string()),
            }
        });
        assert!(matches!(
            first,
            Err(ref source) if source.contains("simulated process group signal failure")
        ));
        for _ in 0..2 {
            let repeated = runner.cancel();
            assert!(matches!(
                repeated,
                Err(CodexError::CleanupFailed { ref source })
                    if source.contains("simulated process group signal failure")
            ));
        }
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            "hello",
            Duration::from_secs(1),
        );
        assert!(matches!(result, Err(CodexError::Cancelled)));
    }

    #[test]
    fn repeated_cancel_after_success_stays_ok() {
        let mut runner = idle_runner(false);
        let child = Command::new("sh")
            .args(["-c", "sleep 5"])
            .spawn()
            .expect("spawn test child");
        runner.child = Some(child);
        let cleanup = runner.terminate_child_with(|mut child: Child| {
            let _ = child.kill();
            let status = child.wait().ok();
            crate::process::ProcessTermination {
                status,
                cleanup_error: None,
            }
        });
        assert!(cleanup.is_ok());
        assert!(runner.cancel().is_ok());
        assert!(runner.cancel().is_ok());
        assert!(runner.cleanup_failure.is_none());
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            "hello",
            Duration::from_secs(1),
        );
        assert!(matches!(result, Err(CodexError::Cancelled)));
    }
}
