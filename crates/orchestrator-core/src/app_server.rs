//! Real Codex App Server JSON-RPC client for Rejentt Orchestrator.
//!
//! Speaks the documented Codex app-server JSON-RPC 2.0 protocol over stdio:
//! `initialize`/`initialized`, `thread/start`, and `turn/start`, then waits
//! for the matching `turn/completed` notification. Approval and user-input
//! requests are declined (never auto-approved) and reported as typed errors if
//! the server fails the turn. Child processes run in their own process group
//! with a sanitized environment, bounded startup/turn timeouts, and process
//! group cleanup on timeout, error, cancellation, and drop.
//! Safe Rust only.

use crate::process::{
    self, ProcessReaper, ProcessSupervisor, ProcessTermination, apply_sanitized_env,
    start_process_group,
};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Maximum accepted stdout line length in bytes.
pub const MAX_APP_SERVER_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Maximum number of stdout messages waiting for the RPC client to consume.
const READER_QUEUE_CAPACITY: usize = 8;
/// Maximum stdout bytes buffered across one session's reader, send, and queue.
const READER_BUFFER_MAX_BYTES: usize = 4 * 1024 * 1024;
/// Maximum notifications buffered while waiting for an RPC response.
const NOTIFICATION_QUEUE_MAX_COUNT: usize = 128;
/// Maximum serialized bytes buffered while waiting for an RPC response.
const NOTIFICATION_QUEUE_MAX_BYTES: usize = 8 * 1024 * 1024;

/// Grace period allowed for the app-server leader to exit after its stdin is
/// closed during an orderly shutdown, before its process group is signaled.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Typed error domain for real Codex App Server sessions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppServerError {
    /// The executable could not be resolved or launched.
    StartError {
        /// Human-readable cause.
        source: String,
    },
    /// The workspace is not a directory or is not valid UTF-8.
    InvalidWorkspace {
        /// The rejected path.
        path: String,
    },
    /// Deferred cleanup for this workspace is still pending.
    WorkspaceCleanupPending {
        /// The quarantined workspace.
        workspace: String,
    },
    /// The server closed the transport before the session finished.
    TransportClosed {
        /// Context where closure was observed.
        context: String,
    },
    /// A stdout line exceeded the configured line bound.
    LineTooLong {
        /// Maximum accepted bytes.
        limit: usize,
    },
    /// The server emitted malformed JSON or an unexpected protocol shape.
    ProtocolError {
        /// Human-readable cause.
        source: String,
    },
    /// A request or turn exceeded its deadline.
    Timeout {
        /// Context that timed out.
        context: String,
        /// The applied deadline in seconds.
        timeout_seconds: u64,
    },
    /// The server returned a JSON-RPC error response.
    RemoteError {
        /// RPC method or operation.
        method: String,
        /// Error code if present.
        code: Option<i64>,
        /// Error message.
        message: String,
    },
    /// The turn completed with a non-success status.
    TurnFailed {
        /// Turn identifier.
        turn_id: String,
        /// Status reported by the server.
        status: String,
        /// Optional error message.
        message: Option<String>,
    },
    /// Cancellation was requested and the session was stopped.
    Cancelled,
    /// Session cleanup (process group termination) failed.
    CleanupFailed {
        /// Human-readable cause.
        source: String,
    },
}

impl std::fmt::Display for AppServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AppServerError::StartError { source } => write!(f, "agent start failed: {source}"),
            AppServerError::InvalidWorkspace { path } => {
                write!(f, "invalid workspace: {path}")
            }
            AppServerError::WorkspaceCleanupPending { workspace } => {
                write!(f, "workspace cleanup pending: {workspace}")
            }
            AppServerError::TransportClosed { context } => {
                write!(f, "agent transport closed during {context}")
            }
            AppServerError::LineTooLong { limit } => {
                write!(f, "agent output line exceeds {limit} bytes")
            }
            AppServerError::ProtocolError { source } => {
                write!(f, "agent protocol error: {source}")
            }
            AppServerError::Timeout {
                context,
                timeout_seconds,
            } => write!(f, "agent {context} timed out after {timeout_seconds}s"),
            AppServerError::RemoteError {
                method,
                code,
                message,
            } => write!(
                f,
                "agent RPC {method} failed{}: {message}",
                code.map(|c| format!(" (code {c})")).unwrap_or_default()
            ),
            AppServerError::TurnFailed {
                turn_id,
                status,
                message,
            } => write!(
                f,
                "turn {turn_id} ended with status {status}{}",
                message
                    .as_deref()
                    .map(|m| format!(": {m}"))
                    .unwrap_or_default()
            ),
            AppServerError::Cancelled => write!(f, "agent session cancelled"),
            AppServerError::CleanupFailed { source } => {
                write!(f, "agent cleanup failed: {source}")
            }
        }
    }
}

impl std::error::Error for AppServerError {}

/// Options for starting a real app-server session.
#[derive(Debug, Clone)]
pub struct AppServerOptions {
    /// Executable name or path (host cwd/PATH resolved before chdir).
    pub executable: String,
    /// Separate command arguments.
    pub args: Vec<String>,
    /// Canonical workspace directory (child cwd and sandbox root).
    pub workspace: PathBuf,
    /// Optional model override.
    pub model: Option<String>,
    /// Thread sandbox mode: `read-only`, `workspace-write`, `danger-full-access`.
    pub sandbox: String,
    /// Thread approval policy: `untrusted`, `on-request`, `never`.
    pub approval_policy: String,
    /// Startup/initialize deadline.
    pub startup_timeout: Duration,
    /// Timeout for each synchronous JSON-RPC response.
    pub read_timeout: Duration,
    /// Idle timeout reset by every valid App Server output message.
    pub turn_timeout: Duration,
    /// Optional absolute maximum duration for one live agent thread.
    pub max_turn_duration: Option<Duration>,
}

/// Result of one completed agent turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnOutcome {
    /// Server-generated thread identifier.
    pub thread_id: String,
    /// Server-generated turn identifier.
    pub turn_id: String,
    /// Final turn status (`completed` on success).
    pub status: String,
    /// Number of approval/permission requests declined during the turn.
    pub declined_requests: u64,
}

enum ReaderMessage {
    Line(String),
    TooLong,
    Eof,
    IoError(String),
}

/// Supervised Codex App Server JSON-RPC session.
pub struct AppServerClient {
    child: Option<Child>,
    stdin: Option<UnixStream>,
    rx: Receiver<ReaderMessage>,
    reader: Option<thread::JoinHandle<()>>,
    reader_cancelled: Arc<AtomicBool>,
    reader_buffered_bytes: Arc<AtomicUsize>,
    reaper: ProcessReaper,
    workspace: PathBuf,
    next_id: u64,
    queued_notifications: VecDeque<(Value, usize)>,
    queued_notification_bytes: usize,
    thread_id: Option<String>,
    thread_deadline: Option<Instant>,
    read_timeout: Duration,
    max_turn_duration: Option<Duration>,
    sandbox: String,
    approval_policy: String,
    model: Option<String>,
    cancelled: bool,
    cancel_flag: Arc<AtomicBool>,
    activity: Arc<Mutex<Instant>>,
    cleanup_failure: Option<String>,
    declined_requests: u64,
}

impl AppServerClient {
    /// Starts an app-server process and performs initialize/initialized.
    ///
    /// The started session owns `supervisor`'s reaper lease; callers must keep
    /// the supervisor alive for the lifetime of the client.
    pub fn start(
        options: &AppServerOptions,
        supervisor: &ProcessSupervisor,
    ) -> Result<Self, AppServerError> {
        Self::start_with_cancel(options, supervisor, Arc::new(AtomicBool::new(false)))
    }

    /// Starts an app-server session associated with an external cancellation
    /// flag. Setting the flag causes the active wait to stop the child process
    /// group and return [`AppServerError::Cancelled`].
    pub fn start_with_cancel(
        options: &AppServerOptions,
        supervisor: &ProcessSupervisor,
        cancel_flag: Arc<AtomicBool>,
    ) -> Result<Self, AppServerError> {
        Self::start_with_cancel_and_activity(
            options,
            supervisor,
            cancel_flag,
            Arc::new(Mutex::new(Instant::now())),
        )
    }

    /// Starts a session and updates `activity` whenever the server emits a
    /// complete protocol message. Runtime stall detection can share this clock
    /// with the worker supervisor.
    pub(crate) fn start_with_cancel_and_activity(
        options: &AppServerOptions,
        supervisor: &ProcessSupervisor,
        cancel_flag: Arc<AtomicBool>,
        activity: Arc<Mutex<Instant>>,
    ) -> Result<Self, AppServerError> {
        let canonical =
            options
                .workspace
                .canonicalize()
                .map_err(|_| AppServerError::InvalidWorkspace {
                    path: options.workspace.display().to_string(),
                })?;
        if !canonical.is_dir() {
            return Err(AppServerError::InvalidWorkspace {
                path: options.workspace.display().to_string(),
            });
        }
        let workspace_text = canonical
            .to_str()
            .ok_or_else(|| AppServerError::InvalidWorkspace {
                path: canonical.display().to_string(),
            })?
            .to_string();
        let reaper = supervisor.reaper();
        let _lease = reaper.workspace_lease(&canonical);
        if supervisor.is_workspace_cleanup_pending(&canonical) {
            return Err(AppServerError::WorkspaceCleanupPending {
                workspace: workspace_text,
            });
        }
        if options.executable.trim().is_empty() {
            return Err(AppServerError::StartError {
                source: "agent executable is empty".to_string(),
            });
        }
        if let Err(error) = process::ensure_process_observation() {
            return Err(AppServerError::StartError {
                source: format!("process observation unavailable: {error}"),
            });
        }
        let executables = resolve_executables(&options.executable)?;
        let (child, stdin, stdout) =
            spawn_app_server_with_candidates(&executables, &options.args, &canonical)?;
        let (tx, rx) = mpsc::sync_channel(READER_QUEUE_CAPACITY);
        let cancelled = Arc::new(AtomicBool::new(false));
        let reader_cancelled = Arc::clone(&cancelled);
        let buffered_bytes = Arc::new(AtomicUsize::new(0));
        let reader_buffered_bytes = Arc::clone(&buffered_bytes);
        let reader = thread::Builder::new()
            .name("rejentt-app-server-reader".to_string())
            .spawn(move || reader_loop(stdout, tx, reader_cancelled, reader_buffered_bytes));
        let reader = match reader {
            Ok(handle) => handle,
            Err(error) => {
                let termination = process::terminate_child_process_for_workspace(
                    child,
                    &reaper,
                    Some(&canonical),
                );
                return match termination.cleanup_error {
                    None => Err(AppServerError::StartError {
                        source: format!("failed to spawn stdout reader: {error}"),
                    }),
                    Some(cleanup) => Err(AppServerError::CleanupFailed {
                        source: format!(
                            "failed to spawn stdout reader: {error}; cleanup failed: {cleanup}"
                        ),
                    }),
                };
            }
        };
        let mut client = Self {
            child: Some(child),
            stdin: Some(stdin),
            rx,
            reader: Some(reader),
            reader_cancelled: cancelled,
            reader_buffered_bytes: buffered_bytes,
            reaper,
            workspace: canonical,
            next_id: 1,
            queued_notifications: VecDeque::new(),
            queued_notification_bytes: 0,
            thread_id: None,
            thread_deadline: None,
            read_timeout: options.read_timeout,
            max_turn_duration: options.max_turn_duration,
            sandbox: options.sandbox.clone(),
            approval_policy: options.approval_policy.clone(),
            model: options.model.clone(),
            cancelled: false,
            cancel_flag,
            activity,
            cleanup_failure: None,
            declined_requests: 0,
        };
        let deadline = Instant::now()
            .checked_add(options.startup_timeout)
            .ok_or_else(|| AppServerError::StartError {
                source: "startup timeout is out of range".to_string(),
            })?;
        if let Err(error) = client.initialize(deadline) {
            let error = client.terminate_with_error(error);
            return Err(error);
        }
        Ok(client)
    }

    /// Returns whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled || self.cancel_flag.load(Ordering::Relaxed)
    }

    /// Requests cancellation and terminates the child process group.
    pub fn cancel(&mut self) -> Result<(), AppServerError> {
        self.cancel_flag.store(true, Ordering::SeqCst);
        self.cancelled = true;
        let _ = self.terminate_child();
        self.join_reader();
        self.cleanup_result()
    }

    /// Returns the current thread identifier, if a thread has been started.
    pub fn thread_id(&self) -> Option<&str> {
        self.thread_id.as_deref()
    }

    /// Runs one turn on a (lazily started) thread and waits for completion.
    pub fn run_turn(
        &mut self,
        input: &str,
        timeout: Duration,
    ) -> Result<TurnOutcome, AppServerError> {
        if self.is_cancelled() {
            self.cancelled = true;
            return Err(self.terminate_with_error(AppServerError::Cancelled));
        }
        let thread_id = match self.thread_id.clone() {
            Some(id) => id,
            None => self.start_thread()?,
        };
        if self.thread_deadline.is_none()
            && let Some(limit) = self.max_turn_duration
        {
            self.thread_deadline = Some(Instant::now().checked_add(limit).ok_or_else(|| {
                AppServerError::ProtocolError {
                    source: "maximum turn duration is out of range".to_string(),
                }
            })?);
        }
        let hard_deadline = self.thread_deadline;
        let mut params = json!({
            "threadId": thread_id,
            "input": [{"type": "text", "text": input}],
            "cwd": self.workspace.to_string_lossy(),
            "approvalPolicy": self.approval_policy,
            "sandboxPolicy": sandbox_policy_value(&self.sandbox, &self.workspace),
        });
        if let Some(model) = &self.model
            && let Some(object) = params.as_object_mut()
        {
            object.insert("model".to_string(), json!(model));
        }
        let response = self.request("turn/start", params, hard_deadline, self.read_timeout)?;
        let turn_id = response
            .get("turn")
            .and_then(|turn| turn.get("id"))
            .and_then(Value::as_str)
            .ok_or_else(|| AppServerError::ProtocolError {
                source: "turn/start response missing turn.id".to_string(),
            })?
            .to_string();
        let declined_before = self.declined_requests;
        loop {
            let notification = match self.next_notification(hard_deadline, timeout)? {
                Some(value) => value,
                None => continue,
            };
            let method = notification
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("");
            if method == "turn/completed" {
                let params = notification.get("params").cloned().unwrap_or(Value::Null);
                let completed_thread = params.get("threadId").and_then(Value::as_str).unwrap_or("");
                let turn = params.get("turn").cloned().unwrap_or(Value::Null);
                let completed_turn = turn.get("id").and_then(Value::as_str).unwrap_or("");
                if completed_thread != thread_id || completed_turn != turn_id {
                    continue;
                }
                record_activity(&self.activity);
                let status = turn
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                if status == "completed" {
                    return Ok(TurnOutcome {
                        thread_id,
                        turn_id,
                        status,
                        declined_requests: self.declined_requests - declined_before,
                    });
                }
                let message = turn
                    .get("error")
                    .and_then(|error| error.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let error = AppServerError::TurnFailed {
                    turn_id,
                    status,
                    message,
                };
                return Err(self.terminate_with_error(error));
            }
            if method == "error" {
                let message = notification
                    .pointer("/params/error/message")
                    .or_else(|| notification.pointer("/params/message"))
                    .and_then(Value::as_str)
                    .unwrap_or("agent reported an error")
                    .to_string();
                let error = AppServerError::RemoteError {
                    method: "notification".to_string(),
                    code: None,
                    message,
                };
                return Err(self.terminate_with_error(error));
            }
        }
    }

    /// Closes stdin, allows a short grace period for orderly process exit,
    /// then terminates any remaining process group and joins the reader.
    pub fn shutdown(mut self) -> Result<(), AppServerError> {
        self.close_stdin();
        let result = self.terminate_child_with_grace(SHUTDOWN_GRACE);
        self.join_reader();
        match result {
            Ok(()) => self.cleanup_result(),
            Err(source) => {
                self.cleanup_failure = Some(source.clone());
                Err(AppServerError::CleanupFailed { source })
            }
        }
    }

    fn initialize(&mut self, deadline: Instant) -> Result<(), AppServerError> {
        let params = json!({
            "clientInfo": {
                "name": "rejentt-orchestrator",
                "title": "Rejentt Orchestrator",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": false,
            },
        });
        let response = self.request("initialize", params, Some(deadline), self.read_timeout)?;
        if !response.is_object() {
            return Err(AppServerError::ProtocolError {
                source: "initialize response must be an object".to_string(),
            });
        }
        self.send_json(
            &json!({"jsonrpc": "2.0", "method": "initialized", "params": {}}),
            Some(deadline),
            self.read_timeout,
            "initialize",
        )
    }

    fn start_thread(&mut self) -> Result<String, AppServerError> {
        let mut params = json!({
            "cwd": self.workspace.to_string_lossy(),
            "approvalPolicy": self.approval_policy,
            "sandbox": self.sandbox,
        });
        if let Some(model) = &self.model
            && let Some(object) = params.as_object_mut()
        {
            object.insert("model".to_string(), json!(model));
        }
        let response = self.request("thread/start", params, None, self.read_timeout)?;
        let id = response
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| AppServerError::ProtocolError {
                source: "thread/start response missing thread.id".to_string(),
            })?
            .to_string();
        self.thread_id = Some(id.clone());
        Ok(id)
    }

    fn request(
        &mut self,
        method: &str,
        params: Value,
        deadline: Option<Instant>,
        timeout: Duration,
    ) -> Result<Value, AppServerError> {
        let Some(timeout_deadline) = Instant::now().checked_add(timeout) else {
            return Err(AppServerError::ProtocolError {
                source: format!("{method}: request timeout is out of range"),
            });
        };
        let deadline = deadline.map_or(timeout_deadline, |absolute| absolute.min(timeout_deadline));
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.send_json(
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }),
            Some(deadline),
            timeout,
            method,
        )?;
        loop {
            let message = self.next_message(Some(deadline), timeout, method, false)?;
            let object = match message.as_object() {
                Some(object) => object,
                None => {
                    return Err(AppServerError::ProtocolError {
                        source: format!("{method}: server message must be an object"),
                    });
                }
            };
            if let Some(response_id) = object.get("id").and_then(Value::as_u64)
                && !object.contains_key("method")
            {
                if response_id != id {
                    return Err(AppServerError::ProtocolError {
                        source: format!(
                            "{method}: unexpected response id {response_id}, expected {id}"
                        ),
                    });
                }
                if let Some(error) = object.get("error") {
                    return Err(AppServerError::RemoteError {
                        method: method.to_string(),
                        code: error.get("code").and_then(Value::as_i64),
                        message: error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown RPC error")
                            .to_string(),
                    });
                }
                record_activity(&self.activity);
                return Ok(object.get("result").cloned().unwrap_or(Value::Null));
            }
            if object.contains_key("method") && object.contains_key("id") {
                self.handle_server_request(&message, Some(deadline))?;
                continue;
            }
            if object.contains_key("method") {
                let bytes = message.to_string().len();
                if self.queued_notifications.len() >= NOTIFICATION_QUEUE_MAX_COUNT
                    || self.queued_notification_bytes.saturating_add(bytes)
                        > NOTIFICATION_QUEUE_MAX_BYTES
                {
                    return Err(self.terminate_with_error(AppServerError::ProtocolError {
                        source: "server notification queue limit exceeded".to_string(),
                    }));
                }
                self.queued_notification_bytes =
                    self.queued_notification_bytes.saturating_add(bytes);
                self.queued_notifications.push_back((message, bytes));
                continue;
            }
            return Err(AppServerError::ProtocolError {
                source: format!("{method}: unrecognized server message shape"),
            });
        }
    }

    fn next_notification(
        &mut self,
        deadline: Option<Instant>,
        timeout: Duration,
    ) -> Result<Option<Value>, AppServerError> {
        if let Some((notification, bytes)) = self.queued_notifications.pop_front() {
            self.queued_notification_bytes = self.queued_notification_bytes.saturating_sub(bytes);
            return Ok(Some(notification));
        }
        let message = self.next_message(deadline, timeout, "turn", true)?;
        let object = match message.as_object() {
            Some(object) => object,
            None => {
                return Err(self.terminate_with_error(AppServerError::ProtocolError {
                    source: "server notification must be an object".to_string(),
                }));
            }
        };
        if object.contains_key("method") && object.contains_key("id") {
            if let Err(error) = self.handle_server_request(&message, deadline) {
                return Err(self.terminate_with_error(error));
            }
            return Ok(None);
        }
        if object.contains_key("method") {
            return Ok(Some(message));
        }
        // Ignore unrelated responses (for example late responses to declined
        // server requests) during the turn loop.
        Ok(None)
    }

    fn next_message(
        &mut self,
        deadline: Option<Instant>,
        timeout: Duration,
        context: &str,
        idle_timeout: bool,
    ) -> Result<Value, AppServerError> {
        loop {
            if self.cancel_flag.load(Ordering::SeqCst) {
                self.cancelled = true;
                return Err(self.terminate_with_error(AppServerError::Cancelled));
            }
            let now = Instant::now();
            let idle_remaining = if idle_timeout {
                let last_activity = *self
                    .activity
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                last_activity
                    .checked_add(timeout)
                    .map_or(Duration::ZERO, |idle_deadline| {
                        idle_deadline.saturating_duration_since(now)
                    })
            } else {
                Duration::MAX
            };
            let absolute_remaining =
                deadline.map(|deadline| deadline.saturating_duration_since(now));
            let remaining = match (idle_timeout, absolute_remaining) {
                (true, Some(absolute)) => idle_remaining.min(absolute),
                (true, None) => idle_remaining,
                (false, Some(absolute)) => absolute,
                (false, None) => Duration::ZERO,
            };
            if remaining.is_zero() {
                return Err(self.terminate_with_error(AppServerError::Timeout {
                    context: context.to_string(),
                    timeout_seconds: timeout.as_secs(),
                }));
            }
            let poll = remaining.min(Duration::from_millis(25));
            match self.rx.recv_timeout(poll) {
                Ok(ReaderMessage::Line(line)) => {
                    release_reader_bytes(&self.reader_buffered_bytes, line.len());
                    record_activity(&self.activity);
                    return match serde_json::from_str(&line) {
                        Ok(value) => Ok(value),
                        Err(error) => {
                            Err(self.terminate_with_error(AppServerError::ProtocolError {
                                source: format!("{context}: invalid JSON from server: {error}"),
                            }))
                        }
                    };
                }
                Ok(ReaderMessage::TooLong) => {
                    return Err(self.terminate_with_error(AppServerError::LineTooLong {
                        limit: MAX_APP_SERVER_LINE_BYTES,
                    }));
                }
                Ok(ReaderMessage::Eof) => {
                    return Err(self.terminate_with_error(AppServerError::TransportClosed {
                        context: context.to_string(),
                    }));
                }
                Ok(ReaderMessage::IoError(source)) => {
                    return Err(self.terminate_with_error(AppServerError::TransportClosed {
                        context: format!("{context}: {source}"),
                    }));
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(self.terminate_with_error(AppServerError::TransportClosed {
                        context: context.to_string(),
                    }));
                }
            }
        }
    }

    fn handle_server_request(
        &mut self,
        message: &Value,
        parent_deadline: Option<Instant>,
    ) -> Result<(), AppServerError> {
        let id = message.get("id").cloned().unwrap_or(Value::Null);
        let method = message.get("method").and_then(Value::as_str).unwrap_or("");
        let response = match method {
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                self.declined_requests = self.declined_requests.saturating_add(1);
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {"decision": "decline"},
                })
            }
            "execCommandApproval" | "applyPatchApproval" => {
                self.declined_requests = self.declined_requests.saturating_add(1);
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {"decision": "denied"},
                })
            }
            "item/tool/requestUserInput" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {"answers": {}},
            }),
            "mcpServer/elicitation/request" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {"action": "decline", "content": null},
            }),
            _ => {
                self.declined_requests = self.declined_requests.saturating_add(1);
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32601,
                        "message": "request not supported by orchestrator policy",
                    },
                })
            }
        };
        let response_timeout = Instant::now().checked_add(self.read_timeout);
        let response_deadline = parent_deadline.into_iter().chain(response_timeout).min();
        self.send_json(
            &response,
            response_deadline,
            self.read_timeout,
            "server request response",
        )
    }

    fn send_json(
        &mut self,
        value: &Value,
        deadline: Option<Instant>,
        timeout: Duration,
        context: &str,
    ) -> Result<(), AppServerError> {
        let Some(deadline) = deadline else {
            return Err(AppServerError::ProtocolError {
                source: format!("{context}: write deadline is out of range"),
            });
        };
        let mut line = LimitedBuffer::new(MAX_APP_SERVER_LINE_BYTES);
        if let Err(error) = serde_json::to_writer(&mut line, value) {
            if line.exceeded {
                return Err(AppServerError::ProtocolError {
                    source: format!(
                        "{context}: outbound JSON message exceeds {MAX_APP_SERVER_LINE_BYTES} bytes"
                    ),
                });
            }
            return Err(AppServerError::ProtocolError {
                source: format!("serialize request: {error}"),
            });
        }
        line.write_all(b"\n")
            .map_err(|_| AppServerError::ProtocolError {
                source: format!(
                    "{context}: outbound JSON message exceeds {MAX_APP_SERVER_LINE_BYTES} bytes"
                ),
            })?;
        let Some(stdin) = self.stdin.as_mut() else {
            return Err(AppServerError::TransportClosed {
                context: "send".to_string(),
            });
        };
        let mut written = 0;
        while written < line.bytes.len() {
            if self.cancel_flag.load(Ordering::SeqCst) {
                self.cancelled = true;
                return Err(self.terminate_with_error(AppServerError::Cancelled));
            }
            if Instant::now() >= deadline {
                return Err(self.terminate_with_error(AppServerError::Timeout {
                    context: format!("{context} write"),
                    timeout_seconds: timeout.as_secs(),
                }));
            }
            match stdin.write(&line.bytes[written..]) {
                Ok(0) => {
                    return Err(self.terminate_with_error(AppServerError::TransportClosed {
                        context: format!("{context} write"),
                    }));
                }
                Ok(count) => written += count,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    return Err(self.terminate_with_error(AppServerError::TransportClosed {
                        context: format!("{context} write: {error}"),
                    }));
                }
            }
        }
        Ok(())
    }

    fn terminate_with_error(&mut self, error: AppServerError) -> AppServerError {
        self.close_stdin();
        let termination = self.terminate_child();
        self.join_reader();
        if let Err(source) = termination {
            let combined = self.cleanup_failure.take().map_or_else(
                || format!("{error}; cleanup failed: {source}"),
                |existing| format!("{existing}; {error}; cleanup failed: {source}"),
            );
            self.cleanup_failure = Some(combined.clone());
            return AppServerError::CleanupFailed { source: combined };
        }
        error
    }

    fn close_stdin(&mut self) {
        self.stdin.take();
    }

    fn terminate_child_with_grace(&mut self, grace: Duration) -> Result<(), String> {
        let Some(pid) = self.child.as_ref().map(Child::id) else {
            return Ok(());
        };
        let Some(deadline) = Instant::now().checked_add(grace) else {
            return self.terminate_child();
        };
        loop {
            match process::unreaped_child_exited(pid) {
                Ok(true) => break,
                Ok(false) => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        self.terminate_child()
    }

    fn terminate_child(&mut self) -> Result<(), String> {
        let Some(child) = self.child.take() else {
            return Ok(());
        };
        self.close_stdin();
        let reaper = self.reaper.clone();
        let workspace = self.workspace.clone();
        let ProcessTermination {
            status: _,
            cleanup_error,
        } = process::terminate_child_process_for_workspace(child, &reaper, Some(&workspace));
        match cleanup_error {
            None => Ok(()),
            Some(source) => {
                self.cleanup_failure = Some(source.clone());
                Err(source)
            }
        }
    }

    fn join_reader(&mut self) {
        self.reader_cancelled.store(true, Ordering::SeqCst);
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        drain_reader_queue(&self.rx, &self.reader_buffered_bytes);
    }

    fn cleanup_result(&self) -> Result<(), AppServerError> {
        match self.cleanup_failure.as_deref() {
            Some(source) => Err(AppServerError::CleanupFailed {
                source: source.to_string(),
            }),
            None => Ok(()),
        }
    }
}

impl std::fmt::Debug for AppServerClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppServerClient")
            .field("workspace", &self.workspace)
            .field("thread_id", &self.thread_id)
            .field("cancelled", &self.cancelled)
            .finish_non_exhaustive()
    }
}

impl Drop for AppServerClient {
    fn drop(&mut self) {
        self.close_stdin();
        if let Err(source) = self.terminate_child() {
            let _ = writeln!(
                io::stderr(),
                "app-server cleanup failed during drop: {source}"
            );
        }
        self.join_reader();
    }
}

fn resolve_executables(executable: &str) -> Result<Vec<PathBuf>, AppServerError> {
    let host_cwd = std::env::current_dir().map_err(|error| AppServerError::StartError {
        source: format!("host cwd unavailable: {error}"),
    })?;
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    resolve_executables_from(executable, &host_cwd, &path_var)
}

fn resolve_executables_from(
    executable: &str,
    host_cwd: &Path,
    path_var: &std::ffi::OsStr,
) -> Result<Vec<PathBuf>, AppServerError> {
    let path = Path::new(executable);
    if path.is_absolute() {
        return Ok(vec![path.to_path_buf()]);
    }
    if executable.contains('/') {
        let candidate = host_cwd.join(path);
        return match std::fs::metadata(&candidate) {
            Ok(_) => Ok(vec![candidate]),
            Err(error) => Err(AppServerError::StartError {
                source: format!("agent executable {}: {error}", candidate.display()),
            }),
        };
    }
    let mut candidates = Vec::new();
    for entry in std::env::split_paths(path_var) {
        let base = if entry.as_os_str().is_empty() {
            host_cwd.to_path_buf()
        } else if entry.is_absolute() {
            entry
        } else {
            host_cwd.join(entry)
        };
        let candidate = base.join(executable);
        if std::fs::metadata(&candidate)
            .map(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
        {
            candidates.push(candidate);
        }
    }
    if !candidates.is_empty() {
        return Ok(candidates);
    }
    Err(AppServerError::StartError {
        source: format!("agent executable not found: {executable}"),
    })
}

fn spawn_app_server_with_candidates(
    executables: &[PathBuf],
    args: &[String],
    workspace: &Path,
) -> Result<(Child, UnixStream, UnixStream), AppServerError> {
    let mut failures = Vec::new();
    for executable in executables {
        let (stdout, child_stdout) =
            UnixStream::pair().map_err(|error| AppServerError::StartError {
                source: format!("failed to create stdout transport: {error}"),
            })?;
        stdout
            .set_nonblocking(true)
            .map_err(|error| AppServerError::StartError {
                source: format!("failed to make stdout transport interruptible: {error}"),
            })?;
        let (stdin, child_stdin) =
            UnixStream::pair().map_err(|error| AppServerError::StartError {
                source: format!("failed to create stdin transport: {error}"),
            })?;
        stdin
            .set_nonblocking(true)
            .map_err(|error| AppServerError::StartError {
                source: format!("failed to make stdin transport interruptible: {error}"),
            })?;
        let mut command = Command::new(executable);
        command
            .args(args)
            .current_dir(workspace)
            .stdin(Stdio::from(OwnedFd::from(child_stdin)))
            .stdout(Stdio::from(OwnedFd::from(child_stdout)))
            .stderr(Stdio::null());
        start_process_group(&mut command);
        apply_sanitized_env(&mut command);
        match command.spawn() {
            Ok(child) => return Ok((child, stdin, stdout)),
            Err(error) => failures.push(format!("{}: {error}", executable.display())),
        }
    }
    Err(AppServerError::StartError {
        source: format!("failed to launch agent; {}", failures.join("; ")),
    })
}

fn sandbox_policy_value(sandbox: &str, workspace: &Path) -> Value {
    match sandbox {
        "read-only" => json!({"type": "readOnly", "networkAccess": false}),
        "danger-full-access" => json!({"type": "dangerFullAccess"}),
        _ => json!({
            "type": "workspaceWrite",
            "writableRoots": [workspace.to_string_lossy()],
            "networkAccess": false,
            "excludeSlashTmp": true,
            "excludeTmpdirEnvVar": true,
        }),
    }
}

struct LimitedBuffer {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl LimitedBuffer {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit.min(4096)),
            limit,
            exceeded: false,
        }
    }
}

impl Write for LimitedBuffer {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.bytes.len().saturating_add(buffer.len()) > self.limit {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "serialized message exceeds configured limit",
            ));
        }
        self.bytes.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn reader_loop(
    stdout: UnixStream,
    tx: mpsc::SyncSender<ReaderMessage>,
    cancelled: Arc<AtomicBool>,
    buffered_bytes: Arc<AtomicUsize>,
) {
    let mut reader = BufReader::new(stdout);
    let mut buffer = Vec::new();
    let mut over_limit = false;
    loop {
        if cancelled.load(Ordering::Relaxed) {
            release_reader_bytes(&buffered_bytes, buffer.len());
            return;
        }
        let (consume_len, ended_line, eof) = match reader.fill_buf() {
            Ok([]) => (0, false, true),
            Ok(available) => {
                let newline = available.iter().position(|byte| *byte == b'\n');
                let consume_len = newline.map_or(available.len(), |index| index + 1);
                if !over_limit {
                    if buffer.len().saturating_add(consume_len) > MAX_APP_SERVER_LINE_BYTES {
                        over_limit = true;
                        release_reader_bytes(&buffered_bytes, buffer.len());
                        buffer = Vec::new();
                    } else if reserve_reader_bytes(consume_len, &buffered_bytes, &cancelled, || {})
                    {
                        buffer.extend_from_slice(&available[..consume_len]);
                    } else {
                        release_reader_bytes(&buffered_bytes, buffer.len());
                        return;
                    }
                }
                (consume_len, newline.is_some(), false)
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            Err(error) => {
                release_reader_bytes(&buffered_bytes, buffer.len());
                drop(buffer);
                let _ = send_reader_message(
                    &tx,
                    ReaderMessage::IoError(error.to_string()),
                    &cancelled,
                    &buffered_bytes,
                );
                return;
            }
        };
        if eof {
            if over_limit {
                if !send_reader_message(&tx, ReaderMessage::TooLong, &cancelled, &buffered_bytes) {
                    return;
                }
            } else if !buffer.is_empty() {
                let line_bytes = buffer.len();
                match String::from_utf8(std::mem::take(&mut buffer)) {
                    Ok(line) => {
                        if !send_reader_message(
                            &tx,
                            ReaderMessage::Line(line),
                            &cancelled,
                            &buffered_bytes,
                        ) {
                            return;
                        }
                    }
                    Err(_) => {
                        release_reader_bytes(&buffered_bytes, line_bytes);
                        let _ = send_reader_message(
                            &tx,
                            ReaderMessage::IoError("server emitted non-UTF-8 output".to_string()),
                            &cancelled,
                            &buffered_bytes,
                        );
                    }
                }
            }
            let _ = send_reader_message(&tx, ReaderMessage::Eof, &cancelled, &buffered_bytes);
            return;
        }
        if consume_len > 0 {
            reader.consume(consume_len);
        }
        if ended_line {
            if over_limit {
                if !send_reader_message(&tx, ReaderMessage::TooLong, &cancelled, &buffered_bytes) {
                    return;
                }
                over_limit = false;
                buffer = Vec::new();
            } else {
                let reserved_bytes = buffer.len();
                while buffer
                    .last()
                    .is_some_and(|byte| *byte == b'\n' || *byte == b'\r')
                {
                    buffer.pop();
                }
                release_reader_bytes(&buffered_bytes, reserved_bytes - buffer.len());
                let line_bytes = buffer.len();
                match String::from_utf8(std::mem::take(&mut buffer)) {
                    Ok(line) => {
                        if !send_reader_message(
                            &tx,
                            ReaderMessage::Line(line),
                            &cancelled,
                            &buffered_bytes,
                        ) {
                            return;
                        }
                    }
                    Err(_) => {
                        release_reader_bytes(&buffered_bytes, line_bytes);
                        let _ = send_reader_message(
                            &tx,
                            ReaderMessage::IoError("server emitted non-UTF-8 output".to_string()),
                            &cancelled,
                            &buffered_bytes,
                        );
                        return;
                    }
                }
            }
        }
    }
}

fn record_activity(activity: &Mutex<Instant>) {
    *activity
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
}

fn send_reader_message(
    tx: &mpsc::SyncSender<ReaderMessage>,
    message: ReaderMessage,
    cancelled: &AtomicBool,
    buffered_bytes: &AtomicUsize,
) -> bool {
    send_reader_message_with_backpressure_hook(tx, message, cancelled, buffered_bytes, || {})
}

fn send_reader_message_with_backpressure_hook(
    tx: &mpsc::SyncSender<ReaderMessage>,
    message: ReaderMessage,
    cancelled: &AtomicBool,
    buffered_bytes: &AtomicUsize,
    mut on_backpressure: impl FnMut(),
) -> bool {
    let bytes = match &message {
        ReaderMessage::Line(line) => line.len(),
        ReaderMessage::TooLong | ReaderMessage::Eof | ReaderMessage::IoError(_) => 0,
    };
    let mut pending = message;
    let mut reported_backpressure = false;
    loop {
        if cancelled.load(Ordering::Relaxed) {
            release_reader_bytes(buffered_bytes, bytes);
            return false;
        }
        match tx.try_send(pending) {
            Ok(()) => return true,
            Err(mpsc::TrySendError::Full(message)) => {
                pending = message;
                if !reported_backpressure {
                    on_backpressure();
                    reported_backpressure = true;
                }
                thread::sleep(Duration::from_millis(5));
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                release_reader_bytes(buffered_bytes, bytes);
                return false;
            }
        }
    }
}

fn reserve_reader_bytes(
    bytes: usize,
    buffered_bytes: &AtomicUsize,
    cancelled: &AtomicBool,
    mut on_backpressure: impl FnMut(),
) -> bool {
    let mut reported_backpressure = false;
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return false;
        }
        let current = buffered_bytes.load(Ordering::Acquire);
        if current.saturating_add(bytes) <= READER_BUFFER_MAX_BYTES {
            match buffered_bytes.compare_exchange_weak(
                current,
                current + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(_) => continue,
            }
        }
        if !reported_backpressure {
            on_backpressure();
            reported_backpressure = true;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn release_reader_bytes(queued_bytes: &AtomicUsize, bytes: usize) {
    if bytes > 0 {
        let _ = queued_bytes.fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            Some(current.saturating_sub(bytes))
        });
    }
}

fn drain_reader_queue(rx: &Receiver<ReaderMessage>, queued_bytes: &AtomicUsize) {
    while let Ok(message) = rx.try_recv() {
        if let ReaderMessage::Line(line) = message {
            release_reader_bytes(queued_bytes, line.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    fn temp_workspace() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let workspace = dir.path().join("workspace");
        fs::create_dir_all(&workspace).expect("workspace");
        (dir, workspace)
    }

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        let mut permissions = fs::metadata(&path).expect("metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod");
        path
    }

    fn options(script: &Path, workspace: &Path) -> AppServerOptions {
        AppServerOptions {
            executable: "/bin/sh".to_string(),
            args: vec![script.display().to_string()],
            workspace: workspace.to_path_buf(),
            model: None,
            sandbox: "workspace-write".to_string(),
            approval_policy: "never".to_string(),
            startup_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
            turn_timeout: Duration::from_secs(5),
            max_turn_duration: None,
        }
    }

    #[test]
    fn executable_resolution_skips_non_executable_path_candidates() {
        let (dir, _) = temp_workspace();
        let first = dir.path().join("first-bin");
        let second = dir.path().join("second-bin");
        fs::create_dir_all(&first).expect("first PATH directory");
        fs::create_dir_all(&second).expect("second PATH directory");
        let unusable = write_script(&first, "codex", "#!/bin/sh\nexit 1\n");
        fs::set_permissions(&unusable, fs::Permissions::from_mode(0o644))
            .expect("remove executable bit");
        let usable = write_script(&second, "codex", "#!/bin/sh\nexit 0\n");
        let path = std::env::join_paths([&first, &second]).expect("PATH value");

        let resolved = resolve_executables_from("codex", dir.path(), &path)
            .expect("find executable PATH candidates");

        assert_eq!(resolved, vec![usable]);
    }

    #[test]
    fn executable_launch_falls_back_to_later_path_candidate() {
        let (dir, _) = temp_workspace();
        let first = dir.path().join("first-bin");
        let second = dir.path().join("second-bin");
        fs::create_dir_all(&first).expect("first PATH directory");
        fs::create_dir_all(&second).expect("second PATH directory");
        let broken = write_script(&first, "codex", "#!/missing/test-interpreter\nexit 1\n");
        let usable = write_script(&second, "codex", "#!/bin/sh\nexit 0\n");
        let candidates = vec![broken, usable];

        let (mut child, stdin, stdout) =
            spawn_app_server_with_candidates(&candidates, &[], dir.path())
                .expect("later executable candidate should launch");
        drop(stdin);
        drop(stdout);

        assert!(child.wait().expect("wait for executable").success());
    }

    const SUCCESS_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"userAgent":"mock","codexHome":"/tmp","platformFamily":"unix","platformOs":"linux"}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1","items":[],"status":{"type":"idle"}},"approvalPolicy":"never","approvalsReviewer":"user","cwd":"/tmp","model":"m","modelProvider":"p","sandbox":{"type":"readOnly"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1","items":[],"status":"inProgress"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/started","params":{"threadId":"thr-1","turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"delta":"done"}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","items":[],"status":"completed"}}}'
      ;;
  esac
done
"#;

    #[test]
    fn real_protocol_success_round_trip() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(dir.path(), "mock-codex.sh", SUCCESS_SCRIPT);
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        assert_eq!(client.thread_id(), None);
        let outcome = client
            .run_turn("do the work", Duration::from_secs(5))
            .expect("turn completes");
        assert_eq!(outcome.thread_id, "thr-1");
        assert_eq!(outcome.turn_id, "turn-1");
        assert_eq!(outcome.status, "completed");
        assert_eq!(outcome.declined_requests, 0);
        assert_eq!(client.thread_id(), Some("thr-1"));
        client.shutdown().expect("shutdown");
    }

    #[test]
    fn consecutive_turns_reuse_the_live_thread_and_send_only_continuation_guidance() {
        let (dir, workspace) = temp_workspace();
        let requests = dir.path().join("turn-requests.jsonl");
        let script = write_script(
            dir.path(),
            "continuation.sh",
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
                requests.display()
            ),
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");

        let first = client
            .run_turn("full task prompt", Duration::from_secs(5))
            .expect("first turn");
        let second = client
            .run_turn("continue guidance", Duration::from_secs(5))
            .expect("continuation turn");

        assert_eq!(first.thread_id, "thr-1");
        assert_eq!(second.thread_id, "thr-1");
        assert_eq!(first.turn_id, "turn-1");
        assert_eq!(second.turn_id, "turn-2");
        client.shutdown().expect("shutdown");
        let requests = fs::read_to_string(requests).expect("read turn requests");
        assert_eq!(requests.matches("full task prompt").count(), 1);
        assert_eq!(requests.matches("continue guidance").count(), 1);
        assert!(
            !requests
                .lines()
                .nth(1)
                .unwrap_or_default()
                .contains("full task prompt")
        );
    }

    #[test]
    fn absolute_thread_cap_is_shared_across_consecutive_turns() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "thread-cap.sh",
            r#"#!/bin/sh
turn=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      turn=$((turn + 1))
      id=$((turn + 2))
      printf '{"jsonrpc":"2.0","id":%s,"result":{"turn":{"id":"turn-%s"}}}\n' "$id" "$turn"
      if [ "$turn" -eq 1 ]; then
        i=0
        while [ "$i" -lt 24 ]; do
          sleep 0.05
          printf '%s\n' '{"jsonrpc":"2.0","method":"unknown/heartbeat","params":{}}'
          i=$((i + 1))
        done
        printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      else
        while :; do
          sleep 0.05
          printf '%s\n' '{"jsonrpc":"2.0","method":"unknown/heartbeat","params":{}}'
        done
      fi
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut options = options(&script, &workspace);
        // Keep the first turn active past one second, then distinguish a shared
        // deadline from one reset after that turn.
        options.max_turn_duration = Some(Duration::from_secs(2));
        let mut client = AppServerClient::start(&options, &supervisor).expect("start session");
        let started = Instant::now();

        client
            .run_turn("first", Duration::from_secs(1))
            .expect("first turn completes");
        let error = client
            .run_turn("second", Duration::from_secs(1))
            .expect_err("thread deadline must remain absolute");

        assert!(matches!(error, AppServerError::Timeout { .. }), "{error:?}");
        assert!(started.elapsed() < Duration::from_millis(2_800));
        client.shutdown().expect("shutdown after timeout");
    }

    #[test]
    fn notification_flood_is_bounded_during_rpc_response_wait() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "notification-flood.sh",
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
      i=0
      while [ "$i" -lt 256 ]; do
        printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"delta":"x"}}'
        i=$((i + 1))
        sleep 0.005
      done
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut options = options(&script, &workspace);
        options.read_timeout = Duration::from_secs(5);
        let mut client = AppServerClient::start(&options, &supervisor).expect("start session");
        let error = client
            .run_turn("work", Duration::from_secs(5))
            .expect_err("notification flood must hit a bounded queue");
        assert!(
            matches!(error, AppServerError::ProtocolError { ref source } if source.contains("server notification queue limit exceeded")),
            "unexpected error: {error:?}"
        );
    }

    #[test]
    fn stdout_reader_backpressure_preserves_turn_completion_after_notification_burst() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "stdout-reader-flood.sh",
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
      while [ "$i" -lt 256 ]; do
        printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"delta":"x"}}'
        i=$((i + 1))
      done
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut options = options(&script, &workspace);
        options.read_timeout = Duration::from_secs(5);
        let mut client = AppServerClient::start(&options, &supervisor).expect("start session");
        let outcome = client
            .run_turn("work", Duration::from_secs(5))
            .expect("stdout reader backpressure must preserve the turn");
        assert_eq!(outcome.status, "completed");
        assert_eq!(outcome.turn_id, "turn-1");
    }

    #[test]
    fn reader_backpressure_resumes_when_the_receiver_drains() {
        let (tx, rx) = mpsc::sync_channel(1);
        assert!(
            tx.try_send(ReaderMessage::Line("first".to_string()))
                .is_ok()
        );
        let queued_bytes = Arc::new(AtomicUsize::new("first".len()));
        queued_bytes.fetch_add("second".len(), Ordering::AcqRel);
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let worker_queued_bytes = Arc::clone(&queued_bytes);
        let (started_tx, started_rx) = mpsc::channel();
        let (backpressure_tx, backpressure_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            started_tx.send(()).expect("signal sender start");
            let sent = send_reader_message_with_backpressure_hook(
                &tx,
                ReaderMessage::Line("second".to_string()),
                &worker_cancelled,
                &worker_queued_bytes,
                || backpressure_tx.send(()).expect("signal full queue"),
            );
            done_tx.send(sent).expect("report sender result");
        });

        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("sender starts");
        backpressure_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("sender observes full queue");
        assert!(done_rx.recv_timeout(Duration::from_millis(20)).is_err());
        let first = rx.recv_timeout(Duration::from_secs(1)).expect("first line");
        assert!(matches!(&first, ReaderMessage::Line(line) if line == "first"));
        if let ReaderMessage::Line(line) = first {
            release_reader_bytes(&queued_bytes, line.len());
        }
        assert!(
            done_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("sender resumes after drain")
        );
        worker.join().expect("sender thread joins");
        let second = rx
            .recv_timeout(Duration::from_secs(1))
            .expect("second line");
        assert!(matches!(&second, ReaderMessage::Line(line) if line == "second"));
        if let ReaderMessage::Line(line) = second {
            release_reader_bytes(&queued_bytes, line.len());
        }
        assert_eq!(queued_bytes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn reader_backpressure_stops_promptly_when_cancelled() {
        let (tx, rx) = mpsc::sync_channel(1);
        assert!(
            tx.try_send(ReaderMessage::Line("first".to_string()))
                .is_ok()
        );
        let queued_bytes = Arc::new(AtomicUsize::new("first".len()));
        queued_bytes.fetch_add("second".len(), Ordering::AcqRel);
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let worker_queued_bytes = Arc::clone(&queued_bytes);
        let (started_tx, started_rx) = mpsc::channel();
        let (backpressure_tx, backpressure_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            started_tx.send(()).expect("signal sender start");
            let sent = send_reader_message_with_backpressure_hook(
                &tx,
                ReaderMessage::Line("second".to_string()),
                &worker_cancelled,
                &worker_queued_bytes,
                || backpressure_tx.send(()).expect("signal full queue"),
            );
            done_tx.send(sent).expect("report sender result");
        });

        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("sender starts");
        backpressure_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("sender observes full queue");
        assert!(done_rx.recv_timeout(Duration::from_millis(20)).is_err());
        cancelled.store(true, Ordering::SeqCst);
        assert!(
            !done_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("cancelled sender returns")
        );
        worker.join().expect("sender thread joins");
        let first = rx.try_recv().expect("first line remains queued");
        assert!(matches!(&first, ReaderMessage::Line(line) if line == "first"));
        assert!(rx.try_recv().is_err());
        assert_eq!(queued_bytes.load(Ordering::Acquire), "first".len());
    }

    #[test]
    fn reader_byte_budget_backpressures_a_max_sized_frame() {
        let (tx, rx) = mpsc::sync_channel(READER_QUEUE_CAPACITY);
        assert!(tx.try_send(ReaderMessage::Line("x".to_string())).is_ok());
        let queued_bytes = Arc::new(AtomicUsize::new(1));
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let worker_queued_bytes = Arc::clone(&queued_bytes);
        let (backpressure_tx, backpressure_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            let reserved = reserve_reader_bytes(
                MAX_APP_SERVER_LINE_BYTES,
                &worker_queued_bytes,
                &worker_cancelled,
                || backpressure_tx.send(()).expect("signal byte budget full"),
            );
            let sent = reserved
                && send_reader_message_with_backpressure_hook(
                    &tx,
                    ReaderMessage::Line("x".repeat(MAX_APP_SERVER_LINE_BYTES)),
                    &worker_cancelled,
                    &worker_queued_bytes,
                    || {},
                );
            done_tx.send(sent).expect("report sender result");
        });

        backpressure_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("max-sized frame waits for byte budget");
        assert!(done_rx.recv_timeout(Duration::from_millis(20)).is_err());
        let first = rx.recv_timeout(Duration::from_secs(1)).expect("first line");
        assert!(matches!(&first, ReaderMessage::Line(line) if line == "x"));
        if let ReaderMessage::Line(line) = first {
            release_reader_bytes(&queued_bytes, line.len());
        }
        assert!(
            done_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("max-sized frame resumes after drain")
        );
        worker.join().expect("sender thread joins");
        let large = rx.recv_timeout(Duration::from_secs(1)).expect("large line");
        assert!(matches!(
            &large,
            ReaderMessage::Line(line) if line.len() == MAX_APP_SERVER_LINE_BYTES
        ));
        if let ReaderMessage::Line(line) = large {
            release_reader_bytes(&queued_bytes, line.len());
        }
        assert_eq!(queued_bytes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn draining_reader_queue_releases_all_line_bytes_after_shutdown() {
        let (tx, rx) = mpsc::sync_channel(READER_QUEUE_CAPACITY);
        let first = "first".to_string();
        let second = "second".to_string();
        let queued_bytes = AtomicUsize::new(first.len() + second.len());
        assert!(tx.try_send(ReaderMessage::Line(first)).is_ok());
        assert!(tx.try_send(ReaderMessage::Line(second)).is_ok());

        drain_reader_queue(&rx, &queued_bytes);

        assert_eq!(queued_bytes.load(Ordering::Acquire), 0);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn rpc_response_timeout_is_not_extended_by_unrelated_notifications() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "rpc-notifications.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      i=0
      while [ "$i" -lt 30 ]; do
        sleep 0.1
        printf '%s\n' '{"jsonrpc":"2.0","method":"unknown/heartbeat","params":{}}'
        i=$((i + 1))
      done
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut options = options(&script, &workspace);
        options.read_timeout = Duration::from_millis(100);
        let mut client = AppServerClient::start(&options, &supervisor).expect("start session");
        let started = Instant::now();

        let error = client
            .run_turn("work", Duration::from_millis(100))
            .expect_err("unrelated notifications must not keep an RPC alive");

        assert!(matches!(error, AppServerError::Timeout { .. }), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn app_server_output_resets_turn_idle_timeout() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "turn-notifications.sh",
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
        sleep 0.25
        printf '%s\n' '{"jsonrpc":"2.0","method":"unknown/heartbeat","params":{}}'
        i=$((i + 1))
      done
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut options = options(&script, &workspace);
        options.read_timeout = Duration::from_millis(100);
        let mut client = AppServerClient::start(&options, &supervisor).expect("start session");
        let started = Instant::now();

        let outcome = client
            .run_turn("work", Duration::from_secs(1))
            .expect("any app-server output must reset turn idle timeout");

        assert_eq!(outcome.status, "completed");
        assert!(started.elapsed() >= Duration::from_millis(1100));
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn blocked_prompt_write_observes_turn_timeout_and_cancellation() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "blocked-stdin.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      sleep 1
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        let started = Instant::now();

        let error = client
            .run_turn(&"x".repeat(256 * 1024), Duration::from_millis(100))
            .expect_err("blocked prompt write must be interrupted");

        assert!(matches!(error, AppServerError::Timeout { .. }), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn cancellation_before_turn_start_terminates_child_and_joins_reader() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "pre-cancelled-turn.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut client = AppServerClient::start_with_cancel(
            &options(&script, &workspace),
            &supervisor,
            Arc::clone(&cancelled),
        )
        .expect("start session");
        cancelled.store(true, Ordering::SeqCst);

        let error = client
            .run_turn("work", Duration::from_secs(1))
            .expect_err("pre-start cancellation must stop the session");

        assert_eq!(error, AppServerError::Cancelled);
        assert!(client.child.is_none(), "child process must be terminated");
        assert!(client.reader.is_none(), "stdout reader must be joined");
        client.cancel().expect("repeated cancellation is safe");
        assert!(client.child.is_none());
        assert!(client.reader.is_none());
    }

    #[test]
    fn blocked_prompt_write_observes_cancellation() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "cancelled-stdin.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      sleep 1
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let cancel = Arc::new(AtomicBool::new(false));
        let mut client = AppServerClient::start_with_cancel(
            &options(&script, &workspace),
            &supervisor,
            Arc::clone(&cancel),
        )
        .expect("start session");
        let cancel_after = Arc::clone(&cancel);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            cancel_after.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();

        let error = client
            .run_turn(&"x".repeat(256 * 1024), Duration::from_secs(3))
            .expect_err("blocked prompt write must observe cancellation");

        assert_eq!(error, AppServerError::Cancelled);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn oversized_outbound_request_is_rejected_with_a_bounded_buffer() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "large-request.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");

        let error = client
            .run_turn(
                &"x".repeat(MAX_APP_SERVER_LINE_BYTES + 1),
                Duration::from_secs(2),
            )
            .expect_err("outbound message must stay within the protocol frame bound");

        assert!(
            matches!(error, AppServerError::ProtocolError { ref source } if source.contains("exceeds")),
            "{error:?}"
        );
    }

    #[test]
    fn turn_timeout_resets_when_server_emits_progress() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "active-turn.sh",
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
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        let outcome = client
            .run_turn("work", Duration::from_secs(1))
            .expect("active turn must not time out");
        assert_eq!(outcome.status, "completed");
        client.shutdown().expect("shutdown");
    }

    #[test]
    fn continuous_valid_progress_does_not_exceed_absolute_turn_limit() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "hard-turn-limit.sh",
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
      while [ "$i" -lt 50 ]; do
        sleep 0.1
        printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"thr-1","turnId":"turn-1","delta":"step"}}'
        i=$((i + 1))
      done
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut options = options(&script, &workspace);
        options.max_turn_duration = Some(Duration::from_millis(500));
        let mut client = AppServerClient::start(&options, &supervisor).expect("start session");
        let started = Instant::now();

        let error = client
            .run_turn("work", Duration::from_secs(1))
            .expect_err("valid progress must not exceed the absolute turn limit");

        assert!(matches!(error, AppServerError::Timeout { .. }), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn shutdown_waits_for_orderly_exit_after_stdin_closes() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "slow-exit.sh",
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
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
sleep 1
exit 0
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        client
            .run_turn("work", Duration::from_secs(5))
            .expect("turn completes");
        let started = Instant::now();
        client.shutdown().expect("orderly shutdown");
        assert!(
            started.elapsed() >= Duration::from_millis(800),
            "shutdown returned before the child exited"
        );
    }

    #[test]
    fn shutdown_does_not_wait_for_escaped_stdout_descendant() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "escaped-stdout.sh",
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
      setsid sleep 3 >/dev/stdout 2>&1 &
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        client
            .run_turn("work", Duration::from_secs(5))
            .expect("turn completes");
        let started = Instant::now();
        client.shutdown().expect("shutdown");
        assert!(
            started.elapsed() < Duration::from_millis(1500),
            "shutdown blocked on a descendant holding stdout: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn server_request_is_declined_not_approved() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "approval-codex.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"userAgent":"mock","codexHome":"/tmp","platformFamily":"unix","platformOs":"linux"}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1","items":[],"status":{"type":"idle"}},"approvalPolicy":"never","approvalsReviewer":"user","cwd":"/tmp","model":"m","modelProvider":"p","sandbox":{"type":"readOnly"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1","items":[],"status":"inProgress"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","id":99,"method":"item/commandExecution/requestApproval","params":{"threadId":"thr-1","turnId":"turn-1","itemId":"i1"}}'
      IFS= read -r approval
      case "$approval" in
        *'"decision":"decline"'*)
          printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","items":[],"status":"completed"}}}'
          ;;
        *)
          printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","items":[],"status":"failed","error":{"message":"bad approval"}}}}'
          ;;
      esac
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        let outcome = client
            .run_turn("needs approval", Duration::from_secs(5))
            .expect("turn completes after decline");
        assert_eq!(outcome.declined_requests, 1);
        client.shutdown().expect("shutdown");
    }

    #[test]
    fn server_request_reply_respects_parent_turn_deadline() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(dir.path(), "mock-codex.sh", SUCCESS_SCRIPT);
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        let expired = Instant::now() - Duration::from_millis(1);

        let error = client
            .handle_server_request(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "item/tool/requestUserInput",
                    "params": {}
                }),
                Some(expired),
            )
            .expect_err("expired parent deadline must stop a server reply");

        assert!(
            matches!(error, AppServerError::Timeout { ref context, .. } if context == "server request response write"),
            "{error}"
        );
    }

    #[test]
    fn failed_turn_and_timeout_are_typed() {
        let (dir, workspace) = temp_workspace();
        let failed = write_script(
            dir.path(),
            "failed-codex.sh",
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
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"failed","error":{"message":"model failed"}}}}'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&failed, &workspace), &supervisor)
            .expect("start session");
        let error = client
            .run_turn("fails", Duration::from_secs(5))
            .expect_err("turn must fail");
        assert!(matches!(error, AppServerError::TurnFailed { .. }));
        assert!(error.to_string().contains("model failed"));

        let slow = write_script(
            dir.path(),
            "slow-codex.sh",
            r#"#!/bin/sh
trap '' TERM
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
        let mut slow_options = options(&slow, &workspace);
        slow_options.turn_timeout = Duration::from_millis(150);
        let mut client = AppServerClient::start(&slow_options, &supervisor).expect("start slow");
        let error = client
            .run_turn("hangs", Duration::from_millis(150))
            .expect_err("turn must time out");
        assert!(matches!(error, AppServerError::Timeout { .. }), "{error:?}");
    }

    #[test]
    fn invalid_workspace_and_missing_executable_are_typed() {
        let (dir, workspace) = temp_workspace();
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let missing = dir.path().join("does-not-exist");
        let mut opts = options(&missing, &workspace);
        opts.executable = missing.display().to_string();
        opts.args.clear();
        let error = AppServerClient::start(&opts, &supervisor).expect_err("missing executable");
        assert!(matches!(error, AppServerError::StartError { .. }));
        opts.executable = "/bin/sh".to_string();
        opts.workspace = dir.path().join("missing-workspace");
        let error = AppServerClient::start(&opts, &supervisor).expect_err("missing workspace");
        assert!(matches!(error, AppServerError::InvalidWorkspace { .. }));
    }
    #[test]
    fn oversized_server_line_is_rejected_without_unbounded_buffering() {
        let (dir, workspace) = temp_workspace();
        let script = write_script(
            dir.path(),
            "long-line.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      head -c 5000000 /dev/zero | tr '\0' 'a'
      printf '\n'
      ;;
  esac
done
"#,
        );
        let supervisor = ProcessSupervisor::new().expect("supervisor");
        let mut client = AppServerClient::start(&options(&script, &workspace), &supervisor)
            .expect("start session");
        let error = client
            .run_turn("oversized", Duration::from_secs(5))
            .expect_err("oversized line must fail");
        assert!(
            matches!(error, AppServerError::LineTooLong { .. }),
            "{error:?}"
        );
    }
}
