//! Codex app-server runner and protocol for Rejentt Orchestrator.
//!
//! Starts and manages the Codex app-server as a supervised child process,
//! speaks the pinned protocol over stdio, enforces deadlines and cancellation,
//! sanitizes the environment so no tracker secrets reach the child, and
//! records telemetry events. Includes supervised I/O threads, process-group
//! cleanup, and mock transcript tests for differential comparison.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Pinned Codex protocol version.
pub const CODEX_PROTOCOL_VERSION: &str = "1.0.0";

/// Timeout applied to standalone outbound message writes.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum accepted inbound protocol line length (bounded buffering).
const MAX_INBOUND_LINE_BYTES: usize = 1_048_576;

/// Capacity of the supervised stdout event queue.
const READER_QUEUE_CAPACITY: usize = 64;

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
    /// Inbound messages received during the turn.
    pub messages: Vec<InboundMessage>,
}

enum WriterRequest {
    Line {
        line: String,
        done: mpsc::Sender<Result<(), String>>,
    },
}

enum ReaderEvent {
    Line(String),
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
    telemetry: Vec<TelemetryEvent>,
    cancelled: bool,
    workspace: PathBuf,
    active_turn: Option<(ThreadId, TurnId)>,
}

impl CodexRunner {
    /// Supported list of tools allowed by the orchestrator policy.
    const SUPPORTED_TOOLS: [&str; 4] = ["read", "write", "edit", "grep"];

    /// Creates a new runner and starts the Codex app-server child process.
    ///
    /// `executable` is resolved through `PATH` when it is not a path.
    /// `args` are passed as separate arguments (for example `app-server`).
    /// The child runs in the validated `workspace` directory. Its environment
    /// is replaced with an explicit non-secret allowlist so tracker
    /// credentials cannot reach it. `stderr` is discarded to prevent pipe
    /// backpressure from blocking the child.
    pub fn start(
        executable: &str,
        args: &[&str],
        workspace: &Path,
        startup_timeout: Duration,
    ) -> Result<Self, CodexError> {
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

        let mut command = Command::new(executable);
        command
            .args(args)
            .current_dir(&workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        crate::process::start_process_group(&mut command);
        crate::process::apply_sanitized_env(&mut command);

        let mut child = command.spawn().map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                CodexError::ExecutableNotFound {
                    path: executable.to_string(),
                }
            } else {
                CodexError::StartError {
                    source: e.to_string(),
                }
            }
        })?;

        let stdin = match child.stdin.take() {
            Some(stdin) => stdin,
            None => {
                terminate_child_process(&mut child);
                return Err(CodexError::StartError {
                    source: "could not open stdin".to_string(),
                });
            }
        };
        let stdout = match child.stdout.take() {
            Some(stdout) => stdout,
            None => {
                terminate_child_process(&mut child);
                return Err(CodexError::StartError {
                    source: "could not open stdout".to_string(),
                });
            }
        };

        let (writer_tx, writer_rx) = mpsc::sync_channel::<WriterRequest>(1);
        let writer_thread = thread::spawn(move || writer_loop(stdin, writer_rx));
        let (reader_tx, reader_rx) = mpsc::sync_channel::<ReaderEvent>(READER_QUEUE_CAPACITY);
        let reader_thread = thread::spawn(move || reader_loop(stdout, reader_tx));

        let mut runner = Self {
            child: Some(child),
            writer_tx: Some(writer_tx),
            reader_rx: Some(reader_rx),
            reader_thread: Some(reader_thread),
            writer_thread: Some(writer_thread),
            telemetry: vec![TelemetryEvent::Started],
            cancelled: false,
            workspace,
            active_turn: None,
        };

        if let Err(error) = runner.wait_for_message(startup_timeout) {
            runner.terminate_child();
            return Err(error);
        }

        Ok(runner)
    }

    /// Returns whether the runner has been cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
    }

    /// Requests cancellation and stops/reaps the supervised child process.
    ///
    /// The runner is left in a cancelled state; subsequent operations return
    /// `CodexError::Cancelled`. Repeated calls are safe.
    pub fn cancel(&mut self) {
        if self.cancelled {
            return;
        }
        if let Some((thread_id, turn_id)) = self.active_turn {
            let _ = self.send_until(
                OutboundMessage::CancelTurn { thread_id, turn_id },
                deadline_from(Duration::from_millis(100)),
                "cancel",
            );
        }
        self.cancelled = true;
        self.active_turn = None;
        self.terminate_child();
    }

    /// Returns telemetry events recorded so far.
    pub fn telemetry(&self) -> &[TelemetryEvent] {
        &self.telemetry
    }

    /// Sends an outbound message to the Codex server within a bounded timeout.
    pub fn send(&mut self, msg: OutboundMessage) -> Result<(), CodexError> {
        self.send_until(msg, deadline_from(DEFAULT_SEND_TIMEOUT), "send")
    }

    /// Sends an outbound message before `deadline`; terminates the child on expiry.
    fn send_until(
        &mut self,
        msg: OutboundMessage,
        deadline: Instant,
        operation: &str,
    ) -> Result<(), CodexError> {
        if self.cancelled {
            return Err(CodexError::Cancelled);
        }
        let line = serde_json::to_string(&msg).map_err(|e| CodexError::MessageError {
            source: e.to_string(),
        })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.terminate_child();
            return Err(CodexError::Timeout {
                operation: operation.to_string(),
            });
        }
        let writer_tx = self
            .writer_tx
            .as_ref()
            .ok_or_else(|| CodexError::StartError {
                source: "stdin not available".to_string(),
            })?
            .clone();
        let (done_tx, done_rx) = mpsc::channel();
        writer_tx
            .send(WriterRequest::Line {
                line,
                done: done_tx,
            })
            .map_err(|_| CodexError::MessageError {
                source: "stdin writer unavailable".to_string(),
            })?;
        drop(writer_tx);
        match done_rx.recv_timeout(remaining) {
            Ok(Ok(())) => {
                self.telemetry.push(TelemetryEvent::MessageSent);
                Ok(())
            }
            Ok(Err(source)) => Err(CodexError::MessageError { source }),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.terminate_child();
                Err(CodexError::Timeout {
                    operation: operation.to_string(),
                })
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(CodexError::MessageError {
                source: "stdin writer disconnected".to_string(),
            }),
        }
    }

    /// Receives one inbound message from the Codex server within `timeout`.
    pub fn receive(&mut self, timeout: Duration) -> Result<InboundMessage, CodexError> {
        self.receive_until(deadline_from(timeout), "receive")
    }

    /// Receives one inbound message before `deadline`.
    fn receive_until(
        &mut self,
        deadline: Instant,
        operation: &str,
    ) -> Result<InboundMessage, CodexError> {
        if self.cancelled {
            return Err(CodexError::Cancelled);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(CodexError::Timeout {
                operation: operation.to_string(),
            });
        }
        let event = {
            let receiver = self
                .reader_rx
                .as_ref()
                .ok_or_else(|| CodexError::StartError {
                    source: "stdout not available".to_string(),
                })?;
            receiver.recv_timeout(remaining)
        };
        match event {
            Ok(ReaderEvent::Line(line)) => {
                self.telemetry.push(TelemetryEvent::MessageReceived);
                self.parse_inbound(&line)
            }
            Ok(ReaderEvent::Eof) => {
                let code = self.poll_status().and_then(|status| status.code());
                Err(CodexError::ProcessExited { code })
            }
            Ok(ReaderEvent::IoError(source)) => Err(CodexError::MessageError { source }),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(status) = self.poll_status() {
                    Err(CodexError::ProcessExited {
                        code: status.code(),
                    })
                } else {
                    Err(CodexError::Timeout {
                        operation: operation.to_string(),
                    })
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let code = self.poll_status().and_then(|status| status.code());
                Err(CodexError::ProcessExited { code })
            }
        }
    }

    fn poll_status(&mut self) -> Option<std::process::ExitStatus> {
        self.child
            .as_mut()
            .and_then(|child| child.try_wait().ok().flatten())
    }

    /// Waits for the initial `Ready` message within `timeout`.
    fn wait_for_message(&mut self, timeout: Duration) -> Result<(), CodexError> {
        let deadline = deadline_from(timeout);
        loop {
            match self.receive_until(deadline, "startup")? {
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

    fn workspace_string(&self) -> String {
        self.workspace.to_string_lossy().into_owned()
    }

    /// Initializes a thread on the server.
    pub fn initialize_thread(&mut self, thread_id: ThreadId) -> Result<(), CodexError> {
        self.send(OutboundMessage::Initialize {
            thread_id,
            workspace: self.workspace_string(),
        })
    }

    /// Starts a turn within a thread.
    pub fn start_turn(&mut self, thread_id: ThreadId, turn_id: TurnId) -> Result<(), CodexError> {
        self.send(OutboundMessage::StartTurn {
            thread_id,
            turn_id,
            workspace: self.workspace_string(),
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
            workspace: self.workspace_string(),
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
        self.telemetry.push(TelemetryEvent::UnsupportedToolBlocked);
        Err(CodexError::UnsupportedTool {
            tool: tool.to_string(),
        })
    }

    /// Runs a complete turn: initialize, start, input, wait for completion.
    ///
    /// The deadline covers outbound writes, approval responses, and inbound
    /// reads. Unrelated completion messages are retained but do not finish
    /// the turn. Server errors return a typed `MessageError`. Tool approval
    /// requests are answered according to the tool allowlist.
    pub fn run_turn(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: &str,
        timeout: Duration,
    ) -> Result<TurnResult, CodexError> {
        if self.cancelled {
            return Err(CodexError::Cancelled);
        }
        self.active_turn = Some((thread_id, turn_id));
        let result = self.run_turn_until(thread_id, turn_id, input, deadline_from(timeout));
        self.active_turn = None;
        if matches!(
            result,
            Err(CodexError::Timeout { .. } | CodexError::Cancelled)
        ) {
            self.terminate_child();
        }
        result
    }

    fn run_turn_until(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: &str,
        deadline: Instant,
    ) -> Result<TurnResult, CodexError> {
        let workspace = self.workspace_string();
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
        loop {
            match self.receive_until(deadline, "run_turn")? {
                InboundMessage::TurnCompleted {
                    thread_id: completed_thread,
                    turn_id: completed_turn,
                } => {
                    let matched = completed_thread == thread_id && completed_turn == turn_id;
                    messages.push(InboundMessage::TurnCompleted {
                        thread_id: completed_thread,
                        turn_id: completed_turn,
                    });
                    if matched {
                        return Ok(TurnResult {
                            thread_id,
                            turn_id,
                            messages,
                        });
                    }
                }
                InboundMessage::ApprovalRequested {
                    thread_id: request_thread,
                    turn_id: request_turn,
                    tool_call_id,
                    tool,
                } => {
                    let supported = Self::is_tool_supported(&tool);
                    let matches_current = request_thread == thread_id && request_turn == turn_id;
                    messages.push(InboundMessage::ApprovalRequested {
                        thread_id: request_thread,
                        turn_id: request_turn,
                        tool_call_id: tool_call_id.clone(),
                        tool: tool.clone(),
                    });
                    if matches_current {
                        self.telemetry.push(TelemetryEvent::ApprovalRequested);
                        if supported {
                            self.send_until(
                                OutboundMessage::ApproveTool {
                                    thread_id: request_thread,
                                    turn_id: request_turn,
                                    tool_call_id,
                                },
                                deadline,
                                "run_turn",
                            )?;
                        } else {
                            self.telemetry.push(TelemetryEvent::UnsupportedToolBlocked);
                            self.send_until(
                                OutboundMessage::RejectTool {
                                    thread_id: request_thread,
                                    turn_id: request_turn,
                                    tool_call_id,
                                },
                                deadline,
                                "run_turn",
                            )?;
                        }
                    }
                }
                InboundMessage::Error { message } => {
                    return Err(CodexError::MessageError {
                        source: format!("server error: {message}"),
                    });
                }
                other => messages.push(other),
            }
        }
    }

    fn terminate_child(&mut self) {
        self.writer_tx = None;
        if let Some(mut child) = self.child.take() {
            terminate_child_process(&mut child);
        }
        self.reader_rx = None;
        if let Some(handle) = self.reader_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.writer_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for CodexRunner {
    fn drop(&mut self) {
        self.terminate_child();
    }
}

fn deadline_from(timeout: Duration) -> Instant {
    Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(Instant::now)
}

fn terminate_child_process(child: &mut Child) {
    let pid = child.id();
    if !crate::process::kill_process_group(pid) {
        let _ = child.kill();
    }
    let _ = child.wait();
}

fn writer_loop(mut stdin: ChildStdin, rx: mpsc::Receiver<WriterRequest>) {
    while let Ok(WriterRequest::Line { line, done }) = rx.recv() {
        let result = writeln!(stdin, "{line}")
            .and_then(|_| stdin.flush())
            .map_err(|e| e.to_string());
        let failed = result.is_err();
        let _ = done.send(result);
        if failed {
            break;
        }
    }
}

fn reader_loop(stdout: ChildStdout, tx: mpsc::SyncSender<ReaderEvent>) {
    let mut reader = BufReader::new(stdout);
    loop {
        match read_bounded_line(&mut reader, MAX_INBOUND_LINE_BYTES) {
            Ok(None) => {
                let _ = tx.send(ReaderEvent::Eof);
                break;
            }
            Ok(Some(bytes)) => {
                let line = match String::from_utf8(bytes) {
                    Ok(line) => line,
                    Err(e) => {
                        let _ = tx.send(ReaderEvent::IoError(format!(
                            "invalid UTF-8 from child: {e}"
                        )));
                        break;
                    }
                };
                let trimmed = line.trim_end();
                if !trimmed.is_empty() && tx.send(ReaderEvent::Line(trimmed.to_string())).is_err() {
                    break;
                }
            }
            Err(e) => {
                let _ = tx.send(ReaderEvent::IoError(e.to_string()));
                break;
            }
        }
    }
}

fn read_bounded_line<R: BufRead>(reader: &mut R, limit: usize) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if line.is_empty() { None } else { Some(line) });
        }
        let newline = available.iter().position(|&byte| byte == b'\n');
        let chunk_len = newline.map_or(available.len(), |position| position + 1);
        if line.len() + chunk_len > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("inbound line exceeds {limit} bytes"),
            ));
        }
        line.extend_from_slice(&available[..chunk_len]);
        reader.consume(chunk_len);
        if newline.is_some() {
            return Ok(Some(line));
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

    fn idle_runner(cancelled: bool) -> CodexRunner {
        CodexRunner {
            child: None,
            writer_tx: None,
            reader_rx: None,
            reader_thread: None,
            writer_thread: None,
            telemetry: Vec::new(),
            cancelled,
            workspace: PathBuf::new(),
            active_turn: None,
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
        };
        assert_eq!(result.thread_id.value(), 1);
        assert_eq!(result.turn_id.value(), 2);
        assert_eq!(result.messages.len(), 1);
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
        let workspace = temp_workspace("start-cwd");
        let script = r#"pwd > cwd.txt
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 0.2
"#;
        let runner = CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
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
    fn start_reports_missing_executable() {
        let workspace = temp_workspace("missing-exec");
        let result = CodexRunner::start(
            "__orc_missing_codex_binary__",
            &[],
            &workspace,
            Duration::from_millis(200),
        );
        assert!(matches!(result, Err(CodexError::ExecutableNotFound { .. })));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn start_discards_large_stderr_without_blocking() {
        let workspace = temp_workspace("stderr");
        let script = r#"head -c 1048576 /dev/zero >&2
printf '{"type":"ready","version":"1.0.0"}\n'
sleep 0.2
"#;
        let result = CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2));
        assert!(result.is_ok(), "stderr output should not block startup");
        drop(result);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn startup_deadline_is_enforced_and_child_is_stopped() {
        let workspace = temp_workspace("startup-timeout");
        let start = Instant::now();
        let result = CodexRunner::start(
            "sh",
            &["-c", "sleep 5"],
            &workspace,
            Duration::from_millis(100),
        );
        assert!(matches!(result, Err(CodexError::Timeout { .. })));
        assert!(start.elapsed() < Duration::from_secs(2));
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn receive_deadline_is_enforced_for_partial_line() {
        let workspace = temp_workspace("receive-timeout");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n{"type":"turn_compl'
sleep 5
"#;
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
                .expect("starting server should succeed");
        let start = Instant::now();
        let result = runner.receive(Duration::from_millis(100));
        assert!(matches!(result, Err(CodexError::Timeout { .. })));
        assert!(start.elapsed() < Duration::from_secs(2));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_includes_workspace_and_matches_completion() {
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
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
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
    fn run_turn_rejects_unsupported_approval_and_completes() {
        let workspace = temp_workspace("approval-reject");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"approval_requested","thread_id":1,"turn_id":2,"tool_call_id":"call-1","tool":"rm"}\n'
IFS= read -r decision
printf '%s\n' "$decision" > decision.txt
case "$decision" in
  *'"RejectTool"'*) printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n';;
  *) printf '{"type":"error","message":"expected rejection"}\n';;
esac
sleep 0.2
"#;
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
                .expect("mock server should start");
        let result = runner
            .run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
            )
            .expect("turn should complete after rejection");
        assert!(matches!(
            result.messages.first(),
            Some(InboundMessage::ApprovalRequested { .. })
        ));
        let decision = fs::read_to_string(workspace.join("decision.txt")).unwrap();
        assert!(decision.contains("RejectTool"));
        assert!(!decision.contains("ApproveTool"));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_approves_supported_tool_and_completes() {
        let workspace = temp_workspace("approval-approve");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"approval_requested","thread_id":1,"turn_id":2,"tool_call_id":"call-2","tool":"read"}\n'
IFS= read -r decision
printf '%s\n' "$decision" > decision.txt
case "$decision" in
  *'"ApproveTool"'*) printf '{"type":"turn_completed","thread_id":1,"turn_id":2}\n';;
  *) printf '{"type":"error","message":"expected approval"}\n';;
esac
sleep 0.2
"#;
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
                .expect("mock server should start");
        runner
            .run_turn(
                ThreadId::new(1),
                TurnId::new(2),
                "hello",
                Duration::from_secs(2),
            )
            .expect("turn should complete after approval");
        let decision = fs::read_to_string(workspace.join("decision.txt")).unwrap();
        assert!(decision.contains("ApproveTool"));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_surfaces_server_error_without_waiting_for_completion() {
        let workspace = temp_workspace("server-error");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
IFS= read -r line1
IFS= read -r line2
IFS= read -r line3
printf '{"type":"error","message":"boom"}\n'
sleep 5
"#;
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
                .expect("mock server should start");
        let start = Instant::now();
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            "hello",
            Duration::from_secs(2),
        );
        assert!(matches!(result, Err(CodexError::MessageError { .. })));
        assert!(start.elapsed() < Duration::from_secs(1));
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn run_turn_deadline_bounds_blocking_stdin_write() {
        let workspace = temp_workspace("stdin-timeout");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
                .expect("mock server should start");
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
        drop(runner);
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn drop_terminates_process_group_descendants() {
        let workspace = temp_workspace("process-group");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
(sleep 0.4; echo leaked > leaked.txt) &
sleep 5
"#;
        let runner = CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
            .expect("mock server should start");
        drop(runner);
        std::thread::sleep(Duration::from_millis(700));
        assert!(
            !workspace.join("leaked.txt").exists(),
            "descendant survived runner cleanup"
        );
        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn cancel_stops_child_and_prevents_further_operations() {
        let workspace = temp_workspace("cancel");
        let script = r#"printf '{"type":"ready","version":"1.0.0"}\n'
sleep 5
"#;
        let mut runner =
            CodexRunner::start("sh", &["-c", script], &workspace, Duration::from_secs(2))
                .expect("mock server should start");
        let start = Instant::now();
        runner.cancel();
        assert!(runner.is_cancelled());
        assert!(start.elapsed() < Duration::from_secs(2));
        let result = runner.run_turn(
            ThreadId::new(1),
            TurnId::new(2),
            "hello",
            Duration::from_secs(1),
        );
        assert!(matches!(result, Err(CodexError::Cancelled)));
        let _ = fs::remove_dir_all(&workspace);
    }
}
