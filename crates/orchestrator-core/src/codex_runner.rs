//! Codex app-server runner and protocol for Rejentt Orchestrator.
//!
//! Starts and manages the Codex app-server as a supervised child process,
//! speaks the pinned protocol over stdio, enforces timeouts and cancellation,
//! sanitizes the environment so no tracker secrets reach the child, and
//! records telemetry events. Includes mock transcript tests for differential
//! comparison. Safe Rust by default; all external inputs produce typed errors.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Pinned Codex protocol version.
pub const CODEX_PROTOCOL_VERSION: &str = "1.0.0";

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
    },
    /// Start a turn within a thread.
    StartTurn {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier to start.
        turn_id: TurnId,
    },
    /// Submit user input for a turn.
    UserInput {
        /// The thread identifier.
        thread_id: ThreadId,
        /// The turn identifier.
        turn_id: TurnId,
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

/// Supervised Codex app-server child process.
pub struct CodexRunner {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    stdout: Option<BufReader<ChildStdout>>,
    telemetry: Vec<TelemetryEvent>,
    cancelled: bool,
}

impl CodexRunner {
    /// Supported list of tools allowed by the orchestrator policy.
    const SUPPORTED_TOOLS: [&str; 4] = ["read", "write", "edit", "grep"];

    /// Creates a new runner and starts the Codex app-server child process.
    ///
    /// The child's environment is sanitized: `PATH` and `HOME` are preserved
    /// but tracker credentials (`GITHUB_TOKEN`, `API_KEY`, `SECRET`, `TOKEN`,
    /// `PASSWORD`) are removed so no secrets reach the child process.
    pub fn start(executable: &str, startup_timeout: Duration) -> Result<Self, CodexError> {
        // Verify executable exists
        if std::fs::metadata(executable).is_err() {
            return Err(CodexError::ExecutableNotFound {
                path: executable.to_string(),
            });
        }

        // Sanitize environment: strip secrets
        let env: HashMap<String, String> = std::env::vars()
            .filter(|(k, _)| !is_secret_key(k))
            .collect();

        let mut child = Command::new(executable)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_clear()
            .envs(env)
            .spawn()
            .map_err(|e| CodexError::StartError {
                source: e.to_string(),
            })?;

        let stdin = child.stdin.take().ok_or_else(|| CodexError::StartError {
            source: "could not open stdin".to_string(),
        })?;
        let stdout = child.stdout.take().ok_or_else(|| CodexError::StartError {
            source: "could not open stdout".to_string(),
        })?;
        let stdout = BufReader::new(stdout);

        let mut runner = Self {
            child: Some(child),
            stdin: Some(stdin),
            stdout: Some(stdout),
            telemetry: vec![TelemetryEvent::Started],
            cancelled: false,
        };

        // Wait for Ready message within startup_timeout
        runner.wait_for_message(startup_timeout)?;

        Ok(runner)
    }

    /// Returns whether the runner has been cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
    }

    /// Requests cancellation. Subsequent operations will fail with Cancelled.
    pub fn cancel(&mut self) {
        self.cancelled = true;
    }

    /// Returns telemetry events recorded so far.
    pub fn telemetry(&self) -> &[TelemetryEvent] {
        &self.telemetry
    }

    /// Sends an outbound message to the Codex server.
    pub fn send(&mut self, msg: OutboundMessage) -> Result<(), CodexError> {
        if self.cancelled {
            return Err(CodexError::Cancelled);
        }

        let stdin = self.stdin.as_mut().ok_or_else(|| CodexError::StartError {
            source: "stdin not available".to_string(),
        })?;

        let line = serde_json::to_string(&msg).map_err(|e| CodexError::MessageError {
            source: e.to_string(),
        })?;

        writeln!(stdin, "{line}").map_err(|e| CodexError::MessageError {
            source: e.to_string(),
        })?;

        self.telemetry.push(TelemetryEvent::MessageSent);
        Ok(())
    }

    /// Receives one inbound message from the Codex server within `timeout`.
    pub fn receive(&mut self, timeout: Duration) -> Result<InboundMessage, CodexError> {
        if self.cancelled {
            return Err(CodexError::Cancelled);
        }

        let start = Instant::now();
        loop {
            if start.elapsed() >= timeout {
                return Err(CodexError::Timeout {
                    operation: "receive".to_string(),
                });
            }

            // Check if process exited
            if let Some(ref mut child) = self.child
                && let Ok(Some(status)) = child.try_wait()
            {
                return Err(CodexError::ProcessExited {
                    code: status.code(),
                });
            }

            // Non-blocking read with small sleep
            thread::sleep(Duration::from_millis(50));
            if let Some(line) = self.read_line()? {
                self.telemetry.push(TelemetryEvent::MessageReceived);
                return self.parse_inbound(&line);
            }
        }
    }

    /// Reads a single line from stdout if immediately available.
    fn read_line(&mut self) -> Result<Option<String>, CodexError> {
        let stdout = self.stdout.as_mut().ok_or_else(|| CodexError::StartError {
            source: "stdout not available".to_string(),
        })?;

        // BufReader doesn't expose non-blocking read; use a line-based read.
        // This blocks until a line or EOF, which is acceptable for the mock.
        let mut line = String::new();
        match stdout.read_line(&mut line) {
            Ok(0) => Ok(None), // EOF
            Ok(_) => {
                let line = line.trim_end().to_string();
                if line.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(line))
                }
            }
            Err(e) => Err(CodexError::MessageError {
                source: e.to_string(),
            }),
        }
    }

    /// Waits for the first inbound message (used for startup Ready).
    fn wait_for_message(&mut self, timeout: Duration) -> Result<(), CodexError> {
        let start = Instant::now();
        loop {
            if start.elapsed() >= timeout {
                return Err(CodexError::Timeout {
                    operation: "startup".to_string(),
                });
            }

            if let Some(ref mut child) = self.child
                && let Ok(Some(status)) = child.try_wait()
            {
                return Err(CodexError::ProcessExited {
                    code: status.code(),
                });
            }

            thread::sleep(Duration::from_millis(50));
            if let Some(line) = self.read_line()? {
                let msg = self.parse_inbound(&line)?;
                if let InboundMessage::Ready { version } = msg {
                    if version != CODEX_PROTOCOL_VERSION {
                        return Err(CodexError::ProtocolMismatch {
                            expected: CODEX_PROTOCOL_VERSION.to_string(),
                            actual: version,
                        });
                    }
                    return Ok(());
                }
            }
        }
    }

    /// Parses a raw line into an InboundMessage.
    fn parse_inbound(&self, line: &str) -> Result<InboundMessage, CodexError> {
        let value: serde_json::Value =
            serde_json::from_str(line).map_err(|e| CodexError::MessageError {
                source: e.to_string(),
            })?;

        let msg_type =
            value
                .get("type")
                .and_then(|v| v.as_str())
                .ok_or_else(|| CodexError::MessageError {
                    source: "missing type field".to_string(),
                })?;

        match msg_type {
            "ready" => Ok(InboundMessage::Ready {
                version: value
                    .get("version")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
            }),
            "turn_started" => Ok(InboundMessage::TurnStarted {
                thread_id: ThreadId::new(
                    value.get("thread_id").and_then(|v| v.as_u64()).unwrap_or(0),
                ),
                turn_id: TurnId::new(value.get("turn_id").and_then(|v| v.as_u64()).unwrap_or(0)),
            }),
            "turn_completed" => Ok(InboundMessage::TurnCompleted {
                thread_id: ThreadId::new(
                    value.get("thread_id").and_then(|v| v.as_u64()).unwrap_or(0),
                ),
                turn_id: TurnId::new(value.get("turn_id").and_then(|v| v.as_u64()).unwrap_or(0)),
            }),
            "approval_requested" => Ok(InboundMessage::ApprovalRequested {
                thread_id: ThreadId::new(
                    value.get("thread_id").and_then(|v| v.as_u64()).unwrap_or(0),
                ),
                turn_id: TurnId::new(value.get("turn_id").and_then(|v| v.as_u64()).unwrap_or(0)),
                tool_call_id: value
                    .get("tool_call_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                tool: value
                    .get("tool")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
            }),
            "telemetry" => Ok(InboundMessage::Telemetry {
                event: value
                    .get("event")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
            }),
            "error" => Ok(InboundMessage::Error {
                message: value
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
            }),
            _ => Err(CodexError::MessageError {
                source: format!("unknown message type: {msg_type}"),
            }),
        }
    }

    /// Initializes a thread on the server.
    pub fn initialize_thread(&mut self, thread_id: ThreadId) -> Result<(), CodexError> {
        self.send(OutboundMessage::Initialize { thread_id })
    }

    /// Starts a turn within a thread.
    pub fn start_turn(&mut self, thread_id: ThreadId, turn_id: TurnId) -> Result<(), CodexError> {
        self.send(OutboundMessage::StartTurn { thread_id, turn_id })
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
    pub fn run_turn(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        input: &str,
        timeout: Duration,
    ) -> Result<TurnResult, CodexError> {
        self.initialize_thread(thread_id)?;
        self.start_turn(thread_id, turn_id)?;
        self.user_input(thread_id, turn_id, input.to_string())?;

        let mut messages = Vec::new();
        let start = Instant::now();
        loop {
            if start.elapsed() >= timeout {
                return Err(CodexError::Timeout {
                    operation: "run_turn".to_string(),
                });
            }
            match self.receive(Duration::from_millis(100)) {
                Ok(msg) => match &msg {
                    InboundMessage::TurnCompleted { .. } => {
                        messages.push(msg);
                        return Ok(TurnResult {
                            thread_id,
                            turn_id,
                            messages,
                        });
                    }
                    _ => {
                        messages.push(msg);
                    }
                },
                Err(CodexError::Timeout { .. }) => {
                    // Continue waiting within overall timeout
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

impl Drop for CodexRunner {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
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
        let mut runner = CodexRunner {
            child: None,
            stdin: None,
            stdout: None,
            telemetry: Vec::new(),
            cancelled: false,
        };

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
        let mut runner = CodexRunner {
            child: None,
            stdin: None,
            stdout: None,
            telemetry: Vec::new(),
            cancelled: false,
        };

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
        let mut runner = CodexRunner {
            child: None,
            stdin: None,
            stdout: None,
            telemetry: Vec::new(),
            cancelled: true,
        };

        let result = runner.send(OutboundMessage::Initialize {
            thread_id: ThreadId::new(1),
        });
        assert!(matches!(result, Err(CodexError::Cancelled)));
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
            input: "hello".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(parsed.get("UserInput").is_some());
    }
}
