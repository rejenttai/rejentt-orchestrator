//! Model Context Protocol (MCP) server and optional client (interface only,
//! default-off).
//!
//! This module defines the MCP protocol contract for a future MCP server
//! (stdio first, authenticated HTTP later) and optional MCP client. It is
//! intentionally implementation-free: no code is written until the MCP spec
//! and Rust SDK are pinned and verified. Extensions remain disabled by
//! default.
//! Safe Rust by default; all external inputs produce typed errors, never
//! panics.

use serde::{Deserialize, Serialize};

/// MCP JSON-RPC 2.0 request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    /// JSON-RPC protocol version.
    pub jsonrpc: String,
    /// Request identifier.
    pub id: serde_json::Value,
    /// Method name to invoke.
    pub method: String,
    /// Optional method parameters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Value>,
}

/// MCP JSON-RPC 2.0 response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    /// JSON-RPC protocol version.
    pub jsonrpc: String,
    /// Request identifier (echoed from request).
    pub id: serde_json::Value,
    /// Optional successful result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    /// Optional error information.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

/// MCP JSON-RPC 2.0 error.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    /// Error code (MCP-defined or standard JSON-RPC code).
    pub code: i32,
    /// Human-readable error message.
    pub message: String,
    /// Optional additional error data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

/// MCP error codes (subset relevant to the orchestrator).
pub mod error_code {
    /// Parse error (-32700).
    pub const PARSE_ERROR: i32 = -32700;
    /// Invalid request (-32600).
    pub const INVALID_REQUEST: i32 = -32600;
    /// Method not found (-32601).
    pub const METHOD_NOT_FOUND: i32 = -32601;
    /// Invalid params (-32602).
    pub const INVALID_PARAMS: i32 = -32602;
    /// Internal error (-32603).
    pub const INTERNAL_ERROR: i32 = -32603;
}

/// Tool definition exposed by the MCP server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tool {
    /// Tool name.
    pub name: String,
    /// Optional human-readable description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional JSON Schema describing input arguments.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<serde_json::Value>,
}

/// Tool call request from an MCP client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallRequest {
    /// Tool name to call.
    pub name: String,
    /// Optional tool arguments.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments: Option<serde_json::Value>,
}

/// Tool call result returned by the MCP server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallResult {
    /// Optional content items returned by the tool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<serde_json::Value>>,
    /// Optional flag indicating the tool call resulted in an error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
}

/// Error domain for MCP operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpError {
    /// The MCP server/client is disabled by default and has not been enabled.
    Disabled,
    /// The MCP spec has not been pinned and verified.
    NotVerified,
    /// The requested method is not supported.
    MethodNotFound {
        /// The method name that was not found.
        method: String,
    },
    /// The requested tool is not available.
    ToolNotFound {
        /// The tool name that was not found.
        name: String,
    },
    /// Invalid parameters for the tool call.
    InvalidParams {
        /// The reason parameters are invalid.
        reason: String,
    },
    /// Authentication to the MCP server failed.
    AuthenticationFailed {
        /// The underlying authentication error.
        reason: String,
    },
    /// The MCP operation exceeded its deadline.
    Timeout {
        /// The operation that timed out.
        operation: String,
    },
    /// The MCP operation failed.
    OperationFailed {
        /// The operation that failed.
        operation: String,
        /// The underlying error message.
        reason: String,
    },
}

impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            McpError::Disabled => {
                write!(f, "MCP extension is disabled by default")
            }
            McpError::NotVerified => {
                write!(f, "MCP spec is not pinned and verified")
            }
            McpError::MethodNotFound { method } => {
                write!(f, "method not found: {method}")
            }
            McpError::ToolNotFound { name } => {
                write!(f, "tool not found: {name}")
            }
            McpError::InvalidParams { reason } => {
                write!(f, "invalid params: {reason}")
            }
            McpError::AuthenticationFailed { reason } => {
                write!(f, "MCP authentication failed: {reason}")
            }
            McpError::Timeout { operation } => {
                write!(f, "MCP operation timed out: {operation}")
            }
            McpError::OperationFailed { operation, reason } => {
                write!(f, "MCP operation failed: {operation}: {reason}")
            }
        }
    }
}

impl std::error::Error for McpError {}

/// Abstract MCP server interface.
///
/// This trait defines the contract that a verified MCP server
/// implementation must implement. It is intentionally minimal and does not
/// perform any transport operations itself. Implementations must not be
/// enabled until the MCP spec and Rust SDK are pinned and verified.
pub trait McpServer: Send + Sync {
    /// Lists the tools exposed by this MCP server.
    fn list_tools(&self) -> Result<Vec<Tool>, McpError>;

    /// Calls a tool with the given name and arguments.
    fn call_tool(&self, request: ToolCallRequest) -> Result<ToolCallResult, McpError>;

    /// Returns the MCP server name.
    fn server_name(&self) -> &str;
}

/// Abstract MCP client interface (optional client).
pub trait McpClient: Send + Sync {
    /// Initializes the MCP session with the server.
    fn initialize(&self) -> Result<(), McpError>;

    /// Lists available tools from the server.
    fn list_tools(&self) -> Result<Vec<Tool>, McpError>;

    /// Calls a tool on the server.
    fn call_tool(&self, request: ToolCallRequest) -> Result<ToolCallResult, McpError>;

    /// Closes the MCP session.
    fn close(&self) -> Result<(), McpError>;
}

/// MCP server adapter wrapping a McpServer implementation.
///
/// The adapter is disabled by default: all operations return
/// `McpError::Disabled` until `enable()` is called, and even then the
/// underlying implementation must be verified against the MCP spec and
/// pinned Rust SDK before any real integration.
pub struct McpServerAdapter {
    inner: Box<dyn McpServer>,
    enabled: bool,
    verified: bool,
}

impl McpServerAdapter {
    /// Creates a new McpServerAdapter wrapping the given implementation.
    pub fn new(inner: Box<dyn McpServer>) -> Self {
        Self {
            inner,
            enabled: false,
            verified: false,
        }
    }

    /// Returns whether the adapter is enabled.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Returns whether the adapter has been verified against the MCP spec.
    pub fn verified(&self) -> bool {
        self.verified
    }

    /// Enables the adapter. Requires prior verification.
    pub fn enable(&mut self) -> Result<(), McpError> {
        if !self.verified {
            return Err(McpError::NotVerified);
        }
        self.enabled = true;
        Ok(())
    }

    /// Marks the adapter as verified against the MCP spec and Rust SDK.
    pub fn mark_verified(&mut self) {
        self.verified = true;
    }

    /// Lists the tools exposed by the server.
    pub fn list_tools(&self) -> Result<Vec<Tool>, McpError> {
        if !self.enabled {
            return Err(McpError::Disabled);
        }
        self.inner.list_tools()
    }

    /// Calls a tool with the given name and arguments.
    pub fn call_tool(&self, request: ToolCallRequest) -> Result<ToolCallResult, McpError> {
        if !self.enabled {
            return Err(McpError::Disabled);
        }
        self.inner.call_tool(request)
    }

    /// Returns the MCP server name.
    pub fn server_name(&self) -> &str {
        self.inner.server_name()
    }
}

impl Default for McpServerAdapter {
    fn default() -> Self {
        Self {
            inner: Box::new(UnverifiedMcpServer),
            enabled: false,
            verified: false,
        }
    }
}

/// Placeholder implementation that rejects all operations until a verified
/// implementation is provided.
struct UnverifiedMcpServer;

impl McpServer for UnverifiedMcpServer {
    fn list_tools(&self) -> Result<Vec<Tool>, McpError> {
        Err(McpError::NotVerified)
    }

    fn call_tool(&self, _request: ToolCallRequest) -> Result<ToolCallResult, McpError> {
        Err(McpError::NotVerified)
    }

    fn server_name(&self) -> &str {
        "unverified"
    }
}

/// Optional MCP client adapter.
pub struct McpClientAdapter {
    inner: Box<dyn McpClient>,
    enabled: bool,
    verified: bool,
}

impl McpClientAdapter {
    /// Creates a new McpClientAdapter wrapping the given implementation.
    pub fn new(inner: Box<dyn McpClient>) -> Self {
        Self {
            inner,
            enabled: false,
            verified: false,
        }
    }

    /// Returns whether the adapter is enabled.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Returns whether the adapter has been verified against the MCP spec.
    pub fn verified(&self) -> bool {
        self.verified
    }

    /// Enables the adapter. Requires prior verification.
    pub fn enable(&mut self) -> Result<(), McpError> {
        if !self.verified {
            return Err(McpError::NotVerified);
        }
        self.enabled = true;
        Ok(())
    }

    /// Marks the adapter as verified against the MCP spec and Rust SDK.
    pub fn mark_verified(&mut self) {
        self.verified = true;
    }

    /// Initializes the MCP session with the server.
    pub fn initialize(&self) -> Result<(), McpError> {
        if !self.enabled {
            return Err(McpError::Disabled);
        }
        self.inner.initialize()
    }

    /// Lists available tools from the server.
    pub fn list_tools(&self) -> Result<Vec<Tool>, McpError> {
        if !self.enabled {
            return Err(McpError::Disabled);
        }
        self.inner.list_tools()
    }

    /// Calls a tool on the server.
    pub fn call_tool(&self, request: ToolCallRequest) -> Result<ToolCallResult, McpError> {
        if !self.enabled {
            return Err(McpError::Disabled);
        }
        self.inner.call_tool(request)
    }

    /// Closes the MCP session.
    pub fn close(&self) -> Result<(), McpError> {
        if !self.enabled {
            return Err(McpError::Disabled);
        }
        self.inner.close()
    }
}

impl Default for McpClientAdapter {
    fn default() -> Self {
        Self {
            inner: Box::new(UnverifiedMcpClient),
            enabled: false,
            verified: false,
        }
    }
}

struct UnverifiedMcpClient;

impl McpClient for UnverifiedMcpClient {
    fn initialize(&self) -> Result<(), McpError> {
        Err(McpError::NotVerified)
    }

    fn list_tools(&self) -> Result<Vec<Tool>, McpError> {
        Err(McpError::NotVerified)
    }

    fn call_tool(&self, _request: ToolCallRequest) -> Result<ToolCallResult, McpError> {
        Err(McpError::NotVerified)
    }

    fn close(&self) -> Result<(), McpError> {
        Err(McpError::NotVerified)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_adapter_disabled_by_default() {
        let adapter = McpServerAdapter::default();
        assert!(!adapter.enabled());
        assert!(!adapter.verified());
        assert!(matches!(adapter.list_tools(), Err(McpError::Disabled)));
        assert!(matches!(
            adapter.call_tool(ToolCallRequest {
                name: "test".to_string(),
                arguments: None
            }),
            Err(McpError::Disabled)
        ));
    }

    #[test]
    fn client_adapter_disabled_by_default() {
        let adapter = McpClientAdapter::default();
        assert!(!adapter.enabled());
        assert!(!adapter.verified());
        assert!(matches!(adapter.initialize(), Err(McpError::Disabled)));
    }

    #[test]
    fn server_adapter_cannot_enable_without_verification() {
        let mut adapter = McpServerAdapter::default();
        assert!(matches!(adapter.enable(), Err(McpError::NotVerified)));
        assert!(!adapter.enabled());
    }

    #[test]
    fn server_adapter_enable_after_verification() {
        let mut adapter = McpServerAdapter::default();
        adapter.mark_verified();
        assert!(adapter.enable().is_ok());
        assert!(adapter.enabled());
        assert!(adapter.verified());
    }

    #[test]
    fn client_adapter_enable_after_verification() {
        let mut adapter = McpClientAdapter::default();
        adapter.mark_verified();
        assert!(adapter.enable().is_ok());
        assert!(adapter.enabled());
        assert!(adapter.verified());
    }

    #[test]
    fn mcp_error_display() {
        let err = McpError::ToolNotFound {
            name: "unknown-tool".to_string(),
        };
        assert!(err.to_string().contains("unknown-tool"));

        let err = McpError::MethodNotFound {
            method: "unknown-method".to_string(),
        };
        assert!(err.to_string().contains("unknown-method"));
    }

    #[test]
    fn tool_serialization() {
        let tool = Tool {
            name: "read_file".to_string(),
            description: Some("Read a file".to_string()),
            input_schema: Some(serde_json::json!({ "type": "object" })),
        };
        let json = serde_json::to_string(&tool).unwrap();
        assert!(json.contains("read_file"));
        assert!(json.contains("Read a file"));
    }
}
