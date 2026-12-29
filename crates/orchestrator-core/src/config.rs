//! Workflow and configuration contract for Rejentt Orchestrator.
//!
//! Provides typed configuration loading with path precedence, environment
//! variable expansion, path normalization, defaults, preflight validation
//! and reload semantics that preserve the last good state on failure.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Typed error domain for configuration operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// The configuration file was not found at any candidate path.
    NotFound {
        /// Candidate paths that were searched.
        paths: Vec<PathBuf>,
    },
    /// The configuration file could not be read.
    IoError {
        /// The file that failed to read.
        path: PathBuf,
        /// The underlying IO error message.
        source: String,
    },
    /// The configuration content could not be parsed.
    ParseError {
        /// The file that failed to parse.
        path: PathBuf,
        /// The underlying parse error message.
        source: String,
    },
    /// A configuration value failed validation.
    ValidationError {
        /// The field that failed validation.
        field: String,
        /// The reason validation failed.
        reason: String,
    },
    /// An environment variable referenced in configuration is undefined.
    UndefinedEnvVar {
        /// The name of the undefined variable.
        var: String,
    },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::NotFound { paths } => {
                write!(
                    f,
                    "configuration not found at any candidate path: {:?}",
                    paths
                )
            }
            ConfigError::IoError { path, source } => {
                write!(
                    f,
                    "failed to read configuration at {}: {}",
                    path.display(),
                    source
                )
            }
            ConfigError::ParseError { path, source } => {
                write!(
                    f,
                    "failed to parse configuration at {}: {}",
                    path.display(),
                    source
                )
            }
            ConfigError::ValidationError { field, reason } => {
                write!(f, "validation error for field '{}': {}", field, reason)
            }
            ConfigError::UndefinedEnvVar { var } => {
                write!(
                    f,
                    "undefined environment variable referenced in configuration: {var}"
                )
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// Default documented coding-agent prompt template.
pub const DEFAULT_PROMPT_TEMPLATE: &str = "You are working on tracker issue {{issue.identifier}}: {{issue.title}}.\n\n{{issue.description}}\n\nComplete the issue in the current workspace and make any necessary changes.";

const SUPPORTED_PROMPT_PLACEHOLDERS: &[&str] = &[
    "issue.identifier",
    "issue.title",
    "issue.description",
    "issue.state",
    "issue.id",
    "issue.url",
    "attempt",
];

fn validate_prompt_template(template: &str) -> Result<(), String> {
    let mut rest = template;
    while let Some(open) = rest.find("{{") {
        let after_open = &rest[open + 2..];
        let Some(close) = after_open.find("}}") else {
            return Err("contains an unclosed placeholder".to_string());
        };
        let name = &after_open[..close];
        if !SUPPORTED_PROMPT_PLACEHOLDERS.contains(&name) {
            return Err("contains an unsupported placeholder or filter".to_string());
        }
        rest = &after_open[close + 2..];
    }
    Ok(())
}

/// Upper bound accepted for `scheduler.max_concurrent_tasks`.
pub const MAX_CONCURRENT_TASKS: usize = 1024;
/// Upper bound in seconds accepted for scheduler/workspace/agent timeouts.
pub const MAX_TIMEOUT_SECONDS: u64 = 86_400;
/// Upper bound in milliseconds accepted for `scheduler.poll_interval_ms`.
pub const MAX_POLL_INTERVAL_MS: u64 = 3_600_000;
/// Upper bound in milliseconds accepted for `scheduler.max_backoff_ms`.
pub const MAX_BACKOFF_MS: u64 = 86_400_000;
/// Upper bound accepted for `scheduler.max_retries`.
pub const MAX_RETRIES: u32 = 100;

/// Scheduler configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerConfig {
    /// Maximum number of concurrent tasks (bounded, >= 1).
    #[serde(default = "default_max_concurrent_tasks")]
    pub max_concurrent_tasks: usize,
    /// Fallback absolute App Server thread activity deadline in seconds.
    /// Post-turn tracker refresh and teardown are outside this deadline.
    #[serde(default = "default_timeout_seconds")]
    pub default_timeout_seconds: u64,
    /// Poll interval in milliseconds between tracker scans.
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Maximum retries after a failed attempt.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Initial retry backoff in milliseconds.
    #[serde(default = "default_initial_backoff_ms")]
    pub initial_backoff_ms: u64,
    /// Maximum retry backoff in milliseconds.
    #[serde(default = "default_max_backoff_ms")]
    pub max_backoff_ms: u64,
    /// Running-task stall threshold in seconds.
    #[serde(default = "default_stall_timeout_seconds")]
    pub stall_timeout_seconds: u64,
}

/// Workspace configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceConfig {
    /// Root directory for isolated per-issue workspaces.
    #[serde(default = "default_workspace_root")]
    pub root: PathBuf,
    /// Whether to isolate each issue in its own workspace directory.
    #[serde(default = "default_isolate_per_issue")]
    pub isolate_per_issue: bool,
    /// Optional command run inside a newly created workspace.
    #[serde(default)]
    pub after_create: Option<String>,
    /// Optional command run inside a workspace before removal.
    #[serde(default)]
    pub before_remove: Option<String>,
    /// Timeout in seconds for workspace lifecycle hooks.
    #[serde(default = "default_hook_timeout_seconds")]
    pub hook_timeout_seconds: u64,
}

/// Tracker adapter configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerConfig {
    /// Whether tracker integration is enabled.
    #[serde(default)]
    pub enabled: bool,
    /// Optional base URL for the external tracker.
    #[serde(default)]
    pub base_url: Option<String>,
    /// Adapter selector (`local` or `github-cli`).
    #[serde(default = "default_tracker_provider")]
    pub provider: String,
    /// Path to the local JSON issue store for the `local` adapter.
    #[serde(default)]
    pub path: Option<String>,
    /// Repository (`owner/name`) for the `github-cli` adapter.
    #[serde(default)]
    pub repo: Option<String>,
    /// States eligible for dispatch (case-insensitive).
    #[serde(default = "default_active_states")]
    pub active_states: Vec<String>,
    /// States treated as terminal.
    #[serde(default = "default_terminal_states")]
    pub terminal_states: Vec<String>,
    /// Labels every dispatched issue must contain.
    #[serde(default)]
    pub required_labels: Vec<String>,
    /// Optional state written back to the tracker after the worker reaches its
    /// configured turn limit. One-shot runs journal one successful turn even
    /// when this is absent; continuous runs schedule a continuation retry.
    #[serde(default)]
    pub completed_state: Option<String>,
}

/// Coding-agent adapter configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentConfig {
    /// Coding-agent executable name or path.
    #[serde(default = "default_agent_command")]
    pub command: String,
    /// Arguments passed to the coding-agent executable.
    #[serde(default = "default_agent_args")]
    pub args: Vec<String>,
    /// Optional model identifier passed to the agent.
    #[serde(default)]
    pub model: Option<String>,
    /// Sandbox mode requested from the app-server (`read-only`, `workspace-write`, `danger-full-access`).
    #[serde(default = "default_agent_sandbox")]
    pub sandbox: String,
    /// Approval policy requested from the app-server (`untrusted`, `on-request`, `never`).
    #[serde(default = "default_agent_approval_policy")]
    pub approval_policy: String,
    /// Startup timeout in seconds for the app-server session.
    #[serde(default = "default_startup_timeout_seconds")]
    pub startup_timeout_seconds: u64,
    /// Synchronous JSON-RPC response timeout in seconds.
    #[serde(default = "default_read_timeout_seconds")]
    pub read_timeout_seconds: u64,
    /// Turn idle timeout in seconds, reset by every valid App Server output.
    #[serde(default = "default_turn_timeout_seconds")]
    pub turn_timeout_seconds: u64,
    /// Maximum coding-agent turns allowed within one worker session.
    #[serde(default = "default_max_turns")]
    pub max_turns: u32,
    /// Absolute App Server thread activity deadline override. Post-turn tracker
    /// refresh and teardown are outside this deadline.
    #[serde(default)]
    pub max_turn_duration_seconds: Option<u64>,
    /// Prompt template with `{{issue.identifier}}`, `{{issue.title}}`,
    /// `{{issue.description}}`, `{{issue.state}}`, and `{{attempt}}` placeholders.
    #[serde(default = "default_prompt_template")]
    pub prompt_template: String,
}

/// Observability configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    /// Log level (trace, debug, info, warn, error).
    #[serde(default = "default_log_level")]
    pub log_level: String,
    /// Whether metrics collection is enabled.
    #[serde(default)]
    pub metrics_enabled: bool,
}

/// Top-level orchestrator configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct OrchestratorConfig {
    /// Scheduler settings.
    #[serde(default)]
    pub scheduler: SchedulerConfig,
    /// Workspace settings.
    #[serde(default)]
    pub workspace: WorkspaceConfig,
    /// Tracker adapter settings.
    #[serde(default)]
    pub tracker: TrackerConfig,
    /// Coding-agent settings.
    #[serde(default)]
    pub agent: AgentConfig,
    /// Observability settings.
    #[serde(default)]
    pub observability: ObservabilityConfig,
}

fn default_max_concurrent_tasks() -> usize {
    1
}

fn default_timeout_seconds() -> u64 {
    300
}

fn default_poll_interval_ms() -> u64 {
    30_000
}

fn default_max_retries() -> u32 {
    3
}

fn default_initial_backoff_ms() -> u64 {
    10_000
}

fn default_max_backoff_ms() -> u64 {
    300_000
}

fn default_stall_timeout_seconds() -> u64 {
    300
}

fn default_hook_timeout_seconds() -> u64 {
    300
}

fn default_tracker_provider() -> String {
    "local".to_string()
}

fn default_active_states() -> Vec<String> {
    vec!["todo".to_string(), "in progress".to_string()]
}

fn default_terminal_states() -> Vec<String> {
    vec![
        "done".to_string(),
        "closed".to_string(),
        "cancelled".to_string(),
    ]
}

fn default_agent_command() -> String {
    "codex".to_string()
}

fn default_agent_args() -> Vec<String> {
    vec![
        "app-server".to_string(),
        "--listen".to_string(),
        "stdio://".to_string(),
    ]
}

fn default_agent_sandbox() -> String {
    "workspace-write".to_string()
}

fn default_agent_approval_policy() -> String {
    "never".to_string()
}

fn default_startup_timeout_seconds() -> u64 {
    30
}

fn default_read_timeout_seconds() -> u64 {
    5
}

fn default_turn_timeout_seconds() -> u64 {
    300
}

fn default_max_turns() -> u32 {
    20
}

fn default_prompt_template() -> String {
    DEFAULT_PROMPT_TEMPLATE.to_string()
}

fn default_workspace_root() -> PathBuf {
    PathBuf::from("./workspaces")
}

fn default_isolate_per_issue() -> bool {
    true
}

fn default_log_level() -> String {
    "info".to_string()
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_tasks: default_max_concurrent_tasks(),
            default_timeout_seconds: default_timeout_seconds(),
            poll_interval_ms: default_poll_interval_ms(),
            max_retries: default_max_retries(),
            initial_backoff_ms: default_initial_backoff_ms(),
            max_backoff_ms: default_max_backoff_ms(),
            stall_timeout_seconds: default_stall_timeout_seconds(),
        }
    }
}

impl Default for WorkspaceConfig {
    fn default() -> Self {
        Self {
            root: default_workspace_root(),
            isolate_per_issue: default_isolate_per_issue(),
            after_create: None,
            before_remove: None,
            hook_timeout_seconds: default_hook_timeout_seconds(),
        }
    }
}

impl Default for TrackerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: None,
            provider: default_tracker_provider(),
            path: None,
            repo: None,
            active_states: default_active_states(),
            terminal_states: default_terminal_states(),
            required_labels: Vec::new(),
            completed_state: None,
        }
    }
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            command: default_agent_command(),
            args: default_agent_args(),
            model: None,
            sandbox: default_agent_sandbox(),
            approval_policy: default_agent_approval_policy(),
            startup_timeout_seconds: default_startup_timeout_seconds(),
            read_timeout_seconds: default_read_timeout_seconds(),
            turn_timeout_seconds: default_turn_timeout_seconds(),
            max_turns: default_max_turns(),
            max_turn_duration_seconds: None,
            prompt_template: default_prompt_template(),
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_level: default_log_level(),
            metrics_enabled: false,
        }
    }
}

impl OrchestratorConfig {
    /// Returns the documented default configuration.
    pub fn documented_default() -> Self {
        Self::default()
    }

    /// Validates the configuration, returning typed errors for any invalid field.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.scheduler.max_concurrent_tasks == 0
            || self.scheduler.max_concurrent_tasks > MAX_CONCURRENT_TASKS
        {
            return Err(ConfigError::ValidationError {
                field: "scheduler.max_concurrent_tasks".to_string(),
                reason: format!("must be between 1 and {MAX_CONCURRENT_TASKS}"),
            });
        }
        if self.scheduler.default_timeout_seconds == 0
            || self.scheduler.default_timeout_seconds > MAX_TIMEOUT_SECONDS
        {
            return Err(ConfigError::ValidationError {
                field: "scheduler.default_timeout_seconds".to_string(),
                reason: format!("must be between 1 and {MAX_TIMEOUT_SECONDS} seconds"),
            });
        }
        if self.scheduler.stall_timeout_seconds == 0
            || self.scheduler.stall_timeout_seconds > MAX_TIMEOUT_SECONDS
        {
            return Err(ConfigError::ValidationError {
                field: "scheduler.stall_timeout_seconds".to_string(),
                reason: format!("must be between 1 and {MAX_TIMEOUT_SECONDS} seconds"),
            });
        }
        if self.scheduler.max_retries > MAX_RETRIES {
            return Err(ConfigError::ValidationError {
                field: "scheduler.max_retries".to_string(),
                reason: format!("must be <= {MAX_RETRIES}"),
            });
        }
        if self.workspace.root.as_os_str().is_empty() {
            return Err(ConfigError::ValidationError {
                field: "workspace.root".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        if self.scheduler.poll_interval_ms == 0
            || self.scheduler.poll_interval_ms > MAX_POLL_INTERVAL_MS
        {
            return Err(ConfigError::ValidationError {
                field: "scheduler.poll_interval_ms".to_string(),
                reason: format!("must be between 1 and {MAX_POLL_INTERVAL_MS}"),
            });
        }
        if self.scheduler.initial_backoff_ms == 0
            || self.scheduler.max_backoff_ms < self.scheduler.initial_backoff_ms
            || self.scheduler.max_backoff_ms > MAX_BACKOFF_MS
        {
            return Err(ConfigError::ValidationError {
                field: "scheduler.max_backoff_ms".to_string(),
                reason: format!("must be >= initial_backoff_ms >= 1 and <= {MAX_BACKOFF_MS}"),
            });
        }
        if self.workspace.hook_timeout_seconds == 0
            || self.workspace.hook_timeout_seconds > MAX_TIMEOUT_SECONDS
        {
            return Err(ConfigError::ValidationError {
                field: "workspace.hook_timeout_seconds".to_string(),
                reason: format!("must be between 1 and {MAX_TIMEOUT_SECONDS} seconds"),
            });
        }
        if self.workspace.after_create.as_deref() == Some("")
            || self.workspace.before_remove.as_deref() == Some("")
        {
            return Err(ConfigError::ValidationError {
                field: "workspace hooks".to_string(),
                reason: "hook commands must not be empty".to_string(),
            });
        }
        let provider = self.tracker.provider.trim().to_ascii_lowercase();
        if provider != "local" && provider != "github-cli" {
            return Err(ConfigError::ValidationError {
                field: "tracker.provider".to_string(),
                reason: "must be one of: local, github-cli".to_string(),
            });
        }
        if self.tracker.enabled && provider == "local" {
            let path = self.tracker.path.as_deref().unwrap_or("").trim();
            if path.is_empty() {
                return Err(ConfigError::ValidationError {
                    field: "tracker.path".to_string(),
                    reason: "local tracker requires a path".to_string(),
                });
            }
        }
        if self.tracker.enabled && provider == "github-cli" {
            let repo = self.tracker.repo.as_deref().unwrap_or("").trim();
            if !valid_repo_slug(repo) {
                return Err(ConfigError::ValidationError {
                    field: "tracker.repo".to_string(),
                    reason: "github-cli tracker requires repo in owner/name form".to_string(),
                });
            }
        }
        if self.tracker.active_states.is_empty() {
            return Err(ConfigError::ValidationError {
                field: "tracker.active_states".to_string(),
                reason: "must contain at least one state".to_string(),
            });
        }
        if self
            .tracker
            .active_states
            .iter()
            .any(|s| s.trim().is_empty())
        {
            return Err(ConfigError::ValidationError {
                field: "tracker.active_states".to_string(),
                reason: "states must not be blank".to_string(),
            });
        }
        if self
            .tracker
            .terminal_states
            .iter()
            .any(|s| s.trim().is_empty())
        {
            return Err(ConfigError::ValidationError {
                field: "tracker.terminal_states".to_string(),
                reason: "states must not be blank".to_string(),
            });
        }
        let active: std::collections::HashSet<String> = self
            .tracker
            .active_states
            .iter()
            .map(|state| state.trim().to_ascii_lowercase())
            .collect();
        if let Some(overlap) = self
            .tracker
            .terminal_states
            .iter()
            .map(|state| state.trim().to_ascii_lowercase())
            .find(|state| active.contains(state))
        {
            return Err(ConfigError::ValidationError {
                field: "tracker.terminal_states".to_string(),
                reason: format!("state '{overlap}' cannot be both active and terminal"),
            });
        }
        if self
            .tracker
            .required_labels
            .iter()
            .any(|label| label.trim().is_empty())
        {
            return Err(ConfigError::ValidationError {
                field: "tracker.required_labels".to_string(),
                reason: "labels must not be blank".to_string(),
            });
        }
        if self
            .tracker
            .completed_state
            .as_deref()
            .is_some_and(|state| state.trim().is_empty())
        {
            return Err(ConfigError::ValidationError {
                field: "tracker.completed_state".to_string(),
                reason: "must not be blank when set".to_string(),
            });
        }
        if let Some(completed) = self.tracker.completed_state.as_deref()
            && active.contains(&completed.trim().to_ascii_lowercase())
        {
            return Err(ConfigError::ValidationError {
                field: "tracker.completed_state".to_string(),
                reason: "must not also be an active state".to_string(),
            });
        }
        if self.agent.command.trim().is_empty() {
            return Err(ConfigError::ValidationError {
                field: "agent.command".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        if !matches!(
            self.agent.sandbox.as_str(),
            "read-only" | "workspace-write" | "danger-full-access"
        ) {
            return Err(ConfigError::ValidationError {
                field: "agent.sandbox".to_string(),
                reason: "must be read-only, workspace-write, or danger-full-access".to_string(),
            });
        }
        if !matches!(
            self.agent.approval_policy.as_str(),
            "untrusted" | "on-request" | "never"
        ) {
            return Err(ConfigError::ValidationError {
                field: "agent.approval_policy".to_string(),
                reason: "must be untrusted, on-request, or never".to_string(),
            });
        }
        if self.agent.startup_timeout_seconds == 0
            || self.agent.startup_timeout_seconds > MAX_TIMEOUT_SECONDS
            || self.agent.read_timeout_seconds == 0
            || self.agent.read_timeout_seconds > MAX_TIMEOUT_SECONDS
            || self.agent.turn_timeout_seconds == 0
            || self.agent.turn_timeout_seconds > MAX_TIMEOUT_SECONDS
            || self
                .agent
                .max_turn_duration_seconds
                .is_some_and(|timeout| timeout == 0 || timeout > MAX_TIMEOUT_SECONDS)
        {
            return Err(ConfigError::ValidationError {
                field: "agent timeouts".to_string(),
                reason: format!(
                    "required values must be between 1 and {MAX_TIMEOUT_SECONDS} seconds; optional maximum turn duration must be in the same range"
                ),
            });
        }
        if self.agent.max_turns == 0 {
            return Err(ConfigError::ValidationError {
                field: "agent.max_turns".to_string(),
                reason: "must be a positive integer".to_string(),
            });
        }
        if self.agent.prompt_template.trim().is_empty() {
            return Err(ConfigError::ValidationError {
                field: "agent.prompt_template".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        validate_prompt_template(&self.agent.prompt_template).map_err(|reason| {
            ConfigError::ValidationError {
                field: "agent.prompt_template".to_string(),
                reason,
            }
        })?;
        Ok(())
    }
}

/// Loaded configuration with source path information.
#[derive(Debug, Clone)]
pub struct LoadedConfig {
    /// The resolved configuration values.
    pub config: OrchestratorConfig,
    /// The source file path, if any was loaded; None when defaults are used.
    pub source: Option<PathBuf>,
}

/// Configuration loader with path precedence and reload support.
#[derive(Debug, Clone, Default)]
pub struct ConfigLoader {
    /// Candidate config file paths in precedence order (first match wins).
    pub candidate_paths: Vec<PathBuf>,
    /// Last successfully loaded configuration.
    pub last_good: Option<LoadedConfig>,
}

impl ConfigLoader {
    /// Creates a new loader with no candidate paths (defaults only).
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a candidate config file path (lower precedence than existing).
    pub fn with_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.candidate_paths.push(path.into());
        self
    }

    /// Applies environment expansion and path normalization, then validates.
    fn finalize_config_with<F>(
        mut config: OrchestratorConfig,
        lookup: &F,
    ) -> Result<OrchestratorConfig, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        config.validate()?;
        let root = config
            .workspace
            .root
            .to_str()
            .ok_or_else(|| ConfigError::ValidationError {
                field: "workspace.root".to_string(),
                reason: "must be valid UTF-8".to_string(),
            })?;
        let expanded = expand_env_vars_with(root, lookup)?;
        if expanded.is_empty() {
            return Err(ConfigError::ValidationError {
                field: "workspace.root".to_string(),
                reason: "must not be empty after environment expansion".to_string(),
            });
        }
        config.workspace.root = normalize_path(&expanded)?;
        config.validate()?;
        Ok(config)
    }

    fn parse_content<F>(
        path: &Path,
        content: &str,
        lookup: &F,
    ) -> Result<OrchestratorConfig, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let config: OrchestratorConfig =
            toml::from_str(content).map_err(|e| ConfigError::ParseError {
                path: path.to_path_buf(),
                source: e.to_string(),
            })?;
        Self::finalize_config_with(config, lookup)
    }

    /// Loads configuration from an explicit path, requiring the file to exist.
    ///
    /// Unlike [`ConfigLoader::load`], a missing explicit path returns
    /// [`ConfigError::NotFound`] instead of falling back to defaults.
    pub fn load_explicit(&self, path: impl Into<PathBuf>) -> Result<LoadedConfig, ConfigError> {
        let path = path.into();
        match std::fs::read_to_string(&path) {
            Ok(content) => {
                let config =
                    Self::parse_content(&path, &content, &|name| std::env::var(name).ok())?;
                Ok(LoadedConfig {
                    config,
                    source: Some(path),
                })
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(ConfigError::NotFound { paths: vec![path] })
            }
            Err(error) => Err(ConfigError::IoError {
                path,
                source: error.to_string(),
            }),
        }
    }

    /// Loads configuration from the first readable candidate path.
    ///
    /// Returns the loaded config and its source path. If no candidate exists,
    /// returns the documented default configuration with no source.
    /// Inaccessible or unreadable candidates produce typed errors instead of
    /// falling back to lower-priority candidates.
    pub fn load(&self) -> Result<LoadedConfig, ConfigError> {
        self.load_with_lookup(&|name| std::env::var(name).ok())
    }

    fn load_with_lookup<F>(&self, lookup: &F) -> Result<LoadedConfig, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        for path in &self.candidate_paths {
            match std::fs::read_to_string(path) {
                Ok(content) => {
                    let config = Self::parse_content(path, &content, lookup)?;
                    return Ok(LoadedConfig {
                        config,
                        source: Some(path.clone()),
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(ConfigError::IoError {
                        path: path.clone(),
                        source: e.to_string(),
                    });
                }
            }
        }

        // No candidate found: return documented defaults.
        let config = Self::finalize_config_with(OrchestratorConfig::documented_default(), lookup)?;
        Ok(LoadedConfig {
            config,
            source: None,
        })
    }

    fn accept_loaded(&mut self, loaded: LoadedConfig) -> Result<LoadedConfig, ConfigError> {
        if loaded.source.is_none()
            && self
                .last_good
                .as_ref()
                .is_some_and(|previous| previous.source.is_some())
        {
            return Err(ConfigError::NotFound {
                paths: self.candidate_paths.clone(),
            });
        }
        self.last_good = Some(loaded.clone());
        Ok(loaded)
    }

    /// Loads configuration and updates last_good on success.
    /// On failure, returns the error and preserves the previous last_good.
    pub fn load_and_update(&mut self) -> Result<LoadedConfig, ConfigError> {
        let loaded = self.load()?;
        self.accept_loaded(loaded)
    }

    /// Reloads configuration. On failure, returns the error and preserves
    /// the last good configuration in `last_good`.
    pub fn reload(&mut self) -> Result<LoadedConfig, ConfigError> {
        self.reload_with_lookup(&|name| std::env::var(name).ok())
    }

    fn reload_with_lookup<F>(&mut self, lookup: &F) -> Result<LoadedConfig, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let loaded = self.load_with_lookup(lookup)?;
        self.accept_loaded(loaded)
    }

    /// Returns the last good configuration if available, otherwise defaults.
    pub fn last_good_or_default(&self) -> LoadedConfig {
        self.last_good.clone().unwrap_or_else(|| LoadedConfig {
            config: OrchestratorConfig::documented_default(),
            source: None,
        })
    }
}

fn valid_repo_slug(repo: &str) -> bool {
    let mut parts = repo.split('/');
    let owner = parts.next().unwrap_or("");
    let name = parts.next().unwrap_or("");
    parts.next().is_none()
        && !owner.is_empty()
        && !name.is_empty()
        && owner
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

/// Expands environment variable references in a string.
///
/// Supports ${VAR} and $VAR forms. Undefined variables produce a
/// ConfigError::UndefinedEnvVar.
pub fn expand_env_vars(input: &str) -> Result<String, ConfigError> {
    expand_env_vars_with(input, &|name| std::env::var(name).ok())
}

fn expand_env_vars_with<F>(input: &str, lookup: &F) -> Result<String, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch != '$' {
            result.push(ch);
            continue;
        }

        if let Some('{') = chars.peek().copied() {
            chars.next(); // consume '{'
            let mut var = String::new();
            let mut closed = false;
            for c in chars.by_ref() {
                if c == '}' {
                    closed = true;
                    break;
                }
                var.push(c);
            }
            if !closed || var.is_empty() {
                return Err(ConfigError::UndefinedEnvVar { var });
            }
            match lookup(&var) {
                Some(value) => result.push_str(&value),
                None => return Err(ConfigError::UndefinedEnvVar { var }),
            }
        } else if let Some(c) = chars.peek().copied() {
            if c.is_alphanumeric() || c == '_' {
                let mut var = String::new();
                while let Some(&next) = chars.peek() {
                    if next.is_alphanumeric() || next == '_' {
                        var.push(next);
                        chars.next();
                    } else {
                        break;
                    }
                }
                match lookup(&var) {
                    Some(value) => result.push_str(&value),
                    None => return Err(ConfigError::UndefinedEnvVar { var }),
                }
            } else {
                result.push('$');
            }
        } else {
            result.push('$');
        }
    }

    Ok(result)
}

/// Normalizes a path: makes absolute if relative.
pub fn normalize_path(input: &str) -> Result<PathBuf, ConfigError> {
    let path = Path::new(input);
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|e| ConfigError::IoError {
                path: input.into(),
                source: e.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn default_config_is_valid() {
        let config = OrchestratorConfig::documented_default();
        assert!(config.validate().is_ok());
        assert_eq!(config.scheduler.max_concurrent_tasks, 1);
        assert!(config.workspace.isolate_per_issue);
        assert!(!config.tracker.enabled);
    }

    #[test]
    fn default_config_matches_documented_defaults() {
        let config = OrchestratorConfig::default();
        assert_eq!(config, OrchestratorConfig::documented_default());
        assert_eq!(config.scheduler.max_concurrent_tasks, 1);
        assert_eq!(config.scheduler.default_timeout_seconds, 300);
        assert_eq!(config.agent.max_turns, 20);
        assert_eq!(config.workspace.root, PathBuf::from("./workspaces"));
        assert!(config.workspace.isolate_per_issue);
        assert_eq!(config.observability.log_level, "info");
    }

    #[test]
    fn validation_rejects_zero_concurrency() {
        let mut config = OrchestratorConfig::documented_default();
        config.scheduler.max_concurrent_tasks = 0;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ValidationError { .. })
        ));
    }

    #[test]
    fn validation_rejects_zero_timeout() {
        let mut config = OrchestratorConfig::documented_default();
        config.scheduler.default_timeout_seconds = 0;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ValidationError { .. })
        ));
    }

    #[test]
    fn validation_rejects_zero_max_turns() {
        let mut config = OrchestratorConfig::documented_default();
        config.agent.max_turns = 0;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ValidationError { field, .. }) if field == "agent.max_turns"
        ));
    }

    #[test]
    fn validation_rejects_unknown_prompt_placeholders() {
        for template in [
            "Issue {{issue.unknown}}",
            "Issue {{issue.title | upper}}",
            "Issue {{issue.title",
        ] {
            let mut config = OrchestratorConfig::documented_default();
            config.agent.prompt_template = template.to_string();
            assert!(matches!(
                config.validate(),
                Err(ConfigError::ValidationError {
                    field,
                    reason: _
                }) if field == "agent.prompt_template"
            ));
        }
    }

    #[test]
    fn loader_returns_default_when_no_candidates() {
        let loader = ConfigLoader::new();
        let loaded = loader.load().expect("load should succeed with defaults");
        assert!(loaded.source.is_none());
        assert_eq!(
            loaded.config.workspace.root,
            normalize_path("./workspaces").unwrap()
        );
        let mut expected = OrchestratorConfig::documented_default();
        expected.workspace.root = normalize_path("./workspaces").unwrap();
        assert_eq!(loaded.config, expected);
    }

    #[test]
    fn loader_applies_documented_defaults_for_omitted_sections() {
        let dir = tempdir().expect("create temp dir");

        let empty_path = dir.path().join("empty.toml");
        fs::write(&empty_path, "").unwrap();
        let loaded = ConfigLoader::new()
            .with_path(&empty_path)
            .load()
            .expect("empty config should use defaults");
        assert_eq!(loaded.config.scheduler, SchedulerConfig::default());
        assert!(loaded.config.workspace.isolate_per_issue);
        assert_eq!(loaded.config.observability.log_level, "info");
        assert_eq!(
            loaded.config.workspace.root,
            normalize_path("./workspaces").unwrap()
        );

        let partial_path = dir.path().join("partial.toml");
        fs::write(
            &partial_path,
            "[scheduler]\nmax_concurrent_tasks = 4\n[workspace]\nroot = \"relative/ws\"\n",
        )
        .unwrap();
        let loaded = ConfigLoader::new()
            .with_path(&partial_path)
            .load()
            .expect("partial config should fill defaults");
        assert_eq!(loaded.config.scheduler.max_concurrent_tasks, 4);
        assert_eq!(loaded.config.scheduler.default_timeout_seconds, 300);
        assert!(loaded.config.workspace.isolate_per_issue);
        assert_eq!(
            loaded.config.workspace.root,
            normalize_path("relative/ws").unwrap()
        );
        assert_eq!(loaded.config.observability.log_level, "info");
    }

    #[test]
    fn loader_preserves_explicit_false_and_other_overrides() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("override.toml");
        fs::write(
            &path,
            "[workspace]\nroot = \"/tmp/orc-override\"\nisolate_per_issue = false\n[observability]\nlog_level = \"debug\"\n",
        )
        .unwrap();
        let loaded = ConfigLoader::new()
            .with_path(&path)
            .load()
            .expect("explicit overrides should load");
        assert!(!loaded.config.workspace.isolate_per_issue);
        assert_eq!(loaded.config.observability.log_level, "debug");
        assert_eq!(loaded.config.scheduler, SchedulerConfig::default());
    }

    #[test]
    fn loader_expands_and_normalizes_workspace_root() {
        let var = if std::env::var("HOME").is_ok() {
            "HOME"
        } else {
            "PATH"
        };
        let value = std::env::var(var).expect("environment variable should exist");
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("config.toml");
        fs::write(
            &path,
            format!("[workspace]\nroot = \"${{{var}}}/orc-expanded-root\"\n"),
        )
        .unwrap();

        let loaded = ConfigLoader::new()
            .with_path(&path)
            .load()
            .expect("expanded config should load");
        assert_eq!(
            loaded.config.workspace.root,
            normalize_path(&format!("{value}/orc-expanded-root")).unwrap()
        );
        assert!(loaded.config.workspace.root.is_absolute());
    }

    #[test]
    fn loader_rejects_undefined_env_var_in_root() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("config.toml");
        fs::write(
            &path,
            "[workspace]\nroot = \"${__REJENTT_UNDEFINED_CONFIG_VAR__}/ws\"\n",
        )
        .unwrap();

        let result = ConfigLoader::new().with_path(&path).load();
        assert!(matches!(result, Err(ConfigError::UndefinedEnvVar { .. })));
    }

    #[test]
    fn loader_rejects_empty_expanded_root() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("config.toml");
        fs::write(&path, "[workspace]\nroot = \"${ROOT}\"\n").unwrap();

        let loader = ConfigLoader::new().with_path(&path);
        let lookup = |name: &str| (name == "ROOT").then(String::new);
        let result = loader.load_with_lookup(&lookup);
        assert!(matches!(
            result,
            Err(ConfigError::ValidationError { field, .. }) if field == "workspace.root"
        ));
    }

    #[test]
    fn reload_rejects_empty_expanded_root_and_preserves_last_good() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("config.toml");
        fs::write(&path, valid_toml()).unwrap();

        let mut loader = ConfigLoader::new().with_path(&path);
        let lookup = |name: &str| (name == "ROOT").then(String::new);
        let first = loader
            .reload_with_lookup(&lookup)
            .expect("initial config should load");
        assert_eq!(first.config.scheduler.max_concurrent_tasks, 2);

        fs::write(&path, "[workspace]\nroot = \"${ROOT}\"\n").unwrap();
        let result = loader.reload_with_lookup(&lookup);
        assert!(matches!(
            result,
            Err(ConfigError::ValidationError { field, .. }) if field == "workspace.root"
        ));
        let last_good = loader.last_good_or_default();
        assert_eq!(last_good.config.scheduler.max_concurrent_tasks, 2);
        assert_eq!(
            last_good.config.workspace.root,
            PathBuf::from("/tmp/orc-test-workspace")
        );
    }
    #[test]
    fn explicit_load_requires_existing_file() {
        let dir = tempdir().expect("create temp dir");
        let missing = dir.path().join("missing.toml");
        let result = ConfigLoader::new().load_explicit(&missing);
        assert!(matches!(result, Err(ConfigError::NotFound { .. })));
    }

    #[test]
    fn loader_does_not_fall_back_on_inaccessible_candidate() {
        let dir = tempdir().expect("create temp dir");
        let blocker = dir.path().join("blocker");
        fs::write(&blocker, "not a directory").unwrap();
        let higher_priority = blocker.join("config.toml");
        let lower_priority = dir.path().join("low.toml");
        fs::write(&lower_priority, valid_toml()).unwrap();

        let loader = ConfigLoader::new()
            .with_path(&higher_priority)
            .with_path(&lower_priority);
        let result = loader.load();
        assert!(matches!(result, Err(ConfigError::IoError { .. })));
    }

    fn valid_toml() -> String {
        r#"[scheduler]
max_concurrent_tasks = 2
default_timeout_seconds = 60
[workspace]
root = "/tmp/orc-test-workspace"
isolate_per_issue = true
[tracker]
enabled = false
[observability]
log_level = "info"
metrics_enabled = false"#
            .to_string()
    }

    #[test]
    fn loader_uses_first_existing_path() {
        let dir = tempdir().expect("create temp dir");
        let path1 = dir.path().join("nonexistent.toml");
        let path2 = dir.path().join("config.toml");
        fs::write(&path2, valid_toml()).unwrap();

        let loader = ConfigLoader::new().with_path(&path1).with_path(&path2);
        let loaded = loader.load().expect("load should find config");
        assert_eq!(loaded.source, Some(path2));
        assert_eq!(loaded.config.scheduler.max_concurrent_tasks, 2);
    }

    #[test]
    fn loader_invalid_toml_returns_parse_error() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("bad.toml");
        fs::write(&path, "not valid toml [[[").unwrap();

        let loader = ConfigLoader::new().with_path(&path);
        let result = loader.load();
        assert!(matches!(result, Err(ConfigError::ParseError { .. })));
    }

    #[test]
    fn loader_validation_error_returns_typed_error() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("invalid.toml");
        fs::write(
            &path,
            "[scheduler]\nmax_concurrent_tasks = 0\ndefault_timeout_seconds = 60\n",
        )
        .unwrap();

        let loader = ConfigLoader::new().with_path(&path);
        let result = loader.load();
        assert!(matches!(result, Err(ConfigError::ValidationError { .. })));
    }

    #[test]
    fn expand_env_vars_defined() {
        let path_value = std::env::var("PATH").expect("PATH should be set in test env");
        assert_eq!(expand_env_vars("$PATH").unwrap(), path_value);
    }

    #[test]
    fn expand_env_vars_preserves_delimiters() {
        let path_value = std::env::var("PATH").expect("PATH should be set in test env");
        assert_eq!(
            expand_env_vars("${PATH}").unwrap(),
            path_value,
            "braced variable at end of input"
        );
        assert_eq!(
            expand_env_vars("${PATH}/work").unwrap(),
            format!("{path_value}/work")
        );
        assert_eq!(
            expand_env_vars("$PATH/work").unwrap(),
            format!("{path_value}/work")
        );
        assert_eq!(
            expand_env_vars("prefix/${PATH}:$PATH").unwrap(),
            format!("prefix/{path_value}:{path_value}")
        );
    }

    #[test]
    fn expand_env_vars_rejects_unclosed_brace() {
        assert!(matches!(
            expand_env_vars("${PATH"),
            Err(ConfigError::UndefinedEnvVar { .. })
        ));
    }

    #[test]
    fn expand_env_vars_undefined() {
        assert!(matches!(
            expand_env_vars("$__REJENTT_UNDEFINED_TEST_VAR_XYZ__"),
            Err(ConfigError::UndefinedEnvVar { .. })
        ));
    }

    #[test]
    fn reload_preserves_last_good_on_failure() {
        let dir = tempdir().expect("create temp dir");
        let good_path = dir.path().join("good.toml");
        fs::write(&good_path, valid_toml()).unwrap();

        let mut loader = ConfigLoader::new().with_path(&good_path);
        let first = loader.load_and_update().expect("first load should succeed");
        assert_eq!(first.config.scheduler.max_concurrent_tasks, 2);

        // Corrupt the config file
        fs::write(&good_path, "not valid toml [[[").unwrap();

        let result = loader.reload();
        assert!(result.is_err());

        // Last good should still be available
        let last_good = loader.last_good_or_default();
        assert_eq!(last_good.config.scheduler.max_concurrent_tasks, 2);
    }

    #[test]
    fn reload_preserves_last_good_when_source_disappears() {
        let dir = tempdir().expect("create temp dir");
        let path = dir.path().join("config.toml");
        fs::write(&path, valid_toml()).unwrap();

        let mut loader = ConfigLoader::new().with_path(&path);
        let first = loader.load_and_update().expect("first load should succeed");
        assert_eq!(first.config.scheduler.max_concurrent_tasks, 2);

        fs::remove_file(&path).unwrap();
        let result = loader.reload();
        assert!(matches!(result, Err(ConfigError::NotFound { .. })));
        assert_eq!(
            loader
                .last_good_or_default()
                .config
                .scheduler
                .max_concurrent_tasks,
            2
        );

        fs::write(&path, valid_toml().replace("= 2", "= 5")).unwrap();
        let reloaded = loader.reload().expect("restored config should reload");
        assert_eq!(reloaded.config.scheduler.max_concurrent_tasks, 5);
        assert_eq!(reloaded.source, Some(path));
    }

    #[test]
    fn normalize_path_makes_relative_absolute() {
        let result = normalize_path("relative/path").unwrap();
        assert!(result.is_absolute());
        assert!(result.ends_with("relative/path"));
    }

    #[test]
    fn normalize_path_keeps_absolute() {
        let result = normalize_path("/absolute/path").unwrap();
        assert_eq!(result, PathBuf::from("/absolute/path"));
    }
    #[test]
    fn validation_rejects_unbounded_runtime_limits() {
        let mut config = OrchestratorConfig::documented_default();
        config.scheduler.max_concurrent_tasks = MAX_CONCURRENT_TASKS + 1;
        assert!(config.validate().is_err());
        let mut config = OrchestratorConfig::documented_default();
        config.scheduler.poll_interval_ms = u64::MAX;
        assert!(config.validate().is_err());
        let mut config = OrchestratorConfig::documented_default();
        config.scheduler.stall_timeout_seconds = u64::MAX;
        assert!(config.validate().is_err());
        let mut config = OrchestratorConfig::documented_default();
        config.agent.turn_timeout_seconds = u64::MAX;
        assert!(config.validate().is_err());
    }

    #[test]
    fn validation_rejects_overlapping_active_and_terminal_states() {
        let mut config = OrchestratorConfig::documented_default();
        config.tracker.terminal_states = vec!["Done".to_string()];
        config.tracker.active_states = vec!["done".to_string()];
        assert!(config.validate().is_err());
    }
    #[test]
    fn validation_rejects_unbounded_retries_and_blank_required_labels() {
        let mut config = OrchestratorConfig::documented_default();
        config.scheduler.max_retries = MAX_RETRIES + 1;
        assert!(config.validate().is_err());
        let mut config = OrchestratorConfig::documented_default();
        config.tracker.required_labels = vec![" ".to_string()];
        assert!(config.validate().is_err());
    }
    #[test]
    fn validation_rejects_completed_state_that_is_also_active() {
        let mut config = OrchestratorConfig::documented_default();
        config.tracker.completed_state = Some("TODO".to_string());
        assert!(config.validate().is_err());
    }
}
