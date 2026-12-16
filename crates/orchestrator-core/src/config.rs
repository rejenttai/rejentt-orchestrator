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

/// Scheduler configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SchedulerConfig {
    /// Maximum number of concurrent tasks (bounded, >= 1).
    #[serde(default = "default_max_concurrent_tasks")]
    pub max_concurrent_tasks: usize,
    /// Default task timeout in seconds.
    #[serde(default = "default_timeout_seconds")]
    pub default_timeout_seconds: u64,
}

/// Workspace configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceConfig {
    /// Root directory for isolated per-issue workspaces.
    #[serde(default = "default_workspace_root")]
    pub root: PathBuf,
    /// Whether to isolate each issue in its own workspace directory.
    #[serde(default)]
    pub isolate_per_issue: bool,
}

/// Tracker adapter configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TrackerConfig {
    /// Whether tracker integration is enabled.
    #[serde(default)]
    pub enabled: bool,
    /// Optional base URL for the external tracker.
    #[serde(default)]
    pub base_url: Option<String>,
}

/// Observability configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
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

fn default_workspace_root() -> PathBuf {
    PathBuf::from("./workspaces")
}

fn default_log_level() -> String {
    "info".to_string()
}

impl OrchestratorConfig {
    /// Returns the documented default configuration.
    pub fn documented_default() -> Self {
        Self {
            scheduler: SchedulerConfig {
                max_concurrent_tasks: default_max_concurrent_tasks(),
                default_timeout_seconds: default_timeout_seconds(),
            },
            workspace: WorkspaceConfig {
                root: default_workspace_root(),
                isolate_per_issue: true,
            },
            tracker: TrackerConfig {
                enabled: false,
                base_url: None,
            },
            observability: ObservabilityConfig {
                log_level: default_log_level(),
                metrics_enabled: false,
            },
        }
    }

    /// Validates the configuration, returning typed errors for any invalid field.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.scheduler.max_concurrent_tasks == 0 {
            return Err(ConfigError::ValidationError {
                field: "scheduler.max_concurrent_tasks".to_string(),
                reason: "must be >= 1".to_string(),
            });
        }
        if self.scheduler.default_timeout_seconds == 0 {
            return Err(ConfigError::ValidationError {
                field: "scheduler.default_timeout_seconds".to_string(),
                reason: "must be >= 1 second".to_string(),
            });
        }
        if self.workspace.root.as_os_str().is_empty() {
            return Err(ConfigError::ValidationError {
                field: "workspace.root".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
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

    /// Loads configuration from the first existing candidate path.
    ///
    /// Returns the loaded config and its source path. If no candidate exists,
    /// returns the documented default configuration with no source.
    pub fn load(&self) -> Result<LoadedConfig, ConfigError> {
        for path in &self.candidate_paths {
            if path.exists() {
                let content = std::fs::read_to_string(path).map_err(|e| ConfigError::IoError {
                    path: path.clone(),
                    source: e.to_string(),
                })?;
                let config: OrchestratorConfig =
                    toml::from_str(&content).map_err(|e| ConfigError::ParseError {
                        path: path.clone(),
                        source: e.to_string(),
                    })?;
                config.validate()?;
                return Ok(LoadedConfig {
                    config,
                    source: Some(path.clone()),
                });
            }
        }

        // No candidate found: return documented defaults.
        Ok(LoadedConfig {
            config: OrchestratorConfig::documented_default(),
            source: None,
        })
    }

    /// Loads configuration and updates last_good on success.
    /// On failure, returns the error and preserves the previous last_good.
    pub fn load_and_update(&mut self) -> Result<LoadedConfig, ConfigError> {
        let loaded = self.load()?;
        loaded.config.validate()?;
        self.last_good = Some(loaded.clone());
        Ok(loaded)
    }

    /// Reloads configuration. On failure, returns the error and preserves
    /// the last good configuration in `last_good`.
    pub fn reload(&mut self) -> Result<LoadedConfig, ConfigError> {
        match self.load() {
            Ok(loaded) => {
                self.last_good = Some(loaded.clone());
                Ok(loaded)
            }
            Err(e) => Err(e),
        }
    }

    /// Returns the last good configuration if available, otherwise defaults.
    pub fn last_good_or_default(&self) -> LoadedConfig {
        self.last_good.clone().unwrap_or_else(|| LoadedConfig {
            config: OrchestratorConfig::documented_default(),
            source: None,
        })
    }
}

/// Expands environment variable references in a string.
///
/// Supports ${VAR} and $VAR forms. Undefined variables produce a
/// ConfigError::UndefinedEnvVar.
pub fn expand_env_vars(input: &str) -> Result<String, ConfigError> {
    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch == '$' {
            if let Some('{') = chars.peek() {
                chars.next(); // consume '{'
                let var: String = chars.by_ref().take_while(|&c| c != '}').collect();
                if chars.next().is_none() {
                    return Err(ConfigError::UndefinedEnvVar { var });
                }
                match std::env::var(&var) {
                    Ok(value) => result.push_str(&value),
                    Err(_) => return Err(ConfigError::UndefinedEnvVar { var }),
                }
            } else if let Some(c) = chars.peek() {
                if c.is_alphanumeric() || *c == '_' {
                    let var: String = chars
                        .by_ref()
                        .take_while(|c| c.is_alphanumeric() || *c == '_')
                        .collect();
                    match std::env::var(&var) {
                        Ok(value) => result.push_str(&value),
                        Err(_) => return Err(ConfigError::UndefinedEnvVar { var }),
                    }
                } else {
                    result.push('$');
                }
            } else {
                result.push('$');
            }
        } else {
            result.push(ch);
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

    fn temp_dir() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("orc-config-test-{}", std::process::id()))
    }

    #[test]
    fn default_config_is_valid() {
        let config = OrchestratorConfig::documented_default();
        assert!(config.validate().is_ok());
        assert_eq!(config.scheduler.max_concurrent_tasks, 1);
        assert!(config.workspace.isolate_per_issue);
        assert!(!config.tracker.enabled);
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
    fn loader_returns_default_when_no_candidates() {
        let loader = ConfigLoader::new();
        let loaded = loader.load().expect("load should succeed with defaults");
        assert!(loaded.source.is_none());
        assert_eq!(loaded.config, OrchestratorConfig::documented_default());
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
        let dir = temp_dir();
        fs::create_dir_all(&dir).unwrap();
        let path1 = dir.join("nonexistent.toml");
        let path2 = dir.join("config.toml");
        fs::write(&path2, valid_toml()).unwrap();

        let loader = ConfigLoader::new().with_path(&path1).with_path(&path2);
        let loaded = loader.load().expect("load should find config");
        assert_eq!(loaded.source, Some(path2));
        assert_eq!(loaded.config.scheduler.max_concurrent_tasks, 2);
    }

    #[test]
    fn loader_invalid_toml_returns_parse_error() {
        let dir = temp_dir();
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("bad.toml");
        fs::write(&path, "not valid toml [[[").unwrap();

        let loader = ConfigLoader::new().with_path(&path);
        let result = loader.load();
        assert!(matches!(result, Err(ConfigError::ParseError { .. })));
    }

    #[test]
    fn loader_validation_error_returns_typed_error() {
        let dir = temp_dir();
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("invalid.toml");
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
    fn expand_env_vars_undefined() {
        assert!(matches!(
            expand_env_vars("$__ORC_UNDEFINED_TEST_VAR_XYZ__"),
            Err(ConfigError::UndefinedEnvVar { .. })
        ));
    }

    #[test]
    fn reload_preserves_last_good_on_failure() {
        let dir = temp_dir();
        fs::create_dir_all(&dir).unwrap();
        let good_path = dir.join("good.toml");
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
}
