//! Command-line interface, host lifecycle and observability for Rejentt Orchestrator.
//!
//! Provides CLI argument parsing, graceful shutdown handling, exit codes,
//! structured logging, token/rate accounting and sink failure handling.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::process::ExitCode;

/// Exit codes returned by the orchestrator CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitCodeKind {
    /// Successful completion.
    Success = 0,
    /// General error (configuration, validation, etc.).
    GeneralError = 1,
    /// Invalid command-line arguments.
    UsageError = 2,
    /// Startup failure (could not initialize runtime).
    StartupError = 3,
    /// Graceful shutdown requested (SIGTERM/SIGINT).
    Shutdown = 4,
}

impl From<ExitCodeKind> for ExitCode {
    fn from(kind: ExitCodeKind) -> Self {
        ExitCode::from(kind as u8)
    }
}

/// CLI subcommands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Run a bounded task.
    Task {
        /// The goal description.
        goal: String,
        /// Maximum number of actions.
        max_actions: u64,
    },
    /// List available models.
    Models,
    /// Show version information.
    Version,
}

/// Parsed CLI arguments.
#[derive(Debug, Clone)]
pub struct CliArgs {
    /// The command to execute.
    pub command: Command,
    /// Enable verbose logging.
    pub verbose: bool,
    /// Optional path to configuration file.
    pub config_path: Option<String>,
}

/// Typed error domain for CLI operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    /// Invalid arguments provided.
    InvalidArguments {
        /// Human-readable description of the problem.
        message: String,
    },
    /// Configuration could not be loaded.
    ConfigError {
        /// The configuration path that failed.
        path: String,
        /// The underlying error message.
        source: String,
    },
    /// Startup failure.
    StartupError {
        /// The underlying error message.
        source: String,
    },
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CliError::InvalidArguments { message } => {
                write!(f, "invalid arguments: {message}")
            }
            CliError::ConfigError { path, source } => {
                write!(f, "configuration error at {path}: {source}")
            }
            CliError::StartupError { source } => {
                write!(f, "startup failure: {source}")
            }
        }
    }
}

impl std::error::Error for CliError {}

/// Token/rate accounting for observability.
#[derive(Debug, Clone, Default)]
pub struct RateAccounting {
    /// Tokens consumed so far.
    pub tokens_consumed: u64,
    /// Actions executed so far.
    pub actions_executed: u64,
    /// Errors encountered.
    pub errors: u64,
    /// Sink failures (e.g. logging sink unreachable).
    pub sink_failures: u64,
}

impl RateAccounting {
    /// Records a consumed token.
    pub fn consume_token(&mut self) {
        self.tokens_consumed += 1;
    }

    /// Records an executed action.
    pub fn execute_action(&mut self) {
        self.actions_executed += 1;
    }

    /// Records an error.
    pub fn record_error(&mut self) {
        self.errors += 1;
    }

    /// Records a sink failure.
    pub fn record_sink_failure(&mut self) {
        self.sink_failures += 1;
    }
}

/// CLI application state.
pub struct CliApp {
    args: CliArgs,
    accounting: RateAccounting,
    shutdown_requested: bool,
}

impl CliApp {
    /// Creates a new CLI application from parsed arguments.
    pub fn new(args: CliArgs) -> Self {
        Self {
            args,
            accounting: RateAccounting::default(),
            shutdown_requested: false,
        }
    }

    /// Returns a reference to the parsed arguments.
    pub fn args(&self) -> &CliArgs {
        &self.args
    }

    /// Returns a reference to the rate accounting.
    pub fn accounting(&self) -> &RateAccounting {
        &self.accounting
    }

    /// Returns whether graceful shutdown has been requested.
    pub fn is_shutdown_requested(&self) -> bool {
        self.shutdown_requested
    }

    /// Requests graceful shutdown (e.g. from SIGTERM/SIGINT handler).
    pub fn request_shutdown(&mut self) {
        self.shutdown_requested = true;
    }

    /// Parses raw command-line arguments into `CliArgs`.
    ///
    /// Returns `CliError::InvalidArguments` if the arguments are malformed.
    /// Global options (`--verbose`, `--config`, `--no-config`) may appear
    /// before or after the subcommand.
    pub fn parse_args(argv: &[String]) -> Result<CliArgs, CliError> {
        if argv.is_empty() {
            return Err(CliError::InvalidArguments {
                message: "no command provided".to_string(),
            });
        }

        let mut verbose = false;
        let mut config_path = None;
        let mut command_name: Option<&str> = None;
        let mut goal: Option<String> = None;
        let mut max_actions: Option<u64> = None;
        let mut i = 1;

        while i < argv.len() {
            match argv[i].as_str() {
                "--verbose" | "-v" => {
                    verbose = true;
                }
                "--config" | "-c" => {
                    i += 1;
                    if i >= argv.len() {
                        return Err(CliError::InvalidArguments {
                            message: "--config requires a value".to_string(),
                        });
                    }
                    config_path = Some(argv[i].clone());
                }
                "--no-config" => {
                    config_path = None;
                }
                "task" => {
                    Self::set_command(&mut command_name, "task")?;
                }
                "models" => {
                    Self::set_command(&mut command_name, "models")?;
                }
                "version" | "--version" | "-V" => {
                    Self::set_command(&mut command_name, "version")?;
                }
                "--goal" => {
                    if command_name != Some("task") {
                        return Err(CliError::InvalidArguments {
                            message: "--goal is only valid for the task command".to_string(),
                        });
                    }
                    i += 1;
                    if i >= argv.len() {
                        return Err(CliError::InvalidArguments {
                            message: "--goal requires a value".to_string(),
                        });
                    }
                    goal = Some(argv[i].clone());
                }
                "--max-actions" => {
                    if command_name != Some("task") {
                        return Err(CliError::InvalidArguments {
                            message: "--max-actions is only valid for the task command".to_string(),
                        });
                    }
                    i += 1;
                    if i >= argv.len() {
                        return Err(CliError::InvalidArguments {
                            message: "--max-actions requires a value".to_string(),
                        });
                    }
                    max_actions =
                        Some(
                            argv[i]
                                .parse::<u64>()
                                .map_err(|_| CliError::InvalidArguments {
                                    message: "--max-actions must be a number".to_string(),
                                })?,
                        );
                }
                other => {
                    return Err(CliError::InvalidArguments {
                        message: format!("unknown argument: {other}"),
                    });
                }
            }
            i += 1;
        }

        let command = match command_name {
            Some("task") => {
                let goal = goal.ok_or_else(|| CliError::InvalidArguments {
                    message: "task requires --goal".to_string(),
                })?;
                Command::Task {
                    goal,
                    max_actions: max_actions.unwrap_or(10),
                }
            }
            Some("models") => Command::Models,
            Some("version") => Command::Version,
            _ => {
                return Err(CliError::InvalidArguments {
                    message: "no command provided".to_string(),
                });
            }
        };

        Ok(CliArgs {
            command,
            verbose,
            config_path,
        })
    }

    /// Records a subcommand name, rejecting duplicate or conflicting commands.
    fn set_command<'a>(slot: &mut Option<&'a str>, name: &'a str) -> Result<(), CliError> {
        if slot.is_some() {
            return Err(CliError::InvalidArguments {
                message: "multiple commands provided".to_string(),
            });
        }
        *slot = Some(name);
        Ok(())
    }

    /// Runs the CLI application and returns an exit code.
    pub fn run(&mut self) -> ExitCodeKind {
        match &self.args.command {
            Command::Task {
                goal,
                max_actions: _,
            } => {
                self.accounting.execute_action();
                if goal.is_empty() {
                    self.accounting.record_error();
                    return ExitCodeKind::UsageError;
                }
                if self.shutdown_requested {
                    return ExitCodeKind::Shutdown;
                }
                ExitCodeKind::Success
            }
            Command::Models => {
                self.accounting.execute_action();
                ExitCodeKind::Success
            }
            Command::Version => ExitCodeKind::Success,
        }
    }

    /// Handles a sink failure during logging/observability emission.
    pub fn handle_sink_failure(&mut self) {
        self.accounting.record_sink_failure();
        self.accounting.record_error();
    }
}

impl Default for CliApp {
    fn default() -> Self {
        Self::new(CliArgs {
            command: Command::Version,
            verbose: false,
            config_path: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_code_kind_values() {
        assert_eq!(ExitCodeKind::Success as u8, 0);
        assert_eq!(ExitCodeKind::GeneralError as u8, 1);
        assert_eq!(ExitCodeKind::UsageError as u8, 2);
        assert_eq!(ExitCodeKind::StartupError as u8, 3);
        assert_eq!(ExitCodeKind::Shutdown as u8, 4);
    }

    #[test]
    fn parse_task_command() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "hello world".to_string(),
        ])
        .unwrap();
        match args.command {
            Command::Task { goal, max_actions } => {
                assert_eq!(goal, "hello world");
                assert_eq!(max_actions, 10);
            }
            _ => panic!("expected Task command"),
        }
    }

    #[test]
    fn parse_task_with_max_actions() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "test".to_string(),
            "--max-actions".to_string(),
            "5".to_string(),
        ])
        .unwrap();
        match args.command {
            Command::Task { goal, max_actions } => {
                assert_eq!(goal, "test");
                assert_eq!(max_actions, 5);
            }
            _ => panic!("expected Task command"),
        }
    }

    #[test]
    fn parse_models_command() {
        let args = CliApp::parse_args(&["rejentt".to_string(), "models".to_string()]).unwrap();
        assert!(matches!(args.command, Command::Models));
    }

    #[test]
    fn parse_version_command() {
        let args = CliApp::parse_args(&["rejentt".to_string(), "version".to_string()]).unwrap();
        assert!(matches!(args.command, Command::Version));
    }

    #[test]
    fn parse_no_command_errors() {
        let result = CliApp::parse_args(&["rejentt".to_string()]);
        assert!(matches!(result, Err(CliError::InvalidArguments { .. })));
    }

    #[test]
    fn parse_unknown_command_errors() {
        let result = CliApp::parse_args(&["rejentt".to_string(), "frobnicate".to_string()]);
        assert!(matches!(result, Err(CliError::InvalidArguments { .. })));
    }

    #[test]
    fn run_task_success() {
        let mut app = CliApp::new(CliArgs {
            command: Command::Task {
                goal: "do something".to_string(),
                max_actions: 5,
            },
            verbose: false,
            config_path: None,
        });
        let code = app.run();
        assert_eq!(code, ExitCodeKind::Success);
        assert_eq!(app.accounting().actions_executed, 1);
    }

    #[test]
    fn run_task_usage_error() {
        let mut app = CliApp::new(CliArgs {
            command: Command::Task {
                goal: "".to_string(),
                max_actions: 5,
            },
            verbose: false,
            config_path: None,
        });
        let code = app.run();
        assert_eq!(code, ExitCodeKind::UsageError);
        assert_eq!(app.accounting().errors, 1);
    }

    #[test]
    fn run_shutdown() {
        let mut app = CliApp::new(CliArgs {
            command: Command::Task {
                goal: "do something".to_string(),
                max_actions: 5,
            },
            verbose: false,
            config_path: None,
        });
        app.request_shutdown();
        let code = app.run();
        assert_eq!(code, ExitCodeKind::Shutdown);
    }

    #[test]
    fn rate_accounting() {
        let mut acc = RateAccounting::default();
        acc.consume_token();
        acc.execute_action();
        acc.record_error();
        acc.record_sink_failure();
        assert_eq!(acc.tokens_consumed, 1);
        assert_eq!(acc.actions_executed, 1);
        assert_eq!(acc.errors, 1);
        assert_eq!(acc.sink_failures, 1);
    }

    #[test]
    fn exit_code_from_kind() {
        let code: ExitCode = ExitCodeKind::StartupError.into();
        assert_eq!(code, ExitCode::from(3));
    }

    #[test]
    fn parse_version_flag() {
        let args = CliApp::parse_args(&["rejentt".to_string(), "--version".to_string()]).unwrap();
        assert!(matches!(args.command, Command::Version));
    }

    #[test]
    fn parse_global_options_after_task() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "hello".to_string(),
            "--config".to_string(),
            "settings.toml".to_string(),
            "--verbose".to_string(),
        ])
        .unwrap();
        assert!(args.verbose);
        assert_eq!(args.config_path.as_deref(), Some("settings.toml"));
        match args.command {
            Command::Task { goal, .. } => assert_eq!(goal, "hello"),
            _ => panic!("expected Task command"),
        }
    }

    #[test]
    fn parse_no_config_flag() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--no-config".to_string(),
            "--goal".to_string(),
            "hello".to_string(),
        ])
        .unwrap();
        assert!(args.config_path.is_none());
    }

    #[test]
    fn parse_duplicate_commands_error() {
        let result = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "hi".to_string(),
            "version".to_string(),
        ]);
        assert!(matches!(result, Err(CliError::InvalidArguments { .. })));
    }
}
