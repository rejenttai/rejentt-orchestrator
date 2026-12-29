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
    /// Run the tracker-driven orchestration loop.
    Run {
        /// Run one poll cycle and drain dispatched work before exiting.
        once: bool,
        /// Stop after this many poll cycles, cancelling and draining active work.
        max_cycles: Option<u64>,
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
    /// Skip loading implicit configuration files and use documented defaults.
    pub no_config: bool,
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
        let mut config_path: Option<String> = None;
        let mut no_config = false;
        let mut command_name: Option<&str> = None;
        let mut goal: Option<String> = None;
        let mut max_actions: Option<u64> = None;
        let mut run_once = false;
        let mut max_cycles: Option<u64> = None;
        let mut i = 1;

        while i < argv.len() {
            let token = argv[i].as_str();
            match token {
                "--verbose" | "-v" => {
                    verbose = true;
                }
                "--config" | "-c" => {
                    if no_config || config_path.is_some() {
                        return Err(CliError::InvalidArguments {
                            message: "--config cannot be combined with --no-config or repeated"
                                .to_string(),
                        });
                    }
                    let value = Self::option_value(argv, i, token)?;
                    config_path = Some(value.to_string());
                    i += 1;
                }
                "--no-config" => {
                    if config_path.is_some() || no_config {
                        return Err(CliError::InvalidArguments {
                            message: "--no-config cannot be combined with --config or repeated"
                                .to_string(),
                        });
                    }
                    no_config = true;
                }
                "task" => {
                    Self::set_command(&mut command_name, "task")?;
                }
                "run" => {
                    Self::set_command(&mut command_name, "run")?;
                }
                "models" => {
                    Self::set_command(&mut command_name, "models")?;
                }
                "--once" => {
                    if command_name != Some("run") {
                        return Err(CliError::InvalidArguments {
                            message: "--once is only valid for the run command".to_string(),
                        });
                    }
                    if run_once {
                        return Err(CliError::InvalidArguments {
                            message: "--once may only be provided once".to_string(),
                        });
                    }
                    run_once = true;
                }
                "--max-cycles" => {
                    if command_name != Some("run") {
                        return Err(CliError::InvalidArguments {
                            message: "--max-cycles is only valid for the run command".to_string(),
                        });
                    }
                    if max_cycles.is_some() {
                        return Err(CliError::InvalidArguments {
                            message: "--max-cycles may only be provided once".to_string(),
                        });
                    }
                    let value = Self::option_value(argv, i, token)?;
                    let parsed = value
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments {
                            message: "--max-cycles must be a number".to_string(),
                        })?;
                    if parsed == 0 {
                        return Err(CliError::InvalidArguments {
                            message: "--max-cycles must be at least 1".to_string(),
                        });
                    }
                    max_cycles = Some(parsed);
                    i += 1;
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
                    if goal.is_some() {
                        return Err(CliError::InvalidArguments {
                            message: "--goal may only be provided once".to_string(),
                        });
                    }
                    let value = Self::option_value(argv, i, token)?;
                    goal = Some(value.to_string());
                    i += 1;
                }
                "--max-actions" => {
                    if command_name != Some("task") {
                        return Err(CliError::InvalidArguments {
                            message: "--max-actions is only valid for the task command".to_string(),
                        });
                    }
                    if max_actions.is_some() {
                        return Err(CliError::InvalidArguments {
                            message: "--max-actions may only be provided once".to_string(),
                        });
                    }
                    let value = Self::option_value(argv, i, token)?;
                    let parsed = value
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments {
                            message: "--max-actions must be a number".to_string(),
                        })?;
                    if parsed == 0 {
                        return Err(CliError::InvalidArguments {
                            message: "--max-actions must be at least 1".to_string(),
                        });
                    }
                    max_actions = Some(parsed);
                    i += 1;
                }
                other => {
                    return Err(CliError::InvalidArguments {
                        message: format!("unknown argument: {other}"),
                    });
                }
            }
            i += 1;
        }

        if run_once && max_cycles.is_some() {
            return Err(CliError::InvalidArguments {
                message: "--once cannot be combined with --max-cycles".to_string(),
            });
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
            Some("run") => Command::Run {
                once: run_once,
                max_cycles,
            },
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
            no_config,
        })
    }

    /// Returns the value following an option token, rejecting missing values
    /// and values that look like another option.
    fn option_value<'a>(
        argv: &'a [String],
        index: usize,
        option: &str,
    ) -> Result<&'a str, CliError> {
        let Some(value) = argv.get(index + 1) else {
            return Err(CliError::InvalidArguments {
                message: format!("{option} requires a value"),
            });
        };
        if value.is_empty() || value.starts_with('-') {
            return Err(CliError::InvalidArguments {
                message: format!("{option} requires a value"),
            });
        }
        Ok(value.as_str())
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
    ///
    /// Actions are counted only after shutdown, goal, and budget validation
    /// pass; invalid invocations record an error without counting an action.
    pub fn run(&mut self) -> ExitCodeKind {
        if self.shutdown_requested {
            return ExitCodeKind::Shutdown;
        }
        match &self.args.command {
            Command::Task { goal, max_actions } => {
                if goal.is_empty() {
                    self.accounting.record_error();
                    return ExitCodeKind::UsageError;
                }
                if *max_actions == 0 {
                    self.accounting.record_error();
                    return ExitCodeKind::UsageError;
                }
                self.accounting.execute_action();
                ExitCodeKind::Success
            }
            Command::Run { .. } | Command::Models => {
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
            no_config: false,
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
    fn parse_task_with_explicit_action_limit() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "ok".to_string(),
            "--verbose".to_string(),
            "--max-actions".to_string(),
            "3".to_string(),
        ])
        .unwrap();
        assert!(args.verbose);
        match args.command {
            Command::Task { goal, max_actions } => {
                assert_eq!(goal, "ok");
                assert_eq!(max_actions, 3);
            }
            _ => panic!("expected Task command"),
        }
    }

    #[test]
    fn parse_rejects_unknown_task_option() {
        let result = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "ok".to_string(),
            "--typo".to_string(),
        ]);
        assert!(matches!(result, Err(CliError::InvalidArguments { .. })));
    }

    #[test]
    fn parse_rejects_missing_option_value() {
        for argv in [
            vec!["rejentt", "task", "--goal"],
            vec!["rejentt", "task", "--goal", "--max-actions", "5"],
            vec!["rejentt", "task", "--goal", "ok", "--config"],
            vec!["rejentt", "task", "--goal", "ok", "--config", "--verbose"],
        ] {
            let args: Vec<String> = argv.into_iter().map(str::to_string).collect();
            let result = CliApp::parse_args(&args);
            assert!(
                matches!(result, Err(CliError::InvalidArguments { .. })),
                "expected invalid arguments for {args:?}"
            );
        }
    }

    #[test]
    fn parse_rejects_multiple_subcommands() {
        for argv in [
            vec!["rejentt", "models", "version"],
            vec!["rejentt", "task", "--goal", "ok", "models"],
        ] {
            let args: Vec<String> = argv.into_iter().map(str::to_string).collect();
            let result = CliApp::parse_args(&args);
            assert!(
                matches!(result, Err(CliError::InvalidArguments { .. })),
                "expected invalid arguments for {args:?}"
            );
        }
    }

    #[test]
    fn parse_rejects_zero_max_actions() {
        let result = CliApp::parse_args(&[
            "rejentt".to_string(),
            "task".to_string(),
            "--goal".to_string(),
            "ok".to_string(),
            "--max-actions".to_string(),
            "0".to_string(),
        ]);
        assert!(matches!(result, Err(CliError::InvalidArguments { .. })));
    }

    #[test]
    fn run_invalid_task_does_not_count_action() {
        let mut app = CliApp::new(CliArgs {
            command: Command::Task {
                goal: "".to_string(),
                max_actions: 5,
            },
            verbose: false,
            config_path: None,
            no_config: false,
        });
        let code = app.run();
        assert_eq!(code, ExitCodeKind::UsageError);
        assert_eq!(app.accounting().errors, 1);
        assert_eq!(app.accounting().actions_executed, 0);
    }

    #[test]
    fn run_shutdown_does_not_count_action() {
        let mut app = CliApp::new(CliArgs {
            command: Command::Task {
                goal: "do something".to_string(),
                max_actions: 5,
            },
            verbose: false,
            config_path: None,
            no_config: false,
        });
        app.request_shutdown();
        let code = app.run();
        assert_eq!(code, ExitCodeKind::Shutdown);
        assert_eq!(app.accounting().actions_executed, 0);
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
            no_config: false,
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
            no_config: false,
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
            no_config: false,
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
    fn parse_run_command_with_bounds() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "run".to_string(),
            "--once".to_string(),
        ])
        .unwrap();
        assert_eq!(
            args.command,
            Command::Run {
                once: true,
                max_cycles: None
            }
        );
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "run".to_string(),
            "--max-cycles".to_string(),
            "4".to_string(),
        ])
        .unwrap();
        assert_eq!(
            args.command,
            Command::Run {
                once: false,
                max_cycles: Some(4)
            }
        );
    }

    #[test]
    fn parse_run_rejects_invalid_flags() {
        for argv in [
            vec!["rejentt", "run", "--max-cycles", "0"],
            vec!["rejentt", "task", "--goal", "x", "--once"],
            vec!["rejentt", "run", "--once", "--once"],
            vec!["rejentt", "run", "--max-cycles", "2", "--max-cycles", "3"],
        ] {
            let args: Vec<String> = argv.into_iter().map(str::to_string).collect();
            assert!(matches!(
                CliApp::parse_args(&args),
                Err(CliError::InvalidArguments { .. })
            ));
        }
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
    #[test]
    fn parse_run_options_and_reject_conflicting_limits() {
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "run".to_string(),
            "--once".to_string(),
        ])
        .unwrap();
        assert!(matches!(
            args.command,
            Command::Run {
                once: true,
                max_cycles: None
            }
        ));
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "run".to_string(),
            "--max-cycles".to_string(),
            "3".to_string(),
        ])
        .unwrap();
        assert!(matches!(
            args.command,
            Command::Run {
                once: false,
                max_cycles: Some(3)
            }
        ));
        let result = CliApp::parse_args(&[
            "rejentt".to_string(),
            "run".to_string(),
            "--once".to_string(),
            "--max-cycles".to_string(),
            "3".to_string(),
        ]);
        assert!(matches!(result, Err(CliError::InvalidArguments { .. })));
        let args = CliApp::parse_args(&[
            "rejentt".to_string(),
            "run".to_string(),
            "--no-config".to_string(),
            "--once".to_string(),
        ])
        .unwrap();
        assert!(args.no_config);
        assert!(args.config_path.is_none());
    }
}
