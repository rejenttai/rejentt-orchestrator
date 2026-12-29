//! Rejentt Orchestrator command-line binary.
//!
//! Provides version output, the compatibility bounded task smoke command,
//! and the tracker-driven `run` command wired to the real orchestration
//! runtime. Safe Rust only.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use orchestrator_core::cli::{CliApp, Command, ExitCodeKind};
use orchestrator_core::config::{ConfigLoader, LoadedConfig};
use orchestrator_core::orchestrator::{OrchestratorRuntime, RuntimeOptions};
use std::io::{self, BufRead};
use std::process::ExitCode;

fn main() -> ExitCode {
    let argv: Vec<String> = match std::env::args_os()
        .map(|arg| arg.into_string())
        .collect::<Result<Vec<String>, _>>()
    {
        Ok(argv) => argv,
        Err(_) => {
            eprintln!("error: command-line arguments must be valid UTF-8");
            return ExitCode::from(ExitCodeKind::UsageError as u8);
        }
    };
    let args = match CliApp::parse_args(&argv) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::from(ExitCodeKind::UsageError as u8);
        }
    };

    let mut app = CliApp::new(args);
    if matches!(app.args().command, Command::Version) {
        println!("rejentt-orchestrator {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::from(ExitCodeKind::Success as u8);
    }

    if let Command::Run { once, max_cycles } = app.args().command.clone() {
        let loaded = match load_run_config(app.args().config_path.as_deref(), app.args().no_config)
        {
            Ok(loaded) => loaded,
            Err(message) => {
                eprintln!("error: {message}");
                return ExitCode::from(ExitCodeKind::StartupError as u8);
            }
        };
        return run_orchestrator(loaded, once, max_cycles);
    }

    if let Some(path) = app.args().config_path.as_deref()
        && let Err(err) = ConfigLoader::new().load_explicit(path)
    {
        eprintln!("error: {err}");
        return ExitCode::from(ExitCodeKind::GeneralError as u8);
    }

    let exit_code = app.run();
    if exit_code != ExitCodeKind::Success {
        eprintln!("Task outcome: failed");
        return ExitCode::from(exit_code as u8);
    }

    match &app.args().command {
        Command::Task { goal, max_actions } => {
            let stdin = io::stdin();
            let mut reader = stdin.lock();
            let mut completed = false;
            let mut actions = 0u64;
            let mut line = String::new();
            while actions < *max_actions {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(err) => {
                        eprintln!("error: failed to read action: {err}");
                        return ExitCode::from(ExitCodeKind::GeneralError as u8);
                    }
                }
                actions += 1;
                let action = line.trim();
                println!("Action: {action}");
                if action.eq_ignore_ascii_case("complete")
                    || action.to_ascii_lowercase().starts_with("complete ")
                {
                    completed = true;
                    break;
                }
            }
            println!("Task: {goal}");
            if completed {
                println!("Task outcome: succeeded");
                ExitCode::from(ExitCodeKind::Success as u8)
            } else {
                println!("Task outcome: failed");
                ExitCode::from(ExitCodeKind::GeneralError as u8)
            }
        }
        Command::Models => {
            println!("No model providers configured.");
            ExitCode::SUCCESS
        }
        Command::Version => ExitCode::SUCCESS,
        Command::Run { .. } => ExitCode::from(ExitCodeKind::GeneralError as u8),
    }
}

fn load_run_config(explicit: Option<&str>, no_config: bool) -> Result<LoadedConfig, String> {
    let loader = ConfigLoader::new();
    let result = if no_config {
        ConfigLoader::new().load()
    } else {
        match explicit {
            Some(path) => loader.load_explicit(path),
            None => ConfigLoader::new().with_path("rejentt.toml").load(),
        }
    };
    result.map_err(|error| error.to_string())
}

fn run_orchestrator(loaded: LoadedConfig, once: bool, max_cycles: Option<u64>) -> ExitCode {
    if let Some(source) = &loaded.source {
        eprintln!("[rejentt] loaded configuration from {}", source.display());
    }
    let mut runtime = match OrchestratorRuntime::from_config(loaded.config) {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(ExitCodeKind::StartupError as u8);
        }
    };
    let options = RuntimeOptions {
        once,
        max_cycles,
        shutdown: None,
        drain_timeout_seconds: 30,
    };
    match runtime.run(options) {
        Ok(report) => {
            println!("Run summary: {}", report.summary());
            if report.terminal_failures > 0
                || report.pending_after_drain > 0
                || report.state_update_failures > 0
            {
                println!("Run outcome: failed");
                ExitCode::from(ExitCodeKind::GeneralError as u8)
            } else {
                println!("Run outcome: succeeded");
                ExitCode::from(ExitCodeKind::Success as u8)
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(ExitCodeKind::GeneralError as u8)
        }
    }
}
