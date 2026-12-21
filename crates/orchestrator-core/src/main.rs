//! Rejentt Orchestrator command-line binary.
//!
//! Wraps the library CLI parser and provides a runnable experimental entry
//! point for version checks and bounded task smoke runs.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use orchestrator_core::cli::{CliApp, Command, ExitCodeKind};
use orchestrator_core::config::ConfigLoader;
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
        println!("rejentt {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::from(ExitCodeKind::Success as u8);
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
    }
}
