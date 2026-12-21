//! Smoke tests for the experimental `rejentt` command-line binary.

#![forbid(unsafe_code)]

use std::io::Write;
use std::process::{Command, Stdio};

#[test]
fn binary_version_flag_prints_version() {
    let output = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .arg("--version")
        .output()
        .expect("run rejentt --version");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.to_lowercase().contains("rejentt"));
    assert!(!stdout.trim().is_empty());
}

#[test]
fn binary_task_smoke_completes() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .args([
            "task",
            "--no-config",
            "--goal",
            "Smoke test",
            "--max-actions",
            "1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rejentt task");
    {
        let stdin = child.stdin.as_mut().expect("stdin is piped");
        stdin
            .write_all(b"complete Smoke test passed\n")
            .expect("write action");
    }
    let output = child.wait_with_output().expect("wait for rejentt task");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Task outcome: succeeded"));
}

#[test]
fn binary_task_without_completion_fails() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .args(["task", "--no-config", "--goal", "Smoke test"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rejentt task");
    {
        let stdin = child.stdin.as_mut().expect("stdin is piped");
        stdin.write_all(b"wait\n").expect("write action");
    }
    let output = child.wait_with_output().expect("wait for rejentt task");
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Task outcome: failed"));
}
