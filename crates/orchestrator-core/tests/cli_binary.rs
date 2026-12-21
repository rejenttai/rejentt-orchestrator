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

#[test]
fn binary_task_with_invalid_config_fails() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let config = dir.path().join("bad.toml");
    std::fs::write(&config, "not valid toml [[[").expect("write invalid config");

    let mut child = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .args([
            "task",
            "--config",
            config.to_str().expect("utf-8 temp path"),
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
        stdin.write_all(b"complete\n").expect("write action");
    }
    let output = child.wait_with_output().expect("wait for rejentt task");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("configuration") || stderr.contains("parse"));
}

#[test]
fn binary_task_with_missing_config_fails() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let missing = dir.path().join("missing.toml");
    let output = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .args([
            "task",
            "--config",
            missing.to_str().expect("utf-8 temp path"),
            "--goal",
            "Smoke test",
            "--max-actions",
            "1",
        ])
        .stdin(Stdio::null())
        .output()
        .expect("run rejentt task");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("not found"));
}

#[test]
fn binary_task_with_valid_config_succeeds() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let config = dir.path().join("valid.toml");
    std::fs::write(&config, "[scheduler]\nmax_concurrent_tasks = 2\n").expect("write valid config");

    let mut child = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .args([
            "task",
            "--config",
            config.to_str().expect("utf-8 temp path"),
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
        stdin.write_all(b"complete\n").expect("write action");
    }
    let output = child.wait_with_output().expect("wait for rejentt task");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Task outcome: succeeded"));
}

#[cfg(unix)]
#[test]
fn binary_rejects_non_utf8_arguments_with_usage_error() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let output = Command::new(env!("CARGO_BIN_EXE_rejentt"))
        .arg(OsString::from_vec(vec![0xff]))
        .output()
        .expect("run rejentt with non-utf8 argument");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("UTF-8"));
}
