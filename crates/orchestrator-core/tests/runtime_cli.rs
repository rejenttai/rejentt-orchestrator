//! End-to-end CLI integration test for the tracker-driven runtime.

#![forbid(unsafe_code)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

fn write_executable(path: &Path, body: &str) {
    fs::write(path, body).expect("write script");
    let mut permissions = fs::metadata(path).expect("metadata").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(path, permissions).expect("chmod");
}

#[test]
fn binary_run_once_processes_local_issue_with_mock_app_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    let workspace_root = dir.path().join("workspaces");
    fs::create_dir_all(&workspace_root).expect("workspace root");
    let tracker_path = dir.path().join("issues.json");
    fs::write(
        &tracker_path,
        r#"[
  {
    "id": "1",
    "identifier": "DEMO-1",
    "title": "End to end",
    "description": "Verify runtime wiring",
    "state": "todo",
    "labels": ["ready"],
    "dispatchable": true
  }
]"#,
    )
    .expect("write issues");
    let script = dir.path().join("mock-codex.sh");
    write_executable(
        &script,
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
    );
    let config_path = dir.path().join("config.toml");
    fs::write(
        &config_path,
        format!(
            r#"[scheduler]
max_concurrent_tasks = 1
poll_interval_ms = 25
max_retries = 1
initial_backoff_ms = 10
max_backoff_ms = 20

[workspace]
root = "{}"
hook_timeout_seconds = 5

[tracker]
enabled = true
provider = "local"
path = "{}"
active_states = ["todo", "in progress"]
terminal_states = ["done", "closed"]
required_labels = ["ready"]
completed_state = "done"

[agent]
command = "{}"
args = []
sandbox = "read-only"
approval_policy = "never"
startup_timeout_seconds = 5
turn_timeout_seconds = 5
"#,
            workspace_root.display(),
            tracker_path.display(),
            script.display()
        ),
    )
    .expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_rejentt-orchestrator"))
        .env("HOME", dir.path().join("home"))
        .args([
            "run",
            "--config",
            config_path.to_str().expect("utf8 path"),
            "--once",
        ])
        .output()
        .expect("run rejentt");
    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Run outcome: succeeded"), "{stdout}");
    assert!(stdout.contains("completed=1"), "{stdout}");
    let issues: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&tracker_path).expect("issues")).expect("json");
    assert_eq!(issues[0]["state"], "done");
}

#[test]
fn binary_run_rejects_missing_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing = dir.path().join("missing.toml");
    let output = Command::new(env!("CARGO_BIN_EXE_rejentt-orchestrator"))
        .env("HOME", dir.path().join("home"))
        .args([
            "run",
            "--config",
            missing.to_str().expect("utf8 path"),
            "--once",
        ])
        .output()
        .expect("run rejentt");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("not found"), "{stderr}");
}

#[test]
fn binary_run_no_config_ignores_rejentt_toml_in_cwd() {
    let dir = tempfile::tempdir().expect("tempdir");
    let workspace_root = dir.path().join("workspaces");
    fs::create_dir_all(&workspace_root).expect("workspace root");
    let tracker_path = dir.path().join("issues.json");
    fs::write(
        &tracker_path,
        r#"[{"id":"1","identifier":"DEMO-1","title":"Config precedence","state":"todo"}]"#,
    )
    .expect("write issues");
    let script = dir.path().join("mock-codex.sh");
    write_executable(
        &script,
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-1"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#,
    );
    fs::write(
        dir.path().join("rejentt.toml"),
        format!(
            r#"[scheduler]
max_concurrent_tasks = 1
poll_interval_ms = 25
max_retries = 1
initial_backoff_ms = 10
max_backoff_ms = 20

[workspace]
root = "{}"
hook_timeout_seconds = 5

[tracker]
enabled = true
provider = "local"
path = "{}"
completed_state = "done"

[agent]
command = "{}"
args = []
startup_timeout_seconds = 5
turn_timeout_seconds = 5
"#,
            workspace_root.display(),
            tracker_path.display(),
            script.display()
        ),
    )
    .expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_rejentt-orchestrator"))
        .env("HOME", dir.path().join("home"))
        .current_dir(dir.path())
        .args(["run", "--no-config", "--once"])
        .output()
        .expect("run rejentt");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("tracker integration is disabled"),
        "stderr={stderr}"
    );
    let issues: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&tracker_path).expect("issues")).expect("json");
    assert_eq!(
        issues[0]["state"], "todo",
        "--no-config must ignore rejentt.toml"
    );

    let output = Command::new(env!("CARGO_BIN_EXE_rejentt-orchestrator"))
        .env("HOME", dir.path().join("home"))
        .current_dir(dir.path())
        .args(["run", "--once"])
        .output()
        .expect("run rejentt");
    assert!(
        output.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let issues: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&tracker_path).expect("issues")).expect("json");
    assert_eq!(issues[0]["state"], "done");
}
