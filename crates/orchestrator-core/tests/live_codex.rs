//! Live Codex App Server integration test.
//!
//! Ignored by default because it requires a locally installed `codex` CLI with
//! valid authentication and network access. Run explicitly with:
//! `cargo test --locked --test live_codex -- --ignored --nocapture`.

#![forbid(unsafe_code)]

use orchestrator_core::app_server::{AppServerClient, AppServerOptions};
use orchestrator_core::process::ProcessSupervisor;
use std::time::Duration;

#[test]
#[ignore = "requires live codex CLI and authenticated account"]
fn live_codex_app_server_completes_bounded_turns_on_one_thread() {
    let dir = tempfile::tempdir().expect("tempdir");
    let supervisor = ProcessSupervisor::new().expect("supervisor");
    let options = AppServerOptions {
        executable: "codex".to_string(),
        args: vec![
            "app-server".to_string(),
            "--listen".to_string(),
            "stdio://".to_string(),
        ],
        workspace: dir.path().to_path_buf(),
        model: None,
        sandbox: "read-only".to_string(),
        approval_policy: "never".to_string(),
        startup_timeout: Duration::from_secs(30),
        read_timeout: Duration::from_secs(5),
        turn_timeout: Duration::from_secs(120),
        max_turn_duration: Some(Duration::from_secs(240)),
    };
    let mut client = AppServerClient::start(&options, &supervisor).expect("start live codex");
    let outcome = client
        .run_turn(
            "Reply with exactly: REJENTT_LIVE_OK. Do not run commands or tools.",
            Duration::from_secs(120),
        )
        .expect("live turn completes");
    assert_eq!(outcome.status, "completed");
    assert!(!outcome.thread_id.is_empty());
    assert!(!outcome.turn_id.is_empty());
    let continuation = client
        .run_turn(
            "Reply with exactly: REJENTT_LIVE_CONTINUATION_OK. Do not run commands or tools.",
            Duration::from_secs(120),
        )
        .expect("live continuation turn completes");
    assert_eq!(continuation.status, "completed");
    assert_eq!(continuation.thread_id, outcome.thread_id);
    assert_ne!(continuation.turn_id, outcome.turn_id);
    println!(
        "live codex turns completed thread={} first_turn={} continuation_turn={} declined={}",
        outcome.thread_id,
        outcome.turn_id,
        continuation.turn_id,
        outcome
            .declined_requests
            .saturating_add(continuation.declined_requests)
    );
    client.shutdown().expect("shutdown live codex");
    let remaining: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read workspace")
        .collect();
    assert!(
        remaining.is_empty(),
        "read-only live turn should not create workspace files"
    );
}
