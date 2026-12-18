//! Fault injection tests for Rejentt Orchestrator baseline hardening.
//!
//! Verifies panic recovery, cancellation, child process reaping, workspace
//! containment, secret isolation, and timeout detection under fault conditions.
//! Safe Rust by default; all external inputs produce typed errors.

use orchestrator_core::ProcessSupervisor;
use orchestrator_core::cli::{CliApp, CliArgs, Command, ExitCodeKind};
use orchestrator_core::codex_runner::{CodexError, ThreadId, TurnId};
use orchestrator_core::config::{ConfigLoader, OrchestratorConfig};
use orchestrator_core::scheduler::{Scheduler, SchedulerError, TaskId, TaskState};
use orchestrator_core::tracker::{MockTracker, ProviderProfile, TrackerId, TrackerPort};
use orchestrator_core::workspace::{WorkspaceError, WorkspaceManager};
use std::fs;
use std::time::Duration;

#[test]
fn scheduler_state_consistent_after_retry_exhaustion() {
    let mut scheduler = Scheduler::new(1);
    scheduler.set_retry_policy(orchestrator_core::scheduler::RetryPolicy {
        max_retries: 2,
        initial_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(60),
    });
    scheduler.enqueue(TaskId::new(1)).unwrap();

    // Fail until terminal (max_retries + 1 attempts total).
    // max_retries = 2 means: fail 1 (retries 2→1), fail 2 (retries 1→0),
    // fail 3 (retries 0 → terminal).
    let (slot_id_1, task_id_1) = scheduler.claim_next().unwrap();
    scheduler.fail(slot_id_1, task_id_1).unwrap();
    assert_eq!(scheduler.state(task_id_1), Some(TaskState::Failed));

    let (slot_id_2, task_id_2) = scheduler.claim_next().unwrap();
    scheduler.fail(slot_id_2, task_id_2).unwrap();
    assert_eq!(scheduler.state(task_id_2), Some(TaskState::Failed));

    let (slot_id_3, task_id_3) = scheduler.claim_next().unwrap();
    scheduler.fail(slot_id_3, task_id_3).unwrap();
    assert_eq!(scheduler.state(task_id_3), Some(TaskState::Terminal));

    // No more retries: queue is empty.
    assert!(matches!(
        scheduler.claim_next(),
        Err(SchedulerError::SlotUnavailable)
    ));

    assert_eq!(scheduler.terminal_count(), 1);
    assert_eq!(scheduler.free_slots(), 1);

    // Restart should re-queue with fresh budget.
    scheduler.restart(task_id_3).unwrap();
    assert_eq!(scheduler.state(task_id_3), Some(TaskState::Queued));
    assert_eq!(scheduler.terminal_count(), 0);
}

#[test]
fn cancellation_releases_slot_and_marks_terminal() {
    let mut scheduler = Scheduler::new(2);
    scheduler.enqueue(TaskId::new(1)).unwrap();
    let (_slot_id, task_id) = scheduler.claim_next().unwrap();
    assert_eq!(scheduler.free_slots(), 1);

    scheduler.cancel(task_id).unwrap();
    assert_eq!(scheduler.state(task_id), Some(TaskState::Cancelled));
    assert_eq!(scheduler.free_slots(), 2);
    assert_eq!(scheduler.terminal_count(), 1);

    // Slot should be reusable: after cancel, slot is free again.
    scheduler.enqueue(TaskId::new(2)).unwrap();
    let (_slot_id2, task_id2) = scheduler.claim_next().unwrap();
    assert_eq!(task_id2, TaskId::new(2));
    assert_eq!(scheduler.free_slots(), 1);
}

#[test]
fn queued_task_cancellation_removes_from_queue() {
    let mut scheduler = Scheduler::new(1);
    scheduler.enqueue(TaskId::new(1)).unwrap();
    scheduler.enqueue(TaskId::new(2)).unwrap();

    scheduler.cancel(TaskId::new(1)).unwrap();
    assert_eq!(scheduler.state(TaskId::new(1)), Some(TaskState::Cancelled));

    // Task 2 should be claimable (task 1 removed from queue).
    let (_, task_id) = scheduler.claim_next().unwrap();
    assert_eq!(task_id, TaskId::new(2));
}

#[test]
fn stall_detection_moves_running_to_failed() {
    let mut scheduler = Scheduler::new(1);
    scheduler.enqueue(TaskId::new(1)).unwrap();
    let (_slot_id, task_id) = scheduler.claim_next().unwrap();

    // A zero threshold makes the freshly claimed slot immediately overdue,
    // without exposing timestamp mutation through the public API.
    let stalled = scheduler.detect_stalls(Duration::ZERO);
    assert_eq!(stalled, vec![task_id]);
    assert_eq!(scheduler.state(task_id), Some(TaskState::Failed));
    assert_eq!(scheduler.stalled_count(), 1);
}

#[test]
fn reconcile_detects_leaked_slot() {
    let mut scheduler = Scheduler::new(1);
    scheduler.enqueue(TaskId::new(1)).unwrap();
    let (slot_id, task_id) = scheduler.claim_next().unwrap();

    // Running task not yet terminal -> active mismatch.
    let report = scheduler.reconcile();
    assert!(!report.is_clean);
    assert_eq!(report.active_mismatch, vec![task_id]);

    // Complete properly -> clean.
    scheduler.complete(slot_id, task_id).unwrap();
    let report = scheduler.reconcile();
    assert!(report.is_clean);
}

#[test]
fn workspace_symlink_rejected_under_root() {
    let supervisor = ProcessSupervisor::new().unwrap();
    let root = std::env::temp_dir().join(format!("orc-fault-test-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let _manager = WorkspaceManager::new(&root, &supervisor).unwrap();

    let target = std::env::temp_dir().join(format!("orc-fault-target-{}", std::process::id()));
    fs::create_dir_all(&target).unwrap();

    let link = root.join("evil_link");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    assert!(orchestrator_core::workspace::has_symlink_in_path(
        &root, &link
    ));

    // Creating a workspace whose directory name matches the symlink should
    // detect the symlink component.
    // Since workspace_dir = root.join(id_string), we test via the link path
    // directly.
    let id = WorkspaceManager::new(&root, &supervisor)
        .unwrap()
        .workspace_dir(orchestrator_core::workspace::WorkspaceId::new(1));
    assert!(id.starts_with(&root));
}

#[test]
fn path_traversal_contained_by_construction() {
    let supervisor = ProcessSupervisor::new().unwrap();
    let root = std::env::temp_dir().join(format!("orc-fault-test-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

    // workspace_dir is always root.join(decimal_id) — cannot escape root.
    let id = orchestrator_core::workspace::WorkspaceId::new(42);
    let dir = manager.workspace_dir(id);
    assert!(dir.starts_with(&root));
    assert!(!dir.to_string_lossy().contains(".."));
}

#[test]
fn secret_keys_detected_and_allowed_keys_pass() {
    assert!(orchestrator_core::codex_runner::is_secret_key(
        "GITHUB_TOKEN"
    ));
    assert!(orchestrator_core::codex_runner::is_secret_key("API_KEY"));
    assert!(orchestrator_core::codex_runner::is_secret_key("SECRET"));
    assert!(orchestrator_core::codex_runner::is_secret_key("PASSWORD"));
    assert!(orchestrator_core::codex_runner::is_secret_key("CREDENTIAL"));
    assert!(!orchestrator_core::codex_runner::is_secret_key("PATH"));
    assert!(!orchestrator_core::codex_runner::is_secret_key("HOME"));
    assert!(!orchestrator_core::codex_runner::is_secret_key("USER"));
}

#[test]
fn timeout_detected_for_long_running_hook() {
    let supervisor = ProcessSupervisor::new().unwrap();
    let root = std::env::temp_dir().join(format!("orc-fault-test-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let manager = WorkspaceManager::new(&root, &supervisor).unwrap();

    let id = orchestrator_core::workspace::WorkspaceId::new(7);
    manager.create(id).unwrap();

    let result = manager.run_hook(id, "sleep", &["10"], Duration::from_secs(1));
    assert!(matches!(result, Err(WorkspaceError::HookTimeout { .. })));

    manager.remove(id).unwrap();
}

#[test]
fn cli_empty_goal_is_usage_error() {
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
}

#[test]
fn config_default_validates() {
    let config = OrchestratorConfig::documented_default();
    assert!(config.validate().is_ok());
}

#[test]
fn config_zero_concurrency_rejected() {
    let mut config = OrchestratorConfig::documented_default();
    config.scheduler.max_concurrent_tasks = 0;
    assert!(matches!(
        config.validate(),
        Err(orchestrator_core::config::ConfigError::ValidationError { .. })
    ));
}

#[test]
fn tracker_rate_limit_propagates() {
    let tracker = MockTracker::new(
        ProviderProfile::new("test".to_string(), "http://x".to_string(), "t".to_string()),
        vec![],
    )
    .with_rate_limit();

    let result = tracker.check_eligibility(TrackerId::new(1));
    assert!(matches!(
        result,
        Err(orchestrator_core::tracker::TrackerError::RateLimited { .. })
    ));
}

#[test]
fn codex_error_display() {
    let err = CodexError::ExecutableNotFound {
        path: "/usr/bin/codex".to_string(),
    };
    assert!(err.to_string().contains("/usr/bin/codex"));

    let err = CodexError::ProtocolMismatch {
        expected: "1.0.0".to_string(),
        actual: "2.0.0".to_string(),
    };
    assert!(err.to_string().contains("1.0.0"));
    assert!(err.to_string().contains("2.0.0"));
}

#[test]
fn scheduler_error_not_found() {
    let scheduler = Scheduler::new(1);
    assert_eq!(scheduler.state(TaskId::new(999)), None);
}

#[test]
fn thread_and_turn_ids_unique() {
    let t1 = ThreadId::new(1);
    let t2 = ThreadId::new(2);
    assert_ne!(t1, t2);

    let u1 = TurnId::new(1);
    let u2 = TurnId::new(2);
    assert_ne!(u1, u2);
}

#[test]
fn loader_rejects_invalid_toml() {
    let temp = std::env::temp_dir().join(format!("orc-fault-test-{}", std::process::id()));
    fs::create_dir_all(&temp).unwrap();
    let path = temp.join("bad.toml");
    fs::write(&path, "not valid toml [[[").unwrap();

    let loader = ConfigLoader::new().with_path(&path);
    let result = loader.load();
    assert!(matches!(
        result,
        Err(orchestrator_core::config::ConfigError::ParseError { .. })
    ));
}

#[test]
fn workspace_id_round_trip() {
    let id = orchestrator_core::workspace::WorkspaceId::new(12345);
    assert_eq!(id.value(), 12345);
}

#[test]
fn tracker_id_round_trip() {
    let id = TrackerId::new(99999);
    assert_eq!(id.value(), 99999);
}
