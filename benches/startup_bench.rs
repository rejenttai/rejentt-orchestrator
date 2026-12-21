//! Startup and resource benchmark for Rejentt Orchestrator baseline.
//!
//! Measures same-host startup, dispatch latency, concurrency, and cleanup
//! without speculative optimization targets. Results are documented with
//! variance; no performance claims are made.
//!
//! Run with: cargo bench --bench startup_bench

#![forbid(unsafe_code)]

use orchestrator_core::ProcessSupervisor;
use orchestrator_core::config::ConfigLoader;
use orchestrator_core::scheduler::{RetryPolicy, Scheduler, TaskId};
use orchestrator_core::workspace::{WorkspaceId, WorkspaceManager};
use std::fs;
use std::time::Instant;

fn main() {
    // 1. Scheduler enqueue + claim + complete dispatch latency
    let mut scheduler = Scheduler::new(4);
    scheduler.set_retry_policy(RetryPolicy {
        max_retries: 3,
        initial_backoff: std::time::Duration::from_secs(1),
        max_backoff: std::time::Duration::from_secs(60),
    });

    let start = Instant::now();
    for i in 0..1000 {
        let id = TaskId::new(i);
        scheduler.enqueue(id).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();
        scheduler.complete(slot_id, task_id).unwrap();
    }
    let dispatch_elapsed = start.elapsed();
    println!(
        "dispatch_latency: 1000 enqueue/claim/complete cycles in {:?} ({:?} per op)",
        dispatch_elapsed,
        dispatch_elapsed / 1000
    );

    // 2. Config loader parse latency (default + from file)
    let temp_dir = std::env::temp_dir().join(format!("orc-bench-{}", std::process::id()));
    fs::create_dir_all(&temp_dir).unwrap();
    let config_path = temp_dir.join("config.toml");
    fs::write(
        &config_path,
        r#"[scheduler]
max_concurrent_tasks = 4
default_timeout_seconds = 300
[workspace]
root = "/tmp/orc-bench-workspaces"
isolate_per_issue = true
[tracker]
enabled = false
[observability]
log_level = "info"
metrics_enabled = false"#,
    )
    .unwrap();

    let start = Instant::now();
    for _ in 0..1000 {
        let loader = ConfigLoader::new().with_path(&config_path);
        let _loaded = loader.load().unwrap();
    }
    let config_elapsed = start.elapsed();
    println!(
        "config_parse_latency: 1000 config loads in {:?} ({:?} per op)",
        config_elapsed,
        config_elapsed / 1000
    );

    // 3. Workspace create + remove latency (validation checks are untimed)
    let ws_root = temp_dir.join("workspaces");
    fs::create_dir_all(&ws_root).unwrap();
    let supervisor = ProcessSupervisor::new().unwrap();
    let manager = WorkspaceManager::new(&ws_root, &supervisor).unwrap();
    let workspace_ids: Vec<WorkspaceId> = (0..1000).map(WorkspaceId::new).collect();

    let create_start = Instant::now();
    let created: Vec<_> = workspace_ids
        .iter()
        .map(|&id| manager.create(id).unwrap())
        .collect();
    let create_elapsed = create_start.elapsed();
    assert!(
        created.iter().all(|dir| dir.exists()),
        "every created workspace should exist"
    );

    let remove_start = Instant::now();
    for &id in &workspace_ids {
        manager.remove(id).unwrap();
    }
    let remove_elapsed = remove_start.elapsed();
    assert!(
        created.iter().all(|dir| !dir.exists()),
        "every workspace should be removed"
    );
    let workspace_elapsed = create_elapsed + remove_elapsed;
    println!(
        "workspace_latency: 1000 create/remove cycles in {:?} (create {:?}, remove {:?}, {:?} per op)",
        workspace_elapsed,
        create_elapsed,
        remove_elapsed,
        workspace_elapsed / workspace_ids.len() as u32
    );

    // 4. Concurrency slot accounting
    println!(
        "concurrency: max_slots={}, free_slots_after_cycles={}",
        scheduler.max_slots(),
        scheduler.free_slots()
    );

    // Cleanup
    let _ = fs::remove_dir_all(&temp_dir);

    println!("benchmark_complete: no speculative targets asserted");
}
