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
use std::error::Error;
use std::fs;
use std::time::Instant;

fn main() -> Result<(), Box<dyn Error>> {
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
        scheduler.enqueue(id)?;
        let (slot_id, task_id) = scheduler.claim_next()?;
        scheduler.complete(slot_id, task_id)?;
    }
    let dispatch_elapsed = start.elapsed();
    println!(
        "dispatch_latency: 1000 enqueue/claim/complete cycles in {:?} ({:?} per op)",
        dispatch_elapsed,
        dispatch_elapsed / 1000
    );

    // 2. Config loader parse latency (default + from file)
    // Use a private, exclusively created temporary directory for fixtures.
    let temp_dir = tempfile::tempdir()?;
    let ws_root = temp_dir.path().join("workspaces");
    fs::create_dir_all(&ws_root)?;
    let ws_root_str = ws_root
        .to_str()
        .ok_or("temporary workspace path is not valid UTF-8")?;
    let config_path = temp_dir.path().join("config.toml");
    fs::write(
        &config_path,
        format!(
            r#"[scheduler]
max_concurrent_tasks = 4
default_timeout_seconds = 300
[workspace]
root = "{ws_root_str}"
isolate_per_issue = true
[tracker]
enabled = false
[observability]
log_level = "info"
metrics_enabled = false"#
        ),
    )?;

    let start = Instant::now();
    for _ in 0..1000 {
        let loader = ConfigLoader::new().with_path(&config_path);
        let _loaded = loader.load()?;
    }
    let config_elapsed = start.elapsed();
    println!(
        "config_parse_latency: 1000 config loads in {:?} ({:?} per op)",
        config_elapsed,
        config_elapsed / 1000
    );

    // 3. Workspace create + remove latency (validation checks are untimed)
    let supervisor = ProcessSupervisor::new()?;
    let manager = WorkspaceManager::new(&ws_root, &supervisor)?;
    let workspace_ids: Vec<WorkspaceId> = (0..1000).map(WorkspaceId::new).collect();

    let create_start = Instant::now();
    let created: Vec<_> = workspace_ids
        .iter()
        .map(|&id| manager.create(id))
        .collect::<Result<Vec<_>, _>>()?;
    let create_elapsed = create_start.elapsed();
    assert!(
        created.iter().all(|dir| dir.exists()),
        "every created workspace should exist"
    );

    let remove_start = Instant::now();
    for &id in &workspace_ids {
        manager.remove(id)?;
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

    // The TempDir guard removes the privately owned fixture tree on drop.
    println!("benchmark_complete: no speculative targets asserted");
    Ok(())
}
