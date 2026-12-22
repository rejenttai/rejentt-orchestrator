//! End-to-end orchestrator runtime.
//!
//! Wires configuration, tracker polling, scheduling, per-issue workspaces,
//! the Codex app-server client, retries, reconciliation, cancellation and
//! graceful drain into one runtime loop. Safe Rust by default; all external
//! inputs produce typed errors and no production path panics.

use crate::app_server::{AppServerClient, AppServerError, AppServerOptions, TurnOutcome};
use crate::config::{ConfigError, OrchestratorConfig};
use crate::process::{ProcessSupervisor, ProcessSupervisorError};
use crate::scheduler::{Scheduler, SchedulerError, TaskId};
use crate::tracker::{
    GitHubCliIssueStore, IssueStore, LocalJsonIssueStore, TrackerError, TrackerIssue,
};
use crate::workspace::{
    WorkspaceError, WorkspaceManager, has_symlink_in_path, validate_workspace_key,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

/// Typed error domain for runtime startup and operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeError {
    /// Configuration failed validation.
    Config(ConfigError),
    /// Tracker integration is disabled in configuration.
    TrackerDisabled,
    /// Tracker adapter selection or setup failed.
    InvalidTrackerConfig {
        /// Human-readable reason.
        reason: String,
    },
    /// A tracker operation failed.
    Tracker(TrackerError),
    /// Process supervision initialization failed.
    Process(ProcessSupervisorError),
    /// Workspace manager or lifecycle operation failed.
    Workspace(WorkspaceError),
    /// Scheduler operation failed.
    Scheduler(SchedulerError),
    /// A workspace hook command string was malformed.
    InvalidHook {
        /// Hook field or command label.
        hook: String,
        /// Parse failure reason.
        reason: String,
    },
    /// A worker thread could not be started.
    ThreadSpawn {
        /// Underlying operating-system error message.
        source: String,
    },
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RuntimeError::Config(error) => write!(f, "configuration error: {error}"),
            RuntimeError::TrackerDisabled => write!(f, "tracker integration is disabled"),
            RuntimeError::InvalidTrackerConfig { reason } => {
                write!(f, "invalid tracker configuration: {reason}")
            }
            RuntimeError::Tracker(error) => write!(f, "tracker error: {error}"),
            RuntimeError::Process(error) => write!(f, "process supervisor error: {error}"),
            RuntimeError::Workspace(error) => write!(f, "workspace error: {error}"),
            RuntimeError::Scheduler(error) => write!(f, "scheduler error: {error}"),
            RuntimeError::InvalidHook { hook, reason } => {
                write!(f, "invalid {hook} hook: {reason}")
            }
            RuntimeError::ThreadSpawn { source } => write!(f, "worker spawn failed: {source}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

/// Options controlling one runtime invocation.
#[derive(Debug, Clone, Default)]
pub struct RuntimeOptions {
    /// Stop after the first poll cycle once dispatched tasks and scheduled
    /// retries drain.
    pub once: bool,
    /// Stop after at most this many poll cycles, cancelling active work and
    /// draining worker cleanup before returning.
    pub max_cycles: Option<u64>,
    /// Optional external shutdown flag. When set, active work is cancelled
    /// and worker cleanup is drained before returning.
    pub shutdown: Option<Arc<AtomicBool>>,
    /// Timeout used while waiting for cancelled workers to drain.
    pub drain_timeout_seconds: u64,
}

/// Summary counters for one runtime invocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeReport {
    /// Completed poll cycles.
    pub cycles: u64,
    /// Worker attempts dispatched.
    pub dispatched: u64,
    /// Issues observed in the most recent poll.
    pub issues_seen: usize,
    /// Worker turns that completed successfully.
    pub completed: u64,
    /// Worker attempts that failed.
    pub failed_attempts: u64,
    /// Retry entries scheduled after failures.
    pub retries_scheduled: u64,
    /// Issues that exhausted configured retries.
    pub terminal_failures: u64,
    /// Active tasks cancelled during reconciliation or shutdown.
    pub cancelled: u64,
}

impl RuntimeReport {
    /// Returns a concise single-line summary for CLI output.
    pub fn summary(&self) -> String {
        format!(
            "cycles={} dispatched={} completed={} failed_attempts={} retries_scheduled={} terminal_failures={} cancelled={} issues_seen={}",
            self.cycles,
            self.dispatched,
            self.completed,
            self.failed_attempts,
            self.retries_scheduled,
            self.terminal_failures,
            self.cancelled,
            self.issues_seen
        )
    }
}

struct RetryEntry {
    attempt: u32,
    due_at: Instant,
}

struct RunningTask {
    slot_id: u64,
    task_id: TaskId,
    cancel: Arc<AtomicBool>,
    cancel_requested: bool,
    identifier: String,
}

enum WorkerOutcome {
    Succeeded { thread_id: String, turn_id: String },
    Cancelled,
    Failed { error: String },
}

struct WorkerEvent {
    issue_id: String,
    task_id: TaskId,
    slot_id: u64,
    outcome: WorkerOutcome,
}

struct WorkerContext {
    config: OrchestratorConfig,
    supervisor: ProcessSupervisor,
    workspace: WorkspaceManager,
    issue: TrackerIssue,
    workspace_key: String,
    dispatch_attempt: u32,
    cancel: Arc<AtomicBool>,
}

/// Real end-to-end orchestrator runtime.
pub struct OrchestratorRuntime {
    config: OrchestratorConfig,
    supervisor: ProcessSupervisor,
    workspace: WorkspaceManager,
    tracker: Box<dyn IssueStore>,
}

impl std::fmt::Debug for OrchestratorRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrchestratorRuntime")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl OrchestratorRuntime {
    /// Builds a runtime from validated configuration.
    pub fn from_config(config: OrchestratorConfig) -> Result<Self, RuntimeError> {
        config.validate().map_err(RuntimeError::Config)?;
        if !config.tracker.enabled {
            return Err(RuntimeError::TrackerDisabled);
        }
        let supervisor = ProcessSupervisor::new().map_err(RuntimeError::Process)?;
        let workspace = WorkspaceManager::new(&config.workspace.root, &supervisor)
            .map_err(RuntimeError::Workspace)?;
        let provider = config.tracker.provider.trim().to_ascii_lowercase();
        let tracker: Box<dyn IssueStore> = match provider.as_str() {
            "local" => {
                let path = config
                    .tracker
                    .path
                    .as_deref()
                    .map(str::trim)
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| RuntimeError::InvalidTrackerConfig {
                        reason: "local tracker requires a path".to_string(),
                    })?;
                Box::new(LocalJsonIssueStore::new(PathBuf::from(path)))
            }
            "github-cli" => {
                let repo = config
                    .tracker
                    .repo
                    .as_deref()
                    .map(str::trim)
                    .filter(|repo| !repo.is_empty())
                    .ok_or_else(|| RuntimeError::InvalidTrackerConfig {
                        reason: "github-cli tracker requires repo in owner/name form".to_string(),
                    })?;
                Box::new(GitHubCliIssueStore::new(repo))
            }
            other => {
                return Err(RuntimeError::InvalidTrackerConfig {
                    reason: format!("unsupported tracker provider: {other}"),
                });
            }
        };
        Ok(Self {
            config,
            supervisor,
            workspace,
            tracker,
        })
    }

    /// Runs the orchestrator polling loop until the requested stop condition.
    pub fn run(&mut self, options: RuntimeOptions) -> Result<RuntimeReport, RuntimeError> {
        let mut report = RuntimeReport::default();
        let mut scheduler = Scheduler::new(self.config.scheduler.max_concurrent_tasks as u64);
        let mut running: HashMap<String, RunningTask> = HashMap::new();
        let mut retries: HashMap<String, RetryEntry> = HashMap::new();
        let mut failures: HashMap<String, u32> = HashMap::new();
        let mut exhausted: HashSet<String> = HashSet::new();
        let mut next_task_id: u64 = 1;
        let (tx, rx) = mpsc::channel::<WorkerEvent>();
        let mut poll_due = Instant::now();
        let mut cycle_count = 0u64;
        let mut stop_requested = false;
        let mut draining = false;
        let drain_deadline =
            Some(Instant::now() + Duration::from_secs(options.drain_timeout_seconds.max(1)));

        loop {
            while let Ok(event) = rx.try_recv() {
                self.handle_worker_event(
                    event,
                    &mut scheduler,
                    &mut running,
                    &mut retries,
                    &mut failures,
                    &mut exhausted,
                    &mut report,
                )?;
            }

            if options
                .shutdown
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::SeqCst))
                && !stop_requested
            {
                stop_requested = true;
            }

            if stop_requested && !draining {
                draining = true;
                for task in running.values_mut() {
                    task.cancel_requested = true;
                    task.cancel.store(true, Ordering::SeqCst);
                }
                retries.clear();
            }

            if draining {
                if running.is_empty() {
                    break;
                }
                if drain_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                    report.cancelled += running.len() as u64;
                    running.clear();
                    break;
                }
            } else {
                let now = Instant::now();
                if now >= poll_due {
                    self.poll_cycle(
                        &tx,
                        &mut scheduler,
                        &mut running,
                        &mut retries,
                        &mut failures,
                        &mut exhausted,
                        &mut next_task_id,
                        &mut report,
                    )?;
                    cycle_count += 1;
                    report.cycles = cycle_count;
                    poll_due = Instant::now()
                        + Duration::from_millis(self.config.scheduler.poll_interval_ms.max(1));
                    if options.max_cycles.is_some_and(|max| cycle_count >= max) {
                        stop_requested = true;
                        draining = true;
                        for task in running.values_mut() {
                            task.cancel_requested = true;
                            task.cancel.store(true, Ordering::SeqCst);
                        }
                        retries.clear();
                        continue;
                    }
                }

                self.dispatch_due_retries(
                    &tx,
                    &mut scheduler,
                    &mut running,
                    &mut retries,
                    &mut next_task_id,
                    &mut report,
                )?;

                if options.once && cycle_count >= 1 && running.is_empty() && retries.is_empty() {
                    break;
                }
            }

            let now = Instant::now();
            let mut wait = Duration::from_millis(50);
            if !draining {
                let until_poll = poll_due.saturating_duration_since(now);
                if until_poll < wait {
                    wait = until_poll;
                }
                if let Some(earliest) = retries.values().map(|entry| entry.due_at).min() {
                    let until_retry = earliest.saturating_duration_since(now);
                    if until_retry < wait {
                        wait = until_retry;
                    }
                }
            } else if let Some(deadline) = drain_deadline {
                let until_deadline = deadline.saturating_duration_since(now);
                if until_deadline < wait {
                    wait = until_deadline;
                }
            }
            if wait.is_zero() {
                continue;
            }
            match rx.recv_timeout(wait) {
                Ok(event) => self.handle_worker_event(
                    event,
                    &mut scheduler,
                    &mut running,
                    &mut retries,
                    &mut failures,
                    &mut exhausted,
                    &mut report,
                )?,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    if running.is_empty() {
                        break;
                    }
                }
            }
        }
        Ok(report)
    }

    #[allow(clippy::too_many_arguments)]
    fn poll_cycle(
        &mut self,
        tx: &Sender<WorkerEvent>,
        scheduler: &mut Scheduler,
        running: &mut HashMap<String, RunningTask>,
        retries: &mut HashMap<String, RetryEntry>,
        failures: &mut HashMap<String, u32>,
        exhausted: &mut HashSet<String>,
        next_task_id: &mut u64,
        report: &mut RuntimeReport,
    ) -> Result<(), RuntimeError> {
        let issues = self.tracker.list_issues().map_err(RuntimeError::Tracker)?;
        report.issues_seen = issues.len();
        let by_id: HashMap<String, &TrackerIssue> = issues
            .iter()
            .map(|issue| (issue.id.clone(), issue))
            .collect();

        for (issue_id, task) in running.iter_mut() {
            let should_cancel = match by_id.get(issue_id) {
                Some(issue) => !self.is_active(issue),
                None => true,
            };
            if should_cancel && !task.cancel_requested {
                task.cancel_requested = true;
                task.cancel.store(true, Ordering::SeqCst);
            }
        }

        let retry_ids: Vec<String> = retries
            .iter()
            .filter_map(|(issue_id, _)| {
                let keep = by_id
                    .get(issue_id)
                    .is_some_and(|issue| self.is_active(issue) && self.is_routable(issue));
                (!keep).then(|| issue_id.clone())
            })
            .collect();
        for issue_id in retry_ids {
            retries.remove(&issue_id);
        }

        let active_ids: HashSet<&str> = issues
            .iter()
            .filter(|issue| self.is_active(issue))
            .map(|issue| issue.id.as_str())
            .collect();
        failures.retain(|id, _| active_ids.contains(id.as_str()));
        exhausted.retain(|id| active_ids.contains(id.as_str()));

        for issue in &issues {
            if self.is_terminal(issue)
                && !running.contains_key(&issue.id)
                && !retries.contains_key(&issue.id)
            {
                self.cleanup_terminal_workspace(issue);
            }
        }

        let mut candidates: Vec<&TrackerIssue> = issues
            .iter()
            .filter(|issue| {
                self.is_active(issue)
                    && self.is_routable(issue)
                    && !running.contains_key(&issue.id)
                    && !retries.contains_key(&issue.id)
                    && !exhausted.contains(&issue.id)
            })
            .collect();
        candidates.sort_by(|left, right| {
            let left_key = (
                priority_rank(left.priority),
                left.created_at_ms.unwrap_or(i64::MAX),
                left.identifier.as_str(),
                left.id.as_str(),
            );
            let right_key = (
                priority_rank(right.priority),
                right.created_at_ms.unwrap_or(i64::MAX),
                right.identifier.as_str(),
                right.id.as_str(),
            );
            left_key.cmp(&right_key)
        });

        for issue in candidates {
            if scheduler.free_slots() == 0 {
                break;
            }
            self.dispatch_issue(issue, 0, tx, scheduler, running, next_task_id, report)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_due_retries(
        &mut self,
        tx: &Sender<WorkerEvent>,
        scheduler: &mut Scheduler,
        running: &mut HashMap<String, RunningTask>,
        retries: &mut HashMap<String, RetryEntry>,
        next_task_id: &mut u64,
        report: &mut RuntimeReport,
    ) -> Result<(), RuntimeError> {
        let now = Instant::now();
        let mut due: Vec<(String, u32, u32)> = retries
            .iter()
            .filter(|(_, entry)| entry.due_at <= now)
            .map(|(issue_id, entry)| (issue_id.clone(), entry.attempt, entry.attempt))
            .collect();
        due.sort_by_key(|(_, _, attempt)| *attempt);
        for (issue_id, attempt, _) in due {
            if running.contains_key(&issue_id) {
                continue;
            }
            if scheduler.free_slots() == 0 {
                if let Some(entry) = retries.get_mut(&issue_id) {
                    entry.due_at = now + Duration::from_millis(50);
                }
                continue;
            }
            retries.remove(&issue_id);
            match self.tracker.get_issue(&issue_id) {
                Ok(Some(issue)) if self.is_active(&issue) && self.is_routable(&issue) => {
                    self.dispatch_issue(
                        &issue,
                        attempt,
                        tx,
                        scheduler,
                        running,
                        next_task_id,
                        report,
                    )?;
                }
                Ok(Some(issue)) if self.is_terminal(&issue) => {
                    self.cleanup_terminal_workspace(&issue);
                }
                Ok(Some(_)) | Ok(None) => {}
                Err(error) => {
                    let next_attempt = attempt.saturating_add(1);
                    let delay = retry_delay(
                        self.config.scheduler.initial_backoff_ms,
                        self.config.scheduler.max_backoff_ms,
                        next_attempt,
                    );
                    retries.insert(
                        issue_id,
                        RetryEntry {
                            attempt: next_attempt,
                            due_at: Instant::now() + delay,
                        },
                    );
                    eprintln!("[rejentt] retry refresh failed: {error}");
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_issue(
        &mut self,
        issue: &TrackerIssue,
        attempt: u32,
        tx: &Sender<WorkerEvent>,
        scheduler: &mut Scheduler,
        running: &mut HashMap<String, RunningTask>,
        next_task_id: &mut u64,
        report: &mut RuntimeReport,
    ) -> Result<(), RuntimeError> {
        let task_id = TaskId::new(*next_task_id);
        *next_task_id = next_task_id.wrapping_add(1);
        scheduler
            .enqueue(task_id)
            .map_err(RuntimeError::Scheduler)?;
        let (slot_id, claimed_id) = scheduler.claim_next().map_err(RuntimeError::Scheduler)?;
        debug_assert_eq!(task_id, claimed_id);
        let workspace_key = workspace_key(issue);
        let cancel = Arc::new(AtomicBool::new(false));
        let context = WorkerContext {
            config: self.config.clone(),
            supervisor: self.supervisor.clone(),
            workspace: self.workspace.clone(),
            issue: issue.clone(),
            workspace_key: workspace_key.clone(),
            dispatch_attempt: attempt,
            cancel: Arc::clone(&cancel),
        };
        let event_tx = tx.clone();
        let issue_id = issue.id.clone();
        let thread_issue_id = issue_id.clone();
        let spawn_result = thread::Builder::new()
            .name(format!("rejentt-worker-{}", task_id.value()))
            .spawn(move || {
                let outcome = execute_issue(context);
                let _ = event_tx.send(WorkerEvent {
                    issue_id: thread_issue_id,
                    task_id,
                    slot_id,
                    outcome,
                });
            });
        if let Err(error) = spawn_result {
            let _ = scheduler.fail_terminal_now(slot_id, task_id);
            return Err(RuntimeError::ThreadSpawn {
                source: error.to_string(),
            });
        }
        running.insert(
            issue_id,
            RunningTask {
                slot_id,
                task_id,
                cancel,
                cancel_requested: false,
                identifier: issue.identifier.clone(),
            },
        );
        report.dispatched += 1;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_worker_event(
        &mut self,
        event: WorkerEvent,
        scheduler: &mut Scheduler,
        running: &mut HashMap<String, RunningTask>,
        retries: &mut HashMap<String, RetryEntry>,
        failures: &mut HashMap<String, u32>,
        exhausted: &mut HashSet<String>,
        report: &mut RuntimeReport,
    ) -> Result<(), RuntimeError> {
        let Some(task) = running.remove(&event.issue_id) else {
            return Ok(());
        };
        if task.task_id != event.task_id || task.slot_id != event.slot_id {
            eprintln!(
                "[rejentt] ignoring mismatched worker event for issue {}",
                event.issue_id
            );
            return Ok(());
        }
        let cancelled_by_flag = task.cancel_requested || task.cancel.load(Ordering::SeqCst);
        match event.outcome {
            WorkerOutcome::Cancelled => {
                if let Err(error) = scheduler.cancel(task.task_id)
                    && !matches!(error, SchedulerError::NotFound { .. })
                {
                    return Err(RuntimeError::Scheduler(error));
                }
                report.cancelled += 1;
            }
            WorkerOutcome::Succeeded { thread_id, turn_id } => {
                if cancelled_by_flag {
                    if let Err(error) = scheduler.cancel(task.task_id)
                        && !matches!(error, SchedulerError::NotFound { .. })
                    {
                        return Err(RuntimeError::Scheduler(error));
                    }
                    report.cancelled += 1;
                    return Ok(());
                }
                scheduler
                    .complete(task.slot_id, task.task_id)
                    .map_err(RuntimeError::Scheduler)?;
                failures.remove(&event.issue_id);
                exhausted.remove(&event.issue_id);
                report.completed += 1;
                if let Some(state) = self.config.tracker.completed_state.clone() {
                    self.tracker
                        .set_issue_state(&event.issue_id, state.trim())
                        .map_err(RuntimeError::Tracker)?;
                } else {
                    retries.insert(
                        event.issue_id,
                        RetryEntry {
                            attempt: 1,
                            due_at: Instant::now() + Duration::from_millis(1_000),
                        },
                    );
                }
                eprintln!(
                    "[rejentt] issue {} completed thread={} turn={}",
                    task.identifier, thread_id, turn_id
                );
            }
            WorkerOutcome::Failed { error } => {
                if cancelled_by_flag {
                    if let Err(cancel_error) = scheduler.cancel(task.task_id)
                        && !matches!(cancel_error, SchedulerError::NotFound { .. })
                    {
                        return Err(RuntimeError::Scheduler(cancel_error));
                    }
                    report.cancelled += 1;
                    return Ok(());
                }
                scheduler
                    .fail_terminal_now(task.slot_id, task.task_id)
                    .map_err(RuntimeError::Scheduler)?;
                report.failed_attempts += 1;
                eprintln!("[rejentt] issue {} failed: {error}", task.identifier);
                let failure_count = failures
                    .get(&event.issue_id)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1);
                failures.insert(event.issue_id.clone(), failure_count);
                if failure_count > self.config.scheduler.max_retries {
                    exhausted.insert(event.issue_id);
                    report.terminal_failures += 1;
                    eprintln!(
                        "[rejentt] issue {} exhausted retries ({})",
                        task.identifier, failure_count
                    );
                } else {
                    let attempt = failure_count;
                    let delay = retry_delay(
                        self.config.scheduler.initial_backoff_ms,
                        self.config.scheduler.max_backoff_ms,
                        attempt,
                    );
                    retries.insert(
                        event.issue_id,
                        RetryEntry {
                            attempt,
                            due_at: Instant::now() + delay,
                        },
                    );
                    report.retries_scheduled += 1;
                }
            }
        }
        Ok(())
    }

    fn cleanup_terminal_workspace(&self, issue: &TrackerIssue) {
        let key = workspace_key(issue);
        let Ok(dir) = self.workspace.workspace_dir_named(&key) else {
            return;
        };
        if !dir.exists() {
            return;
        }
        if let Some(command) = self.config.workspace.before_remove.as_deref() {
            match parse_hook_command(command) {
                Ok(parts) if !parts.is_empty() => {
                    let args: Vec<&str> = parts[1..].iter().map(String::as_str).collect();
                    let cancel = AtomicBool::new(false);
                    if let Err(error) = self.workspace.run_hook_named_cancellable(
                        &key,
                        &parts[0],
                        &args,
                        Duration::from_secs(self.config.workspace.hook_timeout_seconds),
                        &cancel,
                    ) {
                        eprintln!(
                            "[rejentt] before_remove hook failed for {}: {error}",
                            issue.identifier
                        );
                        return;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "[rejentt] invalid before_remove hook for {}: {error}",
                        issue.identifier
                    );
                    return;
                }
            }
        }
        if let Err(error) = self.workspace.remove_named(&key)
            && !matches!(error, WorkspaceError::NotFoundKey { .. })
        {
            eprintln!(
                "[rejentt] terminal workspace cleanup failed for {}: {error}",
                issue.identifier
            );
        }
    }

    fn is_active(&self, issue: &TrackerIssue) -> bool {
        let state = issue.state.trim().to_ascii_lowercase();
        self.config
            .tracker
            .active_states
            .iter()
            .any(|candidate| candidate.trim().to_ascii_lowercase() == state)
            && !self.is_terminal(issue)
    }

    fn is_terminal(&self, issue: &TrackerIssue) -> bool {
        let state = issue.state.trim().to_ascii_lowercase();
        self.config
            .tracker
            .terminal_states
            .iter()
            .any(|candidate| candidate.trim().to_ascii_lowercase() == state)
    }

    fn is_routable(&self, issue: &TrackerIssue) -> bool {
        if !issue.dispatchable
            || issue.id.trim().is_empty()
            || issue.identifier.trim().is_empty()
            || issue.title.trim().is_empty()
            || issue.state.trim().is_empty()
        {
            return false;
        }
        let labels: HashSet<String> = issue
            .labels
            .iter()
            .map(|label| label.trim().to_ascii_lowercase())
            .collect();
        self.config
            .tracker
            .required_labels
            .iter()
            .all(|required| labels.contains(&required.trim().to_ascii_lowercase()))
    }
}

fn execute_issue(context: WorkerContext) -> WorkerOutcome {
    if context.cancel.load(Ordering::SeqCst) {
        return WorkerOutcome::Cancelled;
    }
    let key = &context.workspace_key;
    let created = match context.workspace.create_named(key) {
        Ok(_) => true,
        Err(WorkspaceError::AlreadyExistsKey { .. }) => {
            let Ok(dir) = context.workspace.workspace_dir_named(key) else {
                return WorkerOutcome::Failed {
                    error: "workspace key is invalid".to_string(),
                };
            };
            if has_symlink_in_path(context.workspace.root(), &dir) {
                return WorkerOutcome::Failed {
                    error: format!("workspace path contains a symlink: {}", dir.display()),
                };
            }
            if !dir.is_dir() {
                return WorkerOutcome::Failed {
                    error: format!("workspace path is not a directory: {}", dir.display()),
                };
            }
            if context.supervisor.is_workspace_cleanup_pending(&dir) {
                return WorkerOutcome::Failed {
                    error: format!("workspace cleanup is pending: {}", dir.display()),
                };
            }
            false
        }
        Err(error) => {
            return WorkerOutcome::Failed {
                error: format!("workspace setup failed: {error}"),
            };
        }
    };
    let workspace_path = match context.workspace.workspace_dir_named(key) {
        Ok(path) => path,
        Err(error) => {
            return WorkerOutcome::Failed {
                error: format!("workspace path failed: {error}"),
            };
        }
    };
    if created && let Some(command) = context.config.workspace.after_create.as_deref() {
        let parts = match parse_hook_command(command) {
            Ok(parts) => parts,
            Err(reason) => {
                return WorkerOutcome::Failed {
                    error: format!("invalid after_create hook: {reason}"),
                };
            }
        };
        if !parts.is_empty() {
            let args: Vec<&str> = parts[1..].iter().map(String::as_str).collect();
            if let Err(error) = context.workspace.run_hook_named_cancellable(
                key,
                &parts[0],
                &args,
                Duration::from_secs(context.config.workspace.hook_timeout_seconds),
                &context.cancel,
            ) {
                if matches!(error, WorkspaceError::HookCancelled { .. })
                    || context.cancel.load(Ordering::SeqCst)
                {
                    return WorkerOutcome::Cancelled;
                }
                let _ = context.workspace.remove_named(key);
                return WorkerOutcome::Failed {
                    error: format!("after_create hook failed: {error}"),
                };
            }
        }
    }
    if context.cancel.load(Ordering::SeqCst) {
        return WorkerOutcome::Cancelled;
    }
    let prompt = render_prompt(
        &context.config.agent.prompt_template,
        &context.issue,
        context.dispatch_attempt,
    );
    let options = AppServerOptions {
        executable: context.config.agent.command.clone(),
        args: context.config.agent.args.clone(),
        workspace: workspace_path,
        model: context.config.agent.model.clone(),
        sandbox: context.config.agent.sandbox.clone(),
        approval_policy: context.config.agent.approval_policy.clone(),
        startup_timeout: Duration::from_secs(context.config.agent.startup_timeout_seconds),
        turn_timeout: Duration::from_secs(context.config.agent.turn_timeout_seconds),
    };
    let mut client = match AppServerClient::start_with_cancel(
        &options,
        &context.supervisor,
        Arc::clone(&context.cancel),
    ) {
        Ok(client) => client,
        Err(error) => {
            if matches!(error, AppServerError::Cancelled) || context.cancel.load(Ordering::SeqCst) {
                return WorkerOutcome::Cancelled;
            }
            return WorkerOutcome::Failed {
                error: format!("agent start failed: {error}"),
            };
        }
    };
    let turn_timeout = Duration::from_secs(context.config.agent.turn_timeout_seconds);
    let turn_result = client.run_turn(&prompt, turn_timeout);
    let shutdown_result = client.shutdown();
    match turn_result {
        Ok(TurnOutcome {
            thread_id, turn_id, ..
        }) => match shutdown_result {
            Ok(()) => WorkerOutcome::Succeeded { thread_id, turn_id },
            Err(error) => WorkerOutcome::Failed {
                error: format!("agent cleanup failed after completed turn: {error}"),
            },
        },
        Err(error) => {
            if matches!(error, AppServerError::Cancelled) || context.cancel.load(Ordering::SeqCst) {
                match shutdown_result {
                    Ok(()) => WorkerOutcome::Cancelled,
                    Err(cleanup) => WorkerOutcome::Failed {
                        error: format!("agent cancelled but cleanup failed: {cleanup}"),
                    },
                }
            } else {
                WorkerOutcome::Failed {
                    error: format!("agent turn failed: {error}"),
                }
            }
        }
    }
}

fn priority_rank(priority: Option<i64>) -> i64 {
    match priority {
        Some(value) if (1..=4).contains(&value) => value,
        _ => 5,
    }
}

fn retry_delay(initial_ms: u64, max_ms: u64, attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(10);
    let multiplier = 1u64.checked_shl(exponent).unwrap_or(u64::MAX);
    let delay = initial_ms.saturating_mul(multiplier).min(max_ms);
    Duration::from_millis(delay.max(1))
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Derives a deterministic, safe workspace key for an issue.
pub fn workspace_key(issue: &TrackerIssue) -> String {
    let mut sanitized = String::new();
    for ch in issue.identifier.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
        if sanitized.len() >= 48 {
            break;
        }
    }
    if sanitized.is_empty() || sanitized == "." || sanitized == ".." {
        sanitized = "issue".to_string();
    }
    let key = format!("{sanitized}-{:016x}", fnv1a64(issue.id.as_bytes()));
    if validate_workspace_key(&key).is_err() {
        format!("issue-{:016x}", fnv1a64(issue.id.as_bytes()))
    } else {
        key
    }
}

/// Parses a configured hook command into argv without invoking a shell.
///
/// Supports single quotes, double quotes and backslash escapes outside single
/// quotes. Rejects unterminated quotes or empty commands.
pub fn parse_hook_command(command: &str) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut started = false;
    let mut quote: Option<char> = None;
    let mut chars = command.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(active) => {
                if ch == active {
                    quote = None;
                } else if ch == '\\' && active == '"' {
                    match chars.next() {
                        Some(escaped) => current.push(escaped),
                        None => return Err("trailing escape in double-quoted string".to_string()),
                    }
                } else {
                    current.push(ch);
                }
                started = true;
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    started = true;
                }
                '\\' => match chars.next() {
                    Some(escaped) => {
                        current.push(escaped);
                        started = true;
                    }
                    None => return Err("trailing escape".to_string()),
                },
                c if c.is_whitespace() => {
                    if started {
                        parts.push(std::mem::take(&mut current));
                        started = false;
                    }
                }
                c => {
                    current.push(c);
                    started = true;
                }
            },
        }
    }
    if quote.is_some() {
        return Err("unterminated quote".to_string());
    }
    if started {
        parts.push(current);
    }
    if parts.is_empty() {
        return Err("command is empty".to_string());
    }
    Ok(parts)
}

/// Renders the configured prompt template with issue and attempt fields.
pub fn render_prompt(template: &str, issue: &TrackerIssue, attempt: u32) -> String {
    let description = issue.description.as_deref().unwrap_or("");
    let url = issue.url.as_deref().unwrap_or("");
    template
        .replace("{{issue.identifier}}", &issue.identifier)
        .replace("{{issue.title}}", &issue.title)
        .replace("{{issue.description}}", description)
        .replace("{{issue.state}}", &issue.state)
        .replace("{{issue.id}}", &issue.id)
        .replace("{{issue.url}}", url)
        .replace("{{attempt}}", &attempt.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AgentConfig, SchedulerConfig, TrackerConfig, WorkspaceConfig};
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        let mut permissions = fs::metadata(&path).expect("metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod");
        path
    }

    fn success_script(marker: &str) -> String {
        format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      printf '%s\n' 'done' > "{marker}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"completed"}}}}}}'
      ;;
  esac
done
"#
        )
    }

    fn base_config(dir: &Path, tracker_path: &Path, agent_script: &Path) -> OrchestratorConfig {
        let ws_root = dir.join("workspaces");
        fs::create_dir_all(&ws_root).expect("workspace root");
        OrchestratorConfig {
            scheduler: SchedulerConfig {
                max_concurrent_tasks: 2,
                poll_interval_ms: 25,
                max_retries: 2,
                initial_backoff_ms: 10,
                max_backoff_ms: 40,
                ..SchedulerConfig::default()
            },
            workspace: WorkspaceConfig {
                root: ws_root,
                ..WorkspaceConfig::default()
            },
            tracker: TrackerConfig {
                enabled: true,
                provider: "local".to_string(),
                path: Some(tracker_path.display().to_string()),
                active_states: vec!["todo".to_string(), "in progress".to_string()],
                terminal_states: vec!["done".to_string(), "closed".to_string()],
                completed_state: Some("done".to_string()),
                ..TrackerConfig::default()
            },
            agent: AgentConfig {
                command: agent_script.display().to_string(),
                args: Vec::new(),
                startup_timeout_seconds: 5,
                turn_timeout_seconds: 5,
                ..AgentConfig::default()
            },
            ..OrchestratorConfig::default()
        }
    }

    fn write_issues(path: &Path, issues: &serde_json::Value) {
        fs::write(path, serde_json::to_string_pretty(issues).expect("json")).expect("write issues");
    }

    #[test]
    fn run_once_dispatches_agent_updates_tracker_and_cleans_terminal_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let marker = dir.path().join("turn-started");
        let after_marker = dir.path().join("hook-ran");
        let script = write_script(
            dir.path(),
            "codex.sh",
            &success_script(&marker.display().to_string()),
        );
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "101",
                    "identifier": "ORC-1",
                    "title": "First issue",
                    "description": "Do the thing",
                    "state": "todo",
                    "labels": ["ready"],
                    "dispatchable": true
                },
                {
                    "id": "102",
                    "identifier": "ORC-2",
                    "title": "Not ready",
                    "state": "todo",
                    "labels": [],
                    "dispatchable": false
                }
            ]),
        );
        let mut config = base_config(dir.path(), &tracker_path, &script);
        config.tracker.required_labels = vec!["ready".to_string()];
        config.workspace.after_create =
            Some(format!("sh -c 'printf hook > {}'", after_marker.display()));
        let mut runtime = OrchestratorRuntime::from_config(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.dispatched, 1, "{}", report.summary());
        assert!(marker.exists(), "agent turn request was not received");
        assert!(after_marker.exists(), "after_create hook did not run");
        let issues: Vec<serde_json::Value> =
            serde_json::from_str(&fs::read_to_string(&tracker_path).expect("issues"))
                .expect("json");
        assert_eq!(issues[0]["state"], "done");
        assert_eq!(issues[1]["state"], "todo");
        // Second run_once reconciles terminal issue workspace cleanup.
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("second run");
        assert_eq!(report.completed, 0);
        let ws_root = dir.path().join("workspaces");
        let remaining = fs::read_dir(&ws_root).expect("read root").count();
        assert_eq!(remaining, 0, "terminal workspace should be removed");
    }

    #[test]
    fn failing_attempt_retries_then_succeeds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        let counter = dir.path().join("counter");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "201",
                    "identifier": "ORC-3",
                    "title": "Retry issue",
                    "state": "todo"
                }
            ]),
        );
        let script_body = format!(
            r#"#!/bin/sh
count_file="{}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"thread":{{"id":"thr-1"}}}}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
      count=0
      if [ -f "$count_file" ]; then count=$(cat "$count_file"); fi
      count=$((count + 1))
      printf '%s' "$count" > "$count_file"
      if [ "$count" -eq 1 ]; then
        printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"failed","error":{{"message":"first attempt fails"}}}}}}}}'
      else
        printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thr-1","turn":{{"id":"turn-1","status":"completed"}}}}}}'
      fi
      ;;
  esac
done
"#,
            counter.display()
        );
        let script = write_script(dir.path(), "flaky.sh", &script_body);
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = OrchestratorRuntime::from_config(config).expect("runtime");
        let report = runtime
            .run(RuntimeOptions {
                once: true,
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert_eq!(report.completed, 1, "{}", report.summary());
        assert_eq!(report.failed_attempts, 1, "{}", report.summary());
        assert_eq!(report.retries_scheduled, 1, "{}", report.summary());
        assert_eq!(fs::read_to_string(&counter).expect("counter"), "2");
    }

    #[test]
    fn max_cycles_cancels_slow_worker_and_drains() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tracker_path = dir.path().join("issues.json");
        write_issues(
            &tracker_path,
            &serde_json::json!([
                {
                    "id": "301",
                    "identifier": "ORC-4",
                    "title": "Slow issue",
                    "state": "todo"
                }
            ]),
        );
        let script = write_script(
            dir.path(),
            "slow.sh",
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
      sleep 30
      ;;
  esac
done
"#,
        );
        let config = base_config(dir.path(), &tracker_path, &script);
        let mut runtime = OrchestratorRuntime::from_config(config).expect("runtime");
        let started = Instant::now();
        let report = runtime
            .run(RuntimeOptions {
                max_cycles: Some(1),
                ..RuntimeOptions::default()
            })
            .expect("run");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "cancellation took too long: {:?}",
            started.elapsed()
        );
        assert_eq!(report.completed, 0, "{}", report.summary());
        assert_eq!(report.cancelled, 1, "{}", report.summary());
    }

    #[test]
    fn hook_command_parser_supports_quotes_and_rejects_malformed() {
        let parts = parse_hook_command("sh -c 'printf hello'").expect("parse");
        assert_eq!(parts, vec!["sh", "-c", "printf hello"]);
        assert!(parse_hook_command("sh 'unterminated").is_err());
        assert!(parse_hook_command("   ").is_err());
    }

    #[test]
    fn prompt_rendering_replaces_issue_fields() {
        let mut issue = TrackerIssue::new("9", "ORC-9", "Title", "todo");
        issue.description = Some("Body".to_string());
        let rendered = render_prompt(
            "{{issue.identifier}} {{issue.title}} {{issue.state}} {{attempt}}: {{issue.description}}",
            &issue,
            2,
        );
        assert_eq!(rendered, "ORC-9 Title todo 2: Body");
    }

    #[test]
    fn workspace_keys_are_deterministic_and_safe() {
        let issue = TrackerIssue::new("9", "../weird identifier#1", "Title", "todo");
        let key = workspace_key(&issue);
        assert!(validate_workspace_key(&key).is_ok());
        assert_eq!(key, workspace_key(&issue));
        assert_ne!(
            key,
            workspace_key(&TrackerIssue::new(
                "10",
                "../weird identifier#1",
                "Title",
                "todo"
            ))
        );
    }
}
