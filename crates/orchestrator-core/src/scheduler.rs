//! Scheduler, retries and reconciliation for Rejentt Orchestrator.
//!
//! Provides a single scheduling authority that owns task scheduling state,
//! manages bounded concurrency slots, enforces retry/backoff policy, detects
//! stalls, and reconciles active vs terminal task states. Safe Rust by
//! default; all external inputs produce typed errors, never panics.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Typed identifier for a scheduled task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Ord, PartialOrd, Default)]
pub struct TaskId(u64);

impl TaskId {
    /// Creates a new task identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed error domain for scheduler operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerError {
    /// The task is not known to the scheduler.
    NotFound {
        /// The task identifier that was not found.
        id: TaskId,
    },
    /// The task is already claimed by another slot.
    AlreadyClaimed {
        /// The task identifier that is already claimed.
        id: TaskId,
    },
    /// No concurrency slot is available.
    SlotUnavailable,
    /// The maximum retry count has been exhausted.
    MaxRetriesExceeded {
        /// The task identifier that exhausted retries.
        id: TaskId,
    },
    /// A stall was detected for the task.
    StallDetected {
        /// The task identifier that is stalled.
        id: TaskId,
    },
    /// Reconciliation mismatch between active and terminal state.
    ReconciliationMismatch {
        /// The task identifier with the mismatch.
        id: TaskId,
    },
}

impl std::fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchedulerError::NotFound { id } => {
                write!(f, "task not found: {}", id.value())
            }
            SchedulerError::AlreadyClaimed { id } => {
                write!(f, "task already claimed: {}", id.value())
            }
            SchedulerError::SlotUnavailable => {
                write!(f, "no concurrency slot available")
            }
            SchedulerError::MaxRetriesExceeded { id } => {
                write!(f, "max retries exceeded for task: {}", id.value())
            }
            SchedulerError::StallDetected { id } => {
                write!(f, "stall detected for task: {}", id.value())
            }
            SchedulerError::ReconciliationMismatch { id } => {
                write!(f, "reconciliation mismatch for task: {}", id.value())
            }
        }
    }
}

impl std::error::Error for SchedulerError {}

/// Lifecycle state of a scheduled task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    /// Queued and waiting for a slot.
    Queued,
    /// Claimed by a slot and running.
    Running,
    /// Completed successfully.
    Completed,
    /// Failed and eligible for retry.
    Failed,
    /// Terminal failure after max retries.
    Terminal,
    /// Cancelled before completion.
    Cancelled,
}

/// Retry policy configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Maximum number of retry attempts.
    pub max_retries: u32,
    /// Initial backoff delay.
    pub initial_backoff: Duration,
    /// Maximum backoff delay (cap for exponential backoff).
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
        }
    }
}

/// Scheduling slot: one concurrent task execution.
#[derive(Debug, Clone)]
pub struct Slot {
    /// Slot identifier.
    pub id: u64,
    /// Task currently running in this slot, if any.
    pub task: Option<TaskId>,
    /// Instant when the task was claimed (for stall detection).
    pub claimed_at: Option<Instant>,
}

impl Slot {
    /// Creates a new free slot with the given identifier.
    pub fn new(id: u64) -> Self {
        Self {
            id,
            task: None,
            claimed_at: None,
        }
    }

    /// Returns true if no task is currently assigned to this slot.
    pub fn is_free(&self) -> bool {
        self.task.is_none()
    }
}

/// Single scheduling authority.
///
/// All scheduling decisions go through this struct. It owns the queue of
/// queued tasks, the pool of concurrency slots, retry state, and the set of
/// terminal tasks.
pub struct Scheduler {
    /// Maximum number of concurrent task slots.
    max_slots: u64,
    /// Concurrency slots.
    slots: Vec<Slot>,
    /// Queue of queued task IDs (BTreeMap keyed by priority/enqueue order).
    queue: VecDeque<TaskId>,
    /// Current state of each known task.
    states: HashMap<TaskId, TaskState>,
    /// Retry attempts remaining per task.
    retries_remaining: HashMap<TaskId, u32>,
    /// Retry policy applied to all tasks.
    retry_policy: RetryPolicy,
    /// Terminal (completed/failed-terminal/cancelled) task IDs.
    terminal: Vec<TaskId>,
    /// Tasks detected as stalled.
    stalled: Vec<TaskId>,
}

impl Scheduler {
    /// Creates a new scheduler with `max_slots` concurrency slots.
    pub fn new(max_slots: u64) -> Self {
        Self {
            max_slots,
            slots: (0..max_slots).map(Slot::new).collect(),
            queue: VecDeque::new(),
            states: HashMap::new(),
            retries_remaining: HashMap::new(),
            retry_policy: RetryPolicy::default(),
            terminal: Vec::new(),
            stalled: Vec::new(),
        }
    }

    /// Returns the maximum number of concurrency slots.
    pub fn max_slots(&self) -> u64 {
        self.max_slots
    }

    /// Returns the number of free slots.
    pub fn free_slots(&self) -> u64 {
        self.slots.iter().filter(|s| s.is_free()).count() as u64
    }

    /// Enqueues a task for scheduling.
    ///
    /// Returns an error if the task is already known.
    pub fn enqueue(&mut self, id: TaskId) -> Result<(), SchedulerError> {
        if self.states.contains_key(&id) {
            return Err(SchedulerError::AlreadyClaimed { id });
        }
        self.states.insert(id, TaskState::Queued);
        self.retries_remaining
            .insert(id, self.retry_policy.max_retries);
        self.queue.push_back(id);
        Ok(())
    }

    /// Claims a free slot for the next queued task.
    ///
    /// Returns the slot ID and task ID claimed, or `SlotUnavailable` if no
    /// slot is free.
    pub fn claim_next(&mut self) -> Result<(u64, TaskId), SchedulerError> {
        let task_id = match self.queue.pop_front() {
            Some(id) => id,
            None => return Err(SchedulerError::SlotUnavailable),
        };

        // Find the first free slot.
        let slot_idx = match self.slots.iter().position(|s| s.is_free()) {
            Some(idx) => idx,
            None => {
                // No free slot: put the task back at the front of the queue.
                self.queue.push_front(task_id);
                return Err(SchedulerError::SlotUnavailable);
            }
        };

        let slot_id = self.slots[slot_idx].id;
        self.slots[slot_idx].task = Some(task_id);
        self.slots[slot_idx].claimed_at = Some(Instant::now());
        self.states.insert(task_id, TaskState::Running);

        Ok((slot_id, task_id))
    }

    /// Marks a task as completed in its slot.
    pub fn complete(&mut self, slot_id: u64, task_id: TaskId) -> Result<(), SchedulerError> {
        self.release_slot(slot_id, task_id)?;
        self.states.insert(task_id, TaskState::Completed);
        self.terminal.push(task_id);
        Ok(())
    }

    /// Marks a task as failed. Retries if attempts remain, otherwise terminal.
    pub fn fail(&mut self, slot_id: u64, task_id: TaskId) -> Result<(), SchedulerError> {
        self.release_slot(slot_id, task_id)?;

        let retries = self.retries_remaining.get(&task_id).copied().unwrap_or(0);
        if retries > 0 {
            self.retries_remaining.insert(task_id, retries - 1);
            self.states.insert(task_id, TaskState::Failed);
            // Re-queue for retry.
            self.queue.push_back(task_id);
        } else {
            self.states.insert(task_id, TaskState::Terminal);
            self.terminal.push(task_id);
        }

        Ok(())
    }

    /// Releases a slot for a failed task without re-queuing it.
    ///
    /// Used by runtimes that own retry timing externally. The task becomes
    /// terminal in the scheduler so reconciliation remains clean.
    pub fn fail_terminal_now(
        &mut self,
        slot_id: u64,
        task_id: TaskId,
    ) -> Result<(), SchedulerError> {
        self.release_slot(slot_id, task_id)?;
        self.states.insert(task_id, TaskState::Terminal);
        if !self.terminal.contains(&task_id) {
            self.terminal.push(task_id);
        }
        Ok(())
    }

    /// Cancels a running or queued task.
    pub fn cancel(&mut self, task_id: TaskId) -> Result<(), SchedulerError> {
        if self.states.get(&task_id) == Some(&TaskState::Terminal) {
            return Err(SchedulerError::NotFound { id: task_id });
        }

        // Release slot if running.
        for slot in &mut self.slots {
            if slot.task == Some(task_id) {
                slot.task = None;
                slot.claimed_at = None;
            }
        }

        // Remove from queue if queued.
        self.queue.retain(|&id| id != task_id);

        self.states.insert(task_id, TaskState::Cancelled);
        self.terminal.push(task_id);

        Ok(())
    }

    /// Detects stalls: running tasks exceeding `stall_threshold` since claim.
    pub fn detect_stalls(&mut self, stall_threshold: Duration) -> Vec<TaskId> {
        let mut newly_stalled = Vec::new();

        for slot in &self.slots {
            if let Some(task_id) = slot.task
                && let Some(claimed_at) = slot.claimed_at
                && claimed_at.elapsed() >= stall_threshold
                && !self.stalled.contains(&task_id)
            {
                self.stalled.push(task_id);
                newly_stalled.push(task_id);
                self.states.insert(task_id, TaskState::Failed);
            }
        }

        newly_stalled
    }

    /// Reconciles active (running) tasks against terminal state.
    ///
    /// Returns a list of task IDs that are running but not in terminal state
    /// (active reconciliation mismatches) and terminal tasks not accounted
    /// for (terminal reconciliation mismatches).
    pub fn reconcile(&self) -> ReconciliationReport {
        let mut active_mismatch = Vec::new();
        let mut terminal_mismatch = Vec::new();

        // Active tasks that are not terminal.
        for slot in &self.slots {
            if let Some(task_id) = slot.task
                && !self.terminal.contains(&task_id)
                && self.states.get(&task_id) != Some(&TaskState::Terminal)
            {
                active_mismatch.push(task_id);
            }
        }

        // Terminal tasks that still have a slot (leaked).
        for task_id in &self.terminal {
            if self.slots.iter().any(|s| s.task == Some(*task_id)) {
                terminal_mismatch.push(*task_id);
            }
        }

        let is_clean = active_mismatch.is_empty() && terminal_mismatch.is_empty();

        ReconciliationReport {
            active_mismatch,
            terminal_mismatch,
            is_clean,
        }
    }

    /// Restarts the scheduler state for a given task after a terminal
    /// outcome. Clears retry count and re-queues.
    pub fn restart(&mut self, task_id: TaskId) -> Result<(), SchedulerError> {
        if !self.terminal.contains(&task_id) {
            return Err(SchedulerError::NotFound { id: task_id });
        }

        self.terminal.retain(|&id| id != task_id);
        self.states.insert(task_id, TaskState::Queued);
        self.retries_remaining
            .insert(task_id, self.retry_policy.max_retries);
        self.queue.push_back(task_id);

        Ok(())
    }

    /// Removes terminal bookkeeping after the owning runtime has consumed the
    /// task outcome. Running tasks are left intact.
    pub(crate) fn retire(&mut self, task_id: TaskId) {
        if self.slots.iter().any(|slot| slot.task == Some(task_id)) {
            return;
        }
        self.queue.retain(|&id| id != task_id);
        self.states.remove(&task_id);
        self.retries_remaining.remove(&task_id);
        self.terminal.retain(|&id| id != task_id);
        self.stalled.retain(|&id| id != task_id);
    }

    /// Returns the current state of a task.
    pub fn state(&self, task_id: TaskId) -> Option<TaskState> {
        self.states.get(&task_id).copied()
    }

    /// Returns the retry policy.
    pub fn retry_policy(&self) -> &RetryPolicy {
        &self.retry_policy
    }

    /// Sets a custom retry policy.
    pub fn set_retry_policy(&mut self, policy: RetryPolicy) {
        self.retry_policy = policy;
    }

    /// Returns the number of terminal tasks.
    pub fn terminal_count(&self) -> usize {
        self.terminal.len()
    }

    /// Returns the number of stalled tasks.
    pub fn stalled_count(&self) -> usize {
        self.stalled.len()
    }

    fn release_slot(&mut self, slot_id: u64, task_id: TaskId) -> Result<(), SchedulerError> {
        let slot = self
            .slots
            .iter_mut()
            .find(|s| s.id == slot_id)
            .ok_or(SchedulerError::NotFound { id: task_id })?;

        if slot.task != Some(task_id) {
            return Err(SchedulerError::NotFound { id: task_id });
        }

        slot.task = None;
        slot.claimed_at = None;

        Ok(())
    }
}

/// Report from scheduler reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconciliationReport {
    /// Active tasks with terminal-state mismatches.
    pub active_mismatch: Vec<TaskId>,
    /// Terminal tasks still occupying slots.
    pub terminal_mismatch: Vec<TaskId>,
    /// Whether reconciliation is clean.
    pub is_clean: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn task_id_round_trip() {
        let id = TaskId::new(42);
        assert_eq!(id.value(), 42);
    }

    #[test]
    fn enqueue_and_claim() {
        let mut scheduler = Scheduler::new(2);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        scheduler.enqueue(TaskId::new(2)).unwrap();

        assert_eq!(scheduler.free_slots(), 2);

        let (slot_id, task_id) = scheduler.claim_next().unwrap();
        assert_eq!(task_id.value(), 1);
        assert_eq!(scheduler.free_slots(), 1);
        assert_eq!(scheduler.state(task_id), Some(TaskState::Running));

        let (slot_id2, task_id2) = scheduler.claim_next().unwrap();
        assert_eq!(task_id2.value(), 2);
        assert_eq!(slot_id2, slot_id + 1);
        assert_eq!(scheduler.free_slots(), 0);
    }

    #[test]
    fn slot_unavailable_when_full() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        scheduler.claim_next().unwrap();

        let result = scheduler.claim_next();
        assert!(matches!(result, Err(SchedulerError::SlotUnavailable)));
    }

    #[test]
    fn complete_frees_slot() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();
        assert_eq!(scheduler.free_slots(), 0);

        scheduler.complete(slot_id, task_id).unwrap();
        assert_eq!(scheduler.free_slots(), 1);
        assert_eq!(scheduler.state(task_id), Some(TaskState::Completed));
        assert_eq!(scheduler.terminal_count(), 1);
    }

    #[test]
    fn fail_retries_then_terminal() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();

        // First failure: re-queued for retry.
        scheduler.fail(slot_id, task_id).unwrap();
        assert_eq!(scheduler.state(task_id), Some(TaskState::Failed));
        assert_eq!(scheduler.free_slots(), 1);

        // Claim again for retry.
        let (slot_id2, task_id2) = scheduler.claim_next().unwrap();
        assert_eq!(task_id2, task_id);

        // Fail again until terminal (max_retries = 3, 1 already used).
        scheduler.fail(slot_id2, task_id2).unwrap();
        assert_eq!(scheduler.state(task_id), Some(TaskState::Failed));

        let (slot_id3, task_id3) = scheduler.claim_next().unwrap();
        assert_eq!(task_id3, task_id);
        scheduler.fail(slot_id3, task_id3).unwrap();
        assert_eq!(scheduler.state(task_id), Some(TaskState::Failed));

        // Last retry exhausted -> terminal.
        let (slot_id4, task_id4) = scheduler.claim_next().unwrap();
        assert_eq!(task_id4, task_id);
        scheduler.fail(slot_id4, task_id4).unwrap();

        assert_eq!(scheduler.state(task_id), Some(TaskState::Terminal));
        assert_eq!(scheduler.terminal_count(), 1);
    }

    #[test]
    fn max_retries_exceeded_is_terminal() {
        let mut scheduler = Scheduler::new(1);
        scheduler.set_retry_policy(RetryPolicy {
            max_retries: 1,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
        });
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();

        scheduler.fail(slot_id, task_id).unwrap();
        // One retry used; fail again -> terminal.
        let (slot_id2, task_id2) = scheduler.claim_next().unwrap();
        scheduler.fail(slot_id2, task_id2).unwrap();

        assert_eq!(scheduler.state(task_id), Some(TaskState::Terminal));
    }

    #[test]
    fn cancel_running_task() {
        let mut scheduler = Scheduler::new(2);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (_slot_id, task_id) = scheduler.claim_next().unwrap();

        scheduler.cancel(task_id).unwrap();
        assert_eq!(scheduler.state(task_id), Some(TaskState::Cancelled));
        assert_eq!(scheduler.free_slots(), 2);
        assert_eq!(scheduler.terminal_count(), 1);
    }

    #[test]
    fn cancel_queued_task() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        scheduler.enqueue(TaskId::new(2)).unwrap();

        scheduler.cancel(TaskId::new(1)).unwrap();
        assert_eq!(scheduler.state(TaskId::new(1)), Some(TaskState::Cancelled));

        // Task 2 should still be claimable.
        let (_, task_id) = scheduler.claim_next().unwrap();
        assert_eq!(task_id, TaskId::new(2));
    }

    #[test]
    fn detect_stall() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (_slot_id, task_id) = scheduler.claim_next().unwrap();

        // Manually set claimed_at to the past to simulate a stall.
        scheduler.slots[0].claimed_at = Some(Instant::now() - Duration::from_secs(10));

        let stalled = scheduler.detect_stalls(Duration::from_secs(1));
        assert_eq!(stalled, vec![task_id]);
        assert_eq!(scheduler.state(task_id), Some(TaskState::Failed));
        assert_eq!(scheduler.stalled_count(), 1);
    }

    #[test]
    fn reconcile_clean() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();
        scheduler.complete(slot_id, task_id).unwrap();

        let report = scheduler.reconcile();
        assert!(report.is_clean);
        assert!(report.active_mismatch.is_empty());
        assert!(report.terminal_mismatch.is_empty());
    }

    #[test]
    fn reconcile_detects_mismatch() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();

        // Task is running but not terminal: active mismatch.
        let report = scheduler.reconcile();
        assert!(!report.is_clean);
        assert_eq!(report.active_mismatch, vec![task_id]);

        // Clean up properly.
        scheduler.complete(slot_id, task_id).unwrap();
        let report = scheduler.reconcile();
        assert!(report.is_clean);
    }

    #[test]
    fn restart_terminal_task() {
        let mut scheduler = Scheduler::new(1);
        scheduler.enqueue(TaskId::new(1)).unwrap();
        let (slot_id, task_id) = scheduler.claim_next().unwrap();
        scheduler.fail(slot_id, task_id).unwrap();
        // Use up all retries.
        for _ in 0..scheduler.retry_policy.max_retries {
            let (s, t) = scheduler.claim_next().unwrap();
            scheduler.fail(s, t).unwrap();
        }

        assert_eq!(scheduler.state(task_id), Some(TaskState::Terminal));

        scheduler.restart(task_id).unwrap();
        assert_eq!(scheduler.state(task_id), Some(TaskState::Queued));
        assert_eq!(scheduler.terminal_count(), 0);
    }

    #[test]
    fn retired_terminal_task_releases_all_scheduler_metadata() {
        let mut scheduler = Scheduler::new(1);
        let task_id = TaskId::new(42);
        scheduler.enqueue(task_id).expect("enqueue");
        let (slot_id, _) = scheduler.claim_next().expect("claim");
        scheduler.complete(slot_id, task_id).expect("complete");

        scheduler.retire(task_id);

        assert_eq!(scheduler.state(task_id), None);
        assert_eq!(scheduler.terminal_count(), 0);
        assert_eq!(scheduler.stalled_count(), 0);
    }

    #[test]
    fn not_found_on_unknown_task() {
        let scheduler = Scheduler::new(1);
        assert!(scheduler.state(TaskId::new(999)).is_none());
    }
}
