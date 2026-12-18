# Threat Model — Rejentt Orchestrator

Status: design-stage threat model; effective after acceptance. This document
identifies trust boundaries, threats, and mitigations for the Rust baseline.
It describes required controls, not measured results.

## Scope

- Orchestrator core runtime (scheduler, workspace, tracker port, codex runner)
- CLI interface and host lifecycle
- Baseline only; extensions (GitHub gateway, MCP, cloud adapter) are out of
  scope until individually gated.

## Trust Boundaries

| Boundary | Actors | Controls |
|----------|--------|----------|
| CLI -> Runtime | User / operator | Argument validation, exit codes, structured logging |
| Runtime -> Workspace | Orchestrator process | Canonical root containment, symlink rejection, per-task isolation |
| Runtime -> Child processes | Codex app-server, external agents | Sanitized environment (no secrets), bounded timeouts, process reaping |
| Runtime -> Tracker | External tracker service | Typed port interface, eligibility checks, no live writes by default |
| Runtime -> Model/Provider | External model provider | Adapter boundary, no credential leakage in logs |

## Threat Model

### T1 — Workspace escape via path traversal or symlink

**Threat:** A malicious or malformed task requests a workspace path outside the
canonical root (e.g. `../../../etc/passwd`) or a symlink pointing outside root.

**Mitigation:**
- `WorkspaceManager::new` canonicalizes and validates the root once; every
  `create`/`remove`/`run_hook` re-validates that the stored root still resolves
  to itself. Workspace paths are `root.join(id)` where `id` is a plain decimal
  `TaskId` — no `..` or separator injection possible.
- `has_symlink_in_path` validates the full path suffix for disallowed components
  (`..`, root, prefixes) before consulting filesystem metadata, then walks
  components below the canonical root without resolving them and fails closed
  on symlinks, out-of-root paths, and unverifiable components (relative inputs
  resolve against the current directory).
- `create` claims the workspace leaf atomically with `create_dir`; `remove`
  and `run_hook` verify containment before acting.

**Residual risk:** Containment checks and pathname operations are separate and
are not bound to an open directory handle, so a TOCTOU race (CWE-367) is
possible if an untrusted process can replace the stored canonical root, any
ancestor, or a workspace leaf between check and use. The baseline trust
boundary therefore requires deployed workers to run without write access to
the canonical root, its ancestors, and workspace leaves (including the ability
to unlink or replace a leaf); this deployment prerequisite is not verified by
`WorkspaceManager` or `CodexRunner`. Path construction itself prevents `..`
and separator injection; binding operations to directory handles would require
OS support outside the safe baseline API and dependencies.

### T2 — Credential leakage into child process environment

**Threat:** Tracker credentials (tokens, API keys, passwords) inherited by
Codex app-server or external agent child processes.

**Mitigation:**
- `CodexRunner::start` and `WorkspaceManager::run_hook` clear the child
  environment and apply an explicit allowlist (`PATH`, `HOME`, `USER`,
  `LOGNAME`, `TMPDIR`, locale and `TERM`) through `process::apply_sanitized_env`,
  reading the host environment with non-panicking OS strings. Tracker
  credentials and unrelated variables are not inherited.
- The internal `kill` helper is launched only from absolute system paths with
  a cleared environment (only `LC_ALL=C`) and never resolves through the
  host's `PATH` or receives ambient credentials.
- `is_secret_key` provides an additional secret-name classification helper;
  it is not relied on as a denylist for child environment isolation.
- Hook stdout/stderr use null stdio, and child processes are launched without
  shell interpolation.
- `ProviderProfile.safe_repr()` omits `auth_token` from log output.
- `#![forbid(unsafe_code)]` prevents bypassing environment controls via FFI.

**Residual risk:** Callers must not inject secrets through args/stdin; CLI
args are visible in `/proc` on some systems — avoid passing secrets as CLI
arguments. The allowlist does not inherit and remap arbitrary non-secret
worker configuration variables: there is no per-launch environment override in
the baseline API, so a hook or app-server that depends on a variable outside
the allowlist must receive its non-secret configuration through another channel
(explicit command arguments or files inside the workspace).

### T3 — Unbounded resource consumption (DoS)

**Threat:** A runaway task consumes unbounded CPU, memory, or file descriptors,
starving the scheduler.

**Mitigation:**
- `Scheduler` enforces bounded concurrency slots (`max_slots`).
  `Scheduler::enqueue` accepts distinct task IDs without a queue-capacity
  check, so the waiting queue is unbounded: `max_slots` limits active claims
  only. Callers must apply admission limits to constrain queued tasks.
- `WorkspaceManager::run_hook` bounds hook execution, runs the child in its own
  process group with null stdio, checks cancellation and readable process-state
  observation before spawning, observes leader exit without reaping so the PID
  and process-group ID stay reserved, signals the whole group before reaping
  within a bounded reap deadline, and supports cooperative cancellation. Group
  signal or bounded-reap failures return typed `ProcessGroupCleanupFailed`
  errors instead of silently claiming cleanup; a leader that outlives the reap
  deadline is transferred to the shared reaper and reaped after it exits. An
  observation failure whose cleanup succeeds returns `IoError`, while
  observation failure followed by cleanup failure returns
  `ProcessGroupCleanupFailed` with both causes. A hook leader may already have
  exited, including successfully, before cleanup fails, so callers must not
  treat that error as proof the hook had no effect or blindly replay it.
  Cleanup signals the whole process group before returning, including after a
  successful leader exit, but does not wait for same-group descendants to
  exit; an integration that needs same-group background work to finish must
  join it within the hook or transfer ownership to a separately managed
  service. If cleanup defers a live hook leader to the shared reaper, the
  workspace path is quarantined until the reaper confirms the leader exited;
  lifecycle operations on that path return `WorkspaceCleanupPending`, and
  `ProcessSupervisor::wait_for_workspace_cleanup` acknowledges when the
  quarantine clears.
- `CodexRunner` supervises child stdin/stdout over local sockets with bounded
  read/write timeouts and a shared shutdown flag, so cleanup can interrupt
  blocked I/O workers and join them even if a process outside the group still
  holds a socket open. It applies a bounded reader event queue, a maximum
  inbound line length, a bounded telemetry event history with a dropped-event
  counter, a cumulative per-turn transcript byte budget for non-completion
  messages, and monotonic deadlines on every send, receive, startup, and turn
  operation; EOF diagnosis grace is capped by the caller's remaining deadline.
  Inbound frames exceeding the line limit are drained through their delimiter
  and skipped rather than tearing down the session; skipped frames are counted,
  non-completion messages that exceed the transcript budget are omitted from
  the retained transcript without stopping the session, and `TurnResult`
  reports `omitted_messages` and `omitted_approval_requests` so callers can
  detect incomplete approval records (oversized frames are counted
  conservatively because their type cannot be inspected without retaining the
  frame). A matching turn completion is authoritative and always returned,
  even if retaining it crosses the budget, so retained transcript memory stays
  bounded by the budget plus that completion message. A standalone `receive`
  timeout leaves the session running so a caller can poll again for a late
  reply; startup and turn deadlines, cancellation (including an independent
  shared flag checked during an active turn and before workspace validation in
  `send`, plus the standalone `receive` timeout path), protocol errors, and
  malformed or closed transports terminate the child process group.
  Executable paths and relative `PATH` entries are resolved against the
  caller's host working directory before the child changes into the workspace,
  and an absolute pathname from that lookup is launched; bare commands try
  `PATH` candidates in order and continue past candidates that cannot be
  inspected or launched (including scripts with missing interpreters), while
  an explicitly named broken executable returns `StartError` without searching
  for a substitute. This does not exclude task-controlled executables or pin
  executable identity: callers must supply a trusted host working directory,
  `PATH`, and executable location outside task-controlled locations. Cleanup
  reports typed `CleanupFailed` errors when a group signal or bounded leader
  reap fails and retains them across repeated cancellation; a leader that
  outlives the reap deadline is transferred to the shared reaper instead of
  being dropped and quarantines the runner's canonical workspace until the
  reaper confirms exit. Startup worker-spawn failures whose cleanup fails also
  surface as `CleanupFailed`. `kill` helpers are selected only from absolute
  system paths with cleared environments and bounded timeouts and diagnostic
  reads; a helper that outlives its reap window is likewise transferred to the
  shared reaper.
- `ProcessSupervisor` owns the reaper shared by `CodexRunner` and
  `WorkspaceManager`; a supervisor must outlive every component that borrows
  its reaper handle. While the supervisor remains alive, failed startup and
  component teardown drop only their borrowed reaper handle, so they return
  after bounded foreground cleanup while the supervisor keeps reaping
  abandoned helpers and leaders after exit. If the supervisor is dropped first,
  dropping a remaining component drops the last reaper handle, which may join
  the worker and wait for deferred children. Dropping the last reaper
  handle—not necessarily the last supervisor handle—marks shutdown, keeps
  reaping every deferred child until it exits, and joins the worker instead of
  detaching it. The deferred-child queue is not capacity-bounded: repeated
  cleanup timeouts can accumulate pending live children if the host keeps
  admitting replacements, and final shutdown waits until all of them exit.
  Callers must limit process admission. Workspace-tagged deferrals quarantine
  the canonical workspace path until the reaper confirms the leader exited:
  `ProcessSupervisor::is_workspace_cleanup_pending` reports the quarantine and
  `wait_for_workspace_cleanup` acknowledges it, while `WorkspaceManager`
  lifecycle operations and `CodexRunner::start` reject quarantined paths with
  `WorkspaceCleanupPending` instead of letting a replacement take over before
  the previous leader is confirmed stopped. Stderr is discarded so it cannot
  fill a pipe.
- `RetryPolicy.max_retries` bounds retry attempts; terminal state prevents
  unbounded retries.
- The reader event queue and per-turn transcript retention are bounded; the
  scheduler task queue and the deferred-child cleanup queue are not
  capacity-bounded and require caller-side admission limits (see above and
  Residual risk). No worker is detached because the last reaper handle joins
  it (per Rust Engineering Standard).

**Residual risk:** Per-task memory limits not enforced at OS level; future
cgroups/ulimit integration may be needed. Process-group signaling only reaches
processes that remain in the child's group; a process that creates a new
session or process group can escape termination (cleanup still reports success
for the group it could signal, bounds shutdown of I/O workers, and does not
claim the escaped process exited). The shared deferred-child cleanup queue is
not capacity-bounded: repeated cleanup attempts that leave children alive can
accumulate deferred children beyond active-work limits if replacements keep
being admitted, increasing resource use and delaying final shutdown until
every deferred child exits. Callers must bound process admission; enforcing a
hard bound would require reserving capacity before spawning processes that may
need deferral. Workspace quarantine prevents the baseline adapters from
reusing or recreating a tagged workspace path until the reaper acknowledges
exit, but it does not itself stop a deferred leader and does not protect a
path reused outside those adapters; callers must respect the quarantine and
await acknowledgment before reusing a workspace path. Hooks that leave
same-group background work running after the leader exits, including success,
have that work signaled by cleanup before returning, but cleanup does not wait
for those descendants to exit; such work may still be shutting down and must
be joined in the hook or handled through a separately managed service.

### T4 — Unsafe code / FFI vulnerabilities

**Threat:** Unsafe Rust or FFI introduces memory safety bugs, allowing
arbitrary code execution or sandbox escape.

**Mitigation:**
- `#![forbid(unsafe_code)]` at crate root — nested `allow` cannot override.
- No `unsafe` blocks anywhere in first-party code.
- External Git/Codex/agent tools are external integrations, not embedded
  language runtimes (per Rust Engineering Standard).

**Residual risk:** Dependencies may contain unsafe code; dependency review
required before adoption.

### T5 — Uncontrolled retry / infinite loop

**Threat:** A failing task is retried indefinitely, wasting resources and
masking underlying faults.

**Mitigation:**
- `Scheduler::fail` decrements `retries_remaining`; when exhausted, task moves
  to `Terminal`.
- No unbounded retries or double claims (per Rust Engineering Standard).
- `Scheduler::restart` explicitly re-queues terminal tasks with fresh retry
  budget — operator-initiated only.

**Residual risk:** None identified for baseline.

### T6 — Reconciliation drift (lost or duplicated effects)

**Threat:** Scheduler active state diverges from terminal state, causing lost
work or duplicate side effects.

**Mitigation:**
- `Scheduler::reconcile` produces `ReconciliationReport` detecting active
  tasks not in terminal state and terminal tasks still occupying slots.
- Slot release is atomic with state transition (complete/fail/cancel).
- `stall detection` moves stuck running tasks to Failed.

**Residual risk:** Reconciliation must be invoked periodically by the host;
baseline does not include a watchdog thread.

### T7 — CLI argument injection

**Threat:** Malformed CLI arguments cause undefined behavior or unexpected
task execution.

**Mitigation:**
- `CliApp::parse_args` returns typed `CliError` for invalid arguments
  (unknown command, missing `--goal`, non-numeric `--max-actions`).
- Empty goal produces `UsageError` exit code, not task execution.
- No shell interpolation of untrusted input.

**Residual risk:** None identified for baseline.

## Security Properties (Baseline)

1. **Workspace containment:** No workspace path escapes the canonical root;
   symlinks are rejected, provided deployed workers cannot write to the
   canonical root, its ancestors, or workspace leaves (including unlinking or
   replacing a leaf); pathname checks remain subject to the documented TOCTOU
   deployment prerequisite (see T1 residual risk).
2. **Secret isolation:** No tracker credentials reach child processes or logs.
3. **Bounded concurrency:** Slot count is fixed and limits active claims only;
   the scheduler task queue is unbounded (`Scheduler::enqueue` has no capacity
   check) and requires caller-side admission limits. The reader event queue and
   per-turn transcript retention are bounded; the deferred-child cleanup queue
   is not capacity-bounded and requires caller-side admission limits (see T3).
4. **Bounded retries:** Max retries enforced; terminal state prevents loops.
5. **Safe Rust:** `#![forbid(unsafe_code)]`; no first-party unsafe code.
6. **Deterministic cleanup:** Child process groups are signaled before leader
   reaping on timeout, cancellation, error, or completion; cleanup failures
   return typed errors; deferred workspace-tagged leaders quarantine their
   workspace path until reaper acknowledgment; slots are released on
   complete/fail/cancel.

## Out of Scope (Baseline)

- Cryptographic signing of traces/events
- Multi-tenant isolation (single-tenant baseline)
- Network egress filtering
- Hardware-level side-channel mitigations

These may be considered for future extensions after individual gating.
