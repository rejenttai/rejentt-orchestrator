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
  credentials and unrelated variables are not inherited by agent and hook
  children. The GitHub CLI child receives only its documented host auth/config
  variables plus the common runtime allowlist; tokens are never passed in args.
- The internal `kill` helper is launched only from absolute system paths with
  a cleared environment (only `LC_ALL=C`) and never resolves through the
  host's `PATH` or receives ambient credentials.
- `is_secret_key` provides an additional secret-name classification helper;
  it is not relied on as a denylist for child environment isolation.
- Hook stdout/stderr use null stdio, and the launcher passes the configured
  executable and argv without adding a shell.
- Hook executables are resolved before launch and rejected when the resolved
  executable is inside the agent-writable workspace, including PATH lookups.
- `ProviderProfile` debug output and provider-backed mock tracker debug output
  redact `auth_token`.
- `#![forbid(unsafe_code)]` prevents bypassing environment controls via FFI.

**Residual risk:** Hook configuration and argv are trusted operator input. An
operator can explicitly invoke workspace content through an interpreter or
command wrapper, so hook configuration must not delegate code selection to the
workspace. Callers must not inject secrets through args/stdin; CLI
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
- The App Server stdout transport is nonblocking and interruptible, the reader
  queue is capped at eight messages, and notifications buffered during an RPC
  response wait are capped by both count and serialized bytes. Overflow fails
  the session rather than growing memory without bound.
- GitHub CLI children run in a supervised process group with a 30-second
  per-command deadline and bounded stdout/stderr capture. Timeout and cleanup
  failures are surfaced as tracker errors.
- `WorkspaceManager::run_hook` bounds hook execution, runs the child in its own
  process group with null stdio, checks cancellation and readable process-state
  observation before spawning, observes leader exit without reaping so the PID
  and process-group ID stay reserved, signals the whole group before reaping
  within a bounded reap deadline, and supports cooperative cancellation. Group
  signal or bounded-reap failures return typed `ProcessGroupCleanupFailed`
  errors instead of silently claiming cleanup; a leader that outlives the reap
  deadline is transferred to the shared reaper and reaped after it exits, so
  cleanup can return `ProcessGroupCleanupFailed` before the leader is reaped.
  An observation failure whose cleanup succeeds returns `IoError`, while
  observation failure followed by cleanup failure returns
  `ProcessGroupCleanupFailed` with both causes. A hook leader may already have
  exited, including successfully, before cleanup fails, so callers must not
  treat that error as proof the hook had no effect or blindly replay it.
  Cleanup signals the whole process group before returning after successful
  signaling, including after a successful leader exit, but does not wait for
  same-group descendants to exit; an integration that needs same-group
  background work to finish must join it within the hook or transfer ownership
  to a separately managed service. If process-group signaling fails, cleanup
  attempts to kill only the leader directly; same-group descendants may remain
  unsignaled or running, and reaping the leader does not confirm descendant
  exit. That failure also quarantines the workspace until callers resolve the
  typed cleanup error, independently verify no same-group process remains, and
  call `ProcessSupervisor::confirm_workspace_group_cleanup`; callers must not
  reuse the workspace while the failure is unresolved. If cleanup defers a live
  hook leader to the shared reaper, the workspace path is quarantined until the
  reaper confirms the leader exited; reaper wait errors retain the child handle
  and quarantine for retry, releasing only after the reaper reaps the leader or
  independently observes that its PID is gone. Lifecycle operations on a
  quarantined path return `WorkspaceCleanupPending`, and
  `ProcessSupervisor::wait_for_workspace_cleanup` reports acknowledgment (or a
  typed error when the workspace identity cannot be resolved) once the
  quarantine clears. Admission and the protected action are serialized per
  workspace with cleanup deferral publication through a lifecycle lease shared
  by `WorkspaceManager` and `CodexRunner::start`. All components managing a
  workspace must share the same `ProcessSupervisor`, because each
  `ProcessSupervisor::new` instance has separate quarantine and lease state.
- `CodexRunner` supervises child stdin/stdout over local sockets with bounded
  read/write timeouts and a shared shutdown flag, so cleanup can interrupt
  blocked I/O workers and join them even if a process outside the group still
  holds a socket open. It applies a bounded reader event queue, a maximum
  inbound line length, a bounded telemetry event history with a dropped-event
  counter, a cumulative per-turn transcript byte budget for non-completion
  messages, and monotonic deadlines on every send, receive, startup, and turn
  operation; EOF diagnosis grace is capped by the caller's remaining deadline.
  Inbound frames exceeding the line limit are drained through their delimiter
  without being retained; only a frame whose bounded prefix parsing establishes
  a top-level `type` of `telemetry` is classified safe-to-omit, counted, and
  skipped without tearing down the session. Oversized error, ready, completion,
  approval, unknown, unclassified, or unparseable frames return a typed
  `FramingError` and retire the session rather than reporting a turn result;
  classification never retains more than the bounded prefix. Non-completion
  messages that exceed the transcript budget are omitted from the retained
  transcript without stopping the session, and `TurnResult` reports
  `omitted_messages` (transcript omissions plus safely skipped oversized
  telemetry) and `omitted_approval_requests` (matching approval requests
  omitted by the transcript budget) so callers can detect incomplete approval
  records. A matching turn completion is authoritative and returned even if
  retaining it crosses the budget, so retained transcript memory stays bounded
  by the budget plus that completion message; this guarantee applies only to a
  completion frame within the inbound line limit, because an oversized
  completion frame is not retained or accepted as a completion and instead
  produces a framing error. A standalone `receive` timeout leaves the session
  running so a caller can poll again for a late reply; startup and turn
  deadlines, cancellation (including an independent shared flag checked during
  an active turn and before workspace validation in `send`, plus the
  standalone `receive` timeout path), protocol errors, and malformed or closed
  transports terminate the child process group. Executable paths and relative
  `PATH` entries are resolved against the caller's host working directory
  before the child changes into the workspace, and an absolute pathname from
  that lookup is launched; bare commands inspect and attempt host-absolute
  `PATH` candidates in order, continue past candidates that cannot be inspected
  or launched (including scripts with missing interpreters), and stop
  inspecting `PATH` as soon as one launches, while an explicitly named broken
  executable returns `StartError` without searching for a substitute. This
  does not exclude task-controlled executables or pin executable identity:
  callers must supply a trusted host working directory, `PATH`, and executable
  location outside task-controlled locations. Cleanup reports typed
  `CleanupFailed` errors when a group signal or bounded leader reap fails and
  retains them across repeated cancellation; a leader that outlives the reap
  deadline is transferred to the shared reaper instead of being dropped and
  quarantines the runner's canonical workspace until reaper acknowledgment.
  Failed group signaling kills only the leader directly, may leave same-group
  descendants running, and quarantines the workspace until callers resolve the
  cleanup error and explicitly confirm group cleanup. Startup worker-spawn
  failures whose cleanup fails also surface as `CleanupFailed`. `kill` helpers
  are selected only from absolute system paths with cleared environments and
  bounded timeouts and diagnostic reads; a helper that outlives its reap window
  is likewise transferred to the shared reaper.
- `ProcessSupervisor` owns the reaper shared by `CodexRunner` and
  `WorkspaceManager`; all components managing the same workspace must share
  one supervisor, because each `ProcessSupervisor::new` has its own quarantine
  map and lifecycle leases, and a supervisor must outlive every component that
  borrows its reaper handle. While the supervisor remains alive, failed startup
  and component teardown drop only their borrowed reaper handle, so they
  return after bounded foreground cleanup while the supervisor keeps reaping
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
  `wait_for_workspace_cleanup` acknowledges it (returning a typed error for an
  unresolvable workspace identity), while `WorkspaceManager` lifecycle
  operations and `CodexRunner::start` reject quarantined paths with
  `WorkspaceCleanupPending` instead of letting a replacement take over before
  the previous leader is confirmed stopped. Failed process-group signaling
  records a separate quarantine that only explicit
  `confirm_workspace_group_cleanup` clears after callers independently verify
  all same-group processes exited. A wait error while reaping never releases
  the quarantine by itself: the reaper retains and retries the child handle,
  failing closed until the leader is reaped or independently observed gone.
  Stderr is discarded so it cannot fill a pipe.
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
claim the escaped process exited). When process-group signaling itself fails,
cleanup kills only the leader directly and leaves same-group descendants
running and unsignaled; the workspace stays quarantined until callers resolve
the typed cleanup failure, independently verify group cleanup, and explicitly
confirm it. The shared deferred-child cleanup queue is not capacity-bounded:
repeated cleanup attempts that leave children alive can accumulate deferred
children beyond active-work limits if replacements keep being admitted,
increasing resource use and delaying final shutdown until every deferred child
exits. Callers must bound process admission; enforcing a hard bound would
require reserving capacity before spawning processes that may need deferral.
Workspace quarantine and lifecycle serialization prevent the baseline adapters
from reusing, recreating, or racing with a tagged workspace path while it is
quarantined, and all components managing a workspace must share one
`ProcessSupervisor` to observe the same quarantine and lease state; quarantine
does not itself stop a deferred leader or confirm failed group cleanup, does
not protect a path reused or modified outside those adapters, and requires
callers to respect it and await acknowledgment or explicit group-cleanup
confirmation before reuse. Hooks that leave same-group background work running
after the leader exits, including success, have that work signaled by cleanup
before returning when group signaling succeeds, but cleanup does not wait for
those descendants to exit; such work may still be shutting down and must be
joined in the hook or handled through a separately managed service.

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
   reaping on timeout, cancellation, error, or completion where group signaling
   succeeds; cleanup failures return typed errors, with failed group signaling
   leaving only leader kill available and quarantining the workspace until
   explicit confirmation; deferred workspace-tagged leaders quarantine their
   workspace path until reaper acknowledgment; workspace admission is
   serialized with cleanup publication through a lease shared through one
   supervisor; slots are released on complete/fail/cancel.

## Out of Scope (Baseline)

- Cryptographic signing of traces/events
- Multi-tenant isolation (single-tenant baseline)
- Network egress filtering
- Hardware-level side-channel mitigations

These may be considered for future extensions after individual gating.
