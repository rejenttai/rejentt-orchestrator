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
- `has_symlink_in_path` walks components below the canonical root without
  resolving them and fails closed on symlinks, out-of-root paths, and
  unverifiable components (relative inputs resolve against the current
  directory).
- `create` claims the workspace leaf atomically with `create_dir`; `remove`
  and `run_hook` verify containment before acting.

**Residual risk:** None identified for baseline path construction.

### T2 — Credential leakage into child process environment

**Threat:** Tracker credentials (tokens, API keys, passwords) inherited by
Codex app-server or external agent child processes.

**Mitigation:**
- `CodexRunner::start` and `WorkspaceManager::run_hook` clear the child
  environment and apply an explicit allowlist (`PATH`, `HOME`, `USER`,
  `LOGNAME`, `TMPDIR`, locale and `TERM`) through `process::apply_sanitized_env`,
  reading the host environment with non-panicking OS strings. Tracker
  credentials and unrelated variables are not inherited.
- `is_secret_key` provides an additional secret-name classification helper;
  it is not relied on as a denylist for child environment isolation.
- Hook stdout/stderr use null stdio, and child processes are launched without
  shell interpolation.
- `ProviderProfile.safe_repr()` omits `auth_token` from log output.
- `#![forbid(unsafe_code)]` prevents bypassing environment controls via FFI.

**Residual risk:** Callers must not inject secrets through args/stdin; CLI
args are visible in `/proc` on some systems — avoid passing secrets as CLI
arguments.

### T3 — Unbounded resource consumption (DoS)

**Threat:** A runaway task consumes unbounded CPU, memory, or file descriptors,
starving the scheduler.

**Mitigation:**
- `Scheduler` enforces bounded concurrency slots (`max_slots`).
- `WorkspaceManager::run_hook` bounds hook execution, runs the child in its
  own process group, and kills and reaps the whole group on completion,
  timeout, or error.
- `CodexRunner` supervises child stdio with dedicated reader/writer threads,
  a bounded reader queue and bounded line length, and monotonic deadlines on
  every send, receive, startup, and turn operation. Timed-out or cancelled
  work kills and reaps the child process group; stderr is discarded so it
  cannot fill a pipe.
- `RetryPolicy.max_retries` bounds retry attempts; terminal state prevents
  unbounded retries.
- No unbounded queues or detached workers (per Rust Engineering Standard).

**Residual risk:** Per-task memory limits not enforced at OS level; future
cgroups/ulimit integration may be needed.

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
   symlinks are rejected.
2. **Secret isolation:** No tracker credentials reach child processes or logs.
3. **Bounded concurrency:** Slot count is fixed; no unbounded queues.
4. **Bounded retries:** Max retries enforced; terminal state prevents loops.
5. **Safe Rust:** `#![forbid(unsafe_code)]`; no first-party unsafe code.
6. **Deterministic cleanup:** Child processes killed on timeout; slots released
   on complete/fail/cancel.

## Out of Scope (Baseline)

- Cryptographic signing of traces/events
- Multi-tenant isolation (single-tenant baseline)
- Network egress filtering
- Hardware-level side-channel mitigations

These may be considered for future extensions after individual gating.
