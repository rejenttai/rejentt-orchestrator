# Orchestrator runtime

Status: implemented and exercised by product integration tests with mock
app-server processes and a local JSON tracker. Live Codex app-server and
GitHub CLI paths require an authenticated host and explicit authorization for
any external state changes. This document describes behavior, not parity
acceptance; see [Conformance](conformance.md).

## Commands

- `rejentt-orchestrator run --once` loads configuration, performs one tracker poll cycle,
  dispatches eligible work, drains active workers and bounded retries, then
  exits. It retries failed completion-state writes without rerunning a
  successful agent turn.
- `rejentt-orchestrator run --max-cycles N` performs at most `N` poll cycles, then cancels
  active work and drains bounded cleanup. `--once` and `--max-cycles` are
  mutually exclusive.
- `rejentt-orchestrator run` runs until an external shutdown flag is set (the CLI does not
  install a signal handler in the safe baseline; see Limitations).
- `--config PATH` requires an explicit configuration file. Without `--config`,
  `rejentt-orchestrator run` reads `./rejentt.toml` if present, otherwise documented
  defaults; defaults have tracker integration disabled, so `run` returns a
  typed tracker-disabled error. `--no-config` skips implicit files and uses
  documented defaults only.

The legacy `task`, `models` and `version` commands remain available.

## Configuration

```toml
[scheduler]
max_concurrent_tasks = 1             # 1..=1024
default_timeout_seconds = 300        # default absolute thread cap, 1..=86400
poll_interval_ms = 30000             # 1..=3600000
max_retries = 3                      # 0..=100; product extension cap
initial_backoff_ms = 10000           # >= 1
max_backoff_ms = 300000              # >= initial_backoff_ms, <= 86400000
stall_timeout_seconds = 300          # 1..=86400

[workspace]
root = "./workspaces"                # existing directory, canonicalized
isolate_per_issue = true             # runtime requires true
after_create = "/path/to/hook arg"   # optional argv, no shell by default
before_remove = "/path/to/hook arg"  # optional argv, no shell by default
hook_timeout_seconds = 300           # 1..=86400

[tracker]
enabled = true
provider = "local"                   # local | github-cli
path = "./issues.json"               # required for local
repo = "owner/name"                  # required for github-cli
active_states = ["todo", "in progress"]
terminal_states = ["done", "closed", "cancelled"]
required_labels = ["ready"]          # all must be present (case-insensitive)
completed_state = "done"             # optional state written after success

[agent]
command = "codex"
args = ["app-server", "--listen", "stdio://"]
model = "..."                        # optional
sandbox = "workspace-write"          # read-only | workspace-write | danger-full-access
approval_policy = "never"            # untrusted | on-request | never
startup_timeout_seconds = 30         # 1..=86400
read_timeout_seconds = 5             # JSON-RPC response limit, 1..=86400
turn_timeout_seconds = 300           # idle limit; any valid App Server output resets it
max_turns = 20                       # turns within one App Server session
# max_turn_duration_seconds = 3600   # optional per-thread cap override
prompt_template = """You are working on tracker issue {{issue.identifier}}: {{issue.title}}.

{{issue.description}}

Complete the issue in the current workspace and make any necessary changes."""
```

The runtime pins GitHub CLI commands to the `GH_HOST` environment value so the
tracker request and its durable state use the same host. Without `GH_HOST`, it
targets `github.com`; set `GH_HOST` to the GitHub Enterprise hostname when using
an Enterprise repository.

Hook executables must resolve outside the agent-writable workspace. Hook
configuration and arguments are trusted operator input; an operator can still
explicitly invoke workspace content through an interpreter or command wrapper.

Validation rejects unbounded values, overlapping active/terminal states, a
`completed_state` that is also active, blank labels/states, unsupported
sandbox/approval values, invalid tracker/provider combinations, and malformed
hook commands. Prompt placeholders are `{{issue.identifier}}`,
`{{issue.title}}`, `{{issue.description}}`, `{{issue.state}}`, `{{issue.id}}`,
`{{issue.url}}`, and `{{attempt}}`; replacement is single-pass so issue text
cannot expand additional placeholders. Unknown placeholders, unclosed tokens and
filters are rejected during configuration validation.

## Runtime loop

1. **Poll** the configured `IssueStore`. Trackers are read through the typed
   `IssueStore` port. `local` reads a JSON array, rejects duplicate IDs or
   identifiers, and writes updates atomically through a sibling temp file and
   rename. `github-cli` uses authenticated `gh` GraphQL queries without a shell,
   paginates issues and their blockers, and does not dispatch issues with open
   blockers or incomplete blocker/label pages. Each CLI child has a 30-second
   deadline and bounded output capture. Rate-limit failures map to a typed
   `RateLimited` error, closed/reopen state names are mapped, and operators must
   configure `active_states`/`terminal_states`
   for GitHub's `open`/`closed` state model (for example active `["open"]`,
   terminal `["closed"]`, completed `"closed"`).
2. **Reconcile** active workers and retries against tracker state. Running work
   whose issue disappeared, became inactive, or is unroutable is cancelled
   cooperatively; queued retries for those issues are dropped. Terminal issues
   trigger workspace cleanup once a worker is no longer active.
3. **Dispatch** eligible issues in deterministic order: priority (1 highest,
   non-priority/invalid last), then creation timestamp, identifier and ID.
   Eligibility requires `dispatchable = true`, non-empty ID/identifier/title/state,
   an active state, all required labels, and no running/retry/exhausted entry.
   Concurrency is bounded by `max_concurrent_tasks` and one task per issue.
4. **Workspace** per issue/key is created under the canonical workspace root,
   with symlink checks and containment. Named keys are derived deterministically
   from the issue identifier plus a SHA-256 suffix of the tracker scope and
   issue ID, so equal issue numbers from different repositories get separate
   directories. The optional
   `after_create` hook runs only for a newly created workspace. A failed
   `after_create` hook attempts to remove that new workspace and applies retry
   policy. An owner-only setup marker in runtime state records whether the hook
   is pending or complete. If cleanup or the process stops during initialization,
   the next attempt removes the incomplete workspace before creating a fresh one.
   When a worker finishes its bounded turns with
   `completed_state` configured, it updates the tracker and removes the
   workspace, running `before_remove` first; a failed removal hook preserves the
   workspace and fails cleanup. This fail-closed behavior differs from the
   pinned reference's ignored-hook-error behavior and remains unaccepted for
   parity pending the atomic inventory and differential gate.
5. **Agent** runs the configured command in the workspace with a sanitized
   environment, its own process group, bounded stdout line size (4 MiB),
   startup, RPC read, turn idle and absolute App Server thread deadlines, and no
   auto-approval. A worker runs up to `agent.max_turns` (default 20) turns on
   one App Server thread, refreshing the tracker after every normal turn and
   using continuation guidance after the first prompt. If the limit is reached
   while the issue is still eligible and no `completed_state` is configured,
   the runtime schedules a fresh worker after one second. The `--once` mode
   caps a worker at one turn. The turn idle timeout is reset by every valid App
   Server output. The absolute thread cap defaults to
   `scheduler.default_timeout_seconds` (300s); an explicit
   `agent.max_turn_duration_seconds` overrides it. The absolute deadline is
   shared across turns and applies to App Server activity; post-turn tracker
   refresh and process teardown are outside the cap and may extend worker
   lifetime. GitHub CLI commands use their separate 30-second command timeout.
   The safety cap remains a documented but unaccepted deviation from the
   pinned reference until the conformance gate reviews it. Command/file approval
   requests
   are declined; user input and MCP elicitation requests are answered without
   granting access; unsupported server requests receive a JSON-RPC method error.
   The client speaks `initialize`/`initialized`, `thread/start`, `turn/start`
   and waits for each matching `turn/completed` before starting the next turn
   on the same thread.
6. **Retries**: a failed attempt is retried after
   `min(initial_backoff_ms * 2^(attempt-1), max_backoff_ms)`. The product cap
   `scheduler.max_retries` is an explicit extension relative to the pinned
   reference; when failures exceed the cap the issue is marked exhausted for
   that active interval and reported as a terminal failure. Completed-turn
   tracker-refresh retries run only while the issue is active; an inactive
   interval suspends the retry and a later active interval starts a fresh
   budget. The pending refresh marker is durable, but its retry attempt count
   is in memory and restarts from the initial attempt after process restart.
   When a worker
   reaches its turn limit and `completed_state` is configured, the runtime
   records the completion in a durable, atomic journal before updating the
   tracker. A failed post-turn tracker read is also journaled; retries resume
   that tracker read without starting another agent session. It retries the
   persisted state target after failure and does not rerun the agent prompt once
   that journal commit exists. A crash after the App Server reports success but
   before the journal commit can still cause at-least-once execution. Without
   `completed_state`, active eligible issues
   receive a one-second continuation retry; the runtime does not journal them
   as completed. `--once` journals one successful turn to preserve its bounded
   one-shot behavior. Temporary ineligibility does not create a completion
   record. Only one runtime may hold a given
   workspace root at a time, including configurations that point at different
   trackers. The journal lives under
   `$HOME/.local/state/rejentt-orchestrator`
   with owner-only directory and file permissions. On upgrade, the runtime
   merges recognized prior state paths for local trackers after checking
   that each legacy directory is private and owned by the runtime user, and
   writes a version-3 rollback barrier to recognized legacy paths while it
   owns the runtime locks. Product readers that accept only versions 1 and 2
   fail closed while this barrier is present. Every run invocation synchronizes
   the barrier to every known legacy path before accepting work. A failed
   mirror write marks synchronization stale; the runtime retries on the next
   poll. After worker drain, a run with no pending workers writes the current
   journal format to every mirror and releases the barrier. A persistent sync
   failure, fatal runtime error, or drain timeout leaves rollback unverified.
   A crash after the barrier has synchronized to all known paths leaves older
   Product readers unable to replay from a stale mirror. If startup was
   interrupted or could not synchronize all known paths, do not roll back until
   the paths are repaired and verified. Conflicting
   entries across old
   journals fail closed. For GitHub CLI, old journals did not record their
   host, so the compatibility barrier does not cover that legacy state. Startup
   fails closed if an old host-ambiguous journal is found; operators must
   verify its scope before moving it, and rollback must not rely on that journal
   without host verification. If the previous
   service used a different `XDG_STATE_HOME` than the current environment,
   move that state directory before upgrading. This avoids repeating a
   successful prompt after a durable journal commit. Same-thread continuation
   is implemented, but remains unaccepted for parity until the atomic
   conformance inventory and differential traces pass; no parity claim is made.
7. **Cancellation and drain**: reconciliation, stall timeout, `--max-cycles`,
   `--once` completion, and the optional shutdown flag set cancellation on
   workers. Workers are joined as their events are handled. At drain deadline,
   remaining workers are marked cancelled/terminal in the in-memory scheduler,
   reported in `pending_after_drain`, and the runtime returns after setting
   their cancellation flags. `rejentt-orchestrator run` exits non-zero when terminal
   failures, state-update failures, or `pending_after_drain` are nonzero.

## Errors and observability

All external inputs produce typed errors (`ConfigError`, `TrackerError`,
`WorkspaceError`, `AppServerError`, `ProcessSupervisorError`,
`SchedulerError`, `RuntimeError`). No production path uses `unwrap`, `expect`
or unchecked deadline arithmetic. The CLI prints a single-line summary with
cycle, dispatch, completion, retry, cancellation, poll/tracker error, stall,
pending-drain and state-update counters; worker and retry diagnostics go to
stderr.

## Limitations

- The safe baseline has no external signal handler (no new dependency or unsafe
  FFI): Ctrl-C/SIGTERM is not converted into cooperative drain by the binary.
  Use bounded `--once`/`--max-cycles` runs or embed the runtime and set the
  shared `shutdown` flag. The library-level cancellation and drain path is
  tested.
- The local tracker is a single-host JSON file intended for development,
  deterministic tests and small trusted deployments; it is not a multi-writer
  database.
- The GitHub CLI adapter invokes the host's authenticated `gh` with a 30-second
  per-command limit. It uses `gh` host configuration or allowlisted GitHub auth
  environment variables; tokens do not appear in command arguments. Live
  mutation of a shared repository requires explicit authorization and a safe
  test target.
- Agent stdout is parsed as protocol JSON, not logged wholesale; diagnostics
  are bounded and sanitized. Exhausted active issues preserve their workspace
  for inspection until tracker state becomes terminal or an operator cleans it.
- Full behavioral parity against the pinned reference is not yet established;
  live Codex app-server evidence is limited to the explicitly ignored live test
  and must be rerun on the target host.
