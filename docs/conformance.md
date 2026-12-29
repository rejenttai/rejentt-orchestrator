# Conformance and verification
Status: reference behavioral parity NOT_RUN. Reference commit be10a1b79df723d6d7612b5651c8522704dafb2e; upstream SPEC §17–18. A public Rust conformance harness with trace normalization, comparison and negative-control tests exists in `crates/orchestrator-core/tests/conformance_harness.rs` and runs under `cargo test`; those harness tests are not reference differential parity evidence. Product runtime integration tests (`tests/runtime_cli.rs`, orchestrator unit tests, mock app-server tests) verify implemented behavior against local fixtures and are likewise not differential parity evidence. Build identical test fixtures for tracker, mock agent, configuration, clock and failure inputs. Compare observable state, effects, event ordering, errors, retry bounds and cleanup, excluding only documented nondeterministic values. Required families: workflow/config; workspace/hook safety; tracker; dispatch/reconciliation/retry; agent protocol; observability; lifecycle/recovery; security. Real integration is separately labeled, including pinned Codex and Ubuntu. Store public reproducible fixtures/tests and sanitized results; record exact product/reference commit, environment, commands, exit status, evidence hashes and limitations. No skipped or stale result counted as PASS. Do not require private repo access. No conformance percentage until atomic inventory and accepted exclusions exist.

## Known gaps pending the differential gate

Static review against the pinned specification found these unaccepted differences
or missing cases. This list is preliminary and does not replace the required
atomic inventory:

- Workspace lifecycle exposes `after_create` and `before_remove`; the reference
  also defines `before_run` and `after_run`. Product workspace keys always add a
  tracker-scope and issue-ID hash, rather than applying the reference's
  conditional sanitization suffix.
- Product treats a failed `before_remove` hook as a cleanup failure and keeps
  the workspace. The reference says to log and ignore hook failures. The
  fail-closed Product behavior remains unaccepted for parity.
- The live App Server adapter does not validate a pinned protocol version or
  collect usage and rate-limit telemetry.
- Runtime scheduling has an internal injected clock seam, and deterministic
  retry due/backoff boundaries are covered by a manual-clock unit test. App
  Server internal deadlines are not controlled by this seam, and differential
  retry/deadline cases have not been run.
- The durable completion journal and its supporting legacy-state
  migration/mirroring and cross-configuration locks extend the pinned
  reference's restart model. They are all part of Product crash-recovery scope
  and have not been compared for parity.
- Workspace containment checks use pathnames rather than directory handles.
  They have a documented TOCTOU risk if an untrusted process can replace the
  root, an ancestor or a workspace leaf; the required deployment isolation has
  not been independently verified.
