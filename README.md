# Rejentt Orchestrator

A Rust-native autonomous agent orchestration service by RejenttAI. Initial goal: observable behavioral parity with the pinned [OpenAI Symphony specification](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/SPEC.md), followed by independent extensions.

**Status: pre-release implementation under active verification.** The repository contains a Rust workspace with a typed core, configuration loader, scheduler, workspace manager, supervised child-process runtime, Codex app-server protocol runner, tracker-driven orchestrator runtime, conformance test harness, release smoke script and opt-in extension modules. It is **not** released, not yet proven behaviorally conformant, and not production-ready. No release or production guarantee is made. Licensed under the [Apache License 2.0](LICENSE) (SPDX: `Apache-2.0`). Earlier MIT-licensed revisions remain available under their original terms.

## Quick start

```bash
cargo build --release --locked
./target/release/rejentt-orchestrator --version
mkdir -p workspaces
./target/release/rejentt-orchestrator run --config examples/rejentt.local.toml --once
```

The checked-in local example points at an empty issue file, so this command
checks configuration and startup without dispatching work. To run a task,
replace `examples/issues.local.json` with an issue in the documented local
tracker format and make sure Codex App Server is installed and authenticated.

`rejentt-orchestrator run` wires tracker polling, reconciliation, bounded concurrency,
per-issue workspaces, hooks, the Codex app-server JSON-RPC client, retries and
cancellation/drain. See [Orchestrator runtime](docs/runtime.md) for configuration,
semantics and current limitations. Runtime integration tests use mock
app-server processes; live Codex and GitHub tracker execution require host
authentication and authorization and are not claimed as already passed.

Development Director: Thatchakorn S.
