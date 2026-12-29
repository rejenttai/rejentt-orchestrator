#!/usr/bin/env bash
# Release smoke test for Rejentt Orchestrator.
#
# Runs a clean Ubuntu installation and smoke test:
#   1. cargo build --release --locked
#   2. rejentt-orchestrator --version
#   3. rejentt-orchestrator task --no-config --goal "Smoke test" --max-actions 1
#   4. rejentt-orchestrator run --once with a local tracker and mock app-server child
#
# Exits non-zero on any failure. Intended to be run in CI or locally before
# an experimental release.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== Rejentt Orchestrator Release Smoke Test ==="
echo "Repository: $REPO_ROOT"
echo

# 1. Verify toolchain
echo "[1/5] Verifying Rust toolchain..."
if ! command -v cargo >/dev/null 2>&1; then
  echo "ERROR: cargo not found in PATH" >&2
  exit 1
fi
if ! command -v rustc >/dev/null 2>&1; then
  echo "ERROR: rustc not found in PATH" >&2
  exit 1
fi
rustc --version
cargo --version

# 2. Clean build
echo
echo "[2/5] Running clean build (cargo build --release --locked)..."
cargo build --release --locked
echo "Build succeeded."

# 3. Version check
echo
echo "[3/5] Running version check..."
VERSION_OUTPUT=$(./target/release/rejentt-orchestrator --version 2>&1)
echo "$VERSION_OUTPUT"
if [ -z "$VERSION_OUTPUT" ]; then
  echo "ERROR: rejentt-orchestrator --version produced no output" >&2
  exit 1
fi

# 4. Smoke task
echo
echo "[4/5] Running smoke task (bounded task, max-actions 1)..."
# Provide 'complete' as the action input so the task finishes immediately.
SMOKE_OUTPUT="$(mktemp)"
trap 'rm -f "$SMOKE_OUTPUT"' EXIT
if ! printf 'complete Smoke test passed\n' | ./target/release/rejentt-orchestrator task --no-config --goal "Smoke test" --max-actions 1 >"$SMOKE_OUTPUT" 2>&1; then
  cat "$SMOKE_OUTPUT"
  echo "ERROR: smoke task failed" >&2
  exit 1
fi
cat "$SMOKE_OUTPUT"
if ! grep -qi "Task outcome: succeeded" "$SMOKE_OUTPUT"; then
  echo "ERROR: smoke task did not report succeeded" >&2
  exit 1
fi

# 5. Real orchestrator runtime smoke (local tracker + mock app-server)
echo
echo "[5/5] Running orchestrator runtime smoke (tracker + scheduler + app-server client)..."
RUNTIME_DIR="$(mktemp -d)"
trap 'rm -rf "$RUNTIME_DIR" "$SMOKE_OUTPUT"' EXIT
mkdir -p "$RUNTIME_DIR/workspaces"
cat > "$RUNTIME_DIR/issues.json" <<'JSON'
[
  {
    "id": "smoke-1",
    "identifier": "SMOKE-1",
    "title": "Runtime smoke",
    "description": "Verify the tracker-driven runtime",
    "state": "todo",
    "labels": ["ready"],
    "dispatchable": true
  }
]
JSON
cat > "$RUNTIME_DIR/mock-codex.sh" <<'SH'
#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-smoke"}}}'
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"turn-smoke"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-smoke","turn":{"id":"turn-smoke","status":"completed"}}}'
      ;;
  esac
done
SH
chmod 755 "$RUNTIME_DIR/mock-codex.sh"
cat > "$RUNTIME_DIR/config.toml" <<EOF
[scheduler]
max_concurrent_tasks = 1
poll_interval_ms = 25
max_retries = 1
initial_backoff_ms = 10
max_backoff_ms = 20

[workspace]
root = "$RUNTIME_DIR/workspaces"
hook_timeout_seconds = 5

[tracker]
enabled = true
provider = "local"
path = "$RUNTIME_DIR/issues.json"
active_states = ["todo", "in progress"]
terminal_states = ["done", "closed"]
required_labels = ["ready"]
completed_state = "done"

[agent]
command = "$RUNTIME_DIR/mock-codex.sh"
args = []
sandbox = "read-only"
approval_policy = "never"
startup_timeout_seconds = 5
turn_timeout_seconds = 5
EOF
RUNTIME_OUTPUT="$RUNTIME_DIR/run.out"
if ! ./target/release/rejentt-orchestrator run --config "$RUNTIME_DIR/config.toml" --once >"$RUNTIME_OUTPUT" 2>&1; then
  cat "$RUNTIME_OUTPUT"
  echo "ERROR: runtime smoke failed" >&2
  exit 1
fi
cat "$RUNTIME_OUTPUT"
if ! grep -q "Run outcome: succeeded" "$RUNTIME_OUTPUT"; then
  echo "ERROR: runtime smoke did not report succeeded" >&2
  exit 1
fi
if ! grep -q '"state": "done"' "$RUNTIME_DIR/issues.json"; then
  echo "ERROR: runtime smoke did not update tracker state" >&2
  exit 1
fi

echo
echo "=== Release smoke test PASSED ==="
