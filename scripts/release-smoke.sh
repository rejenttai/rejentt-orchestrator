#!/usr/bin/env bash
# Release smoke test for Rejentt Orchestrator (F9).
#
# Runs a clean Ubuntu installation and smoke test:
#   1. cargo build --release --locked
#   2. rejentt --version
#   3. rejentt task --no-config --goal "Smoke test" --max-actions 1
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
echo "[1/4] Verifying Rust toolchain..."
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
echo "[2/4] Running clean build (cargo build --release --locked)..."
cargo build --release --locked
echo "Build succeeded."

# 3. Version check
echo
echo "[3/4] Running version check..."
VERSION_OUTPUT=$(./target/release/rejentt --version 2>&1)
echo "$VERSION_OUTPUT"
if [ -z "$VERSION_OUTPUT" ]; then
  echo "ERROR: rejentt --version produced no output" >&2
  exit 1
fi

# 4. Smoke task
echo
echo "[4/4] Running smoke task (bounded task, max-actions 1)..."
# Provide 'complete' as the action input so the task finishes immediately.
printf 'complete Smoke test passed\n' | ./target/release/rejentt task --no-config --goal "Smoke test" --max-actions 1 >/tmp/rejentt-smoke-out.txt 2>&1
SMOKE_EXIT=$?
cat /tmp/rejentt-smoke-out.txt
if [ "$SMOKE_EXIT" -ne 0 ]; then
  echo "ERROR: smoke task exited with code $SMOKE_EXIT" >&2
  exit 1
fi
if ! grep -qi "Task outcome: succeeded" /tmp/rejentt-smoke-out.txt; then
  echo "ERROR: smoke task did not report succeeded" >&2
  exit 1
fi

echo
echo "=== Release smoke test PASSED ==="
