#!/usr/bin/env bash
# scripts/safe_update.sh
# Automated verification gate and upstream sync routine for Golem.

set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_PY="$REPO_DIR/.venv/bin/python3"
VERIFY_ONLY=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --verify-only)
      VERIFY_ONLY=1
      shift
      ;;
    --no-reload)
      # Compatibility with existing callers
      shift
      ;;
    *)
      shift
      ;;
  esac
done

# Ensure standard user binary paths are in PATH
export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

echo "🔍 [1/3] Running Pre-Flight Verification Tests..."

PYTHON_BIN="python3"
if [ -f "$VENV_PY" ]; then
  PYTHON_BIN="$VENV_PY"
fi

# Run pre-flight regression test battery via Python standard library unittest
# (Zero external dependencies; supports Python 3.8 - 3.14+ natively).
# Pin clean default backends/drivers in env so unittest never reads live ACP overrides
# from the daemon's environment or .env on disk.
env \
  -u GOLEM_ACP_CMD \
  -u GOLEM_ACP_BIN \
  -u GOLEM_AGY_BIN \
  -u FIRST_MATE_ENGINE \
  GOLEM_HANDS_DRIVER=antigravity \
  GOLEM_ENGINE=antigravity \
  GOLEM_DEFAULT_HAND_WORKER=agy \
  FIRSTMATE_DEFAULT_HAND_WORKER=agy \
  LLM_BACKEND=gemini \
  GOLEM_LLM_BACKEND=gemini \
  MOUTH_BACKEND=gemini \
  GOLEM_MOUTH_BACKEND=gemini \
  EYES_BACKEND=gemini \
  GOLEM_EYES_BACKEND=gemini \
  NOSE_BACKEND=gemini \
  GOLEM_NOSE_BACKEND=gemini \
  GOLEM_TEST_MODE=1 \
  FIRSTMATE_TEST_MODE=1 \
  "$PYTHON_BIN" -m unittest \
  "$REPO_DIR/tests/test_app.py" \
  "$REPO_DIR/tests/test_fleet_manager_ssh.py" \
  "$REPO_DIR/tests/test_hermes_acp_and_worktree_delegation.py" \
  "$REPO_DIR/tests/test_react_loop.py" \
  "$REPO_DIR/tests/test_read_project_file.py" \
  "$REPO_DIR/tests/test_update_lifecycle.py"
echo "✅ Test battery passed."

if [ "$VERIFY_ONLY" -eq 1 ]; then
  exit 0
fi

echo "🔄 [2/3] Pulling Latest Upstream Code..."
cd "$REPO_DIR"
git pull --ff-only 2>/dev/null || {
  echo "⚠️ Warning: git pull failed or dirty working tree. Proceeding with local state."
}

echo "🚀 [3/3] Update routines complete. Ready for daemon kickstart."
