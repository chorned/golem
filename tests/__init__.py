"""
tests package initialization.
Ensures test environment flags and hermetic temporary state directories are set
when run via `python3 -m unittest discover` as well as `pytest`.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
import atexit
import os
import shutil
import tempfile

os.environ.setdefault("FIRSTMATE_TEST_MODE", "1")
os.environ.setdefault("GOLEM_TEST_MODE", "1")
for _key in (
    "GOLEM_DEFAULT_HAND_WORKER",
    "GOLEM_ENGINE",
    "FIRSTMATE_DEFAULT_HAND_WORKER",
    "GOLEM_HANDS_DRIVER",
    "LLM_BACKEND",
    "GOLEM_LLM_BACKEND",
    "MOUTH_BACKEND",
    "GOLEM_MOUTH_BACKEND",
    "EYES_BACKEND",
    "GOLEM_EYES_BACKEND",
    "NOSE_BACKEND",
    "GOLEM_NOSE_BACKEND",
    "GOLEM_ACP_CMD",
    "GOLEM_ACP_MCP_TRANSPORT",
    "GOLEM_ACP_YIELD_TIMEOUT",
    "GOLEM_ACP_SENSORY_GEMINI_DIR",
    "MOCK_ACP_QUOTA_MODELS",
    "MOCK_ACP_FATAL_ERROR",
    "MOCK_ACP_REQUIRE_PERMISSION",
):
    os.environ.pop(_key, None)

# Hermetic state/workspace directories so `unittest discover` never touches ~/.golem
_UNITTEST_HERMETIC_ROOT = tempfile.mkdtemp(prefix="golem_unittest_hermetic_")
atexit.register(shutil.rmtree, _UNITTEST_HERMETIC_ROOT, True)
os.environ.setdefault("GOLEM_STATE_DB", os.path.join(_UNITTEST_HERMETIC_ROOT, "state", "tasks.db"))
os.environ.setdefault("GOLEM_OUTBOX_DIR", os.path.join(_UNITTEST_HERMETIC_ROOT, "outbox"))
os.environ.setdefault("GOLEM_WIKI_DIR", os.path.join(_UNITTEST_HERMETIC_ROOT, "wiki"))
os.environ.setdefault("FIRSTMATE_SESSIONS_REGISTRY_PATH", os.path.join(_UNITTEST_HERMETIC_ROOT, "sessions_registry.json"))
os.environ.setdefault("GOLEM_MOUTH_WORKSPACE_DIR", os.path.join(_UNITTEST_HERMETIC_ROOT, "mouth-workspace"))
os.environ.setdefault("GOLEM_ACP_EPHEMERAL_WORKSPACE_DIR", os.path.join(_UNITTEST_HERMETIC_ROOT, "acp-ephemeral-workspace"))
os.environ.setdefault("GOLEM_ACP_SENSORY_GEMINI_DIR", os.path.join(_UNITTEST_HERMETIC_ROOT, "acp-sensory-gemini"))

from ._aiohttp_stub import install_if_missing

install_if_missing()

import golem  # noqa: F401, E402
