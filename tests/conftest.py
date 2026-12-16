"""
tests/conftest.py
Global pytest configuration and fixtures for Golem test suite.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
import os
import pytest

# Ensure test mode is active during test discovery and execution
os.environ.setdefault("FIRSTMATE_TEST_MODE", "1")
os.environ.setdefault("GOLEM_TEST_MODE", "1")
os.environ.setdefault("GEMINI_API_KEY", "test-ci-key")
os.environ.setdefault("LLM_API_KEY", "test-ci-key")
os.environ.pop("GOLEM_DEFAULT_HAND_WORKER", None)
os.environ.pop("GOLEM_ENGINE", None)
os.environ.pop("FIRSTMATE_DEFAULT_HAND_WORKER", None)

# When HOME is mounted read-only (sandboxed verification), pre-seed writable temp paths
# before pytest collects modules that import `app` (which eagerly initializes OutboxManager).
if not os.access(os.path.expanduser("~"), os.W_OK):
    import atexit
    import shutil
    import tempfile
    _sandbox_test_root = tempfile.mkdtemp(prefix="golem_pytest_sandbox_")
    atexit.register(shutil.rmtree, _sandbox_test_root, True)
    os.environ["HOME"] = _sandbox_test_root
    os.environ.setdefault("GOLEM_OUTBOX_DIR", os.path.join(_sandbox_test_root, "outbox"))
    os.environ.setdefault("GOLEM_STATE_DB", os.path.join(_sandbox_test_root, "state", "tasks.db"))
    os.environ.setdefault("FIRSTMATE_SESSIONS_REGISTRY_PATH", os.path.join(_sandbox_test_root, "sessions_registry.json"))
    os.environ.setdefault("GOLEM_MOUTH_WORKSPACE_DIR", os.path.join(_sandbox_test_root, "mouth-workspace"))
    os.environ.setdefault("GOLEM_ACP_EPHEMERAL_WORKSPACE_DIR", os.path.join(_sandbox_test_root, "acp-ephemeral-workspace"))
    os.environ.setdefault("GOLEM_ACP_SENSORY_GEMINI_DIR", os.path.join(_sandbox_test_root, "acp-sensory-gemini"))


_ACP_AND_BACKEND_ENV_KEYS = (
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
)


@pytest.fixture(autouse=True)
def clean_engine_env():
    """Ensure engine, ACP backend, and baseline test API key env vars stay isolated across tests."""
    from golem.config import clear_env_cache

    saved_keys = {k: os.environ.get(k) for k in ("GEMINI_API_KEY", "LLM_API_KEY")}
    for key in _ACP_AND_BACKEND_ENV_KEYS:
        os.environ.pop(key, None)
    clear_env_cache()
    yield
    for key in _ACP_AND_BACKEND_ENV_KEYS:
        os.environ.pop(key, None)
    for key, val in saved_keys.items():
        if val is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = val
    clear_env_cache()


@pytest.fixture(autouse=True)
def clean_exhausted_models():
    """The AGY quota-exhaustion registry is process-wide; keep it from leaking between tests."""
    from golem.drivers.antigravity import clear_exhausted_models
    clear_exhausted_models()
    yield
    clear_exhausted_models()
    # Ensure shared ACP subprocesses never linger between tests
    import asyncio
    import golem.acp_client as acp_mod
    if getattr(acp_mod, "_SHARED_ACP_CLIENT", None) is not None:
        try:
            asyncio.run(acp_mod.shutdown_shared_acp_client())
        except Exception:
            acp_mod._SHARED_ACP_CLIENT = None


@pytest.fixture(autouse=True)
def _hermetic_golem_dirs(tmp_path, monkeypatch):
    """Isolate Mouth/ACP workspaces, session registry, outbox, and ledger DB from $HOME in tests."""
    mouth_ws = tmp_path / "mouth-workspace"
    ephem_ws = tmp_path / "acp-ephemeral-workspace"
    sensory_gdir = tmp_path / "acp-sensory-gemini"
    reg_path = tmp_path / "sessions_registry.json"
    outbox_dir = tmp_path / "outbox"
    state_db = tmp_path / "state" / "tasks.db"

    monkeypatch.setenv("GOLEM_MOUTH_WORKSPACE_DIR", str(mouth_ws))
    monkeypatch.setenv("GOLEM_ACP_EPHEMERAL_WORKSPACE_DIR", str(ephem_ws))
    monkeypatch.setenv("GOLEM_ACP_SENSORY_GEMINI_DIR", str(sensory_gdir))
    monkeypatch.setenv("FIRSTMATE_SESSIONS_REGISTRY_PATH", str(reg_path))
    monkeypatch.setenv("GOLEM_OUTBOX_DIR", str(outbox_dir))
    monkeypatch.setenv("GOLEM_STATE_DB", str(state_db))

    import golem.outbox as outbox_mod
    import golem.state as state_mod
    outbox_mod._DEFAULT_OUTBOX_MANAGER = None
    state_mod._DEFAULT_TASK_LEDGER = None

    from golem.mouth_acp import clear_mouth_workspace_cache
    clear_mouth_workspace_cache()
    yield
    clear_mouth_workspace_cache()
    outbox_mod._DEFAULT_OUTBOX_MANAGER = None
    state_mod._DEFAULT_TASK_LEDGER = None


@pytest.fixture(scope="session")
def _hermetic_wiki_template(tmp_path_factory):
    """
    Session-scoped template git repository for GolemWiki.
    Initializes git repository, standard directories, and default templates ONCE per session
    so individual tests can copy the pre-initialized git repository in <2ms with ZERO subprocess calls.
    """
    import shutil
    from pathlib import Path
    from golem.wiki import GolemWiki

    template_dir = tmp_path_factory.mktemp("hermetic_wiki_template")

    # Initialize git repo and base files ONCE for the session
    GolemWiki(wiki_dir=template_dir)
    GolemWiki._session_template_wiki_dir = str(template_dir)
    return template_dir


@pytest.fixture(autouse=True)
def _hermetic_wiki_dir(tmp_path, monkeypatch, _hermetic_wiki_template):
    """
    Hermetic wiki fixture redirecting all GolemWiki writes and peripheral vision crawls
    to an isolated temporary git repository so tests never touch ~/.golem/wiki.
    Fast copy of the session template avoids running git subprocesses on every test.
    """
    import shutil
    hermetic_dir = tmp_path / "hermetic_wiki"
    shutil.copytree(_hermetic_wiki_template, hermetic_dir, symlinks=True)

    monkeypatch.setenv("GOLEM_WIKI_DIR", str(hermetic_dir))
    monkeypatch.setattr("golem.wiki.DEFAULT_WIKI_DIR", hermetic_dir)
    from golem.memory.peripheral import clear_peripheral_vision_cache
    clear_peripheral_vision_cache()
    yield hermetic_dir
    clear_peripheral_vision_cache()
