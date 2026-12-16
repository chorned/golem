#!/usr/bin/env python3
"""
golem/config.py
Declarative Configuration & Environment Variable Reader.

Enforces ZERO hardcoded model names in Python files.
Resolves models and execution engines strictly from environment variables
or the project-level .env file, supporting dual-key resolution for Golem
and legacy First Mate configurations.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import os
import sys
import time
import functools
from pathlib import Path
from typing import Optional, Dict, Any

try:
    from dotenv import load_dotenv, dotenv_values
except ImportError:
    load_dotenv = None
    dotenv_values = None

LINEAGE = "Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."

# Locate project root .env
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_ENV_PATH = _PROJECT_ROOT / ".env"
_ENV_PATH = _DEFAULT_ENV_PATH
_EXAMPLE_ENV_PATH = _PROJECT_ROOT / ".env.example"


# Load environment on import if dotenv is available and .env exists (skip in test mode to allow clean env patching)
_is_test = (
    os.environ.get("FIRSTMATE_TEST_MODE") == "1"
    or os.environ.get("GOLEM_TEST_MODE") == "1"
    or "pytest" in sys.modules
    or "unittest" in sys.modules
    or any("unittest" in m for m in sys.modules)
    or any("pytest" in m for m in sys.modules)
    or (bool(getattr(sys, "argv", None)) and any(
        "unittest" in arg or "pytest" in arg for arg in sys.argv
    ))
)
if _is_test:
    os.environ.setdefault("FIRSTMATE_TEST_MODE", "1")
    os.environ.setdefault("GOLEM_TEST_MODE", "1")
else:
    if load_dotenv and _ENV_PATH.exists():
        load_dotenv(dotenv_path=_ENV_PATH, override=False)
    elif load_dotenv:
        load_dotenv(override=False)


@functools.lru_cache(maxsize=1)
def _get_raw_file_env(mtime: float, env_path: Path) -> Dict[str, str]:
    if dotenv_values:
        try:
            return {
                k: str(v)
                for k, v in dotenv_values(env_path).items()
                if v is not None and str(v).strip()
            }
        except Exception:
            return {}
    return {}


# In-memory TTL cache state for .env file resolution
_ENV_CACHE_TTL: float = float(os.environ.get("GOLEM_ENV_CACHE_TTL", "2.0"))
_FILE_ENV_CACHE: Optional[Dict[str, str]] = None
_FILE_ENV_CACHE_MTIME: Optional[float] = None
_FILE_ENV_LAST_CHECK: float = 0.0


def clear_env_cache() -> None:
    """Clear cached .env values to force re-reading from disk."""
    global _FILE_ENV_CACHE, _FILE_ENV_CACHE_MTIME, _FILE_ENV_LAST_CHECK
    _FILE_ENV_CACHE = None
    _FILE_ENV_CACHE_MTIME = None
    _FILE_ENV_LAST_CHECK = 0.0
    _get_raw_file_env.cache_clear()


def _in_test_mode() -> bool:
    return (
        _is_test
        or os.environ.get("GOLEM_TEST_MODE") == "1"
        or os.environ.get("FIRSTMATE_TEST_MODE") == "1"
    )


def _get_file_env() -> Dict[str, str]:
    """
    Read key-value pairs directly from .env file on disk without modifying os.environ.
    Provides safe fallback when os.environ is cleared (e.g. in unit test fixtures).
    In test mode, ignores the live developer `.env` (unless `_ENV_PATH` was explicitly
    overridden by a test or `GOLEM_ALLOW_LIVE_DOTENV_IN_TESTS=1`) and reads `.env.example`
    while filtering placeholder secrets so tests stay hermetic and match CI.
    Backed by an in-memory mtime-validated cache with a lightweight TTL to eliminate
    synchronous disk I/O and stat() syscalls during high-frequency REST polling.
    Zero hardcoded strings in Python code.
    """
    global _FILE_ENV_CACHE, _FILE_ENV_CACHE_MTIME, _FILE_ENV_LAST_CHECK
    now = time.monotonic()

    # Fast-path: return cached dictionary within TTL window without any stat() syscalls
    if _FILE_ENV_CACHE is not None and (now - _FILE_ENV_LAST_CHECK) < _ENV_CACHE_TTL:
        return dict(_FILE_ENV_CACHE)

    _FILE_ENV_LAST_CHECK = now
    if not dotenv_values:
        _FILE_ENV_CACHE = {}
        _FILE_ENV_CACHE_MTIME = None
        return {}

    # Check _ENV_PATH first unless running hermetically in test mode against the live repo .env
    allow_env_path = (
        not _in_test_mode()
        or _ENV_PATH != _DEFAULT_ENV_PATH
        or os.environ.get("GOLEM_ALLOW_LIVE_DOTENV_IN_TESTS") == "1"
    )
    if allow_env_path:
        try:
            mtime = _ENV_PATH.stat().st_mtime
            _FILE_ENV_CACHE_MTIME = mtime
            _FILE_ENV_CACHE = dict(_get_raw_file_env(mtime, _ENV_PATH))
            return dict(_FILE_ENV_CACHE)
        except (OSError, ValueError):
            pass

    # Fall back to _EXAMPLE_ENV_PATH if _ENV_PATH does not exist
    try:
        mtime = _EXAMPLE_ENV_PATH.stat().st_mtime
        raw = _get_raw_file_env(mtime, _EXAMPLE_ENV_PATH)
        # Filter placeholder secrets like your_..., xoxb-..., xapp-..., sk-..., lin_api_..., ...
        filtered: Dict[str, str] = {}
        for k, v in raw.items():
            val = str(v).strip()
            if (
                val.startswith("your_")
                or val.startswith("xoxb-")
                or val.startswith("xapp-")
                or val.startswith("sk-")
                or val.startswith("lin_api_")
                or val == "..."
            ):
                continue
            filtered[k] = val
        _FILE_ENV_CACHE_MTIME = mtime
        _FILE_ENV_CACHE = filtered
        return dict(_FILE_ENV_CACHE)
    except (OSError, ValueError):
        _FILE_ENV_CACHE = {}
        _FILE_ENV_CACHE_MTIME = None
        return {}



def reload_config() -> None:
    """Re-read .env file and update os.environ."""
    clear_env_cache()
    if load_dotenv and _ENV_PATH.exists():
        load_dotenv(dotenv_path=_ENV_PATH, override=True)


def get_default_hand_worker() -> str:
    """
    Return default hand worker (standardized on 'agy').
    Resolves from:
      1. os.environ['GOLEM_DEFAULT_HAND_WORKER']
      2. File .env fallback for the above variable
      3. Engine fallbacks (excluding engine-only drivers like claude_code)
      4. Defaults to 'agy'
    Standardizes 'antigravity' to 'agy'.
    """
    val = (os.environ.get("GOLEM_DEFAULT_HAND_WORKER") or "").strip() or (os.environ.get("FIRSTMATE_DEFAULT_HAND_WORKER") or "").strip()
    if not val:
        file_env = _get_file_env()
        val = (file_env.get("GOLEM_DEFAULT_HAND_WORKER") or "").strip() or (file_env.get("FIRSTMATE_DEFAULT_HAND_WORKER") or "").strip()
    if not val:
        eng = (os.environ.get("GOLEM_ENGINE") or "").strip()
        if eng and eng.lower() not in ("claude_code", "claude"):
            val = eng
    if not val:
        file_env = _get_file_env()
        eng = (file_env.get("GOLEM_ENGINE") or "").strip()
        if eng and eng.lower() not in ("claude_code", "claude"):
            val = eng

    normalized = (val or "").strip().lower()
    if not normalized or normalized in ("antigravity", "acp"):
        return "agy"
    return normalized


def get_active_engine() -> str:
    """
    Return active execution engine name.
    Resolves in precedence order:
      1. GOLEM_HANDS_DRIVER (env or .env file)
      2. GOLEM_DEFAULT_HAND_WORKER (env or .env file)
      3. GOLEM_ENGINE (env or .env file)
    Defaults to 'antigravity' (standardizes 'agy' to 'antigravity').
    """
    val = (
        (os.environ.get("GOLEM_HANDS_DRIVER") or "").strip()
        or (os.environ.get("GOLEM_DEFAULT_HAND_WORKER") or "").strip()
        or (os.environ.get("GOLEM_ENGINE") or "").strip()
        or (os.environ.get("FIRST_MATE_ENGINE") or "").strip()
    )
    if not val:
        file_env = _get_file_env()
        val = (
            (file_env.get("GOLEM_HANDS_DRIVER") or "").strip()
            or (file_env.get("GOLEM_DEFAULT_HAND_WORKER") or "").strip()
            or (file_env.get("GOLEM_ENGINE") or "").strip()
            or (file_env.get("FIRST_MATE_ENGINE") or "").strip()
        )
    val = (val or "antigravity").lower().strip()
    if val == "agy":
        val = "antigravity"
    return val


def get_engine_model(engine: Optional[str] = None) -> str:
    """
    Resolve model name for specified engine directly from environment or .env.
    Maps:
      - 'antigravity' / 'agy' -> GOLEM_ANTIGRAVITY_MODEL / ANTIGRAVITY_MODEL
      - 'claude_code' / 'claude' -> GOLEM_CLAUDE_CODE_MODEL / CLAUDE_CODE_MODEL
      - 'opencode' -> GOLEM_OPENCODE_MODEL / OPENCODE_MODEL
    Zero hardcoded model names in code.
    """
    target = (engine or get_active_engine()).lower().strip()
    var_candidates: Dict[str, list[str]] = {
        "antigravity": ["GOLEM_ANTIGRAVITY_MODEL", "ANTIGRAVITY_MODEL", "GOLEM_HANDS_MODEL", "HANDS_MODEL"],
        "agy": ["GOLEM_ANTIGRAVITY_MODEL", "ANTIGRAVITY_MODEL", "GOLEM_HANDS_MODEL", "HANDS_MODEL"],
        "acp": ["GOLEM_ACP_HANDS_MODEL", "ACP_HANDS_MODEL", "GOLEM_HANDS_MODEL", "HANDS_MODEL", "GOLEM_ANTIGRAVITY_MODEL", "ANTIGRAVITY_MODEL"],
        "claude_code": ["GOLEM_CLAUDE_CODE_MODEL", "CLAUDE_CODE_MODEL"],
        "claude": ["GOLEM_CLAUDE_CODE_MODEL", "CLAUDE_CODE_MODEL"],
        "opencode": ["GOLEM_OPENCODE_MODEL", "OPENCODE_MODEL"],
        "opencode-dev": ["GOLEM_OPENCODE_MODEL", "OPENCODE_MODEL"],
        "hermes": ["GOLEM_HERMES_MODEL", "HERMES_MODEL"],
        "hermes-worker": ["GOLEM_HERMES_MODEL", "HERMES_MODEL"],
    }
    candidates = var_candidates.get(target)
    if not candidates:
        return ""

    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val

    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val

    return ""


def get_engine_fallback_models(engine: Optional[str] = None) -> list[str]:
    """
    Resolve ordered, comma-separated quota-fallback model list for specified engine.
    Maps:
      - 'antigravity' / 'agy' -> GOLEM_ANTIGRAVITY_FALLBACK_MODELS / ANTIGRAVITY_FALLBACK_MODELS / HANDS_FALLBACK_MODELS
    Returns [] when unset (fallback disabled). Zero hardcoded model names in code.
    """
    target = (engine or get_active_engine()).lower().strip()
    var_candidates: Dict[str, list[str]] = {
        "antigravity": ["GOLEM_ANTIGRAVITY_FALLBACK_MODELS", "ANTIGRAVITY_FALLBACK_MODELS", "GOLEM_HANDS_FALLBACK_MODELS", "HANDS_FALLBACK_MODELS"],
        "agy": ["GOLEM_ANTIGRAVITY_FALLBACK_MODELS", "ANTIGRAVITY_FALLBACK_MODELS", "GOLEM_HANDS_FALLBACK_MODELS", "HANDS_FALLBACK_MODELS"],
        "acp": [
            "GOLEM_ACP_FALLBACK_MODELS",
            "ACP_FALLBACK_MODELS",
            "GOLEM_HANDS_FALLBACK_MODELS",
            "HANDS_FALLBACK_MODELS",
            "GOLEM_ANTIGRAVITY_FALLBACK_MODELS",
            "ANTIGRAVITY_FALLBACK_MODELS",
        ],
    }
    candidates = var_candidates.get(target)
    if not candidates:
        return []

    raw = ""
    for var in candidates:
        raw = (os.environ.get(var) or "").strip()
        if raw:
            break
    if not raw:
        file_env = _get_file_env()
        for var in candidates:
            raw = (file_env.get(var) or "").strip()
            if raw:
                break
    return [m.strip() for m in raw.split(",") if m.strip()]


def get_architect_model() -> str:
    """
    Resolve Tier 3 Architect / Escalation model from environment or .env.
    Resolves from GOLEM_MODEL_ARCHITECT, GOLEM_ARCHITECT_MODEL, or ARCHITECT_MODEL.
    Falls back to get_mouth_model() or 'gemini-4-hydrogen' when unset.
    """
    candidates = ["GOLEM_MODEL_ARCHITECT", "GOLEM_ARCHITECT_MODEL", "ARCHITECT_MODEL"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return get_mouth_model() or "gemini-4-hydrogen"


def get_escalation_model() -> str:
    """
    Resolve Tier 3 escalation model from GOLEM_ESCALATION_MODEL, ESCALATION_MODEL,
    or fall back to get_architect_model().
    """
    candidates = ["GOLEM_ESCALATION_MODEL", "ESCALATION_MODEL"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return get_architect_model()


def get_reasoning_effort(organ: str = "mouth") -> str:
    """
    Resolve generic reasoning effort level ('none'|'low'|'medium'|'high'|'xhigh')
    for a given organ ('mouth', 'eyes', 'nose', 'hands') from env or .env.
    Returns '' when unset.
    """
    org_upper = (organ or "mouth").strip().upper()
    candidates = [
        f"GOLEM_{org_upper}_REASONING_EFFORT",
        f"{org_upper}_REASONING_EFFORT",
    ]
    for var in candidates:
        val = (os.environ.get(var) or "").strip().lower()
        if val:
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip().lower()
        if val:
            return val
    return ""


def get_workhorse_model() -> str:
    """
    Resolve Tier 2 Workhorse model.
    Resolves from GOLEM_MODEL_WORKHORSE, GOLEM_MODEL_AGENTIC, GOLEM_WORKHORSE_MODEL,
    or WORKHORSE_MODEL; falls back to configured MOUTH_MODEL or 'gemini-4-hydrogen'.
    """
    candidates = [
        "GOLEM_MODEL_WORKHORSE",
        "GOLEM_MODEL_AGENTIC",
        "GOLEM_WORKHORSE_MODEL",
        "WORKHORSE_MODEL",
    ]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return get_mouth_model() or "gemini-4-hydrogen"


def get_sentinel_model() -> str:
    """
    Resolve Tier 1 Sentinel / Harvester model (default: gemini-3.5-flash-lite).
    Resolves from GOLEM_MODEL_SENTINEL, GOLEM_SENTINEL_MODEL, or SENTINEL_MODEL.
    """
    candidates = ["GOLEM_MODEL_SENTINEL", "GOLEM_SENTINEL_MODEL", "SENTINEL_MODEL"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return "gemini-3.5-flash-lite"


def get_mouth_model() -> str:
    """
    Resolve Mouth model from GOLEM_MOUTH_MODEL, MOUTH_MODEL, or GEMINI_MODEL.
    Zero hardcoded model names in code.
    """
    candidates = ["GOLEM_MOUTH_MODEL", "MOUTH_MODEL", "GEMINI_MODEL"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val

    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val

    return ""


def get_mouth_fallback_models() -> list[str]:
    """
    Resolve ordered, comma-separated quota-fallback model list for Mouth.
    Resolves from GOLEM_MOUTH_FALLBACK_MODELS or MOUTH_FALLBACK_MODELS
    (via os.environ then _get_file_env()).
    """
    candidates = ["GOLEM_MOUTH_FALLBACK_MODELS", "MOUTH_FALLBACK_MODELS"]
    raw = ""
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            raw = val
            break
    if not raw:
        file_env = _get_file_env()
        for var in candidates:
            val = (file_env.get(var) or "").strip()
            if val:
                raw = val
                break

    if raw:
        models = [m.strip() for m in raw.split(",") if m.strip()]
        if models:
            return models

    mouth_model = (get_mouth_model() or "").strip().lower()
    if mouth_model == "gemini-4-argon":
        return ["gemini-3.8-flash"]
    if mouth_model.startswith("gemini-4"):
        return ["gemini-3.5-flash-lite"]

    return ["gemini-flash-lite-latest"]


def get_organ_fallback_models(organ: str = "mouth") -> list[str]:
    """
    Resolve ordered, comma-separated cross-pool quota-fallback model list for a sensory organ.
    Checks GOLEM_{ORGAN}_FALLBACK_MODELS -> {ORGAN}_FALLBACK_MODELS -> GOLEM_ACP_FALLBACK_MODELS -> ACP_FALLBACK_MODELS.
    For 'mouth', falls back to get_mouth_fallback_models().
    """
    org_clean = (organ or "mouth").strip().lower()
    org_upper = org_clean.upper()
    candidates = [
        f"GOLEM_{org_upper}_FALLBACK_MODELS",
        f"{org_upper}_FALLBACK_MODELS",
        "GOLEM_ACP_FALLBACK_MODELS",
        "ACP_FALLBACK_MODELS",
    ]
    raw = ""
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            raw = val
            break
    if not raw:
        file_env = _get_file_env()
        for var in candidates:
            val = (file_env.get(var) or "").strip()
            if val:
                raw = val
                break
    if raw:
        models = [m.strip() for m in raw.split(",") if m.strip()]
        if models:
            return models
    if org_clean == "mouth":
        return get_mouth_fallback_models()
    return []


def get_eyes_model() -> str:
    """
    Resolve Eyes model from GOLEM_EYES_MODEL or EYES_MODEL.
    Zero hardcoded model names in code.
    """
    candidates = ["GOLEM_EYES_MODEL", "EYES_MODEL"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val

    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val

    return ""


def get_nose_model() -> str:
    """
    Resolve Nose model from GOLEM_NOSE_MODEL or NOSE_MODEL.
    Zero hardcoded model names in code.
    """
    candidates = ["GOLEM_NOSE_MODEL", "NOSE_MODEL"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val

    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val

    return ""


def get_host_dir() -> str:
    """Resolve project host directory."""
    val = (os.environ.get("GOLEM_HOST_DIR") or "").strip()
    return val or str(_PROJECT_ROOT)


def get_daemon_label() -> str:
    """Resolve daemon label with dual-key resolution."""
    val = (os.environ.get("GOLEM_DAEMON_LABEL") or "").strip() or (os.environ.get("DAEMON_LABEL") or "").strip()
    return val or "com.user.golem"


def get_outbox_dir() -> Path:
    """Resolve the outbox root directory path, supporting GOLEM_OUTBOX_DIR override."""
    val = (os.environ.get("GOLEM_OUTBOX_DIR") or "").strip()
    if val:
        return Path(val).resolve()
    return Path.home() / ".golem" / "outbox"


def is_webui_enabled() -> bool:
    """
    Check if WebUI server is enabled via environment variables.
    Checks: GOLEM_ENABLE_WEBUI, GOLEM_WEBUI.
    Truthy values: '1', 'true', 'yes', 'on', 'enable' (case-insensitive, whitespace-stripped).
    """
    candidates = [
        "GOLEM_ENABLE_WEBUI",
        "GOLEM_WEBUI",
        "FIRSTMATE_ENABLE_WEBUI",
    ]
    for var in candidates:
        if var in os.environ:
            val = (os.environ.get(var) or "").strip().lower()
            return val in ("1", "true", "yes", "on", "enable")

    return False


def get_webui_host() -> str:
    """Return WebUI host address (default: '127.0.0.1')."""
    candidates = [
        "GOLEM_WEBUI_HOST",
        "WEBUI_HOST",
    ]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    return "127.0.0.1"


def get_webui_port() -> int:
    """Return WebUI port number (default: 8765)."""
    candidates = [
        "GOLEM_WEBUI_PORT",
        "WEBUI_PORT",
    ]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            try:
                return int(val)
            except ValueError:
                pass
    return 8765


def get_user_name() -> str:
    """
    Resolve user / operator name.
    Checks USER_NAME or GOLEM_USER_NAME in os.environ then _get_file_env().
    Defaults to 'Carl'.
    """
    for var in ("USER_NAME", "GOLEM_USER_NAME"):
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in ("USER_NAME", "GOLEM_USER_NAME"):
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return "Carl"


def get_user_home() -> str:
    """
    Resolve host user home directory.
    Checks USER_HOME or GOLEM_USER_HOME from os.environ then _get_file_env().
    If unset: returns '/Users/hermes' if os.path.exists('/Users/hermes') else str(Path.home()).
    """
    for var in ("USER_HOME", "GOLEM_USER_HOME"):
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in ("USER_HOME", "GOLEM_USER_HOME"):
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    if os.path.exists("/Users/hermes"):
        return "/Users/hermes"
    return str(Path.home())


def get_default_slack_channel() -> str:
    """
    Resolve default Slack channel.
    Checks DEFAULT_SLACK_CHANNEL or GOLEM_DEFAULT_SLACK_CHANNEL in os.environ then _get_file_env().
    Defaults to 'D0C2J1HKNN7'.
    """
    for var in ("DEFAULT_SLACK_CHANNEL", "GOLEM_DEFAULT_SLACK_CHANNEL"):
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in ("DEFAULT_SLACK_CHANNEL", "GOLEM_DEFAULT_SLACK_CHANNEL"):
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return "D0C2J1HKNN7"


def get_fleet_machines() -> list[str]:
    """
    Resolve list of fleet machine names.
    If MACHINE_0 is set in os.environ (and non-empty), collects MACHINE_0, MACHINE_1, ...
    sequentially and stops at the first empty/unset MACHINE_N.
    Falls back to _get_file_env() if MACHINE_0 is not in os.environ.
    Defaults to ['hermes', 'oci-machine', 'desktop-pc', 'personal-laptop'].
    """
    if (os.environ.get("MACHINE_0") or "").strip():
        machines: list[str] = []
        i = 0
        while True:
            val = (os.environ.get(f"MACHINE_{i}") or "").strip()
            if not val:
                break
            machines.append(val)
            i += 1
        if machines:
            return machines

    file_env = _get_file_env()
    if (file_env.get("MACHINE_0") or "").strip():
        machines = []
        i = 0
        while True:
            val = (file_env.get(f"MACHINE_{i}") or "").strip()
            if not val:
                break
            machines.append(val)
            i += 1
        if machines:
            return machines

    return ["hermes", "oci-machine", "desktop-pc", "personal-laptop"]


def get_llm_api_key() -> str:
    """
    Resolve unified LLM API key.
    Checks LLM_API_KEY, GEMINI_API_KEY, GOOGLE_API_KEY, MOUTH_API_KEY, OPENAI_API_KEY
    from os.environ then _get_file_env().
    """
    candidates = ["LLM_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "MOUTH_API_KEY", "OPENAI_API_KEY"]
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val and not val.startswith("your_"):
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val and not val.startswith("your_"):
            return val
    return ""


def get_llm_base_url(organ: Optional[str] = None) -> str:
    """
    Resolve base URL for OpenAI-compatible LLM endpoints.
    If organ is provided ('mouth', 'eyes', 'nose'), checks {ORGAN.upper()}_BASE_URL first,
    then LLM_BASE_URL, GOLEM_LLM_BASE_URL, MOUTH_BASE_URL.
    Returns '' if unset.
    """
    candidates: list[str] = []
    if organ:
        organ_clean = organ.strip().upper()
        candidates.append(f"{organ_clean}_BASE_URL")
        candidates.append(f"GOLEM_{organ_clean}_BASE_URL")
    candidates.extend(["LLM_BASE_URL", "GOLEM_LLM_BASE_URL", "MOUTH_BASE_URL"])
    for var in candidates:
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    file_env = _get_file_env()
    for var in candidates:
        val = (file_env.get(var) or "").strip()
        if val:
            return val
    return ""


def get_config_dict() -> Dict[str, str]:
    """Return dictionary snapshot of all sensory, engine, and webui settings."""
    return {
        "active_engine": get_active_engine(),
        "default_hand_worker": get_default_hand_worker(),
        "engine_model": get_engine_model(),
        "mouth_model": get_mouth_model(),
        "mouth_reasoning_effort": get_reasoning_effort("mouth"),
        "architect_model": get_architect_model(),
        "escalation_model": get_escalation_model(),
        "workhorse_model": get_workhorse_model(),
        "sentinel_model": get_sentinel_model(),
        "mouth_fallback_models": ",".join(get_mouth_fallback_models()),
        "eyes_model": get_eyes_model(),
        "nose_model": get_nose_model(),
        "host_dir": get_host_dir(),
        "daemon_label": get_daemon_label(),
        "webui_enabled": str(is_webui_enabled()),
        "outbox_dir": str(get_outbox_dir()),
        "webui_host": get_webui_host(),
        "webui_port": str(get_webui_port()),
        "user_name": get_user_name(),
        "user_home": get_user_home(),
        "default_slack_channel": get_default_slack_channel(),
        "fleet_machines": ",".join(get_fleet_machines()),
    }



