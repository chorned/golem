#!/usr/bin/env python3
"""
golem/acp_client.py
Shared asynchronous JSON-RPC 2.0 Agent Client Protocol (ACP) client and
process-wide cross-pool quota exhaustion registry for Hands, Mouth, Eyes, and Nose.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import re
import shlex
import shutil
import signal
import sys
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any, AsyncGenerator, Awaitable, Callable, Deque, Dict, List, Optional, Tuple, Union

logger = logging.getLogger("Golem.ACPClient")

LINEAGE = "Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."

# Matches AGY / upstream quota-exhaustion failures (subscription quota, 429, RESOURCE_EXHAUSTED, etc.).
QUOTA_ERROR_PATTERN = re.compile(
    r"quota|resource[_ ]exhausted|rate[ -]?limit|too many requests|\b429\b|"
    r"resets? in|capacity (?:is )?exhausted|out of (?:credits|usage)",
    re.IGNORECASE,
)

# Shared process-wide registry of models known to be quota-exhausted:
# model_id -> epoch seconds when usable again.
_EXHAUSTED_MODELS: Dict[str, float] = {}
DEFAULT_EXHAUSTED_TTL_SECONDS: float = 900.0
MAX_EXHAUSTED_TTL_SECONDS: float = 48 * 3600.0

_RESET_IN_PATTERN = re.compile(
    r"resets?\s+in\s*~?\s*(?:(\d+)\s*d)?\s*(?:(\d+)\s*h)?\s*(?:(\d+)\s*m)?\s*(?:(\d+)\s*s)?",
    re.IGNORECASE,
)


def is_quota_error(text: Optional[str]) -> bool:
    """Return True if the error text looks like a model quota / rate-limit exhaustion."""
    return bool(text) and bool(QUOTA_ERROR_PATTERN.search(str(text)))


def parse_quota_reset_seconds(text: Optional[str]) -> Optional[float]:
    """Extract a 'Resets in 30h51m12s' style countdown from a quota error. None if absent."""
    if not text:
        return None
    m = _RESET_IN_PATTERN.search(str(text))
    if not m:
        return None
    d, h, mi, s = (int(g) if g else 0 for g in m.groups())
    total = d * 86400 + h * 3600 + mi * 60 + s
    return float(total) if total > 0 else None


def mark_model_exhausted(model: Optional[str], reason: Optional[str] = None) -> None:
    """Record across all organs that `model` is out of quota until reset time or default TTL."""
    if not model:
        return
    clean = str(model).strip()
    if not clean:
        return
    ttl = parse_quota_reset_seconds(reason) or DEFAULT_EXHAUSTED_TTL_SECONDS
    ttl = min(ttl, MAX_EXHAUSTED_TTL_SECONDS)
    _EXHAUSTED_MODELS[clean] = time.time() + ttl


def is_model_exhausted(model: Optional[str]) -> bool:
    """True if `model` is currently marked quota-exhausted. Expired entries are dropped."""
    if not model:
        return False
    clean = str(model).strip()
    until = _EXHAUSTED_MODELS.get(clean)
    if until is None:
        return False
    if time.time() >= until:
        _EXHAUSTED_MODELS.pop(clean, None)
        return False
    return True


def clear_exhausted_models() -> None:
    """Forget all recorded exhaustion across all organs (tests and manual resets)."""
    _EXHAUSTED_MODELS.clear()


def select_healthy_model(
    primary: Optional[str],
    fallbacks: Optional[List[str]] = None,
) -> Tuple[Optional[str], List[str]]:
    """Select first non-exhausted model from [primary, *fallbacks] and remaining fallbacks."""
    ordered: List[str] = []
    for cand in [primary, *(fallbacks or [])]:
        c = (cand or "").strip()
        if c and c not in ordered:
            ordered.append(c)
    if not ordered:
        return primary, []
    healthy = [m for m in ordered if not is_model_exhausted(m)]
    if healthy:
        return healthy[0], healthy[1:]
    return ordered[0], ordered[1:]


class AcpError(RuntimeError):
    """Base error raised by ACP transport or JSON-RPC calls."""


class AcpTransportError(AcpError):
    """Raised when an ACP subprocess fails to start, crashes, or drops pipes."""


class AcpRpcError(AcpError):
    """Raised when an ACP JSON-RPC request returns an error object."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data


class AcpQuotaError(AcpRpcError):
    """Raised when an ACP call fails due to quota or rate-limit exhaustion."""


PermissionHandler = Callable[[Dict[str, Any]], Union[str, Dict[str, Any], Awaitable[Union[str, Dict[str, Any]]]]]


def _is_test_mode() -> bool:
    return (
        os.environ.get("GOLEM_TEST_MODE") == "1"
        or os.environ.get("FIRSTMATE_TEST_MODE") == "1"
    )


def _mock_acp_server_path() -> Path:
    return Path(__file__).resolve().parent.parent / "tests" / "mock_acp_server.py"


def resolve_acp_command(
    engine: str = "acp",
    explicit_cmd: Optional[Union[str, List[str]]] = None,
    explicit_bin: Optional[str] = None,
) -> List[str]:
    """
    Resolve the subprocess command argv to launch an ACP server.
    Never returns a mock in production mode; fails loudly if the binary does not exist.
    """
    if explicit_cmd:
        return list(explicit_cmd) if isinstance(explicit_cmd, list) else shlex.split(explicit_cmd)

    eng = (engine or "acp").strip().lower()
    if eng in ("claude_code", "claude"):
        env_cmd = (os.environ.get("GOLEM_CLAUDE_CODE_ACP_CMD") or os.environ.get("CLAUDE_CODE_ACP_CMD") or "").strip()
        if env_cmd:
            return shlex.split(env_cmd)
        explicit_bin_path = (explicit_bin or os.environ.get("CLAUDE_CODE_BIN") or "").strip()
        if explicit_bin_path and os.path.exists(explicit_bin_path):
            if os.path.basename(explicit_bin_path).endswith(".py") or "mock_acp_server" in explicit_bin_path:
                return [sys.executable, explicit_bin_path]
            return [explicit_bin_path, "acp"] if os.path.basename(explicit_bin_path) == "claude" else [explicit_bin_path]
        mock_srv = _mock_acp_server_path()
        if _is_test_mode() and mock_srv.is_file():
            return [sys.executable, str(mock_srv)]
        bin_path = shutil.which("claude-code-acp") or shutil.which("claude")
        if bin_path and os.path.exists(bin_path):
            if os.path.basename(bin_path).endswith(".py") or "mock_acp_server" in bin_path:
                return [sys.executable, bin_path]
            return [bin_path, "acp"] if os.path.basename(bin_path) == "claude" else [bin_path]
        raise FileNotFoundError(
            "Claude Code ACP binary not found (set CLAUDE_CODE_ACP_CMD or CLAUDE_CODE_BIN)."
        )

    if eng in ("opencode", "opencode-dev"):
        env_cmd = (os.environ.get("GOLEM_OPENCODE_ACP_CMD") or os.environ.get("OPENCODE_ACP_CMD") or "").strip()
        if env_cmd:
            return shlex.split(env_cmd)
        explicit_bin_path = (explicit_bin or os.environ.get("OPENCODE_BIN") or "").strip()
        if explicit_bin_path and os.path.exists(explicit_bin_path):
            if os.path.basename(explicit_bin_path).endswith(".py") or "mock_acp_server" in explicit_bin_path:
                return [sys.executable, explicit_bin_path]
            return [explicit_bin_path, "acp"]
        mock_srv = _mock_acp_server_path()
        if _is_test_mode() and mock_srv.is_file():
            return [sys.executable, str(mock_srv)]
        bin_path = shutil.which("opencode") or os.path.expanduser("~/.local/bin/opencode")
        if bin_path and os.path.exists(bin_path):
            if os.path.basename(bin_path).endswith(".py") or "mock_acp_server" in bin_path:
                return [sys.executable, bin_path]
            return [bin_path, "acp"]
        raise FileNotFoundError(
            "OpenCode ACP binary not found (set OPENCODE_ACP_CMD or OPENCODE_BIN)."
        )

    if eng in ("hermes", "hermes-worker", "hermes_agent"):
        env_cmd = (os.environ.get("GOLEM_HERMES_ACP_CMD") or os.environ.get("HERMES_ACP_CMD") or "").strip()
        if env_cmd:
            return shlex.split(env_cmd)
        explicit_bin_path = (explicit_bin or os.environ.get("HERMES_BIN") or "").strip()
        if explicit_bin_path and os.path.exists(explicit_bin_path):
            if os.path.basename(explicit_bin_path).endswith(".py") or "mock_acp_server" in explicit_bin_path:
                return [sys.executable, explicit_bin_path]
            return [explicit_bin_path, "acp"]
        mock_srv = _mock_acp_server_path()
        if _is_test_mode() and mock_srv.is_file():
            return [sys.executable, str(mock_srv)]
        bin_path = shutil.which("hermes") or os.path.expanduser("~/.local/bin/hermes")
        if bin_path and os.path.exists(bin_path):
            if os.path.basename(bin_path).endswith(".py") or "mock_acp_server" in bin_path:
                return [sys.executable, bin_path]
            return [bin_path, "acp"]
        raise FileNotFoundError(
            "Hermes ACP binary not found (set HERMES_ACP_CMD or HERMES_BIN)."
        )

    # Default Antigravity ACP (`agy acp`)
    env_cmd = (os.environ.get("GOLEM_ACP_CMD") or os.environ.get("ACP_CMD") or "").strip()
    if env_cmd:
        return shlex.split(env_cmd)

    env_bin = (explicit_bin or os.environ.get("GOLEM_ACP_BIN") or os.environ.get("GOLEM_AGY_BIN") or "").strip()
    if env_bin:
        if os.path.basename(env_bin).endswith(".py") or "mock_acp_server" in env_bin:
            return [sys.executable, env_bin]
        return [env_bin, "acp"]

    mock_srv = _mock_acp_server_path()
    if _is_test_mode() and mock_srv.is_file():
        return [sys.executable, str(mock_srv)]

    host_agy_bin = (os.environ.get("AGY_BIN") or "").strip()
    if host_agy_bin and os.path.exists(host_agy_bin):
        return [host_agy_bin, "acp"]

    which_agy = shutil.which("agy")
    if which_agy and os.path.exists(which_agy):
        return [which_agy, "acp"]

    hermes_agy = "/Users/hermes/.local/bin/agy"
    if os.path.exists(hermes_agy):
        return [hermes_agy, "acp"]

    raise FileNotFoundError(
        "Antigravity CLI ('agy') not found for ACP mode (install 'agy' or set GOLEM_ACP_CMD / GOLEM_ACP_BIN)."
    )


def get_sensory_acp_gemini_dir() -> Path:
    """Resolve isolated `--gemini-dir` directory for sensory (Mouth, Eyes, Nose, helpers) ACP sessions."""
    raw = (os.environ.get("GOLEM_ACP_SENSORY_GEMINI_DIR") or "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".golem" / "acp-sensory-gemini"


def _ensure_auth_symlink(src: Path, dst: Path) -> None:
    if not src.exists():
        return
    if dst.is_symlink():
        try:
            if dst.resolve() == src.resolve():
                return
        except Exception:
            pass
        dst.unlink()
    elif dst.exists():
        return
    os.symlink(str(src), str(dst))


def ensure_sensory_acp_gemini_dir(gemini_dir: Optional[Union[str, Path]] = None) -> Path:
    """
    Create or refresh an isolated `--gemini-dir` for sensory `agy acp` sessions.
    Symlinks OAuth credentials from `~/.gemini/antigravity-cli/` while locking down
    `settings.json` (`toolPermission: "ask"`, `allowNonWorkspaceAccess: False`,
    `permissions.deny: ["command(*)", "write_file(*)"]`) so global CLI allow rules
    cannot permit shell or file-write tools inside Mouth/Eyes/Nose sessions.
    """
    gdir = Path(gemini_dir or get_sensory_acp_gemini_dir()).expanduser()
    app_dir = gdir / "antigravity-cli"
    cfg_dir = gdir / "config"
    app_dir.mkdir(parents=True, exist_ok=True)
    cfg_dir.mkdir(parents=True, exist_ok=True)

    src_app_dir = Path.home() / ".gemini" / "antigravity-cli"
    for auth_name in ("antigravity-oauth-token", "installation_id"):
        _ensure_auth_symlink(src_app_dir / auth_name, app_dir / auth_name)

    mouth_ws_raw = (os.environ.get("GOLEM_MOUTH_WORKSPACE_DIR") or "").strip() or str(Path.home() / ".golem" / "mouth-workspace")
    ephem_ws_raw = (os.environ.get("GOLEM_ACP_EPHEMERAL_WORKSPACE_DIR") or "").strip() or str(Path.home() / ".golem" / "acp-ephemeral-workspace")
    trusted: List[str] = []
    for raw_ws in (mouth_ws_raw, ephem_ws_raw):
        exp = os.path.abspath(os.path.expanduser(raw_ws))
        real = os.path.realpath(exp)
        for cand in (exp, real):
            if cand not in trusted:
                trusted.append(cand)

    perms = {
        "allow": ["mcp(*)"],
        "deny": [
            "command(*)",
            "write_file(*)",
            "edit_file(*)",
            "delete_file(*)",
            "read_file(*)",
        ],
    }
    settings_payload = {
        "allowNonWorkspaceAccess": False,
        "toolPermission": "ask",
        "trustedWorkspaces": trusted,
        "permissions": perms,
    }
    settings_json = json.dumps(settings_payload, indent=2) + "\n"
    config_json = json.dumps({"permissions": perms}, indent=2) + "\n"

    for target_path, content in (
        (app_dir / "settings.json", settings_json),
        (cfg_dir / "config.json", config_json),
    ):
        if not target_path.is_file() or target_path.read_text(encoding="utf-8") != content:
            tmp = target_path.with_name(f".{target_path.name}.tmp.{os.getpid()}")
            tmp.write_text(content, encoding="utf-8")
            os.replace(tmp, target_path)

    return gdir


def _resume_or_clear_reader(reader: Any) -> None:
    """Clear any buffered unread data on a StreamReader and unpause its pipe transport."""
    if reader is None:
        return
    try:
        buf = getattr(reader, "_buffer", None)
        if isinstance(buf, (bytearray, list, deque)) and hasattr(buf, "clear"):
            buf.clear()
        if hasattr(reader, "_maybe_resume_transport"):
            reader._maybe_resume_transport()
    except Exception:
        pass


def _force_close_process_pipes(proc: Any) -> None:
    """Forcibly close underlying asyncio subprocess pipe transports to prevent proc.wait() hangs."""
    if proc is None:
        return
    try:
        if getattr(proc, "stdin", None) is not None:
            try:
                proc.stdin.close()
            except Exception:
                pass
        _resume_or_clear_reader(getattr(proc, "stdout", None))
        _resume_or_clear_reader(getattr(proc, "stderr", None))
        transport = getattr(proc, "_transport", None)
        if transport is not None:
            pipes = getattr(transport, "_pipes", None)
            if isinstance(pipes, dict):
                for pipe_proto in list(pipes.values()):
                    try:
                        pipe_tr = getattr(pipe_proto, "pipe", None)
                        if pipe_tr is not None and hasattr(pipe_tr, "close"):
                            pipe_tr.close()
                    except Exception:
                        pass
            if hasattr(transport, "close"):
                try:
                    transport.close()
                except Exception:
                    pass
    except Exception:
        pass


class AcpProcessConnection:
    """
    Single persistent JSON-RPC 2.0 ACP subprocess connection over stdin/stdout.
    Supports concurrent sessionId multiplexing, non-blocking bidirectional
    session/request_permission dispatch, and process-group reaping on teardown.
    """

    def __init__(
        self,
        cmd: List[str],
        cwd: str,
        *,
        env: Optional[Dict[str, str]] = None,
        dedicated: bool = False,
        strip_linear_key: bool = False,
        engine: str = "acp",
    ) -> None:
        self.cmd: List[str] = list(cmd)
        self.cwd: str = cwd
        self.env: Optional[Dict[str, str]] = dict(env) if env else None
        self.dedicated: bool = dedicated
        self.strip_linear_key: bool = strip_linear_key
        self.engine: str = engine

        self.process: Optional[asyncio.subprocess.Process] = None
        self.initialized: bool = False
        self.agent_capabilities: Dict[str, Any] = {}
        self.agent_info: Dict[str, Any] = {}
        self.sessions: set[str] = set()
        self.active_prompts: int = 0

        self._write_lock: asyncio.Lock = asyncio.Lock()
        self._start_lock: asyncio.Lock = asyncio.Lock()
        self._rpc_id: int = 0
        self._pending_requests: Dict[Any, asyncio.Future[Any]] = {}
        self._session_queues: Dict[str, asyncio.Queue[Dict[str, Any]]] = {}
        self._permission_handlers: Dict[str, PermissionHandler] = {}
        self._permission_tasks: Dict[str, set[asyncio.Task[Any]]] = {}
        self._stderr_lines: Deque[str] = deque(maxlen=200)
        self._stdout_task: Optional[asyncio.Task[Any]] = None
        self._stderr_task: Optional[asyncio.Task[Any]] = None
        self._closing: bool = False

    @property
    def is_alive(self) -> bool:
        return self.process is not None and self.process.returncode is None and not self._closing

    async def ensure_started(self, init_timeout: float = 30.0) -> None:
        if self.is_alive and self.initialized:
            return
        async with self._start_lock:
            if self.is_alive and self.initialized:
                return
            await self._spawn_and_initialize(init_timeout=init_timeout)

    async def _spawn_and_initialize(self, init_timeout: float = 30.0) -> None:
        self._closing = False
        proc_env = dict(os.environ)
        if self.engine in ("acp", "antigravity", "agy") and os.environ.get("GOLEM_ACP_KEEP_GEMINI_API_KEY") != "1":
            proc_env.pop("GEMINI_API_KEY", None)
            proc_env.pop("GOOGLE_API_KEY", None)
        if self.strip_linear_key:
            proc_env.pop("LINEAR_API_KEY", None)
        if self.env:
            proc_env.update(self.env)

        spawn_cwd = self.cwd if (self.cwd and os.path.exists(self.cwd)) else os.getcwd()
        logger.info("Starting ACP subprocess in %s: %s", spawn_cwd, " ".join(self.cmd))
        try:
            self.process = await asyncio.create_subprocess_exec(
                *self.cmd,
                cwd=spawn_cwd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=proc_env,
                start_new_session=True,
                limit=16 * 1024 * 1024,
            )
        except Exception as exc:
            self.process = None
            raise AcpTransportError(f"Failed to launch ACP subprocess {' '.join(self.cmd)}: {exc}") from exc

        self._stderr_lines.clear()
        self._stdout_task = asyncio.create_task(self._stdout_loop())
        self._stderr_task = asyncio.create_task(self._stderr_loop())

        try:
            init_res = await self.request(
                "initialize",
                {
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "fs": {"readTextFile": False, "writeTextFile": False},
                        "terminal": False,
                    },
                    "clientInfo": {"name": "golem", "version": "2.1.0"},
                },
                timeout=init_timeout,
            )
        except Exception:
            await self.close()
            raise

        self.agent_capabilities = dict((init_res or {}).get("agentCapabilities") or {})
        self.agent_info = dict((init_res or {}).get("agentInfo") or {})
        self.initialized = True
        try:
            await self.notify("notifications/initialized", {})
        except Exception:
            pass

    async def _stderr_loop(self) -> None:
        if not self.process or not self.process.stderr:
            return
        reader = self.process.stderr
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").strip()
                if text:
                    self._stderr_lines.append(text)
        except (asyncio.CancelledError, Exception):
            pass

    async def _stdout_loop(self) -> None:
        assert self.process and self.process.stdout
        reader = self.process.stdout
        exit_reason: Optional[str] = None
        try:
            while True:
                line = await reader.readline()
                if not line:
                    rc = self.process.returncode if self.process else None
                    if rc is None and self.process is not None:
                        try:
                            rc = await asyncio.wait_for(self.process.wait(), timeout=0.25)
                        except Exception:
                            rc = self.process.returncode
                    stderr_tail = "\n".join(self._stderr_lines)
                    exit_reason = (
                        f"ACP subprocess exited unexpectedly (exit_code={rc})"
                        + (f": {stderr_tail}" if stderr_tail else "")
                    )
                    break
                raw = line.decode("utf-8", errors="replace").strip()
                if not raw:
                    continue
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    logger.warning("Ignoring non-JSON line from ACP stdout: %s", raw[:200])
                    continue
                if not isinstance(msg, dict):
                    continue

                if "method" not in msg and "id" in msg:
                    req_id = msg["id"]
                    fut = self._pending_requests.get(req_id)
                    if fut and not fut.done():
                        err = msg.get("error")
                        if err:
                            code = int(err.get("code", -32000)) if isinstance(err, dict) else -32000
                            err_msg = str(err.get("message") if isinstance(err, dict) else err)
                            data = err.get("data") if isinstance(err, dict) else None
                            if is_quota_error(err_msg):
                                fut.set_exception(AcpQuotaError(code, err_msg, data))
                            else:
                                fut.set_exception(AcpRpcError(code, err_msg, data))
                        else:
                            fut.set_result(msg.get("result") or {})
                    continue

                method = str(msg.get("method") or "")
                req_id = msg.get("id")
                params = msg.get("params") or {}

                if method == "session/update":
                    sid = str(params.get("sessionId") or "")
                    q = self._session_queues.get(sid)
                    update = params.get("update")
                    if q is not None and isinstance(update, dict):
                        await q.put(update)
                elif method == "session/request_permission" and req_id is not None:
                    sid = str(params.get("sessionId") or "")
                    task = asyncio.create_task(self._handle_permission_request(req_id, sid, params))
                    t_set = self._permission_tasks.setdefault(sid, set())
                    t_set.add(task)
                    task.add_done_callback(lambda t, s=sid: self._permission_tasks.get(s, set()).discard(t))
                elif req_id is not None:
                    await self._send_json(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {"code": -32601, "message": f"Unsupported client method: {method}"},
                        }
                    )
        except asyncio.CancelledError:
            return
        except Exception as exc:
            exit_reason = f"ACP stdout reader failed: {exc}"
        finally:
            if exit_reason and not self._closing:
                err_cls = AcpQuotaError if is_quota_error(exit_reason) else AcpTransportError
                for req_id, fut in list(self._pending_requests.items()):
                    if not fut.done():
                        if err_cls is AcpQuotaError:
                            fut.set_exception(AcpQuotaError(429, exit_reason))
                        else:
                            fut.set_exception(AcpTransportError(exit_reason))
                for sid, q in list(self._session_queues.items()):
                    await q.put({"_transport_error": exit_reason})

    async def _handle_permission_request(self, req_id: Any, session_id: str, params: Dict[str, Any]) -> None:
        handler = self._permission_handlers.get(session_id)
        options = params.get("options") or []
        reject_opt = "reject_once"
        allow_opt = "allow_once"
        for opt in options:
            if isinstance(opt, dict):
                kind = str(opt.get("kind") or "").lower()
                oid = str(opt.get("optionId") or "")
                if kind == "reject_once" and oid:
                    reject_opt = oid
                elif kind == "allow_once" and oid:
                    allow_opt = oid

        outcome_payload: Dict[str, Any]
        if handler is None:
            outcome_payload = {"outcome": {"outcome": "selected", "optionId": reject_opt}}
        else:
            try:
                res = handler(params)
                if inspect.isawaitable(res):
                    res = await res
                if isinstance(res, dict) and "outcome" in res:
                    outcome_payload = res
                elif isinstance(res, str):
                    norm = res.strip().lower()
                    if norm == "cancelled":
                        outcome_payload = {"outcome": {"outcome": "cancelled"}}
                    elif norm in ("allow", "approved", "approve", "allow_once", "allow_always"):
                        chosen = res if res in ("allow_once", "allow_always") else allow_opt
                        outcome_payload = {"outcome": {"outcome": "selected", "optionId": chosen}}
                    elif norm in ("reject", "rejected", "deny", "denied", "reject_once", "reject_always"):
                        chosen = res if res in ("reject_once", "reject_always") else reject_opt
                        outcome_payload = {"outcome": {"outcome": "selected", "optionId": chosen}}
                    else:
                        outcome_payload = {"outcome": {"outcome": "selected", "optionId": res}}
                elif res is True:
                    outcome_payload = {"outcome": {"outcome": "selected", "optionId": allow_opt}}
                else:
                    outcome_payload = {"outcome": {"outcome": "selected", "optionId": reject_opt}}
            except asyncio.CancelledError:
                outcome_payload = {"outcome": {"outcome": "cancelled"}}
            except Exception as exc:
                logger.warning("Permission handler raised for session '%s': %s", session_id, exc)
                outcome_payload = {"outcome": {"outcome": "selected", "optionId": reject_opt}}

        try:
            await self._send_json({"jsonrpc": "2.0", "id": req_id, "result": outcome_payload})
        except Exception as exc:
            logger.debug("Failed sending permission reply for req %s: %s", req_id, exc)

    async def _send_json(self, obj: Dict[str, Any]) -> None:
        if not self.process or not self.process.stdin or self.process.stdin.is_closing():
            raise AcpTransportError("ACP stdin is closed")
        raw = (json.dumps(obj, default=str) + "\n").encode("utf-8")
        async with self._write_lock:
            try:
                self.process.stdin.write(raw)
                await self.process.stdin.drain()
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                raise AcpTransportError(f"Broken pipe writing to ACP stdin: {exc}") from exc

    async def notify(self, method: str, params: Optional[Dict[str, Any]] = None) -> None:
        await self._send_json({"jsonrpc": "2.0", "method": method, "params": params or {}})

    async def request(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = 60.0,
    ) -> Dict[str, Any]:
        if not self.process or self.process.returncode is not None:
            stderr_tail = "\n".join(self._stderr_lines)
            raise AcpTransportError(f"ACP process is not running: {stderr_tail}")
        self._rpc_id += 1
        req_id = self._rpc_id
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending_requests[req_id] = fut
        try:
            await self._send_json({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}})
            if timeout is not None and timeout > 0:
                return await asyncio.wait_for(fut, timeout=timeout)
            return await fut
        finally:
            self._pending_requests.pop(req_id, None)

    def register_session(
        self,
        session_id: str,
        permission_handler: Optional[PermissionHandler] = None,
    ) -> None:
        self.sessions.add(session_id)
        if permission_handler is not None:
            self._permission_handlers[session_id] = permission_handler

    def set_permission_handler(
        self,
        session_id: str,
        permission_handler: Optional[PermissionHandler],
    ) -> None:
        if permission_handler is None:
            self._permission_handlers.pop(session_id, None)
        else:
            self._permission_handlers[session_id] = permission_handler

    async def cancel_session(self, session_id: str, grace_timeout: float = 2.0) -> None:
        for task in list(self._permission_tasks.get(session_id, set())):
            if not task.done():
                task.cancel()
        if self.is_alive:
            try:
                await asyncio.wait_for(
                    self.notify("session/cancel", {"sessionId": session_id}),
                    timeout=min(1.0, grace_timeout),
                )
            except Exception:
                pass

    async def prompt_stream(
        self,
        session_id: str,
        prompt_text: str,
        *,
        timeout: Optional[float] = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        await self.ensure_started()
        queue: asyncio.Queue[Dict[str, Any]] = asyncio.Queue()
        self._session_queues[session_id] = queue
        self.active_prompts += 1
        prompt_active = True

        def _cleanup_turn() -> None:
            nonlocal prompt_active
            if prompt_active:
                self.active_prompts = max(0, self.active_prompts - 1)
                prompt_active = False
            if self._session_queues.get(session_id) is queue:
                self._session_queues.pop(session_id, None)

        rpc_task = asyncio.create_task(
            self.request(
                "session/prompt",
                {
                    "sessionId": session_id,
                    "prompt": [{"type": "text", "text": prompt_text}],
                },
                timeout=timeout,
            )
        )

        def _on_rpc_done(_fut: asyncio.Task[Any]) -> None:
            queue.put_nowait({"_rpc_done": True})

        rpc_task.add_done_callback(_on_rpc_done)
        try:
            while True:
                item = await queue.get()
                if item.get("_rpc_done"):
                    res = await rpc_task
                    _cleanup_turn()
                    yield {"_terminal": True, "result": res}
                    return
                if "_transport_error" in item:
                    if rpc_task.done():
                        res = await rpc_task
                        _cleanup_turn()
                        yield {"_terminal": True, "result": res}
                        return
                    raise AcpTransportError(str(item["_transport_error"]))
                yield item
        finally:
            _cleanup_turn()
            if not rpc_task.done():
                rpc_task.cancel()
                try:
                    await rpc_task
                except (asyncio.CancelledError, Exception):
                    pass

    async def close(self) -> None:
        self._closing = True
        for tasks in list(self._permission_tasks.values()):
            for t in list(tasks):
                if not t.done():
                    t.cancel()
        self._permission_tasks.clear()

        for fut in list(self._pending_requests.values()):
            if not fut.done():
                fut.cancel()
        self._pending_requests.clear()

        for task in (self._stdout_task, self._stderr_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
        self._stdout_task = None
        self._stderr_task = None

        proc = self.process
        self.process = None
        self.initialized = False
        self.sessions.clear()
        if proc is None:
            return

        pid = getattr(proc, "pid", None)
        pgid: Optional[int] = None
        own_pgid = os.getpgrp() if hasattr(os, "getpgrp") else None
        if isinstance(pid, int) and pid > 0:
            try:
                pgid = os.getpgid(pid)
            except (ProcessLookupError, PermissionError, OSError):
                pgid = pid

        try:
            if proc.returncode is None:
                _resume_or_clear_reader(getattr(proc, "stdout", None))
                _resume_or_clear_reader(getattr(proc, "stderr", None))
                try:
                    if proc.stdin and not proc.stdin.is_closing():
                        proc.stdin.close()
                        try:
                            await asyncio.wait_for(proc.stdin.wait_closed(), timeout=0.5)
                        except Exception:
                            pass
                    await asyncio.wait_for(proc.wait(), timeout=1.5)
                except (asyncio.TimeoutError, Exception):
                    if pgid is not None and pgid > 0 and pgid != own_pgid:
                        try:
                            os.killpg(pgid, signal.SIGTERM)
                        except (ProcessLookupError, PermissionError, OSError):
                            pass
                    try:
                        proc.terminate()
                        await asyncio.wait_for(proc.wait(), timeout=1.0)
                    except (asyncio.TimeoutError, Exception):
                        if pgid is not None and pgid > 0 and pgid != own_pgid:
                            try:
                                os.killpg(pgid, signal.SIGKILL)
                            except (ProcessLookupError, PermissionError, OSError):
                                pass
                        try:
                            proc.kill()
                        except Exception:
                            pass
                        _force_close_process_pipes(proc)
                        try:
                            await asyncio.wait_for(proc.wait(), timeout=1.5)
                        except (asyncio.TimeoutError, Exception):
                            pass
        finally:
            if pgid is not None and pgid > 0 and pgid != own_pgid:
                try:
                    os.killpg(pgid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError, OSError):
                    pass
            _force_close_process_pipes(proc)


class AcpClient:
    """
    Shared async ACP Client orchestrating a pool of warm ACP subprocesses for
    Mouth, Eyes, and Nose plus isolated dedicated sessions for Backstage Hands.
    """

    def __init__(self, max_pool_size: Optional[int] = None) -> None:
        raw_pool = max_pool_size or int(os.environ.get("GOLEM_ACP_POOL_SIZE", "4") or "4")
        self.max_pool_size: int = max(1, raw_pool)
        self._pool: List[AcpProcessConnection] = []
        self._dedicated: Dict[str, AcpProcessConnection] = {}
        self._session_map: Dict[str, AcpProcessConnection] = {}
        self._session_meta: Dict[str, Dict[str, Any]] = {}
        self._pool_lock: asyncio.Lock = asyncio.Lock()
        self._warm_task: Optional[asyncio.Task[Any]] = None

    @staticmethod
    def _prepare_acp_cmd(cmd: List[str], *, dedicated: bool) -> List[str]:
        """Inject process-per-session, stripped defaults, and locked-down --gemini-dir for sensory agy acp pools."""
        prepared = list(cmd)
        if not dedicated and prepared and os.path.basename(prepared[0]) == "agy":
            if "--process-per-session" not in prepared:
                prepared.append("--process-per-session")
            if "--include-default-customizations=false" not in prepared:
                prepared.append("--include-default-customizations=false")
            try:
                sensory_gdir = ensure_sensory_acp_gemini_dir()
                if (
                    (sensory_gdir / "antigravity-cli" / "antigravity-oauth-token").exists()
                    and "--gemini-dir" not in prepared
                    and "--gemini_dir" not in prepared
                ):
                    prepared.extend(["--gemini-dir", str(sensory_gdir)])
            except Exception as exc:
                logger.warning("Failed preparing isolated sensory --gemini-dir: %s", exc)
        return prepared

    def warm_up_background(self, cwd: Optional[str] = None) -> Optional[asyncio.Task[Any]]:
        """Pre-warm one shared ACP subprocess asynchronously so daemon boot stays fast."""
        if self._warm_task and not self._warm_task.done():
            return self._warm_task
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return None

        async def _warm() -> None:
            try:
                cmd = self._prepare_acp_cmd(resolve_acp_command("acp"), dedicated=False)
                await self._acquire_pool_connection(cmd=cmd, cwd=cwd or os.getcwd())
            except Exception as exc:
                logger.warning("Background ACP warm-up skipped/failed: %s", exc)

        self._warm_task = loop.create_task(_warm())
        return self._warm_task

    async def _acquire_pool_connection(
        self,
        *,
        cmd: List[str],
        cwd: str,
        env: Optional[Dict[str, str]] = None,
        dedicated: bool = False,
        strip_linear_key: bool = False,
        engine: str = "acp",
    ) -> AcpProcessConnection:
        if dedicated:
            conn = AcpProcessConnection(
                cmd=cmd,
                cwd=cwd,
                env=env,
                dedicated=True,
                strip_linear_key=strip_linear_key,
                engine=engine,
            )
            await conn.ensure_started()
            return conn

        async with self._pool_lock:
            self._pool = [c for c in self._pool if c.is_alive]
            for c in self._pool:
                if c.cmd == cmd and c.active_prompts == 0:
                    await c.ensure_started()
                    return c
            if len(self._pool) < self.max_pool_size:
                conn = AcpProcessConnection(
                    cmd=cmd,
                    cwd=cwd,
                    env=env,
                    dedicated=False,
                    strip_linear_key=strip_linear_key,
                    engine=engine,
                )
                await conn.ensure_started()
                self._pool.append(conn)
                return conn
            matching = [c for c in self._pool if c.cmd == cmd]
            chosen = min(matching or self._pool, key=lambda c: c.active_prompts)
            await chosen.ensure_started()
            return chosen

    async def _apply_session_model(self, conn: AcpProcessConnection, session_id: str, model: Optional[str]) -> None:
        if not model:
            return
        try:
            await conn.request("session/set_model", {"sessionId": session_id, "modelId": model}, timeout=10.0)
            return
        except AcpRpcError as exc:
            if exc.code != -32601:
                logger.debug("session/set_model returned %s; trying session/set_config_option", exc)
        try:
            await conn.request(
                "session/set_config_option",
                {"sessionId": session_id, "configId": "model", "value": model},
                timeout=10.0,
            )
        except Exception as exc:
            logger.debug("session/set_config_option(model=%s) skipped: %s", model, exc)

    async def new_session(
        self,
        cwd: str,
        *,
        mcp_servers: Optional[List[Dict[str, Any]]] = None,
        model: Optional[str] = None,
        permission_handler: Optional[PermissionHandler] = None,
        dedicated: bool = False,
        engine: str = "acp",
        cmd_override: Optional[List[str]] = None,
        env_override: Optional[Dict[str, str]] = None,
        strip_linear_key: bool = False,
    ) -> str:
        cmd = self._prepare_acp_cmd(list(cmd_override or resolve_acp_command(engine)), dedicated=dedicated)
        conn = await self._acquire_pool_connection(
            cmd=cmd,
            cwd=cwd,
            env=env_override,
            dedicated=dedicated,
            strip_linear_key=strip_linear_key,
            engine=engine,
        )
        params: Dict[str, Any] = {
            "cwd": cwd,
            "mcpServers": list(mcp_servers or []),
        }
        if model:
            params["model"] = model
        try:
            res = await conn.request("session/new", params, timeout=30.0)
        except Exception:
            if dedicated:
                await conn.close()
            raise
        session_id = str((res or {}).get("sessionId") or f"acp_{uuid.uuid4().hex[:10]}")
        current_model = (
            ((res or {}).get("models") or {}).get("currentModelId")
            or model
        )
        if model and current_model != model:
            await self._apply_session_model(conn, session_id, model)

        conn.register_session(session_id, permission_handler=permission_handler)
        self._session_map[session_id] = conn
        if dedicated:
            self._dedicated[session_id] = conn
        self._session_meta[session_id] = {
            "cwd": cwd,
            "mcp_servers": list(mcp_servers or []),
            "model": model,
            "permission_handler": permission_handler,
            "dedicated": dedicated,
            "engine": engine,
            "cmd": cmd,
            "env": dict(env_override) if env_override else None,
            "strip_linear_key": strip_linear_key,
        }
        return session_id

    async def resume_session(
        self,
        session_id: str,
        cwd: str,
        *,
        mcp_servers: Optional[List[Dict[str, Any]]] = None,
        model: Optional[str] = None,
        permission_handler: Optional[PermissionHandler] = None,
        dedicated: bool = False,
        engine: str = "acp",
        cmd_override: Optional[List[str]] = None,
        env_override: Optional[Dict[str, str]] = None,
        strip_linear_key: bool = False,
    ) -> str:
        existing_conn = self._session_map.get(session_id)
        if existing_conn and existing_conn.is_alive:
            if permission_handler is not None:
                existing_conn.set_permission_handler(session_id, permission_handler)
            if model:
                await self._apply_session_model(existing_conn, session_id, model)
                if session_id in self._session_meta:
                    self._session_meta[session_id]["model"] = model
            return session_id

        cmd = self._prepare_acp_cmd(list(cmd_override or resolve_acp_command(engine)), dedicated=dedicated)
        conn = await self._acquire_pool_connection(
            cmd=cmd,
            cwd=cwd,
            env=env_override,
            dedicated=dedicated,
            strip_linear_key=strip_linear_key,
            engine=engine,
        )
        params: Dict[str, Any] = {
            "sessionId": session_id,
            "cwd": cwd,
            "mcpServers": list(mcp_servers or []),
        }
        if model:
            params["model"] = model

        try:
            try:
                res = await conn.request("session/resume", params, timeout=30.0)
            except AcpRpcError as exc:
                if exc.code == -32601:
                    res = await conn.request("session/load", params, timeout=30.0)
                else:
                    raise
        except Exception:
            if dedicated:
                await conn.close()
            raise

        sid = str((res or {}).get("sessionId") or session_id)
        if model:
            await self._apply_session_model(conn, sid, model)
        conn.register_session(sid, permission_handler=permission_handler)
        self._session_map[sid] = conn
        if dedicated:
            self._dedicated[sid] = conn
        self._session_meta[sid] = {
            "cwd": cwd,
            "mcp_servers": list(mcp_servers or []),
            "model": model,
            "permission_handler": permission_handler,
            "dedicated": dedicated,
            "engine": engine,
            "cmd": cmd,
            "env": dict(env_override) if env_override else None,
            "strip_linear_key": strip_linear_key,
        }
        return sid

    def set_permission_handler(self, session_id: str, permission_handler: Optional[PermissionHandler]) -> None:
        conn = self._session_map.get(session_id)
        if conn is not None:
            conn.set_permission_handler(session_id, permission_handler)
        if session_id in self._session_meta:
            self._session_meta[session_id]["permission_handler"] = permission_handler

    def get_session_pid(self, session_id: Optional[str]) -> Optional[int]:
        if not session_id:
            return None
        conn = self._session_map.get(session_id)
        if conn and conn.process:
            return getattr(conn.process, "pid", None)
        return None

    async def set_session_model(self, session_id: str, model: str) -> None:
        conn = self._session_map.get(session_id)
        if conn and conn.is_alive:
            await self._apply_session_model(conn, session_id, model)
        if session_id in self._session_meta:
            self._session_meta[session_id]["model"] = model

    async def prompt_stream(
        self,
        session_id: str,
        prompt_text: str,
        *,
        timeout: Optional[float] = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        conn = self._session_map.get(session_id)
        if conn is None or not conn.is_alive:
            meta = self._session_meta.get(session_id)
            if meta is None:
                raise AcpTransportError(f"ACP session '{session_id}' is not registered or connection is dead")
            await self.resume_session(
                session_id=session_id,
                cwd=meta["cwd"],
                mcp_servers=meta["mcp_servers"],
                model=meta["model"],
                permission_handler=meta["permission_handler"],
                dedicated=meta["dedicated"],
                engine=meta["engine"],
                cmd_override=meta["cmd"],
                env_override=meta["env"],
                strip_linear_key=meta["strip_linear_key"],
            )
            conn = self._session_map[session_id]

        import contextlib
        async with contextlib.aclosing(conn.prompt_stream(session_id, prompt_text, timeout=timeout)) as stream:
            async for item in stream:
                yield item

    async def prompt_once(
        self,
        session_id: str,
        prompt_text: str,
        *,
        timeout: Optional[float] = 60.0,
        on_update: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> Dict[str, Any]:
        text_chunks: List[str] = []
        thought_chunks: List[str] = []
        tool_events: List[Dict[str, Any]] = []
        segments: List[str] = []
        pre_tool_segments: List[str] = []
        current_segment: List[str] = []
        had_tool_calls: bool = False
        terminal: Dict[str, Any] = {}

        async for update in self.prompt_stream(session_id, prompt_text, timeout=timeout):
            if update.get("_terminal"):
                terminal = dict(update.get("result") or {})
                continue
            kind = str(update.get("sessionUpdate") or "")
            content = update.get("content")
            txt = content.get("text", "") if isinstance(content, dict) else ""
            if kind == "agent_message_chunk" and txt:
                chunk_str = str(txt)
                text_chunks.append(chunk_str)
                current_segment.append(chunk_str)
            elif kind == "agent_thought_chunk" and txt:
                thought_chunks.append(str(txt))
            elif kind in ("tool_call", "tool_call_update"):
                tool_events.append(update)
                if current_segment:
                    seg_str = "".join(current_segment)
                    segments.append(seg_str)
                    pre_tool_segments.append(seg_str)
                    current_segment = []
                had_tool_calls = True

            if on_update is not None:
                try:
                    cb_res = on_update(update)
                    if inspect.isawaitable(cb_res):
                        await cb_res
                except Exception as cb_exc:
                    logger.warning("ACP prompt_once on_update callback raised: %s", cb_exc)

        post_tool_text = "".join(current_segment)
        if current_segment:
            segments.append(post_tool_text)
        pre_tool_text = "".join(pre_tool_segments)

        return {
            "session_id": session_id,
            "text": "".join(text_chunks),
            "pre_tool_text": pre_tool_text,
            "post_tool_text": post_tool_text,
            "segments": segments,
            "had_tool_calls": had_tool_calls,
            "thoughts": "".join(thought_chunks),
            "tool_events": tool_events,
            "stop_reason": terminal.get("stopReason", "end_turn"),
            "usage": terminal.get("usage") or {},
            "raw_result": terminal,
        }

    async def cancel_session(self, session_id: str, grace_timeout: float = 2.0) -> None:
        conn = self._session_map.get(session_id)
        if conn is not None:
            await conn.cancel_session(session_id, grace_timeout=grace_timeout)

    async def close_session(self, session_id: str) -> None:
        self._session_meta.pop(session_id, None)
        dedicated_conn = self._dedicated.pop(session_id, None)
        conn = self._session_map.pop(session_id, None)
        target = dedicated_conn or conn
        if target is not None:
            target.sessions.discard(session_id)
            target.set_permission_handler(session_id, None)
            if target.dedicated:
                await target.close()

    async def close_all(self) -> None:
        if self._warm_task and not self._warm_task.done():
            self._warm_task.cancel()
            try:
                await self._warm_task
            except (asyncio.CancelledError, Exception):
                pass
        self._warm_task = None

        conns = list(self._pool) + list(self._dedicated.values())
        seen: set[int] = set()
        for c in conns:
            if id(c) not in seen:
                seen.add(id(c))
                try:
                    await c.close()
                except Exception as exc:
                    logger.debug("Error closing ACP connection: %s", exc)
        self._pool.clear()
        self._dedicated.clear()
        self._session_map.clear()
        self._session_meta.clear()


_SHARED_ACP_CLIENT: Optional[AcpClient] = None


def get_shared_acp_client() -> AcpClient:
    """Return process-wide singleton AcpClient shared across Hands, Mouth, Eyes, and Nose."""
    global _SHARED_ACP_CLIENT
    if _SHARED_ACP_CLIENT is None:
        _SHARED_ACP_CLIENT = AcpClient()
    return _SHARED_ACP_CLIENT


async def shutdown_shared_acp_client() -> None:
    """Shut down and reset the process-wide shared AcpClient."""
    global _SHARED_ACP_CLIENT
    if _SHARED_ACP_CLIENT is not None:
        await _SHARED_ACP_CLIENT.close_all()
        _SHARED_ACP_CLIENT = None


__all__ = [
    "LINEAGE",
    "QUOTA_ERROR_PATTERN",
    "_EXHAUSTED_MODELS",
    "DEFAULT_EXHAUSTED_TTL_SECONDS",
    "MAX_EXHAUSTED_TTL_SECONDS",
    "is_quota_error",
    "parse_quota_reset_seconds",
    "mark_model_exhausted",
    "is_model_exhausted",
    "clear_exhausted_models",
    "select_healthy_model",
    "AcpError",
    "AcpTransportError",
    "AcpRpcError",
    "AcpQuotaError",
    "PermissionHandler",
    "resolve_acp_command",
    "get_sensory_acp_gemini_dir",
    "ensure_sensory_acp_gemini_dir",
    "AcpProcessConnection",
    "AcpClient",
    "get_shared_acp_client",
    "shutdown_shared_acp_client",
]
