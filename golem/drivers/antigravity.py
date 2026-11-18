#!/usr/bin/env python3
"""
golem/agent/drivers/antigravity.py
Antigravity CLI execution driver wrapping agy stream-json mode.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import os
import re
import time
import json
import signal
import inspect
import select
import asyncio
import sys
import shutil
import logging
from collections import deque
from typing import Optional, List, Dict, Any, AsyncGenerator, Deque, Set

from golem.protocol import (
    AgentEvent,
    TextDeltaEvent,
    ThoughtDeltaEvent,
    StatusUpdateEvent,
    ToolStartEvent,
    ToolEndEvent,
    AwaitingInputEvent,
    FinishEvent,
)
from .base import BaseAgentDriver

logger = logging.getLogger("Golem.Agent.Drivers.Antigravity")


def _resolve_default_agy_bin() -> str:
    env_bin = os.environ.get("GOLEM_AGY_BIN")
    if env_bin and os.path.exists(env_bin):
        return env_bin
    repo_mock = os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
        "tests",
        "mock_agy_proc.py",
    )
    if (
        os.environ.get("GOLEM_TEST_MODE") == "1"
        or os.environ.get("FIRSTMATE_TEST_MODE") == "1"
    ) and os.path.exists(repo_mock):
        return repo_mock
    which_bin = shutil.which("agy")
    if which_bin:
        return which_bin
    hermes_bin = "/Users/hermes/.local/bin/agy"
    if os.path.exists(hermes_bin) and sys.platform == "darwin":
        return hermes_bin
    if os.path.exists(repo_mock):
        return repo_mock
    return hermes_bin


DEFAULT_AGY_BIN = _resolve_default_agy_bin()

# Matches AGY / upstream quota-exhaustion failures (subscription quota, 429, RESOURCE_EXHAUSTED, etc.).
QUOTA_ERROR_PATTERN = re.compile(
    r"quota|resource[_ ]exhausted|rate[ -]?limit|too many requests|\b429\b|"
    r"resets? in|capacity (?:is )?exhausted|out of (?:credits|usage)",
    re.IGNORECASE,
)


def is_quota_error(text: Optional[str]) -> bool:
    """Return True if the error text looks like a model quota / rate-limit exhaustion."""
    return bool(text) and bool(QUOTA_ERROR_PATTERN.search(str(text)))


# Process-wide registry of models known to be quota-exhausted: model -> epoch seconds when usable again.
# New drivers (e.g. a replacement session after a FAILED turn) consult it so they start on a healthy
# model instead of re-spawning on the exhausted default and paying for a fallback on every turn.
_EXHAUSTED_MODELS: Dict[str, float] = {}
DEFAULT_EXHAUSTED_TTL_SECONDS: float = 900.0
MAX_EXHAUSTED_TTL_SECONDS: float = 48 * 3600.0

_RESET_IN_PATTERN = re.compile(
    r"resets?\s+in\s*~?\s*(?:(\d+)\s*d)?\s*(?:(\d+)\s*h)?\s*(?:(\d+)\s*m)?\s*(?:(\d+)\s*s)?",
    re.IGNORECASE,
)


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
    """Record that `model` is out of quota until the reset time parsed from `reason` (or a short default)."""
    if not model:
        return
    ttl = parse_quota_reset_seconds(reason) or DEFAULT_EXHAUSTED_TTL_SECONDS
    ttl = min(ttl, MAX_EXHAUSTED_TTL_SECONDS)
    _EXHAUSTED_MODELS[model] = time.time() + ttl


def is_model_exhausted(model: Optional[str]) -> bool:
    """True if `model` is currently marked quota-exhausted. Expired entries are dropped."""
    if not model:
        return False
    until = _EXHAUSTED_MODELS.get(model)
    if until is None:
        return False
    if time.time() >= until:
        _EXHAUSTED_MODELS.pop(model, None)
        return False
    return True


def clear_exhausted_models() -> None:
    """Forget all recorded exhaustion (used by tests and manual resets)."""
    _EXHAUSTED_MODELS.clear()


class AntigravityDriver(BaseAgentDriver):
    """
    Antigravity CLI execution driver (The Hands) wrapping agy stream-json mode.
    Maintains persistent stdin/stdout pipes across multiple conversational turns,
    parses raw line-delimited NDJSON events, and emits strongly typed AgentEvent objects.
    On quota exhaustion, automatically respawns on the next model in the configured
    fallback chain (GOLEM_ANTIGRAVITY_FALLBACK_MODELS) and retries the turn.
    """

    def __init__(
        self,
        cwd: str,
        model: Optional[str] = None,
        agy_bin: str = DEFAULT_AGY_BIN,
        extra_args: Optional[List[str]] = None,
        env: Optional[Dict[str, str]] = None,
        fallback_models: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> None:
        resolved_model = model
        if resolved_model is None:
            try:
                from golem.config import get_engine_model
                resolved_model = get_engine_model("antigravity") or None
            except ImportError:
                resolved_model = os.environ.get("ANTIGRAVITY_MODEL") or None

        if fallback_models is None:
            if os.environ.get("FIRSTMATE_TEST_MODE") != "1" and os.environ.get("GOLEM_TEST_MODE") != "1":
                try:
                    from golem.config import get_engine_fallback_models
                    fallback_models = get_engine_fallback_models("antigravity")
                except ImportError:
                    fallback_models = []
            else:
                fallback_models = []

        # Start on the first healthy model in the chain so an exhausted default is not respawned every session.
        chain = [m for m in [resolved_model, *fallback_models] if m]
        healthy = [m for m in chain if not is_model_exhausted(m)]
        if resolved_model and healthy and healthy[0] != resolved_model:
            logger.warning(
                f"AGY model '{resolved_model}' is quota-exhausted; starting on '{healthy[0]}' instead."
            )
            resolved_model = healthy[0]
            fallback_models = healthy[1:]

        super().__init__(
            cwd=cwd,
            model=resolved_model,
            extra_args=extra_args,
            env=env,
            **kwargs,
        )
        self.agy_bin: str = agy_bin
        self.fallback_models: List[str] = [m for m in fallback_models if m and m != resolved_model]
        self.fallback_history: List[Dict[str, str]] = []

        self.process: Optional[asyncio.subprocess.Process] = None
        self._lock: asyncio.Lock = asyncio.Lock()
        self._stderr_lines: Deque[str] = deque(maxlen=100)
        self._stderr_task: Optional[asyncio.Task] = None
        self._active_generator: Optional[AsyncGenerator[AgentEvent, None]] = None
        self.has_active_background_tasks: bool = False
        self.active_background_tasks: Set[str] = set()
        self._turn_in_flight: bool = False

    @property
    def engine_name(self) -> str:
        """Engine identifier."""
        return "antigravity"

    @property
    def is_alive(self) -> bool:
        """Check if subprocess is running and has not exited."""
        return self.process is not None and self.process.returncode is None

    def _build_cmd(self) -> List[str]:
        """Build command line arguments for agy subprocess."""
        cmd = [
            self.agy_bin,
            "--input-format", "stream-json",
            "--output-format", "stream-json",
            "--dangerously-skip-permissions",
        ]
        if self.model and "--model" not in self.extra_args:
            cmd.extend(["--model", self.model])
        cmd.extend(self.extra_args)
        return cmd

    async def _drain_stderr(self) -> None:
        """Asynchronously drain stderr to prevent pipe buffer deadlocks (>64KB)."""
        if not self.process or not self.process.stderr:
            return
        reader = self.process.stderr
        try:
            if isinstance(reader, asyncio.StreamReader):
                while True:
                    line = await reader.readline()
                    if not line:
                        break
                    text = line.decode("utf-8", errors="replace").strip()
                    if text:
                        self._stderr_lines.append(text)
            elif hasattr(reader, "readline") and inspect.iscoroutinefunction(reader.readline):
                while True:
                    line = await reader.readline()
                    if not line:
                        break
                    text = line.decode("utf-8", errors="replace").strip() if isinstance(line, bytes) else str(line).strip()
                    if text:
                        self._stderr_lines.append(text)
            elif hasattr(reader, "read") and (inspect.iscoroutinefunction(reader.read) or type(reader.read).__name__ == "AsyncMock"):
                while True:
                    chunk = await reader.read(4096)
                    if not chunk:
                        break
                    text = chunk.decode("utf-8", errors="replace").strip() if isinstance(chunk, bytes) else str(chunk).strip()
                    if text:
                        self._stderr_lines.append(text)
        except (asyncio.CancelledError, Exception):
            pass

    async def _drain_stdout(self) -> int:
        """
        Drain and discard any stale unread bytes from stdout before beginning a new turn,
        or upon early consumer break / generator cancellation.
        """
        if not self.process or not self.process.stdout:
            return 0

        # Preserve pre-fed static test fixture buffers when reader is at EOF
        if getattr(self.process.stdout, "_eof", False):
            return 0

        # Preserve synthetic mock processes (e.g. MagicMock test fixtures)
        if not isinstance(self.process, asyncio.subprocess.Process):
            return 0

        discarded_bytes = 0
        reader = self.process.stdout

        def _clear_buf() -> int:
            nonlocal discarded_bytes
            purged = 0
            buf = getattr(reader, "_buffer", None)
            if isinstance(buf, (bytearray, bytes, list, deque)) and len(buf) > 0:
                purged = len(buf)
                discarded_bytes += purged
                if hasattr(buf, "clear"):
                    buf.clear()
                else:
                    setattr(reader, "_buffer", type(buf)())
                if hasattr(reader, "_maybe_resume_transport"):
                    try:
                        reader._maybe_resume_transport()
                    except Exception:
                        pass
            return purged

        _clear_buf()

        transport = getattr(reader, "_transport", None)
        pipe = getattr(transport, "_pipe", None) if transport else None
        pipe_fd: Optional[int] = None
        if pipe and hasattr(pipe, "fileno"):
            try:
                fn = pipe.fileno()
                if isinstance(fn, int):
                    pipe_fd = fn
            except Exception:
                pipe_fd = None

        if pipe_fd is not None:
            try:
                r, _, _ = select.select([pipe_fd], [], [], 0)
                if r:
                    await asyncio.sleep(0.001)
                    _clear_buf()
            except Exception:
                pass

        rounds = 0
        while rounds < 10:
            rounds += 1
            has_buf = bool(_clear_buf())
            has_pipe = False
            if pipe_fd is not None:
                try:
                    r, _, _ = select.select([pipe_fd], [], [], 0)
                    has_pipe = bool(r)
                except Exception:
                    has_pipe = False

            if not has_buf and not has_pipe:
                break

            if has_pipe:
                try:
                    line = await asyncio.wait_for(reader.readline(), timeout=0.005)
                    if not line:
                        break
                    discarded_bytes += len(line)
                    _clear_buf()
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    break
                except Exception:
                    break

        if discarded_bytes > 0:
            logger.info(f"Drained {discarded_bytes} bytes of stale unread stdout buffer")
        return discarded_bytes

    async def start_session(self) -> None:
        """
        Spawn headless agy process and wait for initial 'init' event.
        If already running, does not spawn a new process.
        """
        if self.is_alive:
            return

        cmd = self._build_cmd()

        proc_env = dict(os.environ)
        proc_env.pop("LINEAR_API_KEY", None)
        if self.env:
            proc_env.update(self.env)

        logger.info(f"Spawning headless agent in {self.cwd}: {' '.join(cmd)}")

        spawn_cwd = self.cwd
        if spawn_cwd and not os.path.exists(spawn_cwd):
            spawn_cwd = os.getcwd()

        self.process = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=spawn_cwd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=proc_env,
            start_new_session=True,
        )

        self._stderr_lines.clear()
        self._stderr_task = asyncio.create_task(self._drain_stderr())

        init_timeout = float(os.getenv("AGY_INIT_TIMEOUT", "30.0"))
        try:
            line = await asyncio.wait_for(self.process.stdout.readline(), timeout=init_timeout)
        except asyncio.TimeoutError as e:
            await self.terminate_session()
            raise RuntimeError("Timed out waiting for init event from agy process") from e
        except Exception as e:
            await self.terminate_session()
            raise RuntimeError(f"Failed to read init event from agy: {e}") from e

        if not line:
            stderr_msg = "\n".join(self._stderr_lines) if self._stderr_lines else ""
            if not stderr_msg and self.process and self.process.stderr:
                try:
                    stderr_bytes = await self.process.stderr.read()
                    stderr_msg = stderr_bytes.decode("utf-8", errors="replace").strip()
                except Exception:
                    pass
            await self.terminate_session()
            raise RuntimeError(f"agy process exited prematurely on start: {stderr_msg}")

        try:
            data = json.loads(line.decode("utf-8", errors="replace").strip())
            if isinstance(data, dict) and data.get("event") == "init":
                self.conversation_id = data.get("conversation_id") or (data.get("init") or {}).get("conversation_id")
                init_info = data.get("init") or {}
                self.available_tools = init_info.get("tools") or []
                logger.info(f"Headless agent initialized: conversation_id={self.conversation_id}, tools={len(self.available_tools)}")
        except Exception as e:
            logger.warning(f"Could not parse agy init event: {e}")

    async def _drain_in_flight_turn(self, timeout: float = 0.3) -> int:
        """
        Drain and discard in-flight turn output until result/error or timeout.
        Ensures preemption cleanly purges lingering output before subsequent turns.
        """
        if not self.process or not self.is_alive:
            self._turn_in_flight = False
            return 0

        purged_bytes = 0
        if self._turn_in_flight and self.process.stdout and not getattr(self.process.stdout, "_eof", False):
            reader = self.process.stdout
            t_end = time.monotonic() + timeout
            got_terminal = False
            while time.monotonic() < t_end:
                remaining = max(0.01, t_end - time.monotonic())
                try:
                    line = await asyncio.wait_for(reader.readline(), timeout=min(remaining, 0.08))
                    if not line:
                        break
                    purged_bytes += len(line)
                    try:
                        raw = line.decode("utf-8", errors="replace").strip()
                        if raw:
                            data = json.loads(raw)
                            if isinstance(data, dict) and data.get("event") in ("result", "error"):
                                got_terminal = True
                                break
                    except Exception:
                        pass
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    break

        self._turn_in_flight = False
        purged_bytes += await self._drain_stdout()
        return purged_bytes

    def _set_resume_args(self, conversation_id: Optional[str]) -> None:
        """Replace any existing --conversation pair in extra_args with the given conversation id."""
        args = list(self.extra_args)
        cleaned: List[str] = []
        skip = False
        for a in args:
            if skip:
                skip = False
                continue
            if a == "--conversation":
                skip = True
                continue
            cleaned.append(a)
        if conversation_id:
            cleaned.extend(["--conversation", conversation_id])
        self.extra_args = cleaned

    async def _switch_to_fallback_model(self, reason: str) -> Optional[str]:
        """
        Tear down the current agy process and pin the next model in the fallback chain.
        Resumes the same conversation so context carries over. Returns the new model, or None
        if the fallback chain is exhausted.
        """
        old_model = self.model
        mark_model_exhausted(old_model, reason)
        # Skip fallback candidates already known to be exhausted.
        while self.fallback_models and is_model_exhausted(self.fallback_models[0]):
            self.fallback_models.pop(0)
        if not self.fallback_models:
            return None
        new_model = self.fallback_models.pop(0)
        conv_id = self.conversation_id
        try:
            await self.terminate_session()
        except Exception as e:
            logger.debug(f"terminate_session during fallback raised: {e}")
        self.model = new_model
        if "--model" in self.extra_args:
            idx = self.extra_args.index("--model")
            del self.extra_args[idx:idx + 2]
        self._set_resume_args(conv_id)
        self.fallback_history.append({"from": old_model or "", "to": new_model, "reason": reason[:300]})
        logger.warning(
            f"AGY quota exhausted on '{old_model}'; switching to fallback model '{new_model}' "
            f"(conversation={conv_id}): {reason[:200]}"
        )
        return new_model

    async def send_prompt(self, prompt: str) -> AsyncGenerator[AgentEvent, None]:
        """
        Submit user prompt to stdin and yield parsed AgentEvent objects
        until the 'result' event signals turn completion.

        If the turn fails with a quota / rate-limit error and fallback models are configured
        (GOLEM_ANTIGRAVITY_FALLBACK_MODELS), transparently respawns on the next model and retries.
        """
        if self._active_generator is not None:
            old_gen = self._active_generator
            self._active_generator = None
            try:
                await old_gen.aclose()
            except Exception:
                pass
            try:
                await self._drain_in_flight_turn()
            except Exception:
                pass

        while True:
            gen = self._stream_turn_impl(prompt)
            self._active_generator = gen
            quota_reason: Optional[str] = None
            try:
                async for event in gen:
                    if (
                        isinstance(event, FinishEvent)
                        and event.status == "ERROR"
                        and is_quota_error(event.error or event.response)
                    ):
                        # Remember exhaustion even with no fallback left, so the next session avoids this model.
                        mark_model_exhausted(self.model, str(event.error or event.response))
                        if self.fallback_models:
                            quota_reason = str(event.error or event.response)
                            break
                    yield event
            except RuntimeError as e:
                # e.g. agy exited prematurely on start with a quota message in stderr
                if self.fallback_models and is_quota_error(str(e)):
                    quota_reason = str(e)
                else:
                    raise
            finally:
                if self._active_generator is gen:
                    self._active_generator = None
                if quota_reason is not None:
                    try:
                        await gen.aclose()
                    except Exception:
                        pass

            if quota_reason is None:
                return

            new_model = await self._switch_to_fallback_model(quota_reason)
            if new_model is None:
                yield FinishEvent(
                    response="",
                    status="ERROR",
                    error=quota_reason,
                    conversation_id=self.conversation_id,
                )
                return
            yield StatusUpdateEvent(
                status="model_fallback",
                detail=f"Quota exhausted; switched to {new_model} and retrying.",
                conversation_id=self.conversation_id,
            )

    async def _stream_turn_impl(self, prompt: str) -> AsyncGenerator[AgentEvent, None]:
        """Internal turn execution loop under self._lock."""
        await self._lock.acquire()
        completed_cleanly = False
        try:
            if not self.is_alive:
                await self.start_session()

            await self._drain_in_flight_turn()

            payload = json.dumps({"event": "user", "message": {"content": prompt}}) + "\n"
            try:
                self.process.stdin.write(payload.encode("utf-8"))
                await self.process.stdin.drain()
                self._turn_in_flight = True
            except (BrokenPipeError, ConnectionResetError, AttributeError) as e:
                logger.error(f"Pipe error writing to agent stdin: {e}")
                await self.terminate_session()
                yield FinishEvent(
                    response="",
                    status="ERROR",
                    error=f"Broken pipe writing to agent stdin: {e}",
                    conversation_id=self.conversation_id,
                )
                return

            yield StatusUpdateEvent(
                status="working",
                detail="Processing prompt",
                conversation_id=self.conversation_id,
            )

            if not self.active_background_tasks:
                self.has_active_background_tasks = False
            has_background_task = bool(self.active_background_tasks) or self.has_active_background_tasks
            accumulated_text: List[str] = []
            text_since_last_tool: List[str] = []
            tools_executed_count: int = 0
            in_tool_call = False
            tool_completed_time: Optional[float] = None

            bg_idle_timeout = float(os.getenv("AGY_BG_TASK_IDLE_TIMEOUT", "1.0"))
            stream_idle_timeout = float(
                getattr(
                    self,
                    "stream_idle_timeout",
                    os.getenv("AGY_STREAM_IDLE_TIMEOUT", os.getenv("GOLEM_STREAM_IDLE_TIMEOUT", "300.0")),
                )
            )

            while True:
                timeout: Optional[float] = None
                if not in_tool_call and has_background_task and bool(text_since_last_tool):
                    timeout = bg_idle_timeout
                effective_timeout = timeout if timeout is not None else stream_idle_timeout

                try:
                    reader = self.process.stdout
                    has_buf = bool(getattr(reader, "_buffer", None)) if isinstance(reader, asyncio.StreamReader) else False
                    if has_buf:
                        line = await reader.readline()
                    elif isinstance(self.process, asyncio.subprocess.Process):
                        from golem.runner import _wait_for_leader_exit
                        read_task = asyncio.create_task(reader.readline())
                        wait_task = asyncio.create_task(_wait_for_leader_exit(self.process))
                        try:
                            done, _ = await asyncio.wait(
                                [read_task, wait_task],
                                timeout=effective_timeout,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            if not done:
                                read_task.cancel()
                                try:
                                    await read_task
                                except (asyncio.CancelledError, Exception):
                                    pass
                                raise asyncio.TimeoutError()
                            if read_task in done:
                                line = read_task.result()
                            else:
                                # Main process exited while child may still hold stdout FD open
                                try:
                                    line = await asyncio.wait_for(read_task, timeout=0.05)
                                except asyncio.TimeoutError:
                                    line = b""
                        finally:
                            for t in (read_task, wait_task):
                                if not t.done():
                                    t.cancel()
                                    try:
                                        await t
                                    except (asyncio.CancelledError, Exception):
                                        pass
                    elif effective_timeout is not None:
                        line = await asyncio.wait_for(reader.readline(), timeout=effective_timeout)
                    else:
                        line = await reader.readline()
                except asyncio.TimeoutError:
                    can_finish = False
                    if has_background_task and not in_tool_call and bool(text_since_last_tool):
                        can_finish = True

                    if can_finish:
                        logger.info(
                            f"Treating conversational turn as complete due to stream idle "
                            f"(has_bg={has_background_task}, tools={tools_executed_count}, "
                            f"post_tool_text_len={len(text_since_last_tool)}, total_text_len={len(accumulated_text)})"
                        )
                        completed_cleanly = True
                        yield FinishEvent(
                            response="".join(accumulated_text),
                            status="SUCCESS",
                            conversation_id=self.conversation_id,
                        )
                        break

                    if timeout is None:
                        logger.error(
                            f"AntigravityDriver stream idle timeout ({effective_timeout}s) exceeded with zero bytes; "
                            f"reaping process group and closing pipes."
                        )
                        await self.terminate_session()
                        self._turn_in_flight = False
                        completed_cleanly = True
                        yield FinishEvent(
                            response="".join(accumulated_text),
                            status="ERROR",
                            error=f"Stream idle timeout ({effective_timeout}s) exceeded with zero bytes emitted.",
                            conversation_id=self.conversation_id,
                        )
                        break
                    continue

                if not line:
                    leader_rc: Optional[int] = self.process.returncode if self.process else None
                    if self.process and leader_rc is None:
                        try:
                            from golem.runner import _wait_for_leader_exit
                            leader_rc = await asyncio.wait_for(_wait_for_leader_exit(self.process), timeout=0.5)
                        except Exception:
                            pass
                    exit_code = (
                        self.process.returncode
                        if (self.process and self.process.returncode is not None)
                        else leader_rc
                    )
                    stderr_msg = "\n".join(self._stderr_lines) if self._stderr_lines else ""
                    if not stderr_msg and self.process and self.process.stderr and exit_code != 0:
                        try:
                            stderr_bytes = await asyncio.wait_for(self.process.stderr.read(), timeout=0.2)
                            stderr_msg = stderr_bytes.decode("utf-8", errors="replace").strip()
                        except Exception:
                            pass
                    await self.terminate_session()
                    self._turn_in_flight = False
                    completed_cleanly = True
                    is_clean = (exit_code == 0)
                    yield FinishEvent(
                        response="".join(accumulated_text),
                        status="SUCCESS" if is_clean else "ERROR",
                        error="" if is_clean else f"Process terminated unexpectedly (exit code {exit_code}): {stderr_msg}",
                        conversation_id=self.conversation_id,
                    )
                    break

                raw_line = line.decode("utf-8", errors="replace").strip()
                if not raw_line:
                    continue

                if "task_backgrounded" in raw_line or "task_details" in raw_line:
                    has_background_task = True
                    self.has_active_background_tasks = True
                    in_tool_call = False

                m_fin = re.search(r'Task id "(?:[^"/]+/)?([^"/]+)" finished', raw_line)
                if m_fin:
                    fin_id = m_fin.group(1).strip()
                    to_remove = [tid for tid in self.active_background_tasks if tid == fin_id or fin_id.endswith(tid) or tid.endswith(fin_id)]
                    for tid in to_remove:
                        self.active_background_tasks.discard(tid)
                    if not self.active_background_tasks:
                        has_background_task = False
                        self.has_active_background_tasks = False

                try:
                    msg = json.loads(raw_line)
                except json.JSONDecodeError:
                    logger.warning(f"Malformed JSON in agent stream: {raw_line}")
                    continue

                if not isinstance(msg, dict):
                    logger.warning(f"Expected JSON object in agent stream, got {type(msg).__name__}: {raw_line}")
                    continue

                event_type = msg.get("event")

                if event_type == "step_update":
                    step = msg.get("step_update") or {}
                    step_type = step.get("step_type")
                    state = step.get("state")
                    step_idx = step.get("step_index")

                    if step_type == "agent_response":
                        in_tool_call = False
                        delta = step.get("text_delta") or ""
                        is_thought = bool(step.get("is_thought") or step.get("thought"))
                        thought_content = step.get("thought") or (delta if is_thought else "")
                        if is_thought and thought_content:
                            yield ThoughtDeltaEvent(
                                thought=str(thought_content),
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                        elif delta.strip().startswith("▸ Thought") or delta.strip().startswith("<thought>"):
                            yield ThoughtDeltaEvent(
                                thought=delta,
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                        elif delta:
                            accumulated_text.append(delta)
                            if tools_executed_count > 0:
                                text_since_last_tool.append(delta)
                            yield TextDeltaEvent(
                                text_delta=delta,
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                    elif step_type in ("thought", "reasoning", "thinking", "plan"):
                        th_text = (
                            step.get("thought")
                            or step.get("reasoning")
                            or step.get("thinking")
                            or step.get("text_delta")
                            or step.get("content")
                            or step.get("detail")
                            or ""
                        )
                        if th_text:
                            yield ThoughtDeltaEvent(
                                thought=str(th_text),
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                    elif step_type in ("tool", "tool_call"):
                        tool_name = step.get("tool_name", "")
                        tool_info = step.get("tool_info") or {}
                        tool_call_id = step.get("tool_call_id") or tool_info.get("tool_call_id")
                        params = tool_info.get("parameters") or step.get("parameters") or {}
                        state_str = str(state).upper() if state else ""

                        output = tool_info.get("output")
                        output_str = str(output) if output is not None else ""

                        is_bg = False
                        m_bg = re.search(r"background task with task id:\s*([^\s\n\r]+)", output_str, re.IGNORECASE)
                        if m_bg:
                            task_id = m_bg.group(1).strip()
                            self.active_background_tasks.add(task_id)
                            has_background_task = True
                            self.has_active_background_tasks = True
                            is_bg = True
                        elif tool_info.get("task_id"):
                            task_id = str(tool_info.get("task_id")).strip()
                            self.active_background_tasks.add(task_id)
                            has_background_task = True
                            self.has_active_background_tasks = True
                            is_bg = True
                        elif bool(params.get("IsDaemon")):
                            self.active_background_tasks.add(f"daemon-{tool_name}")
                            has_background_task = True
                            self.has_active_background_tasks = True
                            is_bg = True
                        elif (state_str == "RUNNING" or tool_info.get("status") == "RUNNING") and tool_name == "schedule":
                            self.active_background_tasks.add(f"running-{tool_call_id or time.time()}")
                            has_background_task = True
                            self.has_active_background_tasks = True
                            is_bg = True

                        if is_bg:
                            in_tool_call = False

                        if state_str in ("ACTIVE", "START", "STARTED"):
                            in_tool_call = True
                            tools_executed_count += 1
                            text_since_last_tool.clear()
                            yield ToolStartEvent(
                                tool_name=tool_name,
                                tool_call_id=tool_call_id,
                                parameters=params,
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                        elif state_str == "RUNNING" and not is_bg:
                            in_tool_call = True
                            tools_executed_count += 1
                            text_since_last_tool.clear()
                            yield ToolStartEvent(
                                tool_name=tool_name,
                                tool_call_id=tool_call_id,
                                parameters=params,
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                        elif state_str in ("DONE", "COMPLETED", "FINISHED", "ERROR"):
                            in_tool_call = False
                            tool_completed_time = time.time()
                            is_error = bool(tool_info.get("error") or tool_info.get("is_error"))

                            # Discard any running- markers for this tool call unless output indicated background task
                            if tool_call_id:
                                to_remove = [tid for tid in list(self.active_background_tasks) if tid == f"running-{tool_call_id}" or tid.startswith(f"running-{tool_call_id}")]
                                for tid in to_remove:
                                    self.active_background_tasks.discard(tid)
                            elif not m_bg:
                                to_remove = [tid for tid in list(self.active_background_tasks) if tid.startswith("running-")]
                                for tid in to_remove:
                                    self.active_background_tasks.discard(tid)

                            if tool_name == "manage_task" and params.get("Action") == "kill":
                                killed_id = str(params.get("TaskId") or "").strip()
                                if killed_id:
                                    to_remove = [tid for tid in self.active_background_tasks if tid == killed_id or killed_id.endswith(tid) or tid.endswith(killed_id)]
                                    for tid in to_remove:
                                        self.active_background_tasks.discard(tid)

                            if not self.active_background_tasks:
                                has_background_task = False
                                self.has_active_background_tasks = False

                            yield ToolEndEvent(
                                tool_name=tool_name,
                                tool_call_id=tool_call_id,
                                output=tool_info.get("output"),
                                duration_seconds=step.get("duration_seconds"),
                                is_error=is_error,
                                conversation_id=self.conversation_id,
                                step_index=step_idx,
                            )
                            if tool_name in ("ask_question", "ask_permission"):
                                question = params.get("question") or params.get("prompt")
                                choices = params.get("choices")
                                yield AwaitingInputEvent(
                                    prompt=question,
                                    choices=choices,
                                    tool_name=tool_name,
                                    conversation_id=self.conversation_id,
                                    step_index=step_idx,
                                )
                    elif step_type == "status":
                        detail = str(step.get("detail") or "")
                        if "background" in detail.lower() and "task" in detail.lower():
                            has_background_task = True
                            self.has_active_background_tasks = True
                        yield StatusUpdateEvent(
                            status=step.get("status", "working"),
                            detail=step.get("detail"),
                            conversation_id=self.conversation_id,
                            step_index=step_idx,
                        )
                    elif step_type == "generic":
                        content = str(step.get("content") or "")
                        m_gen_bg = re.search(r"background task with task id:\s*([^\s\n\r]+)", content, re.IGNORECASE)
                        if m_gen_bg:
                            task_id = m_gen_bg.group(1).strip()
                            self.active_background_tasks.add(task_id)
                            has_background_task = True
                            self.has_active_background_tasks = True
                            in_tool_call = False

                elif event_type == "awaiting_input":
                    ai = msg.get("awaiting_input") or {}
                    yield AwaitingInputEvent(
                        prompt=ai.get("prompt"),
                        choices=ai.get("choices"),
                        tool_name=ai.get("tool_name"),
                        conversation_id=self.conversation_id,
                    )

                elif event_type in ("thought", "reasoning", "thinking"):
                    th = msg.get(event_type) or {}
                    th_text = (
                        th.get("thought")
                        or th.get("content")
                        or th.get("text")
                        or th.get("text_delta")
                        or (th if isinstance(th, str) else "")
                        or msg.get("text", "")
                    )
                    if th_text:
                        yield ThoughtDeltaEvent(
                            thought=str(th_text),
                            conversation_id=self.conversation_id,
                        )

                elif event_type == "result":
                    res = msg.get("result") or {}
                    resp = res.get("response", "") or "".join(accumulated_text)
                    self._turn_in_flight = False
                    completed_cleanly = True
                    yield FinishEvent(
                        response=resp,
                        status=res.get("status", "SUCCESS"),
                        duration_seconds=res.get("duration_seconds"),
                        usage=res.get("usage"),
                        error=res.get("error"),
                        conversation_id=self.conversation_id,
                    )
                    break

                elif event_type == "error":
                    err_info = msg.get("error") or {}
                    err_msg = err_info if isinstance(err_info, str) else err_info.get("message", str(msg))
                    self._turn_in_flight = False
                    completed_cleanly = True
                    yield FinishEvent(
                        response="",
                        status="ERROR",
                        error=err_msg,
                        conversation_id=self.conversation_id,
                    )
                    break

                elif event_type in ("task_backgrounded", "background_task"):
                    has_background_task = True
                    self.has_active_background_tasks = True
        finally:
            if not completed_cleanly and self.is_alive:
                try:
                    await self._drain_in_flight_turn()
                except Exception:
                    pass
            if not self.active_background_tasks:
                self.has_active_background_tasks = False
            if self._lock.locked():
                try:
                    self._lock.release()
                except RuntimeError:
                    pass

    @staticmethod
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

    @staticmethod
    def _force_close_process_pipes(proc: Any) -> None:
        """
        Forcibly close underlying asyncio subprocess pipe transports so CPython's
        BaseSubprocessTransport cannot deadlock in proc.wait() when a stdout/stderr
        read pipe transport was paused (pause_reading) due to an unread buffer.
        """
        if proc is None:
            return
        try:
            if getattr(proc, "stdin", None) is not None:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
            AntigravityDriver._resume_or_clear_reader(getattr(proc, "stdout", None))
            AntigravityDriver._resume_or_clear_reader(getattr(proc, "stderr", None))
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

    async def terminate_session(self) -> None:
        """Gracefully close stdin and terminate subprocess without hanging on paused pipes."""
        if self._stderr_task and not self._stderr_task.done():
            self._stderr_task.cancel()
            try:
                await self._stderr_task
            except (asyncio.CancelledError, Exception):
                pass
            self._stderr_task = None

        if self._active_generator is not None:
            old_gen = self._active_generator
            self._active_generator = None
            try:
                await old_gen.aclose()
            except Exception:
                pass

        if self.process:
            proc = self.process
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
                    # Unpause stdout/stderr readers first so a child blocked writing >64KB can flush
                    self._resume_or_clear_reader(getattr(proc, "stdout", None))
                    self._resume_or_clear_reader(getattr(proc, "stderr", None))
                    try:
                        if proc.stdin and not proc.stdin.is_closing():
                            proc.stdin.close()
                            try:
                                await asyncio.wait_for(proc.stdin.wait_closed(), timeout=1.0)
                            except Exception:
                                pass
                        await asyncio.wait_for(proc.wait(), timeout=2.0)
                    except (asyncio.TimeoutError, Exception):
                        try:
                            self._resume_or_clear_reader(getattr(proc, "stdout", None))
                            if pgid is not None and pgid > 0 and pgid != own_pgid:
                                try:
                                    os.killpg(pgid, signal.SIGTERM)
                                except (ProcessLookupError, PermissionError, OSError):
                                    pass
                            proc.terminate()
                            await asyncio.wait_for(proc.wait(), timeout=1.5)
                        except (asyncio.TimeoutError, Exception):
                            try:
                                if pgid is not None and pgid > 0 and pgid != own_pgid:
                                    try:
                                        os.killpg(pgid, signal.SIGKILL)
                                    except (ProcessLookupError, PermissionError, OSError):
                                        pass
                                proc.kill()
                            except Exception:
                                pass
                            self._force_close_process_pipes(proc)
                            try:
                                await asyncio.wait_for(proc.wait(), timeout=2.0)
                            except (asyncio.TimeoutError, Exception):
                                pass
            finally:
                if pgid is not None and pgid > 0 and pgid != own_pgid:
                    try:
                        os.killpg(pgid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError, OSError):
                        pass
                self._force_close_process_pipes(proc)
                self.process = None

        if self._lock.locked():
            try:
                self._lock.release()
            except RuntimeError:
                pass
        self._turn_in_flight = False
        self.has_active_background_tasks = False
        self.active_background_tasks.clear()
        self._lock = asyncio.Lock()
