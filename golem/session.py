#!/usr/bin/env python3
"""
golem/gateway/session.py
Thread-scoped session handle managing long-running HeadlessAgentAdapter instances and tracking conversational state.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import os
import sys
import re
import time
import asyncio
import logging
import inspect
from contextvars import ContextVar
from enum import Enum
from pathlib import Path
from typing import Optional, AsyncGenerator, Any, Dict, List, Union

from golem.protocol import (
    AgentEvent,
    FinishEvent,
    TextDeltaEvent,
    StatusUpdateEvent,
)
from golem.mouth import (
    generate_mouth_response,
    is_cancellation_message,
    is_status_inquiry,
    is_conversational_checkin,
    is_conversational_inquiry,
    is_out_of_band_message,
)

logger = logging.getLogger("Golem.Gateway.Session")

if not hasattr(sys, "_golem_current_session_var"):
    sys._golem_current_session_var = ContextVar("current_session", default=None)
CURRENT_SESSION: ContextVar[Optional["SessionHandle"]] = sys._golem_current_session_var


def get_current_session() -> Optional["SessionHandle"]:
    """Retrieve active session from ContextVar."""
    return CURRENT_SESSION.get()


class SessionState(str, Enum):
    INITIALIZING = "initializing"
    IDLE = "idle"
    WORKING = "working"
    AWAITING_INPUT = "awaiting_input"
    CLOSED = "closed"
    FAILED = "failed"


class EyesStatusResult(dict):
    """Structured dictionary representing The Eyes' observation of the runner pane."""

    def __init__(self, coro_func=None, initial_dict=None):
        super().__init__(initial_dict or {})
        self._coro_func = coro_func

    def __await__(self):
        if self._coro_func:
            return self._coro_func().__await__()
        async def _c():
            return self
        return _c().__await__()


class SessionHandle:
    """
    Thread-scoped session handle managing a dedicated, long-running
    HeadlessAgentAdapter instance and tracking conversational state.
    """

    def __init__(
        self,
        session_id: str,
        channel: str,
        thread_ts: str,
        adapter: Any = None,
        target_cwd: str = "",
        is_imessage: bool = False,
        timeout_seconds: float = 14400.0,  # 4 hours default
        harness: Optional[Any] = None,
        workspace_id: Optional[str] = None,
        liaison_pane: Optional[str] = None,
        runner_pane: Optional[str] = None,
        runner_executor: Optional[Any] = None,
        buffer_observer: Optional[Any] = None,
        router: Optional[Any] = None,
        bus: Optional[Any] = None,
        driver: Optional[Any] = None,
        runner_pane_id: Optional[str] = None,
        webui_server: Optional[Any] = None,
        principal_id: str = "default",
        principal_name: str = "",
    ) -> None:
        self.session_id: str = session_id
        self.channel: str = channel
        self.thread_ts: str = thread_ts
        self.adapter: Any = driver if driver is not None else adapter
        self.target_cwd: str = target_cwd
        self.is_imessage: bool = is_imessage
        self.principal_id: str = (principal_id or "default").strip() or "default"
        self.principal_name: str = (principal_name or "").strip()
        self.timeout_seconds: float = timeout_seconds
        self.harness: Optional[Any] = harness
        self.workspace_id: Optional[str] = workspace_id
        self.liaison_pane: Optional[str] = liaison_pane
        self.runner_pane: Optional[str] = runner_pane
        # Concrete Herdr pane id (e.g. "w1:p2"); falls back to the label when unresolved.
        self.runner_pane_id: Optional[str] = runner_pane_id or runner_pane
        self.router: Optional[Any] = router
        self.bus: Optional[Any] = bus
        self.webui_server: Optional[Any] = webui_server

        # Active execution & buffer observer
        self.runner_executor: Optional[Any] = runner_executor
        if buffer_observer is not None:
            self.buffer_observer = buffer_observer
        else:
            herdr_cl = getattr(self.harness, "herdr_client", None)
            from golem.buffer import RunnerBufferObserver
            self.buffer_observer = RunnerBufferObserver(herdr_client=herdr_cl)

        self.active_execution: Optional[Any] = None

        self.state: SessionState = SessionState.INITIALIZING
        self.created_at: float = time.time()
        self.last_active_ts: float = time.time()
        self.lock: asyncio.Lock = asyncio.Lock()
        self._hand_stream_lock: asyncio.Lock = asyncio.Lock()
        self._active_backstage_hand: Optional[Dict[str, Any]] = None
        self.mouth_acp_session_id: Optional[str] = None
        self._mouth_acp_turn_lock: asyncio.Lock = asyncio.Lock()
        self._mouth_acp_active: bool = False
        self.pending_steering_notes: List[str] = []
        self._harness_torn_down: bool = False
        self._cancelled_mid_turn: bool = False
        self._last_cancel_reason: str = ""
        self._salvaged_buffer: str = ""

        # Conversational metadata
        self.current_turn: int = 0
        self.approval_msg_ts: Optional[str] = None
        self.last_prompt: str = ""
        self.last_response: str = ""
        self._active_generator: Optional[AsyncGenerator[Any, None]] = None
        self._owner_task: Optional[asyncio.Task[Any]] = None

        # Artifact context tracking (Stage 4)
        self.last_artifact: Optional[Dict[str, Any]] = None
        self.artifacts: List[Dict[str, Any]] = []

        # 4-Tier Institutional Memory Proposal (Stage 2 & 3)
        self.pending_memory_proposal: Optional[Any] = None

        # Email context tracking (Proactive email briefings)
        self.email_context: Optional[Dict[str, Any]] = None

    @property
    def driver(self) -> Any:
        """Alias for adapter representing the underlying BaseAgentDriver instance."""
        return self.adapter

    @driver.setter
    def driver(self, value: Any) -> None:
        self.adapter = value

    @property
    def is_executing(self) -> bool:
        """True if an execution is active and running in Pane 2 or active backstage hand."""
        return (
            (
                self.active_execution is not None
                and getattr(self.active_execution, "status", None) == "running"
            )
            or getattr(self, "_active_backstage_hand", None) is not None
        )

    @property
    def is_busy(self) -> bool:
        """True if session lock is held or Pane 2 is executing."""
        return self.lock.locked() or self.is_executing

    @property
    def last_activity_at(self) -> float:
        """Alias for last_active_ts."""
        return self.last_active_ts

    @last_activity_at.setter
    def last_activity_at(self, value: float) -> None:
        self.last_active_ts = value

    def touch(self) -> None:
        """Update last_active_ts to current time."""
        self.last_active_ts = time.time()

    @property
    def last_artifact_path(self) -> Optional[str]:
        """Return the absolute path of the last tracked artifact, if any."""
        if self.last_artifact:
            return self.last_artifact.get("absolute_path") or self.last_artifact.get("path")
        return None

    def record_artifact(
        self,
        artifact: Union[Dict[str, Any], Any, str, Path],
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Record and bind an artifact to this session as the active last_artifact.
        Accepts an ArtifactMetadata instance, dictionary, file path string, or Path.
        Returns the normalized artifact dictionary.
        """
        art_dict: Dict[str, Any] = {}
        if hasattr(artifact, "to_dict"):
            art_dict = artifact.to_dict()
        elif isinstance(artifact, dict):
            art_dict = dict(artifact)
        elif isinstance(artifact, (str, Path)):
            clean_p = str(artifact).strip().strip("\"'`<>")
            abs_p = os.path.abspath(os.path.expanduser(clean_p))
            fn = os.path.basename(abs_p)
            art_dict = {
                "filename": fn,
                "path": abs_p,
                "absolute_path": abs_p,
                "created_at": time.time(),
                "session_id": self.session_id,
                "channel": self.channel,
                "thread_ts": self.thread_ts,
            }
        else:
            art_dict = {"raw": str(artifact), "created_at": time.time()}

        for k, v in kwargs.items():
            art_dict[k] = v

        if "session_id" not in art_dict or not art_dict["session_id"]:
            art_dict["session_id"] = self.session_id
        if "channel" not in art_dict and self.channel:
            art_dict["channel"] = self.channel
        if "thread_ts" not in art_dict and self.thread_ts:
            art_dict["thread_ts"] = self.thread_ts

        self.last_artifact = art_dict
        self.artifacts.append(art_dict)
        logger.info(
            f"Bound last_artifact '{art_dict.get('filename')}' ({art_dict.get('absolute_path')}) to session '{self.session_id}'"
        )
        if getattr(self, "router", None) and hasattr(self.router, "record_session"):
            conv_id = getattr(self.adapter, "conversation_id", None) or self.session_id
            try:
                self.router.record_session(
                    session_key=self.session_id,
                    conversation_id=conv_id,
                    target_cwd=self.target_cwd,
                    channel=self.channel,
                    thread_ts=self.thread_ts,
                    last_artifact=self.last_artifact,
                )
            except Exception as e:
                logger.debug(f"Error persisting session registry on record_artifact: {e}")
        return art_dict

    bind_artifact = record_artifact

    def get_last_artifact(self) -> Optional[Dict[str, Any]]:
        """
        Return the active last_artifact. If not present in memory,
        attempts to retrieve the most recent artifact from OutboxManager.
        """
        if self.last_artifact is not None:
            return self.last_artifact
        try:
            from golem.outbox import get_default_outbox_manager
            mgr = get_default_outbox_manager()
            arts = mgr.list_artifacts(session_id=self.session_id)
            if arts:
                latest = arts[0]
                self.last_artifact = latest.to_dict()
                self.artifacts.append(self.last_artifact)
                return self.last_artifact
        except Exception as e:
            logger.debug(f"Error querying outbox for session '{self.session_id}' artifacts: {e}")
        return None

    def is_expired(self) -> bool:
        """Return True if session has been inactive longer than timeout_seconds."""
        return (time.time() - self.last_active_ts) > self.timeout_seconds

    async def get_runner_status(self) -> Dict[str, Any]:
        """
        Reads runner buffer non-intrusively via RunnerBufferObserver.
        Extracts any interactive blockers (OAuth callback URLs, confirmation prompts).
        Returns status dict:
          {
             "status": "running" | "completed" | "idle",
             "blockers": [...],
             "blocker": blocker,
             "buffer_tail": ...,
             "output_tail": ...,
             "pid": ...,
             "command": ...
          }
        """
        pane = self.runner_pane_id or self.runner_pane or "runner"
        buffer_text = ""
        try:
            if hasattr(self.buffer_observer, "read_buffer"):
                buffer_text = await self.buffer_observer.read_buffer(pane, lines=30)
        except Exception as e:
            logger.warning(f"Error reading runner buffer for session '{self.session_id}': {e}")
            buffer_text = f"Error reading runner buffer: {e}"

        # Extract blockers
        blocker = None
        blockers = []
        try:
            if hasattr(self.buffer_observer, "extract_all_blockers"):
                blockers = self.buffer_observer.extract_all_blockers(buffer_text)
                blocker = blockers[0] if blockers else None
            elif hasattr(self.buffer_observer, "extract_interactive_blockers"):
                blocker = self.buffer_observer.extract_interactive_blockers(buffer_text)
                if blocker:
                    blockers = [blocker]
        except Exception as e:
            logger.warning(f"Error extracting interactive blockers: {e}")

        # Compute buffer tail (clean stripped lines)
        from golem.normalizer import strip_ansi
        clean_buf = strip_ansi(buffer_text).strip()
        lines = [l for l in clean_buf.splitlines() if l.strip()]
        buffer_tail = "\n".join(lines[-10:]) if lines else ""

        # Determine status
        status = "idle"
        pid = None
        cmd = None
        if self.active_execution is not None:
            exec_status = getattr(self.active_execution, "status", None)
            pid = getattr(self.active_execution, "pid", None)
            cmd = getattr(self.active_execution, "command", None)
            if exec_status == "running":
                status = "running"
            elif exec_status == "completed":
                status = "completed"
            elif exec_status == "error":
                status = "error"
        elif self.lock.locked():
            status = "running"
        elif blocker:
            status = "running"

        # Check active backstage hand metadata or webui active hands
        backstage_hand = getattr(self, "_active_backstage_hand", None)
        webui_server = getattr(self, "webui_server", None)
        if webui_server is None and hasattr(self, "harness"):
            webui_server = getattr(self.harness, "webui_server", None)
        if webui_server is None and hasattr(self, "router"):
            webui_server = getattr(self.router, "webui_server", None)
        if webui_server is None:
            try:
                from golem.webui.server import get_active_webui_server
                webui_server = get_active_webui_server()
            except Exception:
                pass

        hand_info = None
        if isinstance(backstage_hand, dict):
            hand_info = backstage_hand
        elif webui_server is not None and getattr(webui_server, "_active_hands", None):
            candidate_panes = [getattr(self, "runner_pane_id", None), getattr(self, "runner_pane", None), pane]
            for cp in candidate_panes:
                if cp and cp in webui_server._active_hands:
                    hand_info = webui_server._active_hands[cp]
                    break
            if not hand_info and self.lock.locked() and hasattr(webui_server, "get_executing_hands"):
                exec_hands = webui_server.get_executing_hands()
                if exec_hands:
                    hand_info = list(exec_hands.values())[0]

        if hand_info:
            status = "running"
            if not cmd:
                cmd = hand_info.get("command")
            if not pid:
                pid = hand_info.get("pid")

            hand_pane = hand_info.get("pane_id") or pane
            # Check if Herdr PTY buffer_tail is empty or just an idle shell prompt
            is_idle_prompt = False
            if not buffer_tail or "no terminal output recorded" in buffer_tail.lower():
                is_idle_prompt = True
            else:
                tail_lines = [l for l in buffer_tail.splitlines() if l.strip()]
                if len(tail_lines) <= 2 and any(re.search(r"(\$|#|%|❯)\s*$", l) for l in tail_lines):
                    is_idle_prompt = True

            if is_idle_prompt and webui_server is not None and getattr(webui_server, "_active_hands", None):
                target_h = webui_server._active_hands.get(hand_pane)
                if not target_h and hasattr(webui_server, "_resolve_hand_key"):
                    k = webui_server._resolve_hand_key(hand_pane)
                    target_h = webui_server._active_hands.get(k)
                if not target_h and isinstance(backstage_hand, dict) and backstage_hand.get("pane_id"):
                    target_h = webui_server._active_hands.get(backstage_hand["pane_id"])

                if target_h and target_h.get("buffer_tail"):
                    raw_h_tail = target_h["buffer_tail"]
                    clean_h_tail = strip_ansi(raw_h_tail).strip()
                    h_lines = [l for l in clean_h_tail.splitlines() if l.strip()]
                    if h_lines:
                        buffer_tail = "\n".join(h_lines[-15:])

        if status == "idle" and self.active_execution is None and self.runner_pane:
            try:
                executor = self.runner_executor
                if executor is None:
                    from golem.runner import RunnerExecutor
                    herdr_cl = getattr(self.harness, "herdr_client", None)
                    executor = RunnerExecutor(herdr_client=herdr_cl, buffer_observer=self.buffer_observer)
                    self.runner_executor = executor
                if hasattr(executor, "_get_pane_foreground_pid"):
                    fg_pid = await executor._get_pane_foreground_pid(self.runner_pane, timeout=0.2)
                    if fg_pid is not None and fg_pid > 0:
                        status = "running"
                        pid = fg_pid
                        from golem.runner import ExecutionHandle
                        self.active_execution = ExecutionHandle(
                            status="running",
                            pane=self.runner_pane,
                            command=cmd or "",
                            pid=fg_pid,
                            message="Process running in runner pane.",
                        )
            except Exception as e:
                logger.debug(f"Error checking pane foreground PID in get_runner_status: {e}")

        return {
            "status": status,
            "blockers": blockers,
            "blocker": blocker,
            "buffer_tail": buffer_tail,
            "output_tail": buffer_tail,
            "pid": pid,
            "command": cmd,
            "raw_buffer": buffer_text,
        }

    def _compute_eyes_status_from_dict(self, status_info: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize status_info into standard Eyes status contract."""
        blocker_obj = status_info.get("blocker")
        if not blocker_obj and status_info.get("blockers"):
            b_list = status_info["blockers"]
            if isinstance(b_list, list) and b_list:
                blocker_obj = b_list[0]

        normalized_blocker: Optional[Dict[str, Any]] = None
        if blocker_obj and isinstance(blocker_obj, dict):
            b_type = blocker_obj.get("type") or blocker_obj.get("blocker_type")
            b_prompt = (
                blocker_obj.get("prompt")
                or blocker_obj.get("content")
                or blocker_obj.get("blocker_prompt")
            )
            b_url = blocker_obj.get("url") or blocker_obj.get("blocker_url")
            normalized_blocker = {
                "type": b_type,
                "prompt": b_prompt,
                "url": b_url,
            }

        active_command = (
            status_info.get("command")
            or getattr(getattr(self, "active_execution", None), "command", "")
            or ""
        )
        pid = (
            status_info.get("pid")
            or getattr(getattr(self, "active_execution", None), "pid", None)
        )
        buffer_tail = (
            status_info.get("buffer_tail")
            or status_info.get("output_tail")
            or ""
        )

        status_val = str(status_info.get("status", "")).lower()
        if normalized_blocker is not None and normalized_blocker.get("type") in ("oauth", "prompt", "confirmation", "secret"):
            state = "BLOCKER"
        elif status_val in ("completed", "error", "done", "success", "failed"):
            state = "COMPLETED"
        elif status_val == "running" or self.is_executing:
            state = "RUNNING"
        elif status_val == "idle":
            state = "IDLE"
        elif pid is not None and pid != "":
            state = "RUNNING"
        else:
            state = "IDLE"

        return {
            "state": state,
            "active_command": active_command,
            "command": active_command,
            "pid": pid,
            "blocker": normalized_blocker,
            "blockers": [normalized_blocker] if normalized_blocker else [],
            "buffer_tail": buffer_tail,
        }

    def get_eyes_status(self, status_info: Optional[Dict[str, Any]] = None) -> Any:
        """
        Return structured dictionary reflecting The Eyes' observation of the runner pane.
        Pure JSON-serializable dictionary with: state, active_command, pid, blocker, buffer_tail.
        Supports both synchronous invocation with status_info and asynchronous awaiting.
        """
        if status_info is not None:
            computed = self._compute_eyes_status_from_dict(status_info)
            return EyesStatusResult(initial_dict=computed)

        # Fallback initial dict in case called synchronously without status_info
        fallback_status = {
            "status": "running" if self.is_executing else "idle",
            "command": getattr(getattr(self, "active_execution", None), "command", ""),
            "pid": getattr(getattr(self, "active_execution", None), "pid", None),
            "buffer_tail": "",
            "blockers": [],
            "blocker": None,
        }
        fallback_computed = self._compute_eyes_status_from_dict(fallback_status)

        async def _fetch():
            si = await self.get_runner_status()
            return EyesStatusResult(initial_dict=self._compute_eyes_status_from_dict(si))

        return EyesStatusResult(coro_func=_fetch, initial_dict=fallback_computed)

    async def cancel_execution(self, reason: str = "cancelled") -> bool:
        """
        Sends interrupt / cancellation to Pane 2 out-of-band and resets active_execution.
        Preserves any partial output in _salvaged_buffer and flags _cancelled_mid_turn.
        Returns True on successful cancellation dispatch.
        """
        pane = self.runner_pane_id or self.runner_pane or "runner"
        logger.info(f"Cancelling execution in session '{self.session_id}' (pane={pane}, reason={reason})")
        self._cancelled_mid_turn = True
        self._last_cancel_reason = reason

        # Salvage any partial buffer before resetting active_execution
        if self.active_execution is not None:
            raw_out = getattr(self.active_execution, "stdout", None) or getattr(self.active_execution, "output_tail", None)
            if raw_out and isinstance(raw_out, str) and raw_out.strip():
                self._salvaged_buffer = raw_out.strip()
            task_id = getattr(self.active_execution, "task_id", None)
            if not self._salvaged_buffer and task_id:
                log_path = Path(f"/tmp/herdr_tasks/{task_id}.log")
                if log_path.is_file():
                    try:
                        self._salvaged_buffer = log_path.read_text(encoding="utf-8", errors="replace").strip()[-4000:]
                    except Exception:
                        pass
        if not self._salvaged_buffer:
            for candidate_id in (
                (self._active_backstage_hand or {}).get("task_id") if isinstance(self._active_backstage_hand, dict) else None,
                self.session_id,
            ):
                if candidate_id:
                    log_path = Path(f"/tmp/herdr_tasks/{candidate_id}.log")
                    if log_path.is_file():
                        try:
                            self._salvaged_buffer = log_path.read_text(encoding="utf-8", errors="replace").strip()[-4000:]
                            if self._salvaged_buffer:
                                break
                        except Exception:
                            pass

        # 1. Kill active PID (and process group if session leader) if known and local
        if self.active_execution is not None:
            pid = getattr(self.active_execution, "pid", None)
            if pid and isinstance(pid, int) and pid > 0:
                try:
                    import signal
                    own_pgid = os.getpgrp() if hasattr(os, "getpgrp") else None
                    try:
                        pgid = os.getpgid(pid)
                    except (ProcessLookupError, PermissionError, OSError):
                        pgid = None
                    if pgid and pgid > 0 and pgid != own_pgid:
                        os.killpg(pgid, signal.SIGTERM)
                    else:
                        os.kill(pid, signal.SIGINT)
                except (ProcessLookupError, PermissionError, Exception):
                    pass

        # 2. Send Ctrl+C to pane via Herdr CLI or client
        try:
            herdr_cl = getattr(self.harness, "herdr_client", None)
            if herdr_cl and hasattr(herdr_cl, "run_cli"):
                await herdr_cl.run_cli(["pane", "send-keys", pane, "C-c"], timeout=5.0)
            else:
                import shutil
                herdr_bin = shutil.which("herdr") or os.path.expanduser("~/.local/bin/herdr")
                proc = await asyncio.create_subprocess_exec(
                    herdr_bin, "pane", "send-keys", pane, "C-c",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                await asyncio.wait_for(proc.communicate(), timeout=3.0)
        except Exception as e:
            logger.debug(f"Sending C-c to runner pane {pane} encountered error: {e}")

        # 2b. Cancel active Mouth ACP prompt & Hand adapter turn if running over ACP
        if self.mouth_acp_session_id and getattr(self, "_mouth_acp_active", False):
            try:
                from golem.acp_client import get_shared_acp_client
                await asyncio.wait_for(
                    get_shared_acp_client().cancel_session(self.mouth_acp_session_id),
                    timeout=3.0,
                )
            except Exception as exc:
                logger.debug("Error cancelling Mouth ACP session '%s': %s", self.mouth_acp_session_id, exc)

        if self.adapter is not None and hasattr(self.adapter, "cancel_turn"):
            try:
                res = self.adapter.cancel_turn()
                if inspect.isawaitable(res):
                    await asyncio.wait_for(res, timeout=3.0)
            except Exception as exc:
                logger.debug("Error cancelling adapter turn for '%s': %s", self.session_id, exc)

        # 3. Cancel active backstage worker consumer task or owner task if active
        hand_meta = self._active_backstage_hand if isinstance(self._active_backstage_hand, dict) else {}
        hand_worker_task = hand_meta.get("worker_task")
        acp_bg_task = hand_meta.get("acp_bg_task")
        cur_task = asyncio.current_task()
        if hand_worker_task is not None and hasattr(hand_worker_task, "done") and not hand_worker_task.done():
            if hand_worker_task is not cur_task:
                hand_worker_task.cancel()
        if acp_bg_task is not None and acp_bg_task is not hand_worker_task and hasattr(acp_bg_task, "done") and not acp_bg_task.done():
            if acp_bg_task is not cur_task:
                acp_bg_task.cancel()
        if hand_worker_task is None and acp_bg_task is None and self._owner_task and not self._owner_task.done():
            if self._owner_task is not cur_task:
                self._owner_task.cancel()
        self._active_backstage_hand = None

        # 4. Reset active_execution and state
        self.active_execution = None
        if self.state == SessionState.WORKING:
            self.state = SessionState.IDLE
        return True

    async def _stream_out_of_band_impl(self, prompt: str) -> AsyncGenerator[AgentEvent, None]:
        """
        Dedicated non-blocking generator for out-of-band messages (status, check-in, cancellation).
        Does NOT acquire self.lock.
        """
        self.touch()
        if is_cancellation_message(prompt):
            await self.cancel_execution()
            msg = "🛑 *Execution Cancelled:* Stopped active command in runner pane."
            yield StatusUpdateEvent(status="cancelled")
            yield TextDeltaEvent(text_delta=msg)
            yield FinishEvent(status="SUCCESS", response=msg)
            return

        # Status inquiry, conversational check-in, or mid-stream inquiry handled by Mouth LLM
        status_info = await self.get_runner_status()
        eyes_status = self.get_eyes_status(status_info)
        nose_status = None
        try:
            from golem.nose import get_default_nose_sentinel
            sentinel = get_default_nose_sentinel()
            if sentinel is not None:
                nose_status = await sentinel.get_telemetry_digest(trigger_fresh_sniff=False)
        except Exception as e:
            logger.debug(f"Error resolving nose_status in _stream_out_of_band_impl: {e}")

        # Resolve active worker registry state from webui_server for sensory grounding
        webui = getattr(self, "webui_server", None)
        if webui is None and hasattr(self, "harness"):
            webui = getattr(self.harness, "webui_server", None)
        if webui is None and hasattr(self, "router"):
            webui = getattr(self.router, "webui_server", None)
        if webui is None:
            try:
                from golem.webui.server import get_active_webui_server
                webui = get_active_webui_server()
            except Exception:
                pass

        active_hands_dict = getattr(webui, "_active_hands", {}) if webui else {}
        if active_hands_dict:
            worker_lines = []
            for h_key, h_data in active_hands_dict.items():
                node = h_data.get("node", "localhost")
                st = h_data.get("status", "RUNNING")
                worker_lines.append(f"- {h_key}: {st} (Node: {node})")
            workers_str = "\n".join(worker_lines)
            registry_header = (
                f"[CURRENT WORKER REGISTRY STATE]\n"
                f"Active Workers: {len(active_hands_dict)}\n"
                f"Workers:\n{workers_str}"
            )
        else:
            registry_header = "[CURRENT WORKER REGISTRY STATE]\nActive Workers: 0 (None running)"

        msg = await generate_mouth_response(
            prompt,
            status_info,
            session=self,
            eyes_status=eyes_status,
            nose_status=nose_status,
            worker_registry_state=registry_header,
        )

        blocker = status_info.get("blocker")
        if not blocker and status_info.get("blockers"):
            b_list = status_info["blockers"]
            if b_list and isinstance(b_list, list):
                blocker = b_list[0]

        if blocker and blocker.get("type") in ("oauth", "prompt"):
            yield StatusUpdateEvent(status="blocked")
        elif status_info.get("status") == "running" or self.is_executing:
            yield StatusUpdateEvent(status="running")
        else:
            yield StatusUpdateEvent(status="idle")

        yield TextDeltaEvent(text_delta=msg)
        yield FinishEvent(status="SUCCESS", response=msg)

    async def send_user_message(
        self, prompt: str, allow_out_of_band: bool = True
    ) -> AsyncGenerator[AgentEvent, None]:
        """
        Execute a conversational turn by routing the prompt to the warm agent adapter.
        Guarantees serialized execution per thread via session lock, UNLESS prompt
        is an out-of-band check-in, status query, or cancellation while Pane 2 is executing
        (or lock is held), in which case it is processed immediately through a dedicated
        non-blocking path without waiting for self.lock.acquire().
        """
        if self.state == SessionState.CLOSED:
            raise RuntimeError(f"Session '{self.session_id}' is CLOSED; cannot send message.")

        cur_task = asyncio.current_task()
        # Clean up prior generator only if abandoned by the same task (or dead task), never if another task is executing
        if self._active_generator is not None:
            if self._owner_task is cur_task or (self._owner_task and self._owner_task.done()):
                old_gen = self._active_generator
                self._active_generator = None
                self._owner_task = None
                try:
                    await old_gen.aclose()
                except Exception:
                    pass

        token = CURRENT_SESSION.set(self)
        try:
            # Out-of-band bypass check: never block behind lock if executing or busy and message is out-of-band
            if allow_out_of_band and (self.is_executing or self.lock.locked()) and is_out_of_band_message(prompt, session=self):
                async for ev in self._stream_out_of_band_impl(prompt):
                    yield ev
                return

            gen_holder: List[Any] = [None]
            gen = self._stream_turn_impl(prompt, gen_holder)
            gen_holder[0] = gen
            async for event in gen:
                yield event
        finally:
            try:
                CURRENT_SESSION.reset(token)
            except (ValueError, LookupError):
                pass

    async def _stream_turn_impl(
        self, prompt: str, gen_holder: Optional[List[Any]] = None
    ) -> AsyncGenerator[AgentEvent, None]:
        """Internal turn execution loop under self.lock."""
        await self.lock.acquire()
        try:
            self._owner_task = asyncio.current_task()
            if gen_holder and len(gen_holder) > 0 and gen_holder[0] is not None:
                self._active_generator = gen_holder[0]

            if self.state == SessionState.CLOSED:
                raise RuntimeError(f"Session '{self.session_id}' is CLOSED; cannot send message.")

            self.touch()
            self._cancelled_mid_turn = False
            self._last_cancel_reason = ""
            self._salvaged_buffer = ""
            self.state = SessionState.WORKING
            self.last_prompt = prompt
            self.current_turn += 1

            try:
                adapter_fn = (
                    getattr(self.adapter, "send_turn", None)
                    or getattr(self.adapter, "stream_turn", None)
                    or getattr(self.adapter, "send_prompt", None)
                )
                if adapter_fn is None:
                    raise AttributeError(f"Adapter {self.adapter} does not provide 'send_prompt', 'send_turn', or 'stream_turn'")

                async for event in adapter_fn(prompt):
                    ev_type = getattr(event, "event_type", None) or (
                        event.get("event_type") if isinstance(event, dict) else None
                    )

                    if ev_type in ("text_delta", "tool_start", "tool_end", "status_update"):
                        self.touch()
                    elif ev_type == "awaiting_input":
                        if self.state != SessionState.CLOSED:
                            self.state = SessionState.AWAITING_INPUT
                    elif ev_type == "finish":
                        status = getattr(event, "status", None) or (
                            event.get("status") if isinstance(event, dict) else None
                        )
                        if status == "SUCCESS" or status is None:
                            if self.state != SessionState.CLOSED:
                                self.state = SessionState.IDLE
                            self.last_response = getattr(event, "response", "") or (
                                event.get("response", "") if isinstance(event, dict) else ""
                            )
                        else:
                            if self.state != SessionState.CLOSED:
                                self.state = SessionState.FAILED
                                ev_err = getattr(event, "error", None) or (
                                    event.get("error") if isinstance(event, dict) else None
                                )
                                logger.warning(
                                    f"Session '{self.session_id}' marked FAILED: turn finished with "
                                    f"status={status!r} error={str(ev_err)[:300]!r} prompt={str(prompt)[:80]!r}"
                                )

                    yield event

                # If turn ended without explicit finish event and not awaiting input, restore IDLE
                if self.state == SessionState.WORKING:
                    self.state = SessionState.IDLE

            except Exception as e:
                if self.state != SessionState.CLOSED:
                    self.state = SessionState.FAILED
                logger.error(f"Error executing turn in session '{self.session_id}': {e}")
                raise
        finally:
            conv_id = getattr(self.adapter, "conversation_id", None)
            if conv_id and getattr(self, "router", None) and hasattr(self.router, "record_session"):
                try:
                    self.router.record_session(
                        session_key=self.session_id,
                        conversation_id=conv_id,
                        target_cwd=self.target_cwd,
                        channel=self.channel,
                        thread_ts=self.thread_ts,
                        last_artifact=self.last_artifact,
                    )
                except Exception as e:
                    logger.debug(f"Error persisting session registry on turn complete: {e}")

            self._owner_task = None
            self._active_generator = None
            if self.lock.locked():
                self.lock.release()

    # Bidirectional alias
    send_turn = send_user_message

    async def close(self, reason: str = "closed") -> None:
        """
        Gracefully terminate underlying agent process and set state to CLOSED.
        """
        logger.info(f"Closing session '{self.session_id}' (reason: {reason})")
        self._last_cancel_reason = reason
        if self.state == SessionState.WORKING or self.is_executing:
            self._cancelled_mid_turn = True
        self.state = SessionState.CLOSED
        if self.active_execution is not None or (self._owner_task and not self._owner_task.done()):
            try:
                await self.cancel_execution(reason=reason)
            except TypeError:
                await self.cancel_execution()
            except Exception:
                pass
        self.active_execution = None
        if self._active_generator is not None:
            old_gen = self._active_generator
            self._active_generator = None
            self._owner_task = None
            try:
                await old_gen.aclose()
            except Exception:
                pass
        if self.runner_executor is not None:
            exec_inst = self.runner_executor
            self.runner_executor = None
            try:
                if hasattr(exec_inst, "close"):
                    exec_inst.close()
            except Exception:
                pass
        if self.adapter:
            try:
                if hasattr(self.adapter, "stop"):
                    res = self.adapter.stop()
                    if inspect.isawaitable(res):
                        await asyncio.wait_for(res, timeout=6.0)
                elif hasattr(self.adapter, "terminate_session"):
                    res = self.adapter.terminate_session()
                    if inspect.isawaitable(res):
                        await asyncio.wait_for(res, timeout=6.0)
            except Exception as e:
                logger.warning(f"Error stopping adapter during close for session '{self.session_id}': {e}")
        if self.harness and self.workspace_id:
            harness = self.harness
            ws_id = self.workspace_id
            self.harness = None
            self._harness_torn_down = True
            try:
                res = harness.teardown(ws_id)
                if inspect.isawaitable(res):
                    await asyncio.wait_for(res, timeout=5.0)
            except Exception as e:
                logger.warning(
                    f"Error tearing down harness workspace '{ws_id}' for session '{self.session_id}': {e}"
                )

        # Remove session queue from ShoulderTapEventBus to prevent memory leak
        try:
            bus = getattr(self, "bus", None)
            if bus is None and getattr(self, "router", None) is not None:
                bus = getattr(self.router, "bus", None)
            if bus is None:
                from golem.bus import peek_default_event_bus
                bus = peek_default_event_bus()
            if bus is not None and hasattr(bus, "remove_session_queue"):
                bus.remove_session_queue(self.session_id)
        except Exception as e:
            logger.warning(f"Error removing session queue for '{self.session_id}': {e}")
