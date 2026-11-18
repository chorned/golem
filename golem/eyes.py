#!/usr/bin/env python3
"""
golem/sensory/eyes.py
The Eyes: Active Task & Terminal Buffer Observer for First Mate 2.0.

Features:
- Periodic buffer watcher coroutine running every 15–30s during active task execution.
- SHA-256 buffer change hashing: returns immediately with 0 tokens and 0 API calls when buffer is unchanged.
- Zero-regex classifier: leverages EYES_MODEL from .env to semantically classify
  terminal state ("RUNNING", "BLOCKER", "COMPLETED", "ERROR") into typed JSON schema.
- Emits ShoulderTapAlert ("blocker", "completion") over ShoulderTapEventBus to wake The Mouth.
- Resilient offline fallback and mock-environment detection preserving test compatibility.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import os
import re
import json
import time
import hashlib
import inspect
import asyncio
import logging
from typing import Dict, Any, Optional

from golem.normalizer import strip_ansi, strip_box_drawing
from golem.bus import ShoulderTapAlert, ShoulderTapEventBus, get_default_event_bus
from golem.mouth import get_gemini_api_key
from golem.config import get_eyes_model as _config_get_eyes_model, get_llm_base_url
from golem.buffer import RunnerBufferObserver

logger = logging.getLogger("Golem.Sensory.Eyes")

STATE_RUNNING = "RUNNING"
EYES_MODEL_DEFAULT = _config_get_eyes_model()
GEMINI_API_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"


def _is_mock_object(obj: Any) -> bool:
    if obj is None:
        return False
    if getattr(obj, "is_mock", False) is True:
        return True
    cls = type(obj)
    cls_name = getattr(cls, "__name__", "")
    cls_module = getattr(cls, "__module__", "") or ""
    if "unittest.mock" in cls_module or cls_module == "mock":
        return True
    if "mock" in cls_name.lower():
        return True
    if hasattr(obj, "assert_called") or hasattr(obj, "_mock_return_value"):
        return True
    return False


def get_eyes_model() -> str:
    """Resolve EYES_MODEL dynamically from environment, zero hardcoding."""
    return _config_get_eyes_model()


# Exact Stage 5 deterministic prompt patterns
SUDO_SSH_PROMPT = re.compile(
    r"(\[sudo\]\s+password\s+for\s+[^:]+:|password\s+for\s+[^:]+:|Enter\s+passphrase\s+for\s+key\s+[^:]+:|Password:)",
    re.IGNORECASE,
)
CONFIRM_PROMPT = re.compile(
    r"(\[y/N\]|\(y/n\)|\(yes/no\)|\(Y/n\)|Are\s+you\s+sure\s+you\s+want\s+to\s+continue\?|Proceed\s+with\s+operation\?|Do\s+you\s+want\s+to\s+continue\?)",
    re.IGNORECASE,
)
OAUTH_URL_PROMPT = re.compile(
    r"https?://(?:127\.0\.0\.1|localhost|accounts\.google\.com|github\.com/login/oauth)[0-9a-zA-Z/?:&_=-]*",
    re.IGNORECASE,
)
ENTER_PROMPT = re.compile(
    r"(Press\s+\[?Enter\]?\s+to\s+continue|Press\s+any\s+key\s+to\s+continue)",
    re.IGNORECASE,
)


def unwrap_terminal_buffer(raw_buffer: str, col_width: int = 80) -> str:
    """
    Unwraps soft-wrapped lines in terminal PTY buffers across column widths.
    When a line reaches or exceeds the column width without terminal punctuation,
    or ends mid-URL/token, it joins with the next line so regex evaluators see intact prompts and URLs.
    """
    if not raw_buffer:
        return ""
    lines = raw_buffer.splitlines()
    if not lines:
        return ""
    unwrapped: list[str] = []
    i = 0
    while i < len(lines):
        line = lines[i]
        while i + 1 < len(lines):
            stripped = line.rstrip()
            next_line = lines[i + 1]
            next_stripped = next_line.lstrip()
            is_url_continuation = bool(re.search(r"https?://\S+$", stripped)) and not bool(re.search(r"\s", next_stripped))
            is_col_wrap = len(stripped) >= (col_width - 4) and not stripped.endswith((".", "!", ":", "?", "$", "#", "%", "❯"))
            if is_url_continuation or is_col_wrap:
                line = stripped + ("" if is_url_continuation else " ") + next_stripped
                i += 1
            else:
                break
        unwrapped.append(line)
        i += 1
    return "\n".join(unwrapped)


def _validate_classification(clean_buffer: str, parsed: Dict[str, Any], pane: str = "") -> Dict[str, Any]:
    """
    Guard against false-positive OAuth/interactive blocker classifications when an
    autonomous worker (e.g. agy) merely logs or inspects a generic website `/login` URL
    inside tool output or thoughts without halting for user input.
    """
    if not isinstance(parsed, dict) or parsed.get("state") != "BLOCKER":
        return parsed

    unwrapped = unwrap_terminal_buffer(clean_buffer)
    is_agent_stream = (
        str(pane).startswith("agy-")
        or any(m in unwrapped for m in ("▸ [THOUGHT]", "● [TOOL START]", "✔ [TOOL END]", "✖ [TOOL ERROR]", "🚀 ["))
    )
    has_explicit_await = "⚠️ [AWAITING INPUT]" in unwrapped or "[AWAITING_USER_INPUT]" in unwrapped

    b_type = str(parsed.get("blocker_type") or "").lower()
    b_url = str(parsed.get("blocker_url") or "").strip()

    if b_type == "oauth" and not has_explicit_await:
        is_interactive_oauth_url = bool(
            OAUTH_URL_PROMPT.search(b_url)
            or re.search(
                r"(?:127\.0\.0\.1|localhost|0\.0\.0\.0|/oauth|/authorize|/device|user_code=|code_challenge=|client_id=)",
                b_url,
                re.IGNORECASE,
            )
        )
        tail_lines = "\n".join([l.strip() for l in unwrapped.splitlines() if l.strip()][-4:])
        has_interactive_oauth_cue = bool(
            re.search(
                r"(?:open\s+.*browser|visit\s+.*url|waiting\s+for\s+(?:auth|callback|login)|enter\s+.*code|device\s+code)",
                tail_lines,
                re.IGNORECASE,
            )
        )
        if is_agent_stream and not is_interactive_oauth_url:
            logger.info(
                f"EyesTaskObserver: Suppressing non-interactive URL '{b_url}' in autonomous agent stream on {pane}."
            )
            return {
                "state": "RUNNING",
                "blocker_type": None,
                "blocker_url": None,
                "blocker_prompt": None,
                "summary": "Autonomous worker inspecting tool output.",
            }
        if not is_interactive_oauth_url and not has_interactive_oauth_cue:
            logger.info(
                f"EyesTaskObserver: Suppressing non-OAuth URL '{b_url}' without interactive cue on {pane}."
            )
            return {
                "state": "RUNNING",
                "blocker_type": None,
                "blocker_url": None,
                "blocker_prompt": None,
                "summary": "Command actively executing.",
            }
    elif is_agent_stream and not has_explicit_await:
        non_hb_lines = [
            l.strip()
            for l in unwrapped.splitlines()
            if l.strip() and "[HEARTBEAT" not in l
        ]
        last_real_line = non_hb_lines[-1] if non_hb_lines else ""
        if last_real_line.startswith(("▸ [THOUGHT]", "● [TOOL START]", "✔ [TOOL END]", "✖ [TOOL ERROR]", "🚀 [")):
            logger.info(
                f"EyesTaskObserver: Suppressing non-explicit blocker ({b_type}) while agent stream is active on {pane}."
            )
            return {
                "state": "RUNNING",
                "blocker_type": None,
                "blocker_url": None,
                "blocker_prompt": None,
                "summary": "Autonomous worker actively streaming.",
            }

    return parsed


class EyesTaskObserver:
    """
    Watches active runner terminal buffers and emits ShoulderTapAlerts
    to The Mouth liaison upon encountering interactive blockers or task completions.

    Zero-regex semantic classification ensures robust identification of OAuth URLs,
    custom CLI prompts, and error states without brittle regular expressions.
    Buffer hashing ensures 0 tokens are consumed when output is static.
    """

    def __init__(
        self,
        event_bus: Optional[ShoulderTapEventBus] = None,
        bus: Optional[ShoulderTapEventBus] = None,
        sensory_bus: Optional[ShoulderTapEventBus] = None,
        buffer_observer: Optional[Any] = None,
        model: Optional[str] = None,
        poll_interval: float = 15.0,
        interval: Optional[float] = None,
        buffer_lines: int = 50,
        session_id: Optional[str] = None,
        pane: str = "runner",
        channel: Optional[str] = None,
        thread_ts: Optional[str] = None,
        api_key: Optional[str] = None,
        timeout_seconds: float = 15.0,
        webui_server: Optional[Any] = None,
        task: str = "",
        **kwargs: Any,
    ) -> None:
        self.event_bus = sensory_bus or event_bus or bus or get_default_event_bus()
        self.sensory_bus = self.event_bus
        self.bus = self.event_bus
        if buffer_observer is None:
            try:
                from golem.buffer import RunnerBufferObserver
                self.buffer_observer = RunnerBufferObserver()
            except Exception:
                self.buffer_observer = None
        else:
            self.buffer_observer = buffer_observer
        self.model = model or get_eyes_model()
        self.poll_interval = interval if interval is not None else poll_interval
        self.interval = self.poll_interval
        self.buffer_lines = buffer_lines
        self.session_id = session_id
        self.pane = pane
        self.channel = channel
        self.thread_ts = thread_ts
        self.api_key = api_key
        self.timeout_seconds = timeout_seconds
        self.webui_server = webui_server
        self.task = task or kwargs.get("task_desc", "") or ""
        self._last_line_count: int = 0
        self._attached_announced: bool = False

        # Explicit buffer and task log bindings
        self.bound_buffer: Optional[Any] = None
        self.bound_task_log: Optional[str] = None
        self._last_clean_buffer: str = ""
        self._last_active_command: Optional[str] = None
        self._last_read_source: Optional[str] = None
        self._last_read_sources: Dict[str, Optional[str]] = {}

        # Buffer hashing & deduplication state
        self._last_buffer_hash: Optional[str] = None
        self._last_buffer_hashes: Dict[str, str] = {}
        self._last_hashes: Dict[str, str] = {}
        self._last_classifications: Dict[str, Dict[str, Any]] = {}
        self._last_blocker_signature: Optional[str] = None
        self._last_emitted_state: Optional[str] = None
        self._active_taps: set[tuple[str, str, str]] = set()
        self._last_tick_time: Optional[float] = None
        self._last_diff_time: Optional[float] = None
        self._last_activity_time: Optional[float] = None
        self._last_observation_timestamp: Optional[float] = None

        # Coroutine lifecycle state
        self._watch_task: Optional[asyncio.Task[Any]] = None
        self._stop_event: asyncio.Event = asyncio.Event()
        self._is_running: bool = False

    @property
    def is_running(self) -> bool:
        """True if background watcher loop is currently active."""
        return self._is_running and self._watch_task is not None and not self._watch_task.done()

    @property
    def is_monitoring(self) -> bool:
        """Alias for is_running."""
        return self.is_running

    def has_recent_activity(
        self,
        pane: Optional[str] = None,
        max_age_seconds: float = 120.0,
        now_ts: Optional[float] = None,
    ) -> bool:
        """Check if EyesObserver has observed recent terminal buffer activity or active polling."""
        curr = now_ts if now_ts is not None else time.time()
        if pane is not None and self.pane:
            clean_p = str(pane).split("@")[0].split("#")[0]
            clean_self = str(self.pane).split("@")[0].split("#")[0]
            if clean_p != clean_self and clean_p not in str(self.pane):
                return False

        for attr in ("_last_diff_time", "_last_activity_time", "_last_observation_timestamp", "_last_tick_time"):
            val = getattr(self, attr, None)
            if val is not None:
                try:
                    if curr - float(val) <= max_age_seconds:
                        return True
                except (ValueError, TypeError):
                    pass

        if self.is_running and getattr(self, "_last_emitted_state", "") in ("RUNNING", "ACTIVE"):
            return True

        return False

    def bind_runner_buffer(self, buffer_source: Any) -> None:
        """Bind a custom runner buffer source (callable, string, or object with read_buffer/get_buffer)."""
        self.bound_buffer = buffer_source

    def bind_task_log(self, log_path: str) -> None:
        """Bind a specific active task log file path in /tmp/herdr_tasks/ or filesystem."""
        self.bound_task_log = log_path

    def _publish_eye_event(self, alert_type: str, summary: str, data: Dict[str, Any]) -> None:
        """Publish a typed Eye observation event on the Shoulder Tap bus (never raises)."""
        try:
            payload = dict(data)
            payload.setdefault("session_id", self.session_id)
            self.event_bus.publish(
                ShoulderTapAlert(
                    alert_type=alert_type,
                    source="eyes",
                    session_id=None,
                    channel=self.channel,
                    thread_ts=self.thread_ts,
                    summary=summary,
                    data=payload,
                )
            )
        except Exception as e:
            logger.debug(f"EyesTaskObserver: failed to publish {alert_type}: {e}")

    def announce_attached(self) -> None:
        """Publish `eye_attached` once per observer lifetime."""
        if self._attached_announced:
            return
        self._attached_announced = True
        self._publish_eye_event(
            "eye_attached",
            f"Attached to {self.pane}",
            {"pane_id": self.pane, "task": self.task},
        )

    @staticmethod
    def _eye_blocker_kind(blocker_type: Optional[str]) -> str:
        """Map classifier blocker types onto the WebUI vocabulary: oauth_url | prompt."""
        return "oauth_url" if (blocker_type or "").lower() in ("oauth", "oauth_url") else "prompt"

    def normalize_buffer_text(self, raw_buffer: str) -> str:
        """
        Normalize raw buffer output:
        - Strip ANSI escape sequences.
        - Normalize line endings (\r\n -> \n, \r -> \n).
        - Strip trailing whitespace from each line.
        - Strip empty lines at edges.
        """
        if not raw_buffer:
            return ""
        clean = strip_ansi(raw_buffer)
        lines = [line.rstrip() for line in clean.replace("\r\n", "\n").replace("\r", "\n").splitlines()]
        while lines and not lines[0]:
            lines.pop(0)
        while lines and not lines[-1]:
            lines.pop()
        return "\n".join(lines)

    def compute_buffer_hash(self, clean_buffer: str) -> str:
        """Compute deterministic SHA-256 hash of cleaned buffer text."""
        clean = self._clean_buffer_for_hash(clean_buffer)
        return hashlib.sha256(clean.encode("utf-8")).hexdigest()

    def _is_mock_env(self) -> bool:
        """Detect mock or test environment where real Gemini API calls should be bypassed."""
        if os.environ.get("FIRSTMATE_TEST_MODE") == "1":
            return True
        key = self.api_key or get_gemini_api_key()
        if not key or key.startswith("your_") or key == "test_api_key":
            return True
        return False

    async def read_buffer(self, pane: Optional[str] = None, lines: Optional[int] = None) -> str:
        """
        Fetch latest buffer text from bound source, buffer_observer,
        /tmp/herdr_tasks/ active task log, or webui_server active hands buffer.
        """
        target_pane = pane or self.pane
        target_lines = lines or self.buffer_lines

        # 1. Check explicitly bound buffer source
        if self.bound_buffer is not None:
            try:
                res = None
                if callable(self.bound_buffer):
                    call_res = self.bound_buffer()
                    res = await call_res if inspect.isawaitable(call_res) else str(call_res)
                elif hasattr(self.bound_buffer, "read_buffer"):
                    call_res = self.bound_buffer.read_buffer(target_pane, lines=target_lines)
                    res = await call_res if inspect.isawaitable(call_res) else str(call_res)
                elif hasattr(self.bound_buffer, "get_buffer"):
                    call_res = self.bound_buffer.get_buffer()
                    res = await call_res if inspect.isawaitable(call_res) else str(call_res)
                elif isinstance(self.bound_buffer, str):
                    res = self.bound_buffer
                if res and str(res).strip():
                    self._last_read_source = "bound_buffer"
                    self._last_read_sources[target_pane] = "bound_buffer"
                    return str(res)
            except Exception as e:
                logger.debug(f"Error reading from bound_buffer: {e}")

        # 2. Check explicitly bound task log
        if self.bound_task_log and os.path.isfile(self.bound_task_log):
            try:
                out = RunnerBufferObserver.read_task_log(self.bound_task_log, lines=target_lines)
                if out and out.strip():
                    self._last_read_source = "bound_task_log"
                    self._last_read_sources[target_pane] = "bound_task_log"
                    return out
            except Exception as e:
                logger.debug(f"Error reading bound_task_log ({self.bound_task_log}): {e}")

        # 3. Read from buffer_observer (herdr client / runner observer)
        if self.buffer_observer is not None:
            if hasattr(self.buffer_observer, "read_buffer"):
                try:
                    res = self.buffer_observer.read_buffer(target_pane, lines=target_lines)
                    if inspect.isawaitable(res):
                        out = await res
                    else:
                        out = str(res)
                    if out and "No terminal output recorded" not in out and "Error reading" not in out:
                        self._last_read_source = "buffer_observer"
                        self._last_read_sources[target_pane] = "buffer_observer"
                        return out
                except Exception as e:
                    logger.warning(f"Error reading buffer from observer for pane '{target_pane}': {e}")

        # 4. Check active task logs in /tmp/herdr_tasks/ or /tmp/golem_tasks/
        try:
            active_log = RunnerBufferObserver.get_active_task_log(target_pane)
            if active_log:
                out = RunnerBufferObserver.read_task_log(active_log, lines=target_lines)
                if out and out.strip():
                    self._last_read_source = "task_log"
                    self._last_read_sources[target_pane] = "task_log"
                    return out
        except Exception as e:
            logger.debug(f"Error reading active task log in /tmp/herdr_tasks: {e}")

        # 5. Check WebUI server active hands buffer tail
        server = self.webui_server
        if server is None:
            try:
                from golem.webui.server import get_active_webui_server
                server = get_active_webui_server()
            except Exception:
                server = None

        if server is not None and getattr(server, "_active_hands", None):
            try:
                hand = None
                key = server._resolve_hand_key(target_pane) if hasattr(server, "_resolve_hand_key") else None
                if key and key in server._active_hands:
                    hand = server._active_hands[key]
                elif target_pane in server._active_hands:
                    hand = server._active_hands[target_pane]
                elif hasattr(server, "get_executing_hands"):
                    executing = server.get_executing_hands()
                    if executing:
                        hand = list(executing.values())[0]

                if hand and hand.get("buffer_tail"):
                    self._last_read_source = "webui_hands"
                    self._last_read_sources[target_pane] = "webui_hands"
                    tail = hand["buffer_tail"]
                    lines_list = tail.splitlines(keepends=True)
                    return "".join(lines_list[-target_lines:])
            except Exception as e:
                logger.debug(f"Error reading hand buffer from webui server: {e}")

        self._last_read_source = None
        self._last_read_sources[target_pane] = None
        return ""

    @staticmethod
    def _clean_buffer_for_hash(buffer: str) -> str:
        """
        Clean raw buffer for change hashing:
        - Strip ANSI sequences and box-drawing characters.
        - Strip synthetic runner heartbeat lines (e.g., ⏳ [HEARTBEAT +5s]...).
        - Strip synthetic spawn banners (e.g., 🚀 [hermes] Spawned agy...).
        - Collapse all whitespace to a single space and strip.
        """
        if not buffer:
            return ""
        cleaned = strip_ansi(buffer)
        cleaned = strip_box_drawing(cleaned)
        # Strip synthetic runner heartbeat lines (multiline and inline)
        cleaned = re.sub(r"(?m)^\s*⏳\s*\[HEARTBEAT\s*\+\d+s\].*$", "", cleaned)
        cleaned = re.sub(r"⏳\s*\[HEARTBEAT\s*\+\d+s\][^\n]*", "", cleaned)
        # Strip synthetic spawn banners
        cleaned = re.sub(r"(?m)^\s*🚀\s*\[[^\]]+\]\s*Spawned[^\n]*$", "", cleaned)
        # Collapse whitespace
        return re.sub(r"\s+", " ", cleaned).strip()

    async def classify_buffer(
        self,
        *args: Any,
        pane: Optional[str] = None,
        pane_id: Optional[str] = None,
        raw_buffer: Optional[str] = None,
        clean_buffer: Optional[str] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Classify buffer state into structured JSON.
        Uses zero-regex semantic classification via EYES_MODEL (Gemini Flash-Lite),
        falling back to deterministic inspection in test/offline environments.
        Uses buffer change hashing to ensure 0 tokens are consumed if unchanged.
        """
        target_pane: str = pane_id or pane or getattr(self, "pane", None) or "runner"
        buf: str = raw_buffer if raw_buffer is not None else (clean_buffer if clean_buffer is not None else "")

        if len(args) == 1:
            buf = str(args[0] if args[0] is not None else "")
        elif len(args) >= 2:
            a0, a1 = str(args[0] if args[0] is not None else ""), str(args[1] if args[1] is not None else "")
            if "\n" in a0 and "\n" not in a1:
                buf, target_pane = a0, a1
            elif "\n" in a1 and "\n" not in a0:
                target_pane, buf = a0, a1
            elif len(a0) > len(a1):
                buf, target_pane = a0, a1
            elif len(a1) > len(a0):
                target_pane, buf = a0, a1
            else:
                if a0 in (getattr(self, "pane", None), "runner") or (" " in a1 and " " not in a0):
                    target_pane, buf = a0, a1
                else:
                    buf, target_pane = a0, a1

        if not buf or not buf.strip():
            return {
                "state": "IDLE",
                "blocker_type": None,
                "blocker_url": None,
                "blocker_prompt": None,
                "summary": "Terminal buffer is empty or initializing.",
            }

        cleaned = self._clean_buffer_for_hash(buf)
        current_hash = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()

        if not hasattr(self, "_last_hashes"):
            self._last_hashes = {}
        if not hasattr(self, "_last_classifications"):
            self._last_classifications = {}
        if not hasattr(self, "_last_buffer_hashes"):
            self._last_buffer_hashes = {}

        prev_hash = self._last_hashes.get(target_pane)

        if not cleaned:
            classification = {
                "state": STATE_RUNNING,
                "blocker_type": None,
                "blocker_url": None,
                "blocker_prompt": None,
                "summary": "Task actively running (awaiting output).",
            }
            self._last_hashes[target_pane] = current_hash
            self._last_buffer_hashes[target_pane] = current_hash
            self._last_buffer_hash = current_hash
            self._last_classifications[target_pane] = classification
            return dict(classification)

        if current_hash == prev_hash and target_pane in self._last_classifications:
            logger.debug(f"EyesTaskObserver: Buffer unchanged (hash={current_hash[:8]}), skipping classification.")
            cached = dict(self._last_classifications[target_pane])
            cached.setdefault("skipped", True)
            return cached

        # Update last observed buffer hash
        self._last_hashes[target_pane] = current_hash
        self._last_buffer_hashes[target_pane] = current_hash
        self._last_buffer_hash = current_hash

        unwrapped = unwrap_terminal_buffer(buf)
        norm_buf = self.normalize_buffer_text(unwrapped)

        # Check offline / test mock environment fallback
        is_mocked = (
            _is_mock_object(getattr(self, "_call_gemini_classifier", None))
            or _is_mock_object(getattr(self, "_call_gemini_classification", None))
        )
        if not is_mocked and self._is_mock_env():
            classification = self._classify_buffer_offline_fallback(norm_buf)
        else:
            # Real Gemini EYES_MODEL classification
            try:
                classification = await self._call_gemini_classifier(norm_buf)
            except Exception as e:
                logger.warning(f"Error calling EYES_MODEL classification; falling back to offline analysis: {e}")
                classification = self._classify_buffer_offline_fallback(norm_buf)

        self._last_classifications[target_pane] = classification
        return dict(classification)

    async def _call_gemini_classifier(self, raw_buffer: str) -> Dict[str, Any]:
        """Call Gemini REST API for semantic buffer classification."""
        return await self._call_gemini_classification(raw_buffer)

    async def _call_gemini_classification(self, clean_buffer: str) -> Dict[str, Any]:
        """Call Gemini REST API for semantic buffer classification."""
        key = self.api_key or get_gemini_api_key()
        if not key:
            return self._classify_buffer_offline_fallback(clean_buffer)

        try:
            import aiohttp

            sys_prompt = (
                "You are The Eyes, the active task and terminal buffer observer in First Mate's sensory architecture.\n"
                "You observe Pane 2 (The Hands) during task execution and collaborate with The Mouth (Liaison) "
                "and The Nose (Fleet Health Sentinel) via the Shoulder Tap Event Bus.\n"
                "Analyze the terminal buffer tail and classify the execution state into strictly valid JSON.\n\n"
                "JSON Schema:\n"
                "{\n"
                '  "state": "RUNNING" | "BLOCKER" | "COMPLETED" | "ERROR",\n'
                '  "blocker_type": "oauth" | "prompt" | "secret" | null,\n'
                '  "blocker_url": "<URL string or null>",\n'
                '  "blocker_prompt": "<prompt text string or null>",\n'
                '  "summary": "<concise 1-sentence description>"\n'
                "}\n\n"
                "Classification Guidelines:\n"
                '- "BLOCKER": Execution is genuinely HALTED at the end of the buffer waiting for interactive user input, '
                'confirmation ([y/N], (y/n)), sudo password, passphrase, secret token, an explicit ⚠️ [AWAITING INPUT] marker, '
                'or an interactive CLI OAuth callback/device URL (e.g. http://127.0.0.1:.../auth, http://localhost:..., '
                'oauth2/authorize, or device login prompt).\n'
                '- ANTI-FALSE-POSITIVE RULE: When observing an autonomous worker stream containing `▸ [THOUGHT]`, '
                '`● [TOOL START]`, or `✔ [TOOL END]` blocks, DO NOT classify a generic website login URL '
                '(e.g. `https://.../login` or `https://.../my-account/login`), HTTP 401/403 status log, or source code '
                'snippet inside tool output as `"BLOCKER"` unless the worker explicitly emitted `⚠️ [AWAITING INPUT]` '
                'or halted on a localhost/device OAuth listener at the very end of the buffer.\n'
                '- "COMPLETED": The command finished running and returned to the shell prompt with success.\n'
                '- "ERROR": The command failed, crashed, threw an unhandled exception or non-zero exit code.\n'
                '- "RUNNING": The process is actively executing, reasoning, running tools, printing logs, compiling, or downloading.'
            )

            payload = {
                "systemInstruction": {"parts": [{"text": sys_prompt}]},
                "contents": [
                    {
                        "role": "user",
                        "parts": [{"text": f"Terminal Buffer Tail:\n```\n{clean_buffer}\n```"}]
                    }
                ],
                "generationConfig": {
                    "temperature": 0.1,
                    "responseMimeType": "application/json",
                }
            }

            base_url = get_llm_base_url("eyes")
            if base_url:
                from golem.ingress import call_openai_compatible_api
                data = await call_openai_compatible_api(
                    payload=payload,
                    model=self.model,
                    api_key=key,
                    base_url=base_url,
                    timeout_seconds=self.timeout_seconds,
                )
                if data and isinstance(data, dict) and "usageMetadata" in data:
                    usage = data.get("usageMetadata") or {}
                    model = self.model
                    prompt_tokens = int(usage.get("promptTokenCount", 0) or 0)
                    cached_tokens = int(usage.get("cachedContentTokenCount", 0) or 0)
                    candidates_tokens = int(usage.get("candidatesTokenCount", 0) or 0)
                    hit_rate = (cached_tokens / prompt_tokens * 100.0) if prompt_tokens > 0 else 0.0
                    logger.info(
                        "[TokenUsage][Eyes] model=%s prompt=%d cached=%d (%.1f%%) output=%d",
                        model, prompt_tokens, cached_tokens, hit_rate, candidates_tokens
                    )
            else:
                url = GEMINI_API_URL.format(model=self.model)
                if "?key=" in url or "&key=" in url:
                    raise ValueError("Security violation: Gemini API keys must not be passed via URL query parameters; use 'x-goog-api-key' header.")
                timeout = aiohttp.ClientTimeout(total=self.timeout_seconds)
                headers = {
                    "Content-Type": "application/json",
                    "x-goog-api-key": key,
                }
                user_project = (
                    os.environ.get("GOOGLE_CLOUD_PROJECT")
                    or os.environ.get("GCP_PROJECT")
                    or os.environ.get("VERTEX_PROJECT")
                )
                if user_project:
                    headers["x-goog-user-project"] = user_project.strip()
                async with aiohttp.ClientSession(timeout=timeout) as client_session:
                    async with client_session.post(url, json=payload, headers=headers) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            usage = data.get("usageMetadata") or {}
                            model = self.model
                            prompt_tokens = int(usage.get("promptTokenCount", 0) or 0)
                            cached_tokens = int(usage.get("cachedContentTokenCount", 0) or 0)
                            candidates_tokens = int(usage.get("candidatesTokenCount", 0) or 0)
                            hit_rate = (cached_tokens / prompt_tokens * 100.0) if prompt_tokens > 0 else 0.0
                            logger.info(
                                "[TokenUsage][Eyes] model=%s prompt=%d cached=%d (%.1f%%) output=%d",
                                model, prompt_tokens, cached_tokens, hit_rate, candidates_tokens
                            )
                        else:
                            logger.warning(f"EYES_MODEL ({self.model}) returned HTTP {resp.status}: {await resp.text()}")
                            data = None

            if data and isinstance(data, dict):
                candidates = data.get("candidates") if isinstance(data, dict) else None
                if candidates and isinstance(candidates, list):
                    cand = candidates[0] if isinstance(candidates[0], dict) else {}
                    content = cand.get("content") if isinstance(cand, dict) else None
                    parts = (content.get("parts") if isinstance(content, dict) else None) or []
                    if not isinstance(parts, list):
                        parts = []
                    text_chunks = [
                        str(p["text"]) for p in parts
                        if isinstance(p, dict) and "text" in p and p.get("text")
                    ]
                    raw_json = "".join(text_chunks).strip()
                    raw_json = re.sub(r"^```json\s*", "", raw_json)
                    raw_json = re.sub(r"\s*```$", "", raw_json)
                    if raw_json:
                        try:
                            parsed = json.loads(raw_json)
                            if isinstance(parsed, dict) and "state" in parsed:
                                return self._validate_classification(clean_buffer, parsed)
                        except Exception:
                            pass
        except Exception as e:
            logger.warning(f"EYES_MODEL classification failed; falling back to offline analysis: {e}")

        return self._classify_buffer_offline_fallback(clean_buffer)

    def _validate_classification(self, clean_buffer: str, parsed: Dict[str, Any]) -> Dict[str, Any]:
        """Delegate to module-level _validate_classification with this observer's pane."""
        return _validate_classification(clean_buffer, parsed, pane=str(getattr(self, "pane", "")))

    def _classify_buffer_offline_fallback(self, clean_buffer: str) -> Dict[str, Any]:
        """
        Deterministic offline / mock fallback analysis when Gemini API is unavailable.
        Uses buffer_observer if available, or structural heuristics with Stage 5 prompt regexes.
        """
        unwrapped = unwrap_terminal_buffer(clean_buffer)
        lines = [line.strip() for line in unwrapped.splitlines() if line.strip()]
        last_line = lines[-1] if lines else ""

        # 1. Use buffer_observer blocker extractor if present
        if self.buffer_observer is not None:
            if hasattr(self.buffer_observer, "extract_interactive_blockers"):
                blocker = self.buffer_observer.extract_interactive_blockers(unwrapped)
                if blocker and isinstance(blocker, dict):
                    b_type = blocker.get("type", "prompt")
                    b_url = blocker.get("url")
                    b_content = blocker.get("content")
                    return self._validate_classification(clean_buffer, {
                        "state": "BLOCKER",
                        "blocker_type": b_type,
                        "blocker_url": b_url,
                        "blocker_prompt": b_content,
                        "summary": f"Interactive blocker ({b_type}) waiting for input.",
                        "pattern_id": f"buffer_observer_{b_type}",
                    })

        # 2. Check for OAuth callback URL
        oauth_match = OAUTH_URL_PROMPT.search(unwrapped)
        if oauth_match:
            return self._validate_classification(clean_buffer, {
                "state": "BLOCKER",
                "blocker_type": "oauth",
                "blocker_url": oauth_match.group(0),
                "blocker_prompt": None,
                "summary": "OAuth authentication URL detected.",
                "pattern_id": "oauth_url",
            })

        # 3. Check for SUDO / SSH passphrase prompt
        sudo_match = SUDO_SSH_PROMPT.search(unwrapped)
        if sudo_match:
            matching_line = next((l for l in reversed(lines) if SUDO_SSH_PROMPT.search(l)), last_line)
            return {
                "state": "BLOCKER",
                "blocker_type": "secret",
                "blocker_url": None,
                "blocker_prompt": matching_line,
                "summary": "Interactive secret prompt waiting for password/passphrase.",
                "pattern_id": "sudo_ssh",
            }

        # 4. Check for confirmation prompt
        confirm_match = CONFIRM_PROMPT.search(unwrapped)
        if confirm_match:
            matching_line = next((l for l in reversed(lines) if CONFIRM_PROMPT.search(l)), last_line)
            return {
                "state": "BLOCKER",
                "blocker_type": "prompt",
                "blocker_url": None,
                "blocker_prompt": matching_line,
                "summary": "Interactive confirmation prompt waiting for input.",
                "pattern_id": "confirm",
            }

        # 5. Check for Enter / keypress prompt
        enter_match = ENTER_PROMPT.search(unwrapped)
        if enter_match:
            matching_line = next((l for l in reversed(lines) if ENTER_PROMPT.search(l)), last_line)
            return {
                "state": "BLOCKER",
                "blocker_type": "prompt",
                "blocker_url": None,
                "blocker_prompt": matching_line,
                "summary": "Interactive prompt waiting for Enter/key press.",
                "pattern_id": "enter",
            }

        # 6. Check for completed shell prompt or test OK at end of buffer
        if re.search(r"(\$|#|%|❯)\s*$", last_line) or "tests passed" in unwrapped.lower() or "\nOK" in unwrapped:
            return {
                "state": "COMPLETED",
                "blocker_type": None,
                "blocker_url": None,
                "blocker_prompt": None,
                "summary": "Command returned to shell prompt or test suite passed.",
                "pattern_id": "completed",
            }

        return {
            "state": "RUNNING",
            "blocker_type": None,
            "blocker_url": None,
            "blocker_prompt": None,
            "summary": "Command actively executing.",
            "pattern_id": "running",
        }

    async def evaluate_buffer_content(
        self,
        buffer_text: str,
        session_id: Optional[str] = None,
        channel: Optional[str] = None,
        thread_ts: Optional[str] = None,
        pane: Optional[str] = None,
    ) -> Optional[ShoulderTapAlert]:
        """
        Evaluate buffer text, detect blockers/completions, and emit alerts.
        """
        target_session = session_id or self.session_id
        target_channel = channel or self.channel
        target_thread = thread_ts or self.thread_ts
        target_pane = pane or self.pane
        if not buffer_text or "no terminal output recorded" in buffer_text.lower():
            return None

        clean_buffer = self.normalize_buffer_text(buffer_text)
        if not clean_buffer or "no terminal output recorded" in clean_buffer.lower():
            return None

        classification = await self.classify_buffer(buffer_text, pane=target_pane)
        if classification.get("skipped") or classification.get("state") in ("UNCHANGED", "IDLE"):
            if self._last_emitted_state == "COMPLETED":
                has_running_hands = False
                if self.webui_server is not None and hasattr(self.webui_server, "get_executing_hands"):
                    try:
                        has_running_hands = bool(self.webui_server.get_executing_hands())
                    except Exception:
                        has_running_hands = False
                if not has_running_hands:
                    self._last_emitted_state = "IDLE"
                    if self.webui_server is not None and hasattr(self.webui_server, "broadcast"):
                        try:
                            self.webui_server.broadcast("eye_telemetry", {
                                "state": "IDLE",
                                "command": "",
                                "active_command": "",
                                "pid": None,
                                "delta_lines": 0,
                                "buffer_diff": "",
                                "timestamp": time.time(),
                            })
                        except Exception:
                            pass
            return None

        state = classification.get("state", "RUNNING")
        summary = classification.get("summary", "")
        blocker_type = classification.get("blocker_type")
        blocker_url = classification.get("blocker_url")
        blocker_prompt = classification.get("blocker_prompt")
        pattern_id = str(classification.get("pattern_id") or blocker_type or "prompt")
        lines = [l for l in clean_buffer.splitlines() if l.strip()]
        buffer_tail = "\n".join(lines[-10:]) if lines else ""

        # Compute line diff
        old_lines = [l for l in self._last_clean_buffer.splitlines() if l.strip()]
        new_lines = [l for l in clean_buffer.splitlines() if l.strip()]
        self._last_clean_buffer = clean_buffer

        diff_lines = []
        if len(new_lines) >= len(old_lines) and new_lines[:len(old_lines)] == old_lines:
            diff_lines = new_lines[len(old_lines):]
        else:
            diff_lines = new_lines[-5:] if new_lines else []

        delta_lines = len(lines) - self._last_line_count
        self._last_line_count = len(lines)

        # Mirror external runner buffer to WebUI without exponential self-duplication:
        # Do NOT call update_hand_buffer if target_pane is an agy hand or if the buffer was read from webui_server._active_hands.
        # Only append diff_lines rather than appending full clean_buffer.
        is_agy_hand = str(target_pane).startswith("agy-")
        if not is_agy_hand and self.webui_server is not None and getattr(self.webui_server, "_active_hands", None):
            try:
                k = self.webui_server._resolve_hand_key(target_pane) if hasattr(self.webui_server, "_resolve_hand_key") else target_pane
                hand_obj = self.webui_server._active_hands.get(k) or self.webui_server._active_hands.get(target_pane)
                if hand_obj and hand_obj.get("worker") == "agy":
                    is_agy_hand = True
            except Exception:
                pass

        pane_read_src = getattr(self, "_last_read_sources", {}).get(target_pane, getattr(self, "_last_read_source", None))
        read_from_webui = (pane_read_src == "webui_hands")

        if not is_agy_hand and not read_from_webui and diff_lines:
            if self.webui_server is not None and hasattr(self.webui_server, "update_hand_buffer"):
                try:
                    delta_text = "\n".join(diff_lines) + "\n"
                    try:
                        self.webui_server.update_hand_buffer(target_pane, delta=delta_text, auto_register=False)
                    except TypeError:
                        self.webui_server.update_hand_buffer(target_pane, delta=delta_text)
                except Exception as e:
                    logger.debug(f"EyesTaskObserver: Failed to update webui hand buffer: {e}")

        now_ts = time.time()
        self._last_tick_time = now_ts
        self._last_observation_timestamp = now_ts

        # 1. Stream live buffer diffs to Eyes WebUI terminal
        if diff_lines:
            self._last_diff_time = now_ts
            self._last_activity_time = now_ts
            diff_preview = " | ".join(diff_lines[:3])
            if len(diff_preview) > 160:
                diff_preview = diff_preview[:157] + "..."
            diff_msg = f"[DIFF] +{len(diff_lines)} lines: {diff_preview}"
            if self.task or self.webui_server is not None:
                self._publish_eye_event(
                    "eye_log",
                    diff_msg,
                    {
                        "pane_id": target_pane,
                        "message": diff_msg,
                        "state": state,
                        "delta_lines": len(diff_lines),
                        "buffer_diff": "\n".join(diff_lines),
                    }
                )
            if self.webui_server is not None and hasattr(self.webui_server, "append_organ_log"):
                try:
                    self.webui_server.append_organ_log("eyes", diff_msg)
                except Exception as e:
                    logger.debug(f"EyesTaskObserver: Failed to append diff to webui: {e}")

        # 2. Resolve and stream active command telemetry
        active_cmd = ""
        active_pid = None
        server = self.webui_server
        if server is None:
            try:
                from golem.webui.server import get_active_webui_server
                server = get_active_webui_server()
            except Exception:
                server = None

        if server is not None and getattr(server, "_active_hands", None):
            try:
                hand = None
                if hasattr(server, "_resolve_hand_key"):
                    k = server._resolve_hand_key(target_pane)
                    if k and k in server._active_hands:
                        hand = server._active_hands[k]
                if hand is None and target_pane in server._active_hands:
                    hand = server._active_hands[target_pane]
                elif hand is None and hasattr(server, "get_executing_hands"):
                    executing = server.get_executing_hands()
                    if executing:
                        hand = list(executing.values())[0]
                if hand:
                    active_cmd = hand.get("command", "") or ""
                    active_pid = hand.get("pid")
            except Exception:
                pass

        if not active_cmd and self.task:
            active_cmd = self.task

        if active_cmd and active_cmd != getattr(self, "_last_active_command", None):
            self._last_active_command = active_cmd
            cmd_line = f"[COMMAND] {active_cmd}" + (f" (PID {active_pid})" if active_pid else "")
            if self.task or self.webui_server is not None:
                self._publish_eye_event(
                    "eye_log",
                    cmd_line,
                    {
                        "pane_id": target_pane,
                        "message": cmd_line,
                        "state": state,
                        "active_command": active_cmd,
                        "pid": active_pid,
                    }
                )
            if self.webui_server is not None and hasattr(self.webui_server, "append_organ_log"):
                try:
                    self.webui_server.append_organ_log("eyes", cmd_line)
                except Exception as e:
                    logger.debug(f"EyesTaskObserver: Failed to append command to webui: {e}")

        # Broadcast active telemetry payload
        telemetry_payload = {
            "state": state,
            "command": active_cmd,
            "active_command": active_cmd,
            "pid": active_pid,
            "delta_lines": len(diff_lines),
            "buffer_diff": "\n".join(diff_lines),
            "timestamp": time.time(),
        }
        if server is not None and hasattr(server, "broadcast"):
            try:
                server.broadcast("eye_telemetry", telemetry_payload)
            except Exception as e:
                logger.debug(f"EyesTaskObserver: Failed to broadcast eye_telemetry: {e}")
        if self.task or self.webui_server is not None:
            self._publish_eye_event("eye_telemetry", f"State: {state}, Command: {active_cmd}", telemetry_payload)

        # Standard inspection event
        if self.task or self.webui_server is not None:
            self._publish_eye_event(
                "eye_inspection",
                f"Scanning stdout buffer (delta: {delta_lines:+d} lines)",
                {
                    "pane_id": target_pane,
                    "summary": f"Scanning stdout buffer (delta: {delta_lines:+d} lines)",
                    "delta_lines": delta_lines,
                    "state": state,
                },
            )

        # 3. Handle BLOCKER
        if state == "BLOCKER":
            prompt_content = (blocker_url or blocker_prompt or "").strip()
            prompt_hash = hashlib.sha256(prompt_content.encode("utf-8")).hexdigest()[:12]
            tap_key = (target_pane, pattern_id, prompt_hash)

            blocker_sig = f"{target_pane}:{blocker_type}:{prompt_content}"
            if tap_key in self._active_taps or blocker_sig == self._last_blocker_signature:
                logger.debug(f"EyesTaskObserver: Blocker tap/signature unchanged ({tap_key}), skipping duplicate alert.")
                return None

            self._active_taps.add(tap_key)
            self._last_blocker_signature = blocker_sig
            self._last_emitted_state = "BLOCKER"

            kind = self._eye_blocker_kind(blocker_type)
            blocker_detail = blocker_url or blocker_prompt or ""
            blocker_log = f"[BLOCKER] {kind}: {blocker_detail}"
            self._publish_eye_event(
                "eye_blocker",
                summary or f"{kind} blocker detected",
                {
                    "pane_id": target_pane,
                    "blocker_type": kind,
                    "detail": blocker_detail,
                    "pattern_id": pattern_id,
                },
            )
            if self.webui_server is not None and hasattr(self.webui_server, "append_organ_log"):
                try:
                    self.webui_server.append_organ_log("eyes", blocker_log)
                except Exception as e:
                    logger.debug(f"EyesTaskObserver: Failed to append blocker log to webui: {e}")

            card_summary = summary or "Interactive blocker encountered in runner pane"
            if not card_summary.startswith(":warning:"):
                card_summary = f":warning: {card_summary}"

            alert = ShoulderTapAlert(
                alert_type="blocker",
                source="eyes",
                session_id=target_session,
                channel=target_channel,
                thread_ts=target_thread,
                summary=card_summary,
                data={
                    "state": "BLOCKER",
                    "blocker_type": blocker_type,
                    "type": blocker_type,
                    "pattern_id": pattern_id,
                    "blocker_url": blocker_url,
                    "url": blocker_url,
                    "blocker_prompt": blocker_prompt,
                    "prompt": blocker_prompt,
                    "pane": target_pane,
                    "buffer_tail": buffer_tail,
                },
            )
            self.event_bus.publish(alert)
            return alert

        # 4. Handle COMPLETION or ERROR
        elif state in ("COMPLETED", "ERROR"):
            self._active_taps = {t for t in self._active_taps if t[0] != target_pane}
            if self._last_emitted_state == state:
                return None

            self._last_emitted_state = state
            comp_log = f"[COMPLETED] {summary or 'Task completed in runner pane'}" if state == "COMPLETED" else f"[ERROR] {summary or 'Task encountered error in runner pane'}"
            if self.webui_server is not None and hasattr(self.webui_server, "append_organ_log"):
                try:
                    self.webui_server.append_organ_log("eyes", comp_log)
                except Exception as e:
                    logger.debug(f"EyesTaskObserver: Failed to append completion log to webui: {e}")

            alert = ShoulderTapAlert(
                alert_type="completion",
                source="eyes",
                session_id=target_session,
                channel=target_channel,
                thread_ts=target_thread,
                summary=summary or (
                    "Task completed in runner pane" if state == "COMPLETED" else "Task encountered error in runner pane"
                ),
                data={
                    "state": state,
                    "is_error": (state == "ERROR"),
                    "pane": target_pane,
                    "buffer_tail": buffer_tail,
                },
            )
            self.event_bus.publish(alert)
            return alert

        # 5. RUNNING state
        if self._last_emitted_state != "RUNNING":
            run_log = f"[STATE] RUNNING — {summary or 'Command actively executing in runner pane'}"
            if self.webui_server is not None and hasattr(self.webui_server, "append_organ_log"):
                try:
                    self.webui_server.append_organ_log("eyes", run_log)
                except Exception as e:
                    logger.debug(f"EyesTaskObserver: Failed to append running log to webui: {e}")
            if self.task or self.webui_server is not None:
                self._publish_eye_event("eye_log", run_log, {"pane_id": target_pane, "message": run_log, "state": "RUNNING"})

        self._last_emitted_state = "RUNNING"
        self._last_blocker_signature = None
        self._active_taps = {t for t in self._active_taps if t[0] != target_pane}
        return None

    async def tick(self) -> Optional[ShoulderTapAlert]:
        """Execute one observation cycle using read_buffer and evaluate_buffer_content."""
        raw_buffer = await self.read_buffer(self.pane)
        if not raw_buffer or not raw_buffer.strip():
            if self._last_emitted_state in ("RUNNING", "COMPLETED"):
                self._last_emitted_state = "IDLE"
                idle_msg = "[STATE] IDLE — Terminal buffer quiescent."
                self._publish_eye_event("eye_log", idle_msg, {"pane_id": self.pane, "message": idle_msg, "state": "IDLE"})
                if self.webui_server is not None and hasattr(self.webui_server, "append_organ_log"):
                    try:
                        self.webui_server.append_organ_log("eyes", idle_msg)
                    except Exception:
                        pass
            return None
        return await self.evaluate_buffer_content(
            buffer_text=raw_buffer,
            session_id=self.session_id,
            channel=self.channel,
            thread_ts=self.thread_ts,
            pane=self.pane,
        )

    def start_monitoring(
        self,
        session_id: Optional[str] = None,
        pane: Optional[str] = None,
        channel: Optional[str] = None,
        thread_ts: Optional[str] = None,
    ) -> asyncio.Task[Any]:
        """
        Start the background observation coroutine task.
        Non-blocking and thread-safe.
        """
        if session_id:
            self.session_id = session_id
        if pane:
            self.pane = pane
        if channel:
            self.channel = channel
        if thread_ts:
            self.thread_ts = thread_ts

        if self._watch_task is not None and not self._watch_task.done():
            return self._watch_task

        self._is_running = True
        self._stop_event.clear()
        loop = asyncio.get_event_loop()
        self._watch_task = loop.create_task(self._watch_loop())
        return self._watch_task

    def start(
        self,
        session_id: Optional[str] = None,
        pane: Optional[str] = None,
        channel: Optional[str] = None,
        thread_ts: Optional[str] = None,
    ) -> asyncio.Task[Any]:
        """Alias for start_monitoring."""
        return self.start_monitoring(session_id=session_id, pane=pane, channel=channel, thread_ts=thread_ts)

    async def _watch_loop(self) -> None:
        """Internal monitoring loop running every poll_interval seconds."""
        logger.info(f"EyesTaskObserver started monitoring pane '{self.pane}' (interval={self.poll_interval}s)")
        try:
            while self._is_running and not self._stop_event.is_set():
                try:
                    alert = await self.tick()
                    if alert and alert.alert_type == "completion":
                        logger.info(f"EyesTaskObserver: Received completion alert; stopping watcher loop for pane '{self.pane}'.")
                        break
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error(f"Error during EyesTaskObserver tick for pane '{self.pane}': {e}", exc_info=True)

                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
                    break
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            pass
        finally:
            self._is_running = False

    async def stop_monitoring(self) -> None:
        """Stop and cancel the background watcher task cleanly."""
        self._is_running = False
        self._stop_event.set()
        if self._watch_task is not None:
            if not self._watch_task.done():
                self._watch_task.cancel()
                try:
                    await self._watch_task
                except asyncio.CancelledError:
                    pass
            self._watch_task = None
        logger.info(f"EyesTaskObserver stopped monitoring pane '{self.pane}'")

    def stop_monitoring_sync(self) -> None:
        """Synchronously stop and cancel the background watcher task cleanly."""
        self._is_running = False
        self._stop_event.set()
        if self._watch_task is not None:
            if not self._watch_task.done():
                self._watch_task.cancel()
            self._watch_task = None
        logger.info(f"EyesTaskObserver stopped monitoring pane '{self.pane}' (sync)")

    async def stop(self) -> None:
        """Alias for stop_monitoring."""
        await self.stop_monitoring()


__all__ = [
    "EyesTaskObserver",
    "RunnerBufferObserver",
    "STATE_RUNNING",
    "get_eyes_model",
    "unwrap_terminal_buffer",
]
