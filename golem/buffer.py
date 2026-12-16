#!/usr/bin/env python3
"""
golem/buffer.py — Task stream buffer observer and interactive blocker extractor.

Reads active task buffers (from WebUI Hand streams or `/tmp/golem_tasks/` log files)
and identifies interactive blockers (OAuth callback URLs, confirmation/password prompts)
with zero Herdr subprocess dependencies.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import logging
import os
import re
import time
from typing import Any, Dict, List, Optional

logger = logging.getLogger("Golem.Execution.Buffer")

OAUTH_CALLBACK_PATTERN = re.compile(
    r"(https?://(?:localhost|127\.0\.0\.1|0\.0\.0\.0)(?::\d+)?/[^\s\)\"\'<>\]]+)",
    re.IGNORECASE,
)

INTERACTIVE_PROMPT_PATTERNS = [
    re.compile(r"[\(\[](?:y/n|yes/no)[\)\]]", re.IGNORECASE),
    re.compile(r"\?\s+[A-Za-z0-9_\-\s]+\[.*\]"),
    re.compile(r"\?\s*$", re.MULTILINE),
    re.compile(
        r"(?:\[sudo\]\s+)?(?:password|passphrase|token|pin|secret)(?:\s+for\s+[^:]+)?:|"
        r"\b(?:password|passphrase|token|pin|secret):\s*$",
        re.IGNORECASE | re.MULTILINE,
    ),
    re.compile(r"(?:proceed|continue)\s*\?\s*\[.*\]", re.IGNORECASE),
]


class RunnerBufferObserver:
    """
    Observes active Hand task buffers (WebUI ring buffers and `/tmp/golem_tasks` logs)
    and extracts interactive blockers (OAuth callback URLs, confirmation prompts).
    """

    def __init__(self, webui_server: Optional[Any] = None) -> None:
        self.webui_server = webui_server

    @staticmethod
    def get_active_task_log(pane: Optional[str] = "runner", max_age_seconds: float = 900.0) -> Optional[str]:
        """Locate the active task log file in `/tmp/golem_tasks/`."""
        now = time.time()
        task_dir = "/tmp/golem_tasks"
        if not os.path.isdir(task_dir):
            return None
        try:
            candidates: list[tuple[float, str]] = []
            for entry in os.scandir(task_dir):
                if entry.is_file() and not entry.name.startswith("."):
                    mtime = entry.stat().st_mtime
                    if (now - mtime) <= max_age_seconds:
                        if pane and (pane in entry.name or entry.name.startswith(pane)):
                            return entry.path
                        candidates.append((mtime, entry.path))
            if candidates and (not pane or pane == "runner"):
                candidates.sort(reverse=True)
                return candidates[0][1]
        except Exception as exc:
            logger.debug("Error scanning task dir %s: %s", task_dir, exc)
        return None

    @staticmethod
    def read_task_log(file_path: str, lines: int = 50) -> str:
        """Read the tail of an active task log file."""
        try:
            if not os.path.isfile(file_path):
                return ""
            with open(file_path, "r", encoding="utf-8", errors="replace") as fh:
                return "".join(fh.readlines()[-lines:])
        except Exception as exc:
            logger.debug("Error reading task log %s: %s", file_path, exc)
            return ""

    async def read_buffer(self, pane: str = "runner", lines: int = 30, source: str = "") -> str:
        """Read the latest buffer tail from a file path, WebUI active Hand registry, or `/tmp/golem_tasks/`."""
        if pane and os.path.isfile(pane):
            return self.read_task_log(pane, lines=lines)

        webui = self.webui_server
        if webui is None:
            try:
                from golem.webui.server import get_active_webui_server
                webui = get_active_webui_server()
            except Exception:
                webui = None

        if webui is not None and isinstance(getattr(webui, "_active_hands", None), dict):
            hands = webui._active_hands
            hand = hands.get(pane)
            if hand is None and hasattr(webui, "_resolve_hand_key"):
                try:
                    k = webui._resolve_hand_key(pane)
                    hand = hands.get(k) if k else None
                except Exception:
                    hand = None
            if isinstance(hand, dict) and hand.get("buffer_tail"):
                tail_lines = str(hand["buffer_tail"]).splitlines()
                return "\n".join(tail_lines[-lines:]).strip()

        active_log = self.get_active_task_log(pane)
        if active_log:
            log_tail = self.read_task_log(active_log, lines=lines)
            if log_tail and log_tail.strip():
                return log_tail.strip()

        return f"No terminal output recorded for hand {pane}."

    def extract_interactive_blockers(self, buffer_text: str) -> Optional[Dict[str, Any]]:
        """Inspect buffer text for an OAuth callback URL or interactive confirmation prompt."""
        if not buffer_text or not buffer_text.strip():
            return None

        from golem.normalizer import strip_ansi
        clean_text = strip_ansi(buffer_text)
        if not clean_text or not clean_text.strip():
            return None

        lines = clean_text.strip().splitlines()

        oauth_match = OAUTH_CALLBACK_PATTERN.search(clean_text)
        if oauth_match:
            matched_url = oauth_match.group(1).rstrip(".,;)>]\"'")
            content_line = next((l.strip() for l in lines if matched_url in l), f"Authentication required: {matched_url}")
            return {"type": "oauth", "content": content_line, "url": matched_url}

        for line in reversed(lines):
            stripped_line = line.strip()
            if not stripped_line:
                continue
            for pat in INTERACTIVE_PROMPT_PATTERNS:
                if pat.search(stripped_line):
                    return {"type": "prompt", "content": stripped_line, "url": None}

        return None

    extract_interactive_blocker = extract_interactive_blockers

    def extract_all_blockers(self, buffer_text: str) -> List[Dict[str, Any]]:
        """Inspect buffer text and return all detected OAuth and/or prompt blockers."""
        if not buffer_text or not buffer_text.strip():
            return []

        from golem.normalizer import strip_ansi
        clean_text = strip_ansi(buffer_text)
        if not clean_text or not clean_text.strip():
            return []

        results: List[Dict[str, Any]] = []
        lines = clean_text.strip().splitlines()

        oauth_match = OAUTH_CALLBACK_PATTERN.search(clean_text)
        if oauth_match:
            matched_url = oauth_match.group(1).rstrip(".,;)>]\"'")
            content_line = next((l.strip() for l in lines if matched_url in l), f"Authentication required: {matched_url}")
            results.append({"type": "oauth", "content": content_line, "url": matched_url})

        for line in reversed(lines):
            stripped_line = line.strip()
            if not stripped_line:
                continue
            for pat in INTERACTIVE_PROMPT_PATTERNS:
                if pat.search(stripped_line):
                    results.append({"type": "prompt", "content": stripped_line, "url": None})
                    break
            if results and results[-1].get("type") == "prompt":
                break

        return results


__all__ = [
    "RunnerBufferObserver",
    "OAUTH_CALLBACK_PATTERN",
    "INTERACTIVE_PROMPT_PATTERNS",
]
