#!/usr/bin/env python3
"""
tests/test_acp_midturn_slack_e2e.py
E2E #3 (`CHO-1046`): Non-Blocking 3.0s Yield & Live Mid-Turn Slack Continuity over ACP.

Verifies against real subprocess `tests/mock_acp_server.py` (Mouth + ACP Hand):
1. >3.0s Hand dispatch yields `{status: "RUNNING"}` -> Mouth posts heads-up and ends `session/prompt`,
   unlocking the thread's `sessionId` (`session.mouth_acp_session_id`).
2. Mid-turn Slack check-in & steering note arrives while Hand is still running -> answered
   immediately in the **exact same `mouth_acp_session_id`** while active-Hand re-entrancy guard
   prevents spawning a duplicate Hand and records steering context.
3. Hand finishes -> `ShoulderTapEventBus` triggers final briefing in that **same `mouth_acp_session_id`**,
   editing the interim heads-up bubble via `chat_update` to `"✅ *Completed:* ..."` and posting the
   final briefing at the bottom of the thread when intervening Slack messages occurred.
4. Quiet threads edit the interim heads-up bubble cleanly in place via `chat_update`.
5. Mid-turn `/cancel` invokes `session/cancel` + reaps child PIDs and suppresses completion briefings.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tests  # noqa: F401
from golem.acp_client import shutdown_shared_acp_client
from golem.bus import ShoulderTapEventBus
from golem.ingress import IngressGateway
from golem.nose import NoseSentinel
from golem.router import SessionRouter

MOCK_ACP_SERVER = str(ROOT_DIR / "tests" / "mock_acp_server.py")


class RecordingSlackClient:
    """Thread-safe async Slack double tracking chronological posts, updates, and reacji swaps."""

    def __init__(self) -> None:
        self.events: List[Dict[str, Any]] = []
        self.posts: List[Dict[str, Any]] = []
        self.updates: List[Dict[str, Any]] = []
        self.reactions_added: List[Dict[str, Any]] = []
        self.reactions_removed: List[Dict[str, Any]] = []
        self.assistant_statuses: List[Dict[str, Any]] = []
        self._seq = 0

    async def chat_postMessage(self, *, channel: str, text: str, thread_ts: str | None = None, **kwargs: Any) -> Dict[str, Any]:
        self._seq += 1
        ts = f"500.{self._seq}"
        rec = {"op": "post", "channel": channel, "thread_ts": thread_ts, "text": text, "ts": ts}
        self.posts.append(rec)
        self.events.append(rec)
        return {"ok": True, "ts": ts, "channel": channel}

    async def chat_update(self, *, channel: str, ts: str, text: str, **kwargs: Any) -> Dict[str, Any]:
        rec = {"op": "update", "channel": channel, "ts": ts, "text": text}
        self.updates.append(rec)
        self.events.append(rec)
        return {"ok": True, "ts": ts, "channel": channel}

    async def reactions_add(self, *, channel: str, timestamp: str, name: str, **kwargs: Any) -> Dict[str, Any]:
        rec = {"op": "react_add", "channel": channel, "ts": timestamp, "name": name}
        self.reactions_added.append(rec)
        self.events.append(rec)
        return {"ok": True}

    async def reactions_remove(self, *, channel: str, timestamp: str, name: str, **kwargs: Any) -> Dict[str, Any]:
        rec = {"op": "react_remove", "channel": channel, "ts": timestamp, "name": name}
        self.reactions_removed.append(rec)
        self.events.append(rec)
        return {"ok": True}

    async def assistant_threads_setStatus(self, *, channel_id: str, thread_ts: str, status: str, **kwargs: Any) -> Dict[str, Any]:
        self.assistant_statuses.append({"channel": channel_id, "thread_ts": thread_ts, "status": status})
        return {"ok": True}


async def _wait_until(predicate, timeout: float = 8.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"Condition not met within {timeout}s")


@pytest.mark.asyncio
async def test_midturn_slack_checkin_same_session_and_bottom_briefing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GOLEM_ACP_YIELD_TIMEOUT", "0.25")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("HANDS_MODEL", "gemini-4-neon")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = RecordingSlackClient()

    try:
        dispatch_args = json.dumps({"task_description": "[SLEEP_SEC:1.8] Build release artifact"})
        t0 = time.monotonic()
        await gateway.handle_message(
            {
                "channel": "C_MID",
                "thread_ts": "900.1",
                "ts": "900.10",
                "user": "U_CARL",
                "text": f"[MCP_CALL:dispatch_task:{dispatch_args}] Build the release artifact",
            },
            slack,
        )
        yield_elapsed = time.monotonic() - t0
        sess = router.sessions["C_MID:900.1"]
        assert sess.is_executing is True
        assert yield_elapsed < 2.2, f"Expected non-blocking yield before Hand completion, took {yield_elapsed:.2f}s"
        initial_sid = sess.mouth_acp_session_id
        assert initial_sid
        assert sess.is_executing is True
        assert not sess._mouth_acp_turn_lock.locked()
        assert len(slack.posts) == 1
        heads_up_ts = slack.posts[0]["ts"]
        assert "Heads up" in slack.posts[0]["text"]
        assert initial_sid in slack.posts[0]["text"]
        assert not any(r["name"] == "white_check_mark" for r in slack.reactions_added)

        # Mid-turn Slack steering + attempted duplicate dispatch while Hand is still running
        dup_args = json.dumps({"task_description": "spawn illegal duplicate hand"})
        await gateway.handle_message(
            {
                "channel": "C_MID",
                "thread_ts": "900.1",
                "ts": "900.20",
                "user": "U_CARL",
                "text": f"Status & steer note: verify checksum too [MCP_CALL:dispatch_task:{dup_args}]",
            },
            slack,
        )
        assert sess.mouth_acp_session_id == initial_sid
        assert len(slack.posts) == 2
        assert "ALREADY_RUNNING" in slack.posts[1]["text"]
        assert sess.is_executing is True

        # Wait for background Hand completion -> ShoulderTapEventBus wake-up -> final bottom-of-thread briefing
        await _wait_until(lambda: any("Verified completion briefing" in p["text"] for p in slack.posts))

        # Same ACP sessionId used for final briefing & incorporated mid-turn steering context
        assert sess.mouth_acp_session_id == initial_sid
        assert sess.is_executing is False

        # Heads-up bubble updated to Completed banner AND final briefing posted cleanly at bottom
        assert any(
            u["ts"] == heads_up_ts and "Completed:" in u["text"]
            for u in slack.updates
        )
        final_post = slack.posts[-1]
        assert initial_sid in final_post["text"]
        assert "verify checksum too" in final_post["text"] or "steering" in final_post["text"].lower()
        assert any(r["name"] == "white_check_mark" and r["ts"] == "900.10" for r in slack.reactions_added)
        # Slack assistant status MUST be cleared after completion wakeup settles
        await _wait_until(
            lambda: bool(slack.assistant_statuses) and slack.assistant_statuses[-1]["status"] == "",
            timeout=2.0,
        )
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_quiet_thread_updates_heads_up_bubble_in_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GOLEM_ACP_YIELD_TIMEOUT", "0.2")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("HANDS_MODEL", "gemini-4-neon")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = RecordingSlackClient()

    try:
        dispatch_args = json.dumps({"task_description": "[SLEEP_SEC:0.55] Quiet background task"})
        await gateway.handle_message(
            {
                "channel": "C_QUIET",
                "thread_ts": "901.1",
                "ts": "901.10",
                "user": "U_CARL",
                "text": f"[MCP_CALL:dispatch_task:{dispatch_args}] Run quiet task",
            },
            slack,
        )
        assert len(slack.posts) == 1
        heads_up_ts = slack.posts[0]["ts"]

        await _wait_until(lambda: len(slack.updates) >= 1)
        assert slack.updates[-1]["ts"] == heads_up_ts
        assert "Verified completion briefing" in slack.updates[-1]["text"]
        assert len(slack.posts) == 1  # No extra bottom post when thread stayed quiet
        # Regression check: in-place chat_update on quiet thread MUST explicitly clear Slack assistant status
        await _wait_until(
            lambda: bool(slack.assistant_statuses) and slack.assistant_statuses[-1]["status"] == "",
            timeout=2.0,
        )
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_midturn_cancel_kills_acp_hand_and_suppresses_completion_briefing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GOLEM_ACP_YIELD_TIMEOUT", "0.2")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("HANDS_MODEL", "gemini-4-neon")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    pid_file = tmp_path / "hand_child.pid"
    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = RecordingSlackClient()

    try:
        dispatch_args = json.dumps({"task_description": f"[SPAWN_CHILD_PID_FILE:{pid_file}] Long spawned job"})
        await gateway.handle_message(
            {
                "channel": "C_CANCEL",
                "thread_ts": "902.1",
                "ts": "902.10",
                "user": "U_CARL",
                "text": f"[MCP_CALL:dispatch_task:{dispatch_args}] Start long job",
            },
            slack,
        )

        await _wait_until(lambda: pid_file.is_file(), timeout=5.0)
        child_pid = int(pid_file.read_text(encoding="utf-8").strip())
        os.kill(child_pid, 0)  # Alive before cancel

        # Immediate out-of-band /cancel
        await gateway.handle_message(
            {
                "channel": "C_CANCEL",
                "thread_ts": "902.1",
                "ts": "902.20",
                "user": "U_CARL",
                "text": "/cancel",
            },
            slack,
        )
        assert any("Execution Cancelled" in p["text"] for p in slack.posts)

        # Wait briefly and verify child PID is dead and ZERO completion briefing arrives
        await asyncio.sleep(0.45)
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid, 0)
        assert not any("Verified completion briefing" in p["text"] for p in slack.posts)
        assert not any("Completed:" in u["text"] for u in slack.updates)
        # Slack assistant status MUST be cleared after mid-turn /cancel
        assert slack.assistant_statuses and slack.assistant_statuses[-1]["status"] == ""
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()
