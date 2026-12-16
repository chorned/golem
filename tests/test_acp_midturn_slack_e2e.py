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
        rec = {
            "op": "post",
            "channel": channel,
            "thread_ts": thread_ts,
            "text": text,
            "ts": ts,
            "posted_at": time.monotonic(),
        }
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


@pytest.mark.asyncio
async def test_instant_pre_tool_ack_and_aware_second_followup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    CHO-1091 E2E:
    1. Message 1 (pre_tool_text) is posted immediately when dispatch_task starts (before the yield timeout).
    2. yielded: true payload includes already_posted_to_user matching Message 1.
    3. Message 2 (post_tool_text) posts as a distinct 2nd Slack message below Message 1 with zero concatenation.
    4. Quiet-thread completion updates Message 2 in place via session._turn_interim_ts.
    """
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GOLEM_ACP_YIELD_TIMEOUT", "0.45")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("HANDS_MODEL", "gemini-4-neon")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = RecordingSlackClient()

    try:
        msg1_text = "Checking the release artifact build now."
        dispatch_args = json.dumps({"task_description": "[SLEEP_SEC:1.0] Build release artifact", "target_node": "hermes"})
        await gateway.handle_message(
            {
                "channel": "C_INSTANT",
                "thread_ts": "903.1",
                "ts": "903.10",
                "user": "U_CARL",
                "text": f"[PRE_TOOL_TEXT:{msg1_text}] [MCP_CALL:dispatch_task:{dispatch_args}] Run build",
            },
            slack,
        )

        # Two separate Slack messages posted: instant Message 1 + aware Message 2
        assert len(slack.posts) == 2
        post1, post2 = slack.posts[0], slack.posts[1]
        assert post1["text"] == msg1_text
        # Message 1 arrived meaningfully BEFORE Message 2 (posted before the 0.45s yield elapsed)
        assert (post2["posted_at"] - post1["posted_at"]) >= 0.35
        # Message 2 received already_posted_to_user and did NOT concatenate Message 1 onto itself
        assert not post2["text"].startswith(msg1_text)
        assert f"received already_posted_to_user={msg1_text!r}" in post2["text"]
        assert "Follow-up on `hermes`" in post2["text"]

        sess = router.sessions["C_INSTANT:903.1"]
        assert sess._turn_interim_ts == post2["ts"]

        # Quiet thread completion updates Message 2 in place (leaving Message 1 untouched)
        await _wait_until(lambda: len(slack.updates) >= 1)
        assert slack.updates[-1]["ts"] == post2["ts"]
        assert "Verified completion briefing" in slack.updates[-1]["text"]
        assert len(slack.posts) == 2
        assert all(u["ts"] != post1["ts"] for u in slack.updates)
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_instant_ack_retained_when_post_yield_empty_and_midturn_steering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    CHO-1091 E2E:
    When pre_tool_text was flushed as Message 1 and the Mouth returns empty post-yield text,
    no error or redundant retry fires; Message 1 stays as session._turn_interim_ts and mid-turn
    steering + completion briefing coalescing remain intact.
    """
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
        msg1_text = "Starting the background audit on hermes now."
        dispatch_args = json.dumps({"task_description": "[SLEEP_SEC:1.4] Audit configs", "target_node": "hermes"})
        await gateway.handle_message(
            {
                "channel": "C_EMPTY_STEP5",
                "thread_ts": "904.1",
                "ts": "904.10",
                "user": "U_CARL",
                "text": f"[PRE_TOOL_TEXT:{msg1_text}] [EMPTY_POST_YIELD] [MCP_CALL:dispatch_task:{dispatch_args}] Audit",
            },
            slack,
        )

        # Only Message 1 posted (no empty-text failure card, no duplicate post)
        assert len(slack.posts) == 1
        assert slack.posts[0]["text"] == msg1_text
        msg1_ts = slack.posts[0]["ts"]

        sess = router.sessions["C_EMPTY_STEP5:904.1"]
        assert sess._turn_interim_ts == msg1_ts
        assert sess.is_executing is True

        # Mid-turn Slack steering arrives while Hand runs
        dup_args = json.dumps({"task_description": "check nginx config too"})
        await gateway.handle_message(
            {
                "channel": "C_EMPTY_STEP5",
                "thread_ts": "904.1",
                "ts": "904.20",
                "user": "U_CARL",
                "text": f"Also check nginx [MCP_CALL:dispatch_task:{dup_args}]",
            },
            slack,
        )
        assert len(slack.posts) == 2
        assert "ALREADY_RUNNING" in slack.posts[1]["text"]

        # On completion, Message 1 updates to Completed banner and final briefing posts at bottom
        await _wait_until(lambda: any("Verified completion briefing" in p["text"] for p in slack.posts))
        assert any(u["ts"] == msg1_ts and "Completed:" in u["text"] for u in slack.updates)
        assert "Verified completion briefing" in slack.posts[-1]["text"]
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()
