#!/usr/bin/env python3
"""
tests/test_cho1091_instant_ack_and_segmentation.py
Unit tests for CHO-1091 (CHO-1092, CHO-1093, CHO-1094):
- AcpClient.prompt_once() tool-boundary text segmentation (pre_tool_text, post_tool_text,
  segments, had_tool_calls, backward-compatible text) and sync/async on_update callbacks.
- LoopbackMouthMCPServer immediate pre_tool_text flush before the 3.0s yield wait,
  idempotent single-post guard, and already_posted_to_user injection on yield.
- Mouth workspace AGENTS.md contract synchronization for Message 1 + Message 2 rules.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, AsyncGenerator, Dict, List
from unittest.mock import AsyncMock, MagicMock

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from golem.acp_client import AcpClient
from golem.mouth_acp import (
    MouthTurnContext,
    clear_mouth_workspace_cache,
    ensure_mouth_workspace,
)
from golem.mouth_mcp import LoopbackMouthMCPServer


class _StubStreamAcpClient(AcpClient):
    """AcpClient subclass yielding canned session/update sequences from prompt_stream."""

    def __init__(self, updates: List[Dict[str, Any]]) -> None:
        super().__init__(max_pool_size=1)
        self._canned_updates = list(updates)

    async def prompt_stream(
        self,
        session_id: str,
        prompt_text: str,
        *,
        timeout: float | None = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        for item in self._canned_updates:
            yield item


class TestAcpPromptOnceSegmentation(unittest.IsolatedAsyncioTestCase):
    async def test_segments_pre_and_post_tool_text_with_sync_on_update(self) -> None:
        updates = [
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Checking Linear "}},
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "counts now."}},
            {"sessionUpdate": "tool_call", "toolCallId": "tc1", "title": "golem-mouth/dispatch_task"},
            {"sessionUpdate": "tool_call_update", "toolCallId": "tc1", "status": "completed"},
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Running audit on hermes."}},
            {"_terminal": True, "result": {"stopReason": "end_turn", "usage": {"outputTokens": 12}}},
        ]
        client = _StubStreamAcpClient(updates)
        seen_kinds: List[str] = []

        def _sync_cb(upd: Dict[str, Any]) -> None:
            seen_kinds.append(str(upd.get("sessionUpdate") or ""))

        res = await client.prompt_once("sess-1", "linear status?", on_update=_sync_cb)

        self.assertTrue(res["had_tool_calls"])
        self.assertEqual(res["pre_tool_text"], "Checking Linear counts now.")
        self.assertEqual(res["post_tool_text"], "Running audit on hermes.")
        self.assertEqual(res["segments"], ["Checking Linear counts now.", "Running audit on hermes."])
        self.assertEqual(res["text"], "Checking Linear counts now.Running audit on hermes.")
        self.assertEqual(
            seen_kinds,
            ["agent_message_chunk", "agent_message_chunk", "tool_call", "tool_call_update", "agent_message_chunk"],
        )

    async def test_async_on_update_and_pure_conversational_turn(self) -> None:
        updates = [
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "All systems nominal."}},
            {"_terminal": True, "result": {"stopReason": "end_turn"}},
        ]
        client = _StubStreamAcpClient(updates)
        seen_texts: List[str] = []

        async def _async_cb(upd: Dict[str, Any]) -> None:
            await asyncio.sleep(0)
            c = upd.get("content")
            if isinstance(c, dict) and c.get("text"):
                seen_texts.append(str(c["text"]))

        res = await client.prompt_once("sess-2", "status?", on_update=_async_cb)

        self.assertFalse(res["had_tool_calls"])
        self.assertEqual(res["pre_tool_text"], "")
        self.assertEqual(res["post_tool_text"], "All systems nominal.")
        self.assertEqual(res["text"], "All systems nominal.")
        self.assertEqual(res["segments"], ["All systems nominal."])
        self.assertEqual(seen_texts, ["All systems nominal."])

    async def test_multi_tool_chain_keeps_only_final_segment_as_post_tool_text(self) -> None:
        updates = [
            {"sessionUpdate": "tool_call", "toolCallId": "tc1", "title": "golem-mouth/check_linear_task_status"},
            {"sessionUpdate": "tool_call_update", "toolCallId": "tc1", "status": "completed"},
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Pre-dispatch ack."}},
            {"sessionUpdate": "tool_call", "toolCallId": "tc2", "title": "golem-mouth/dispatch_task"},
            {"sessionUpdate": "tool_call_update", "toolCallId": "tc2", "status": "completed"},
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Post-yield follow-up."}},
            {"_terminal": True, "result": {"stopReason": "end_turn"}},
        ]
        client = _StubStreamAcpClient(updates)
        res = await client.prompt_once("sess-3", "check linear")

        self.assertTrue(res["had_tool_calls"])
        self.assertEqual(res["pre_tool_text"], "Pre-dispatch ack.")
        self.assertEqual(res["post_tool_text"], "Post-yield follow-up.")
        self.assertEqual(res["segments"], ["Pre-dispatch ack.", "Post-yield follow-up."])


class TestLoopbackMcpInstantAckAndYieldPayload(unittest.IsolatedAsyncioTestCase):
    async def test_flushes_pre_tool_text_immediately_before_yield_and_injects_already_posted(self) -> None:
        orig_yield = os.environ.get("GOLEM_ACP_YIELD_TIMEOUT")
        os.environ["GOLEM_ACP_YIELD_TIMEOUT"] = "0.25"
        try:
            gateway = MagicMock()
            gateway.bus = None

            async def _slow_hand(**kwargs: Any) -> Dict[str, Any]:
                await asyncio.sleep(0.8)
                return {"status": "SUCCESS", "summary": "done"}

            gateway._execute_tool_call = AsyncMock(side_effect=_slow_hand)
            srv = LoopbackMouthMCPServer(gateway=gateway)

            ack_times: List[float] = []
            ack_texts: List[str] = []

            async def _fake_post_ack(text: str) -> str:
                ack_times.append(time.monotonic())
                ack_texts.append(text)
                return "777.001"

            session = MagicMock()
            session.session_id = "C_UNIT:100.1"
            session._active_backstage_hand = None
            session.pending_steering_notes = []

            ctx = MouthTurnContext(
                turn_id="turn_instant_1",
                session_id="C_UNIT:100.1",
                session=session,
                client=MagicMock(),
                channel="C_UNIT",
                thread_ts="100.1",
                ts="100.1",
                pre_tool_text="Inspecting the fleet logs on hermes now.",
                post_interim_ack=_fake_post_ack,
            )

            t0 = time.monotonic()
            res = await srv._execute_dispatch_with_yield(
                tool_name="dispatch_task",
                tool_args={"task_description": "Check logs", "target_node": "hermes"},
                ctx=ctx,
                session=session,
                channel="C_UNIT",
                thread_ts="100.1",
                thread_ref="C_UNIT:100.1",
            )
            t_yield = time.monotonic()

            # Ack fired immediately (well before 0.25s yield finished) and exactly once
            self.assertEqual(ack_texts, ["Inspecting the fleet logs on hermes now."])
            self.assertLess(ack_times[0] - t0, 0.15)
            self.assertGreaterEqual(t_yield - ack_times[0], 0.20)
            self.assertTrue(ctx.interim_ack_posted)
            self.assertEqual(ctx.interim_ack_ts, "777.001")
            self.assertTrue(ctx.yielded_background_hand)

            # Yield payload carries already_posted_to_user and non-repetitive guidance
            self.assertEqual(res["status"], "RUNNING")
            self.assertTrue(res["yielded"])
            self.assertEqual(res["already_posted_to_user"], "Inspecting the fleet logs on hermes now.")
            self.assertIn("Do NOT repeat or paraphrase Message 1", res["message"])
            self.assertIn("Inspecting the fleet logs on hermes now.", res["message"])

            await srv.stop()
        finally:
            if orig_yield is None:
                os.environ.pop("GOLEM_ACP_YIELD_TIMEOUT", None)
            else:
                os.environ["GOLEM_ACP_YIELD_TIMEOUT"] = orig_yield

    async def test_yield_payload_has_empty_already_posted_when_no_pre_tool_text(self) -> None:
        orig_yield = os.environ.get("GOLEM_ACP_YIELD_TIMEOUT")
        os.environ["GOLEM_ACP_YIELD_TIMEOUT"] = "0.1"
        try:
            gateway = MagicMock()
            gateway.bus = None

            async def _slow_hand(**kwargs: Any) -> Dict[str, Any]:
                await asyncio.sleep(0.5)
                return {"status": "SUCCESS"}

            gateway._execute_tool_call = AsyncMock(side_effect=_slow_hand)
            srv = LoopbackMouthMCPServer(gateway=gateway)
            post_cb = AsyncMock(return_value="777.002")

            session = MagicMock()
            session.session_id = "C_UNIT:100.2"
            session._active_backstage_hand = None
            session.pending_steering_notes = []

            ctx = MouthTurnContext(
                turn_id="turn_no_pre",
                session_id="C_UNIT:100.2",
                session=session,
                client=MagicMock(),
                channel="C_UNIT",
                thread_ts="100.2",
                ts="100.2",
                pre_tool_text="",
                post_interim_ack=post_cb,
            )

            res = await srv._execute_dispatch_with_yield(
                tool_name="dispatch_task",
                tool_args={"task_description": "Run check", "target_node": "hermes"},
                ctx=ctx,
                session=session,
                channel="C_UNIT",
                thread_ts="100.2",
                thread_ref="C_UNIT:100.2",
            )

            post_cb.assert_not_awaited()
            self.assertFalse(ctx.interim_ack_posted)
            self.assertEqual(res["already_posted_to_user"], "")
            self.assertIn("Post a brief natural heads-up to Carl", res["message"])

            await srv.stop()
        finally:
            if orig_yield is None:
                os.environ.pop("GOLEM_ACP_YIELD_TIMEOUT", None)
            else:
                os.environ["GOLEM_ACP_YIELD_TIMEOUT"] = orig_yield


class TestMouthWorkspaceContractSync(unittest.TestCase):
    def test_ensure_mouth_workspace_writes_instant_ack_and_followup_contract(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            clear_mouth_workspace_cache()
            ws = ensure_mouth_workspace(workspace_dir=Path(tmpdir), force=True)
            agents_txt = (ws / "AGENTS.md").read_text(encoding="utf-8")
            self.assertIn("Message 1 (Instant `<1s` Ack)", agents_txt)
            self.assertIn("already_posted_to_user", agents_txt)
            self.assertIn("EXECUTE (INSTANT HEADS-UP)", agents_txt)


if __name__ == "__main__":
    unittest.main()
