#!/usr/bin/env python3
"""
tests/test_acp_hands_e2e.py
E2E #1: Shared ACP Client (golem/acp_client.py) & AcpAgentDriver (golem/drivers/acp.py)
for Backstage Hands against real stdio subprocess tests/mock_acp_server.py.

Covers:
  - Full streaming Hands lifecycle (thoughts, tool start/end, text deltas, finish)
  - GOLEM_ENGINE=acp / GOLEM_HANDS_DRIVER=acp + ClaudeCodeDriver & OpenCodeDriver ACP execution
  - session/request_permission <-> crash-safe SQLite ApprovalGate approve & reject round-trips
  - Mid-execution session/cancel + terminate_session leaving zero leaked child processes
  - Cross-pool quota failover (gemini-4-neon -> claude-sonnet-5-5-high) preserving sessionId
    and populating shared _EXHAUSTED_MODELS across organs

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tests  # noqa: F401
from golem.acp_client import (
    AcpClient,
    clear_exhausted_models,
    is_model_exhausted,
    shutdown_shared_acp_client,
)
from golem.approvals import ApprovalGate
from golem.config import get_active_engine
from golem.drivers import AcpAgentDriver, ClaudeCodeDriver, OpenCodeDriver, create_driver
from golem.drivers.antigravity import is_model_exhausted as agy_is_model_exhausted
from golem.protocol import (
    FinishEvent,
    StatusUpdateEvent,
    TextDeltaEvent,
    ThoughtDeltaEvent,
    ToolEndEvent,
    ToolStartEvent,
)
from golem.state import TaskLedger

MOCK_ACP_SERVER = str(ROOT_DIR / "tests" / "mock_acp_server.py")


class TestAcpHandsE2E(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._orig_env = dict(os.environ)
        clear_exhausted_models()

    async def asyncTearDown(self) -> None:
        await shutdown_shared_acp_client()
        clear_exhausted_models()
        os.environ.clear()
        os.environ.update(self._orig_env)

    async def test_streaming_turn_and_driver_factory_engines(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.dict(
                os.environ,
                {
                    "GOLEM_HANDS_DRIVER": "acp",
                    "GOLEM_ACP_CMD": f"{sys.executable} {MOCK_ACP_SERVER}",
                    "GOLEM_HANDS_MODEL": "gemini-4-neon",
                },
            ):
                self.assertEqual(get_active_engine(), "acp")
                drv = create_driver(cwd=tmpdir)
                self.assertIsInstance(drv, AcpAgentDriver)
                await drv.start_session()
                self.assertTrue(drv.is_alive)
                self.assertTrue(drv.conversation_id)

                events = [ev async for ev in drv.send_prompt("[THOUGHT] [STREAM_TOOLS] Inspect repo")]
                await drv.terminate_session()

                self.assertFalse(drv.is_alive)
                self.assertTrue(any(isinstance(e, StatusUpdateEvent) and e.status == "working" for e in events))
                self.assertTrue(any(isinstance(e, ThoughtDeltaEvent) for e in events))
                self.assertTrue(any(isinstance(e, ToolStartEvent) and e.tool_name == "read_file" for e in events))
                self.assertTrue(any(isinstance(e, ToolEndEvent) and e.tool_name == "read_file" for e in events))
                text_out = "".join(e.text_delta for e in events if isinstance(e, TextDeltaEvent))
                self.assertIn("Acknowledged task", text_out)
                self.assertIsInstance(events[-1], FinishEvent)
                self.assertEqual(events[-1].status, "SUCCESS")

            # Ensure real `agy acp` invocations select models via JSON-RPC and never append `--model` CLI flags
            with patch.dict(os.environ, {}, clear=False):
                cli_drv = AcpAgentDriver(cwd=tmpdir, acp_bin="/bin/sh", model="gemini-4-neon")
                self.assertEqual(cli_drv._resolve_command(), ["/bin/sh", "acp"])

            # Verify ClaudeCodeDriver & OpenCodeDriver execute real ACP turns through AcpAgentDriver
            for eng, cls in (("claude_code", ClaudeCodeDriver), ("opencode", OpenCodeDriver)):
                drv2 = cls(cwd=tmpdir, model="claude-sonnet-5-5-high", acp_cmd=[sys.executable, MOCK_ACP_SERVER])
                events2 = [ev async for ev in drv2.send_prompt(f"Run {eng} smoke check")]
                await drv2.terminate_session()
                self.assertEqual(events2[-1].status, "SUCCESS")
                self.assertIn(f"Acknowledged task: Run {eng} smoke check", events2[-1].response)

    async def test_permission_gate_approve_and_reject_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ledger = TaskLedger(db_path=Path(tmpdir) / "tasks.db")
            gate = ApprovalGate(ledger=ledger)
            acp_client = AcpClient(max_pool_size=2)
            recorded_notifications: list[tuple[str, str]] = []

            def notify_cb(aid: str, summary: str, payload: dict) -> str:
                recorded_notifications.append((aid, summary))
                return f"slack_msg_{aid}"

            driver = AcpAgentDriver(
                cwd=tmpdir,
                model="gemini-4-neon",
                acp_cmd=[sys.executable, MOCK_ACP_SERVER],
                acp_client=acp_client,
                approval_gate=gate,
                approval_notify_cb=notify_cb,
                channel="C_HANDS",
                thread_ts="100.1",
                principal_id="carl",
            )

            # 1. Approve flow
            async def _run_and_resolve(prompt: str, decision: str) -> list:
                async def _resolver() -> None:
                    while not recorded_notifications:
                        await asyncio.sleep(0.02)
                    aid, _ = recorded_notifications.pop(0)
                    rec = gate.get_approval(aid)
                    self.assertIsNotNone(rec)
                    self.assertEqual(rec.status, "pending")
                    self.assertEqual(rec.principal_id, "carl")
                    # Cross-principal attempt must fail
                    bad = gate.resolve(approval_id=aid, decision=decision, actor_principal_id="intruder")
                    self.assertFalse(bad["ok"])
                    ok = gate.resolve(approval_id=aid, decision=decision, actor_principal_id="carl")
                    self.assertTrue(ok["ok"])

                res_task = asyncio.create_task(_resolver())
                events = [ev async for ev in driver.send_prompt(prompt)]
                await res_task
                return events

            try:
                approved_events = await _run_and_resolve(
                    "[REQUIRE_PERMISSION:run_command:deploy prod service]",
                    "approved",
                )
                self.assertTrue(
                    any(isinstance(e, StatusUpdateEvent) and e.status == "awaiting_approval" for e in approved_events)
                )
                self.assertEqual(approved_events[-1].status, "SUCCESS")
                self.assertIn("Approved (allow_once)", approved_events[-1].response)

                # 2. Reject flow
                rejected_events = await _run_and_resolve(
                    "[REQUIRE_PERMISSION:write_file:overwrite .env]",
                    "rejected",
                )
                self.assertEqual(rejected_events[-1].status, "SUCCESS")
                self.assertIn("Aborted (reject_once)", rejected_events[-1].response)
            finally:
                await driver.terminate_session()
                await acp_client.close_all()

    async def test_session_cancel_leaves_zero_leaked_child_processes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pid_file = Path(tmpdir) / "child.pid"
            acp_client = AcpClient(max_pool_size=1)
            driver = AcpAgentDriver(
                cwd=tmpdir,
                model="gemini-4-neon",
                acp_cmd=[sys.executable, MOCK_ACP_SERVER],
                acp_client=acp_client,
            )

            collected: list = []

            async def _consume() -> None:
                async for ev in driver.send_prompt(f"[SPAWN_CHILD_PID_FILE:{pid_file}] Run long job"):
                    collected.append(ev)

            task = asyncio.create_task(_consume())
            deadline = time.monotonic() + 5.0
            while not pid_file.exists() and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            self.assertTrue(pid_file.is_file(), "Mock ACP tool never spawned child PID")
            child_pid = int(pid_file.read_text(encoding="utf-8").strip())

            # Confirm child is alive, then cancel turn + terminate session
            os.kill(child_pid, 0)
            await driver.cancel_turn()
            await asyncio.wait_for(task, timeout=5.0)
            await driver.terminate_session()
            await acp_client.close_all()

            # Child process must be dead (ProcessLookupError)
            await asyncio.sleep(0.1)
            with self.assertRaises(ProcessLookupError):
                os.kill(child_pid, 0)

            self.assertTrue(any(isinstance(e, FinishEvent) and e.status == "ERROR" for e in collected))

    async def test_cross_pool_quota_failover_and_shared_registry(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            acp_client = AcpClient(max_pool_size=2)
            driver = AcpAgentDriver(
                cwd=tmpdir,
                model="gemini-4-neon",
                fallback_models=["claude-sonnet-5-5-high", "claude-opus-4-6"],
                acp_cmd=[sys.executable, MOCK_ACP_SERVER],
                acp_client=acp_client,
                env={"MOCK_ACP_QUOTA_MODELS": "gemini-4-neon"},
            )
            try:
                await driver.start_session()
                original_sid = driver.conversation_id
                events = [ev async for ev in driver.send_prompt("Run integration fix")]

                self.assertEqual(driver.model, "claude-sonnet-5-5-high")
                self.assertEqual(driver.conversation_id, original_sid)
                self.assertTrue(any(isinstance(e, StatusUpdateEvent) and e.status == "model_fallback" for e in events))
                finishes = [e for e in events if isinstance(e, FinishEvent)]
                self.assertEqual(len(finishes), 1)
                self.assertEqual(finishes[0].status, "SUCCESS")
                self.assertIn("claude-sonnet-5-5-high", finishes[0].response)

                # Shared cross-pool exhaustion registry must be visible to both ACP and AntigravityDriver
                self.assertTrue(is_model_exhausted("gemini-4-neon"))
                self.assertTrue(agy_is_model_exhausted("gemini-4-neon"))

                # A fresh driver instantiated afterwards starts directly on healthy fallback model
                driver2 = AcpAgentDriver(
                    cwd=tmpdir,
                    model="gemini-4-neon",
                    fallback_models=["claude-sonnet-5-5-high"],
                    acp_cmd=[sys.executable, MOCK_ACP_SERVER],
                    acp_client=acp_client,
                )
                self.assertEqual(driver2.model, "claude-sonnet-5-5-high")
            finally:
                await driver.terminate_session()
                await acp_client.close_all()


if __name__ == "__main__":
    unittest.main()
