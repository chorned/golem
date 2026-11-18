import asyncio
import unittest
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock

from golem.protocol import TextDeltaEvent, ToolEndEvent, ToolStartEvent
from golem.ingress import (
    SALVAGE_WARNING_PREFIX,
    IngressGateway,
    salvage_buffer_from_transcript,
)
from golem.router import SessionRouter


class MockSlackClient:
    def __init__(self) -> None:
        self.posted_messages: List[Dict[str, Any]] = []
        self.reactions: List[Dict[str, Any]] = []

    async def chat_postMessage(self, **kwargs: Any) -> Dict[str, Any]:
        msg = {"ts": f"200.{len(self.posted_messages) + 1}", **kwargs}
        self.posted_messages.append(msg)
        return {"ok": True, "ts": msg["ts"], "message": msg}

    async def chat_update(self, **kwargs: Any) -> Dict[str, Any]:
        self.posted_messages.append({"updated": True, **kwargs})
        return {"ok": True, "ts": kwargs.get("ts", "200.1")}

    async def reactions_add(self, **kwargs: Any) -> Dict[str, Any]:
        self.reactions.append({"action": "add", **kwargs})
        return {"ok": True}

    async def reactions_remove(self, **kwargs: Any) -> Dict[str, Any]:
        self.reactions.append({"action": "remove", **kwargs})
        return {"ok": True}

    async def assistant_threads_setStatus(self, **kwargs: Any) -> Dict[str, Any]:
        return {"ok": True}


class TestCancellationAndTranscriptSalvage(unittest.IsolatedAsyncioTestCase):
    """
    Spec 4.3 Verification:
    Trigger a cancellation on a running task with populated logs / milestones.
    Verify the gateway injects `cancelled: True`, halts multi-hop chaining, and emits
    the partial transcript rather than falling back to an ungrounded probe.
    """

    async def test_salvage_buffer_from_herdr_task_log(self):
        """Verify salvage_buffer_from_transcript reads /tmp/herdr_tasks/<task_id>.log."""
        task_id = "test_salvage_task_991"
        log_dir = Path("/tmp/herdr_tasks")
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / f"{task_id}.log"
        log_file.write_text(
            "Step 1: Checked remote fstab on desktop-pc\n"
            "Step 2: Remounted /mnt/wslg with correct uid=1000\n",
            encoding="utf-8",
        )
        try:
            salvaged = salvage_buffer_from_transcript(task_id=task_id)
            self.assertTrue(salvaged.startswith(SALVAGE_WARNING_PREFIX))
            self.assertIn("Step 1: Checked remote fstab on desktop-pc", salvaged)
            self.assertIn("Step 2: Remounted /mnt/wslg", salvaged)
        finally:
            if log_file.exists():
                log_file.unlink()

    async def test_cancellation_mid_stream_salvages_partial_transcript_and_halts_chaining(self):
        """
        Spec 4.3 Integration Test:
        Start a backstage task that emits partial milestones and then hangs.
        Trigger session cancellation (simulating SessionRouter inactivity reaper or user cancellation)
        while populated logs exist.
        Verify:
        1. `cancelled: True` is injected into the tool response payload.
        2. Multi-hop chaining is halted immediately (no Hop 2 ungrounded git log probe).
        3. The gateway emits the salvaged partial transcript in the executive briefing.
        """
        router = SessionRouter(driver_factory=lambda cwd: AsyncMock())
        gateway = IngressGateway(router=router, bot_user_id="U_GOLEM")
        client = MockSlackClient()
        session, _ = await router.get_or_create("C_CANCEL", "700.1")
        session.force_mouth = True

        # Populate a task log on disk as well as streaming events
        log_dir = Path("/tmp/herdr_tasks")
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / f"{session.session_id}.log"
        log_file.write_text(
            "[desktop-pc] Updated /etc/systemd/system/vscode-mount.service\n"
            "[desktop-pc] systemctl enable --now vscode-mount.service -> exit 0\n",
            encoding="utf-8",
        )

        stream_started = asyncio.Event()

        async def fake_stream_backstage_events(sess: Any, task_desc: str):
            yield ToolStartEvent(
                tool_name="run_command",
                parameters={"command": "ssh desktop-pc systemctl status vscode-mount.service"},
            )
            yield ToolEndEvent(
                tool_name="run_command",
                output="active (mounted) since Thu 2026-10-29",
            )
            yield TextDeltaEvent(
                text_delta="Verified systemd mount unit is active on desktop-pc."
            )
            stream_started.set()
            # Simulate a backgrounded child process keeping stream open until cancelled
            await asyncio.sleep(60.0)

        gateway._stream_backstage_events = fake_stream_backstage_events

        captured_synthesis_payloads: List[Dict[str, Any]] = []
        gemini_calls = 0

        async def fake_call_gemini_api(payload: Dict[str, Any], **kwargs: Any):
            nonlocal gemini_calls
            gemini_calls += 1
            if gemini_calls == 1:
                return {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "functionCall": {
                                            "name": "dispatch_task",
                                            "args": {
                                                "task_description": "Fix VS Code mounts on desktop-pc",
                                                "target_node": "desktop-pc",
                                            },
                                        }
                                    }
                                ]
                            }
                        }
                    ]
                }
            else:
                captured_synthesis_payloads.append(payload)
                # Extract functionResponse content sent to Step 2 synthesis
                contents = payload.get("contents", [])
                fn_resp_content = {}
                for msg in contents:
                    for part in msg.get("parts", []):
                        if "functionResponse" in part:
                            fn_resp_content = (
                                part["functionResponse"]
                                .get("response", {})
                                .get("content", {})
                            )
                output_tail = fn_resp_content.get("output_tail", "")
                return {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "text": f"⚠️ *Task Cancelled Mid-Stream on `desktop-pc`:*\n{output_tail}"
                                    }
                                ]
                            }
                        }
                    ]
                }

        gateway._call_gemini_api = fake_call_gemini_api

        async def trigger_cancellation_once_started():
            await asyncio.wait_for(stream_started.wait(), timeout=2.0)
            await asyncio.sleep(0.05)
            await session.close(reason="inactivity_timeout")

        try:
            cancel_trigger = asyncio.create_task(trigger_cancellation_once_started())
            await asyncio.wait_for(
                gateway._run_mouth_turn(
                    session=session,
                    prompt="Diagnose and fix VS Code remote server mounts on desktop-pc",
                    client=client,
                    channel="C_CANCEL",
                    thread_ts="700.1",
                    ts="700.1",
                    is_imessage=False,
                ),
                timeout=5.0,
            )
            await cancel_trigger

            # Verify no Hop 2 tool chaining occurred: only Hop 1 + Step 2 Synthesis (mode=NONE)
            self.assertEqual(gemini_calls, 2)
            self.assertEqual(len(captured_synthesis_payloads), 1)
            synth_mode = (
                captured_synthesis_payloads[0]
                .get("toolConfig", {})
                .get("functionCallingConfig", {})
                .get("mode")
            )
            self.assertEqual(synth_mode, "NONE")

            # Inspect the functionResponse payload passed to Step 2 synthesis
            fn_resp_content = None
            for msg in captured_synthesis_payloads[0].get("contents", []):
                for part in msg.get("parts", []):
                    if "functionResponse" in part:
                        fn_resp_content = (
                            part["functionResponse"]
                            .get("response", {})
                            .get("content", {})
                        )
            self.assertIsNotNone(fn_resp_content)
            assert fn_resp_content is not None
            self.assertTrue(fn_resp_content.get("cancelled"), "Expected cancelled=True in tool response")
            self.assertTrue(fn_resp_content.get("timed_out"), "Expected timed_out=True on inactivity_timeout")
            self.assertTrue(fn_resp_content.get("is_error"), "Expected is_error=True on cancellation")
            self.assertEqual(fn_resp_content.get("target_node"), "desktop-pc")
            self.assertIsNone(fn_resp_content.get("cwd"))

            # Verify salvaged partial transcript is present in both tool response and final Slack briefing
            salvaged_tail = fn_resp_content.get("output_tail", "")
            self.assertIn(SALVAGE_WARNING_PREFIX.strip(), salvaged_tail)
            self.assertIn("Verified systemd mount unit is active on desktop-pc", salvaged_tail)
            self.assertIn("vscode-mount.service", salvaged_tail)

            self.assertTrue(len(client.posted_messages) >= 1)
            final_briefing = client.posted_messages[-1]["text"]
            self.assertIn("Task timed out / was cancelled mid-stream. Partial output captured before hang:", final_briefing)
            self.assertIn("desktop-pc", final_briefing)
        finally:
            if log_file.exists():
                log_file.unlink()


if __name__ == "__main__":
    unittest.main()
