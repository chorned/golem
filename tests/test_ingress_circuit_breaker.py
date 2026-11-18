import unittest
from typing import Any, Dict, List
from unittest.mock import AsyncMock

from golem.calibration import CROSS_NODE_GROUNDING_RULES
from golem.ingress import (
    CHAINABLE_TOOLS,
    IngressGateway,
    run_conversational_turn,
    should_chain_tool,
)
from golem.mouth import BASE_CHIEF_OF_STAFF_INSTRUCTION
from golem.prompts import CROSS_NODE_GROUNDING_RULES as PROMPTS_GROUNDING_RULES
from golem.router import SessionRouter


class MockSlackClient:
    def __init__(self) -> None:
        self.posted_messages: List[Dict[str, Any]] = []
        self.reactions: List[Dict[str, Any]] = []

    async def chat_postMessage(self, **kwargs: Any) -> Dict[str, Any]:
        msg = {"ts": f"100.{len(self.posted_messages) + 1}", **kwargs}
        self.posted_messages.append(msg)
        return {"ok": True, "ts": msg["ts"], "message": msg}

    async def chat_update(self, **kwargs: Any) -> Dict[str, Any]:
        self.posted_messages.append({"updated": True, **kwargs})
        return {"ok": True, "ts": kwargs.get("ts", "100.1")}

    async def reactions_add(self, **kwargs: Any) -> Dict[str, Any]:
        self.reactions.append({"action": "add", **kwargs})
        return {"ok": True}

    async def reactions_remove(self, **kwargs: Any) -> Dict[str, Any]:
        self.reactions.append({"action": "remove", **kwargs})
        return {"ok": True}

    async def assistant_threads_setStatus(self, **kwargs: Any) -> Dict[str, Any]:
        return {"ok": True}


class TestIngressCircuitBreakerAndGrounding(unittest.IsolatedAsyncioTestCase):
    """
    Component 2 & Component 3 Verification:
    - Gateway circuit breaker halts multi-hop chaining on is_error, timed_out, or cancelled
    - Structured tool result context includes target_node, cwd (None when remote & unset), status, summary
    - Cross-node grounding directive is present in prompts.py, mouth.py, and synthesis directive
    """

    def test_should_chain_tool_trips_on_error_timeout_and_cancelled(self):
        """
        Spec 4.2: Simulate a tool call returning {"is_error": True, "error": "Timeout"}
        when CHAINABLE_TOOLS is active. Assert should_chain evaluates to False.
        """
        self.assertIn("dispatch_task", CHAINABLE_TOOLS)

        # Normal success chains
        self.assertTrue(
            should_chain_tool("dispatch_task", {"status": "SUCCESS", "output_tail": "ok"})
        )

        # Error dict without status key (exact spec payload)
        self.assertFalse(
            should_chain_tool("dispatch_task", {"is_error": True, "error": "Timeout"})
        )

        # Timed out flag
        self.assertFalse(
            should_chain_tool("dispatch_task", {"timed_out": True, "error": "Stream idle timeout"})
        )

        # Cancelled flag
        self.assertFalse(
            should_chain_tool("dispatch_task", {"cancelled": True, "status": "CANCELLED"})
        )

    async def test_gateway_circuit_breaker_halts_secondary_tool_call_on_timeout_error(self):
        """
        Spec 4.2 Integration Test:
        Simulate dispatch_task returning {"is_error": True, "error": "Timeout"} when CHAINABLE_TOOLS
        is active. Assert that should_chain evaluates to False, no secondary Hop 2 tool call
        (e.g. speculative git log probe) is invoked, and the error briefing is returned cleanly.
        """
        router = SessionRouter(driver_factory=lambda cwd: AsyncMock())
        gateway = IngressGateway(router=router, bot_user_id="U_GOLEM")
        client = MockSlackClient()
        session, _ = await router.get_or_create("C_CB", "500.1")
        session.force_mouth = True

        executed_tools: List[tuple] = []

        async def fake_execute_backstage_task(*args: Any, **kwargs: Any):
            task_desc = args[0] if args else kwargs.get("task_desc") or kwargs.get("task_description") or ""
            target_node = args[1] if len(args) > 1 else kwargs.get("target_node")
            target_cwd = args[2] if len(args) > 2 else kwargs.get("target_cwd")
            executed_tools.append(("dispatch_task", {"task_description": task_desc, "target_node": target_node, "cwd": target_cwd}))
            # Simulate exact spec failure payload on Hop 1
            return {"is_error": True, "error": "Timeout"}

        gateway._execute_backstage_task = fake_execute_backstage_task

        gemini_calls: List[Dict[str, Any]] = []

        async def fake_call_gemini_api(payload: Dict[str, Any], **kwargs: Any):
            gemini_calls.append(payload)
            if len(gemini_calls) == 1:
                # Hop 1: Mouth dispatches remote fix to desktop-pc
                return {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "functionCall": {
                                            "name": "dispatch_task",
                                            "args": {
                                                "task_description": "Diagnose and fix VS Code remote server mounts",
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
                # If the circuit breaker failed and allowed Hop 2 in mode=AUTO, the model might try a speculative probe.
                # Verify that the second Gemini call is Step 2 synthesis (mode=NONE) and NOT a Hop 2 chain (mode=AUTO).
                mode = (
                    payload.get("toolConfig", {})
                    .get("functionCallingConfig", {})
                    .get("mode")
                )
                self.assertEqual(
                    mode,
                    "NONE",
                    "Circuit breaker failed: Gateway invoked Hop 2 chaining (mode=AUTO) instead of Step 2 synthesis (mode=NONE)!",
                )
                return {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "text": "❌ *Remote Task Timed Out on `desktop-pc`:* The VS Code mount diagnosis timed out before completion."
                                    }
                                ]
                            }
                        }
                    ]
                }

        gateway._call_gemini_api = fake_call_gemini_api

        await gateway._run_mouth_turn(
            session=session,
            prompt="Fix VS Code remote server mounts on desktop-pc",
            client=client,
            channel="C_CB",
            thread_ts="500.1",
            ts="500.1",
            is_imessage=False,
        )

        # Assert only 1 tool call occurred (no secondary Hop 2 probe)
        self.assertEqual(len(executed_tools), 1)
        self.assertEqual(executed_tools[0][1]["target_node"], "desktop-pc")
        # Remote node without explicit cwd must NOT default to local hermes os.getcwd()
        self.assertIsNone(executed_tools[0][1]["cwd"])

        # Assert only 2 Gemini API calls total: Hop 1 + Step 2 Synthesis
        self.assertEqual(len(gemini_calls), 2)

        # Assert error briefing was posted cleanly
        self.assertTrue(len(client.posted_messages) >= 1)
        final_text = client.posted_messages[-1]["text"]
        self.assertIn("desktop-pc", final_text)
        self.assertIn("Timed Out", final_text)

    async def test_target_node_and_cwd_grounding_in_tool_result_and_synthesis(self):
        """
        Spec Component 3.1 & 3.2:
        Verify dispatch_task returns {"target_node": "desktop-pc", "cwd": None, "status": "SUCCESS", "summary": "..."}
        and that the synthesis prompt includes the cross-node grounding rule.
        """
        self.assertIn("target_node", CROSS_NODE_GROUNDING_RULES)
        self.assertEqual(CROSS_NODE_GROUNDING_RULES, PROMPTS_GROUNDING_RULES)
        self.assertIn("TARGET NODE & WORKSPACE CONTEXT GROUNDING", BASE_CHIEF_OF_STAFF_INSTRUCTION)
        self.assertIn("never cite local git status", BASE_CHIEF_OF_STAFF_INSTRUCTION)

        router = SessionRouter(driver_factory=lambda cwd: AsyncMock())
        gateway = IngressGateway(router=router, bot_user_id="U_GOLEM")
        session, _ = await router.get_or_create("C_GROUND", "600.1")

        async def fake_execute_backstage_task(*args: Any, **kwargs: Any):
            return {
                "target_node": kwargs.get("target_node"),
                "cwd": kwargs.get("target_cwd"),
                "status": "SUCCESS",
                "output_tail": "Updated systemd mount unit on desktop-pc",
            }

        gateway._execute_backstage_task = fake_execute_backstage_task

        res = await gateway._execute_tool_call(
            tool_name="dispatch_task",
            tool_args={"command": "systemctl daemon-reload", "target_node": "desktop-pc"},
            session=session,
        )

        self.assertEqual(res["target_node"], "desktop-pc")
        self.assertIsNone(res["cwd"])
        self.assertEqual(res["status"], "SUCCESS")
        self.assertIn("Updated systemd mount unit on desktop-pc", res["summary"])


if __name__ == "__main__":
    unittest.main()
