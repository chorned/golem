"""
Unit and integration tests for dispatch_subtasks, WebUI multi-agent identity collision fix,
out-of-band grounding from _active_hands, and Audiobookshelf read-only subtask scoping.
"""

import asyncio
import json
import socket
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from golem.ingress import (
    IngressGateway,
    DISPATCH_SUBTASKS_TOOL_DECLARATION,
    get_mouth_tools_declaration,
    execute_tool,
)
from golem.mouth import (
    MOUTH_TOOLS,
    BASE_CHIEF_OF_STAFF_INSTRUCTION,
    generate_mouth_response,
)
from golem.webui.server import WebUIServer
from golem.session import SessionHandle, SessionState


def _get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestWebUIIdentityCollisionFix(unittest.TestCase):
    """Task 1: Verify WebUI identity collision fix in WebUIServer."""

    def setUp(self):
        self.port = _get_free_port()
        self.webui = WebUIServer(host="127.0.0.1", port=self.port)

    def tearDown(self):
        if self.webui.is_running:
            asyncio.run(self.webui.stop())

    def test_distinct_pane_keys_on_same_node(self):
        """Workers on the same node with distinct pane_ids generate distinct registry keys."""
        k1 = self.webui._allocate_hand_key(pane_id="hand_CHO-155", node="oci-machine")
        self.webui._active_hands[k1] = {
            "pane_id": "hand_CHO-155",
            "node": "oci-machine",
            "herdr_pane": "hand_CHO-155",
            "status": "RUNNING",
        }

        k2 = self.webui._allocate_hand_key(pane_id="hand_CHO-156", node="oci-machine")
        self.webui._active_hands[k2] = {
            "pane_id": "hand_CHO-156",
            "node": "oci-machine",
            "herdr_pane": "hand_CHO-156",
            "status": "RUNNING",
        }

        self.assertNotEqual(k1, k2)
        self.assertEqual(k1, "hand_CHO-155")
        self.assertEqual(k2, "hand_CHO-156")
        self.assertEqual(len(self.webui._active_hands), 2)

    def test_card_retention_after_settle_until_parent_resolution(self):
        """Settled cards are retained in _active_hands until clear_settled_hands is called."""
        self.webui.register_active_hand(
            pane_id="hand_CHO-155",
            node="oci-machine",
            command="curl -s http://localhost:13378/api/libraries",
        )
        self.webui.register_active_hand(
            pane_id="hand_CHO-156",
            node="oci-machine",
            command="docker exec abs sqlite3 /config/abs.db",
        )

        self.assertEqual(len(self.webui._active_hands), 2)
        self.assertEqual(self.webui._active_hands["hand_CHO-155"]["status"], "RUNNING")
        self.assertEqual(self.webui._active_hands["hand_CHO-156"]["status"], "RUNNING")

        # Settle first hand
        self.webui.settle_active_hand("hand_CHO-155", exit_code=0, status="EXIT_0")
        self.assertIn("hand_CHO-155", self.webui._active_hands)
        self.assertEqual(self.webui._active_hands["hand_CHO-155"]["status"], "EXIT_0")

        # Settle second hand
        self.webui.settle_active_hand("hand_CHO-156", exit_code=0, status="EXIT_0")
        self.assertIn("hand_CHO-156", self.webui._active_hands)
        self.assertEqual(self.webui._active_hands["hand_CHO-156"]["status"], "EXIT_0")

        # Both cards retained side-by-side
        self.assertEqual(len(self.webui._active_hands), 2)

        # Clear settled hands upon parent task resolution
        cleared = self.webui.clear_settled_hands(parent_key="CHO-154")
        self.assertEqual(len(cleared), 2)
        self.assertEqual(len(self.webui._active_hands), 0)


class TestDispatchSubtasksTool(unittest.IsolatedAsyncioTestCase):
    """Task 2: Verify dispatch_subtasks schema, registration, parallel & sequential dispatch."""

    def setUp(self):
        self.port = _get_free_port()
        self.webui = WebUIServer(host="127.0.0.1", port=self.port)
        self.router = MagicMock()
        self.gateway = IngressGateway(router=self.router, webui_server=self.webui)

    def tearDown(self):
        if self.webui.is_running:
            asyncio.run(self.webui.stop())

    def test_dispatch_subtasks_tool_declaration_schema(self):
        """Verify tool schema matches requirements."""
        self.assertEqual(DISPATCH_SUBTASKS_TOOL_DECLARATION["name"], "dispatch_subtasks")
        props = DISPATCH_SUBTASKS_TOOL_DECLARATION["parameters"]["properties"]
        self.assertIn("parent_issue_key", props)
        self.assertIn("execution_mode", props)
        self.assertEqual(props["execution_mode"]["enum"], ["parallel", "sequential"])
        self.assertIn("subtasks", props)
        subtask_props = props["subtasks"]["items"]["properties"]
        self.assertIn("issue_key", subtask_props)
        self.assertIn("target_node", subtask_props)
        self.assertIn("role_name", subtask_props)
        self.assertIn("read_only", subtask_props)
        self.assertIn("task_brief", subtask_props)

        # In get_mouth_tools_declaration()
        mouth_decls = get_mouth_tools_declaration()
        all_funcs = []
        for d in mouth_decls:
            all_funcs.extend([f["name"] for f in d.get("functionDeclarations", [])])
        self.assertIn("dispatch_subtasks", all_funcs)

        # In MOUTH_TOOLS
        mouth_tool_names = [t["name"] for t in MOUTH_TOOLS]
        self.assertIn("dispatch_subtasks", mouth_tool_names)

    async def test_parallel_subtasks_dispatch_and_webui_cards(self):
        """Parallel execution spawns hands concurrently and populates distinct WebUI cards."""
        subtasks = [
            {
                "issue_key": "CHO-155",
                "target_node": "oci-machine",
                "role_name": "Series Inventory",
                "read_only": True,
                "task_brief": "Query local ABS REST API (curl -s http://localhost:13378/api/libraries/items)",
            },
            {
                "issue_key": "CHO-156",
                "target_node": "oci-machine",
                "role_name": "Episode Durations",
                "read_only": True,
                "task_brief": "Query ABS episode metadata and media durations",
            },
        ]

        # Dispatch via gateway._execute_backstage_task in parallel mode
        with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock) as mock_update, \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock) as mock_settle:

            acc = await self.gateway._execute_backstage_task(
                parent_issue_key="CHO-154",
                execution_mode="parallel",
                subtasks=subtasks,
            )

            # Both cards should exist and be retained in _active_hands
            self.assertEqual(len(self.webui._active_hands), 2)
            self.assertIn("hand_CHO-155", self.webui._active_hands)
            self.assertIn("hand_CHO-156", self.webui._active_hands)
            self.assertEqual(self.webui._active_hands["hand_CHO-155"]["status"], "EXIT_0")
            self.assertEqual(self.webui._active_hands["hand_CHO-156"]["status"], "EXIT_0")

            # Check linear bridge updates
            self.assertEqual(mock_update.call_count, 2)
            self.assertEqual(mock_settle.call_count, 2)

            self.assertEqual(acc.turn_status, "SUCCESS")
            full_out = acc.get_full_output()
            self.assertIn("CHO-155", full_out)
            self.assertIn("CHO-156", full_out)

    async def test_sequential_subtasks_dispatch(self):
        """Sequential execution runs subtasks one by one, keeping finished cards retained."""
        subtasks = [
            {
                "issue_key": "CHO-155",
                "target_node": "oci-machine",
                "role_name": "Series Inventory",
                "read_only": True,
                "task_brief": "Task 1 sequential",
            },
            {
                "issue_key": "CHO-156",
                "target_node": "oci-machine",
                "role_name": "Episode Durations",
                "read_only": True,
                "task_brief": "Task 2 sequential",
            },
        ]

        with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock):

            acc = await self.gateway._execute_backstage_task(
                parent_issue_key="CHO-154",
                execution_mode="sequential",
                subtasks=subtasks,
            )

            self.assertEqual(len(self.webui._active_hands), 2)
            self.assertEqual(self.webui._active_hands["hand_CHO-155"]["status"], "EXIT_0")
            self.assertEqual(self.webui._active_hands["hand_CHO-156"]["status"], "EXIT_0")
            self.assertEqual(acc.turn_status, "SUCCESS")

    async def test_execute_tool_dispatch_subtasks(self):
        """Verify execute_tool routes dispatch_subtasks properly."""
        subtasks = [
            {
                "issue_key": "CHO-155",
                "target_node": "oci-machine",
                "role_name": "Series Inventory",
                "read_only": True,
                "task_brief": "Query ABS items",
            }
        ]

        with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock):

            res = await self.gateway._execute_tool_call(
                tool_name="dispatch_subtasks",
                tool_args={
                    "parent_issue_key": "CHO-154",
                    "execution_mode": "parallel",
                    "subtasks": subtasks,
                },
            )
            self.assertIn("status", res)
            self.assertEqual(res["status"], "SUCCESS")


class TestOutOfBandGrounding(unittest.IsolatedAsyncioTestCase):
    """Task 3: Ground the Out-of-Band Reactor from webui_server._active_hands."""

    async def test_out_of_band_empty_registry_grounding(self):
        """When no workers are active, registry state is explicitly [Active Workers: 0 (None running)]."""
        port = _get_free_port()
        webui = WebUIServer(host="127.0.0.1", port=port)
        session = SessionHandle(session_id="test_session", channel="C_TEST", thread_ts="T_123")
        session.harness = MagicMock()
        session.harness.webui_server = webui

        # Empty active hands
        with patch("golem.session.generate_mouth_response", new_callable=AsyncMock) as mock_mouth:
            mock_mouth.return_value = "No workers running right now."
            events = []
            async for ev in session._stream_out_of_band_impl("What is the status?"):
                events.append(ev)

            # Check that generate_mouth_response was called with worker_registry_state
            mock_mouth.assert_called_once()
            _, kwargs = mock_mouth.call_args
            state_header = kwargs.get("worker_registry_state", "")
            self.assertIn("[CURRENT WORKER REGISTRY STATE]", state_header)
            self.assertIn("Active Workers: 0 (None running)", state_header)

    async def test_out_of_band_active_registry_grounding(self):
        """When workers are active, registry state lists each worker, node, and status."""
        port = _get_free_port()
        webui = WebUIServer(host="127.0.0.1", port=port)
        webui.register_active_hand(
            pane_id="hand_CHO-155",
            node="oci-machine",
            command="curl -s http://localhost:13378/api/libraries",
        )
        webui.register_active_hand(
            pane_id="hand_CHO-156",
            node="oci-machine",
            command="docker exec abs sqlite3 /config/abs.db",
        )

        session = SessionHandle(session_id="test_session", channel="C_TEST", thread_ts="T_123")
        session.harness = MagicMock()
        session.harness.webui_server = webui

        with patch("golem.session.generate_mouth_response", new_callable=AsyncMock) as mock_mouth:
            mock_mouth.return_value = "Hand 1 and Hand 2 are currently active on oci-machine."
            events = []
            async for ev in session._stream_out_of_band_impl("What is the status?"):
                events.append(ev)

            mock_mouth.assert_called_once()
            _, kwargs = mock_mouth.call_args
            state_header = kwargs.get("worker_registry_state", "")
            self.assertIn("[CURRENT WORKER REGISTRY STATE]", state_header)
            self.assertIn("Active Workers: 2", state_header)
            self.assertIn("hand_CHO-155: RUNNING (Node: oci-machine)", state_header)
            self.assertIn("hand_CHO-156: RUNNING (Node: oci-machine)", state_header)


class TestAudiobookshelfReadOnlyScope(unittest.TestCase):
    """Task 4: Clarify Audiobookshelf subtask scopes in mouth instruction."""

    def test_abs_instruction_includes_read_only_rules(self):
        """Instruction explicitly instructs read-only scoping for Hand 1 and Hand 2 on oci-machine."""
        self.assertNotIn("CHO-155", BASE_CHIEF_OF_STAFF_INSTRUCTION)
        self.assertNotIn("CHO-156", BASE_CHIEF_OF_STAFF_INSTRUCTION)
        self.assertIn("read_only: true", BASE_CHIEF_OF_STAFF_INSTRUCTION)
        self.assertIn("http://localhost:13378/api/libraries", BASE_CHIEF_OF_STAFF_INSTRUCTION)
        self.assertIn("oci-machine", BASE_CHIEF_OF_STAFF_INSTRUCTION)


class TestSharedSessionHandStreamLock(unittest.IsolatedAsyncioTestCase):
    """Verify shared-session _spawn_hand serializes _stream_backstage_events via _hand_stream_lock."""

    async def test_shared_session_serializes_stream_backstage_events(self):
        gateway = IngressGateway()
        session = SessionHandle(session_id="shared_sess", channel="C_TEST", thread_ts="T_123")

        concurrent_streams = 0
        max_concurrent_streams = 0
        recorded_prompts = []

        async def fake_stream_backstage_events(sess, prompt):
            nonlocal concurrent_streams, max_concurrent_streams
            recorded_prompts.append(prompt)
            concurrent_streams += 1
            if concurrent_streams > max_concurrent_streams:
                max_concurrent_streams = concurrent_streams
            await asyncio.sleep(0.05)
            concurrent_streams -= 1
            from golem.events import FinishEvent
            yield FinishEvent(status="SUCCESS", response=f"Finished {prompt[:20]}")

        gateway._stream_backstage_events = fake_stream_backstage_events

        task1 = {
            "issue_key": "CHO-101",
            "task_brief": "Task 1 command",
            "target_node": "localhost",
        }
        task2 = {
            "issue_key": "CHO-102",
            "task_brief": "Task 2 command",
            "target_node": "localhost",
        }

        with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock), \
             patch("golem.ingress.set_assistant_status", new_callable=AsyncMock) as mock_status:

            results = await asyncio.gather(
                gateway._spawn_hand(task1, session=session, client=MagicMock(), channel="C_TEST", thread_ts="T_123"),
                gateway._spawn_hand(task2, session=session, client=MagicMock(), channel="C_TEST", thread_ts="T_123"),
            )

            # Both succeeded
            self.assertEqual(results[0].turn_status, "SUCCESS")
            self.assertEqual(results[1].turn_status, "SUCCESS")

            # Max concurrent streams must be exactly 1 (serialized via _hand_stream_lock)
            self.assertEqual(max_concurrent_streams, 1)

            # Linear and Iron Law guardrails must be present in the task prompt sent to runner
            self.assertEqual(len(recorded_prompts), 2)
            self.assertIn("[LINEAR GUARDRAIL: NEVER call Linear GraphQL APIs", recorded_prompts[0])
            self.assertIn("[LINEAR GUARDRAIL: NEVER call Linear GraphQL APIs", recorded_prompts[1])
            self.assertIn("[IRON LAW OF EXTERNAL INTEGRATIONS — NO SILENT MOCKS", recorded_prompts[0])
            self.assertIn("[IRON LAW OF EXTERNAL INTEGRATIONS — NO SILENT MOCKS", recorded_prompts[1])

            # Slack assistant status was called for each hand
            self.assertEqual(mock_status.call_count, 2)


class TestLinearTicketsRoadmapAndHydration(unittest.IsolatedAsyncioTestCase):
    """Verify thread-sovereign Linear roadmap prompt injection and explicit subtask hydration without cross-thread hijacking."""

    def setUp(self):
        self.gateway = IngressGateway()

    async def test_load_linear_notes_block_surfaces_active_roadmap(self):
        from golem.ingress import _THREAD_PLAN_CACHE
        thread_ref = "C_CHAN_123:T_ALERT_456"

        tickets = [
            {
                "identifier": "CHO-214",
                "title": "Audiobookshelf podcasts audit",
                "state": {"name": "In Progress"},
                "subtasks": [
                    {
                        "identifier": "CHO-215",
                        "title": "[1/2] Inventory podcast series",
                        "description": "Inspect REST API",
                        "settled": True,
                    },
                    {
                        "identifier": "CHO-216",
                        "title": "[2/2] Extract episode durations",
                        "description": "Calculate media lengths",
                        "settled": False,
                    },
                ],
            }
        ]

        _THREAD_PLAN_CACHE[thread_ref] = {"linear_tickets_context": tickets}
        try:
            block = await self.gateway._load_linear_notes_block(thread_ref)
            self.assertIn("[THREAD LINEAR PROJECT CONTEXT & RUNTIME TELEMETRY]", block)
            self.assertIn("CHO-214", block)
            self.assertIn("CHO-216", block)
            # Settled subtask CHO-215 must not be listed under Uncompleted Subtasks
            self.assertNotIn("CHO-215", block)
            # Coercive CRITICAL DIRECTIVE must not be present
            self.assertNotIn("CRITICAL DIRECTIVE:", block)
        finally:
            _THREAD_PLAN_CACHE.pop(thread_ref, None)

    async def test_no_cross_thread_hijacking_from_unrelated_ticket_threads(self):
        """
        Regression test for Bug #1 (CHO-197 vs CHO-207):
        An alert or context in thread T_207 (or legacy channel latest_linear_alert) must NEVER leak
        into thread T_197 when loading Linear notes or hydrating subtasks.
        """
        from golem.ingress import _THREAD_PLAN_CACHE
        heb_thread = "C_CHAN_123:T_HEB_197"
        goat_thread = "C_CHAN_123:T_GOAT_207"
        legacy_global_key = "C_CHAN_123:latest_linear_alert"

        goat_tickets = [
            {
                "identifier": "CHO-207",
                "title": "Project GOAT-GOTY",
                "state": {"name": "In Progress"},
                "subtasks": [
                    {"identifier": "CHO-208", "title": "Subtask 1", "settled": False},
                    {"identifier": "CHO-209", "title": "Subtask 2", "settled": False},
                ],
            }
        ]
        _THREAD_PLAN_CACHE[goat_thread] = {"linear_tickets_context": goat_tickets}
        _THREAD_PLAN_CACHE[legacy_global_key] = {"linear_tickets_context": goat_tickets}
        try:
            # 1. Loading Linear notes in HEB thread must NOT pull in CHO-207
            heb_block = await self.gateway._load_linear_notes_block(heb_thread)
            self.assertNotIn("CHO-207", heb_block)
            self.assertNotIn("CHO-208", heb_block)

            # 2. Hydrating subtasks in HEB thread must NOT pull in CHO-207
            parent_key, hydrated = self.gateway._hydrate_subtasks_from_linear_context(
                thread_ref=heb_thread,
                channel="C_CHAN_123",
                parent_key=None,
                subtasks_list=[],
            )
            self.assertIsNone(parent_key)
            self.assertEqual(hydrated, [])
        finally:
            _THREAD_PLAN_CACHE.pop(goat_thread, None)
            _THREAD_PLAN_CACHE.pop(legacy_global_key, None)

    async def test_hydrate_subtasks_from_linear_context(self):
        from golem.ingress import _THREAD_PLAN_CACHE
        thread_ref = "C_CHAN_123:T_ALERT_789"

        tickets = [
            {
                "identifier": "CHO-214",
                "title": "Audiobookshelf audit",
                "state": {"name": "In Progress"},
                "subtasks": [
                    {
                        "identifier": "CHO-215",
                        "title": "[1/2] Task A",
                        "settled": True,
                    },
                    {
                        "identifier": "CHO-216",
                        "title": "[2/2] Task B",
                        "description": "Extract lengths",
                        "settled": False,
                    },
                ],
            }
        ]

        _THREAD_PLAN_CACHE[thread_ref] = {"linear_tickets_context": tickets}
        try:
            # Model called dispatch_subtasks with empty subtasks list in the CHO-214 thread
            parent_key, hydrated = self.gateway._hydrate_subtasks_from_linear_context(
                thread_ref=thread_ref,
                channel="C_CHAN_123",
                parent_key="CHO-214",
                subtasks_list=[],
            )

            self.assertEqual(parent_key, "CHO-214")
            self.assertEqual(len(hydrated), 1)
            self.assertEqual(hydrated[0]["issue_key"], "CHO-216")
            self.assertEqual(hydrated[0]["parent_key"], "CHO-214")
            self.assertEqual(hydrated[0]["task_brief"], "Extract lengths")
        finally:
            _THREAD_PLAN_CACHE.pop(thread_ref, None)

    async def test_sequential_subtasks_rotate_conversation_and_inject_distilled_handoff(self):
        from golem.protocol import FinishEvent

        class DummyAdapter:
            def __init__(self):
                self.conversation_id = "conv-subtask-1"

        session = MagicMock()
        session.adapter = DummyAdapter()
        session._hand_stream_lock = asyncio.Lock()

        recorded_prompts = []
        recorded_conv_ids_at_start = []

        async def fake_stream_events(sess, prompt):
            recorded_conv_ids_at_start.append(sess.adapter.conversation_id)
            recorded_prompts.append(prompt)
            if sess.adapter.conversation_id is None:
                sess.adapter.conversation_id = "conv-subtask-2"
            yield FinishEvent(status="SUCCESS", response=f"Completed {len(recorded_prompts)} with key findings XYZ.")

        self.gateway._stream_backstage_events = fake_stream_events
        subtasks = [
            {"issue_key": "CHO-301", "task_brief": "Step 1: Audit schema", "target_node": "localhost"},
            {"issue_key": "CHO-302", "task_brief": "Step 2: Apply migration", "target_node": "localhost"},
        ]
        with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock):
            await self.gateway._execute_backstage_task(
                subtasks=subtasks,
                execution_mode="sequential",
                parent_issue_key="CHO-300",
                session=session,
            )

        self.assertEqual(len(recorded_prompts), 2)
        # Subtask 1 starts on existing conv-subtask-1; Subtask 2 rotates conversation_id to None before starting
        self.assertEqual(recorded_conv_ids_at_start[0], "conv-subtask-1")
        self.assertIsNone(recorded_conv_ids_at_start[1])
        # Subtask 2 prompt is seeded with Subtask 1's distilled settlement handoff
        self.assertIn("[Prior Subtask Settlement Handoff]", recorded_prompts[1])
        self.assertIn("CHO-301", recorded_prompts[1])
        self.assertIn("Completed 1 with key findings XYZ.", recorded_prompts[1])


class TestPlannedCurrentPastHandLifecycle(unittest.IsolatedAsyncioTestCase):
    """Verify PLANNED -> QUEUED -> RUNNING -> EXIT_0 lifecycle and get_executing_hands exclusion."""

    def setUp(self):
        self.port = _get_free_port()
        self.webui = WebUIServer(host="127.0.0.1", port=self.port)
        self.gateway = IngressGateway(webui_server=self.webui)

    def tearDown(self):
        if self.webui.is_running:
            asyncio.run(self.webui.stop())

    async def test_plan_task_with_subtasks_preregisters_planned_hands_excluded_from_executing(self):
        """plan_task_with_subtasks immediately populates PLANNED hand cards that are excluded from get_executing_hands."""
        fake_plan = {
            "parent": {"identifier": "CHO-647", "url": "https://linear.app/issue/CHO-647"},
            "subtasks": [
                {"identifier": "CHO-648", "title": "[1/3] Phase 2a: WASM Engine & Asset Mount"},
                {"identifier": "CHO-649", "title": "[2/3] Phase 2b: ScummVM Initialization & Boot"},
                {"identifier": "CHO-650", "title": "[3/3] Phase 2c: Verification & Screenshot"},
            ],
        }
        with patch("golem.linear_bridge.LinearBridge.create_plan_with_subtasks", new_callable=AsyncMock) as mock_plan:
            mock_plan.return_value = fake_plan
            res = await self.gateway._execute_tool_call(
                tool_name="plan_task_with_subtasks",
                tool_args={
                    "parent_title": "Execute Phase 2 for CHO-643",
                    "parent_description": "ScummVM WASM integration",
                    "subtasks": [
                        {"title": "Phase 2a"},
                        {"title": "Phase 2b"},
                        {"title": "Phase 2c"},
                    ],
                },
            )
            self.assertEqual(res["status"], "PLAN_CREATED")

        # All 3 planned hands are visible in _active_hands
        self.assertIn("hand_CHO-648", self.webui._active_hands)
        self.assertIn("hand_CHO-649", self.webui._active_hands)
        self.assertIn("hand_CHO-650", self.webui._active_hands)
        self.assertEqual(self.webui._active_hands["hand_CHO-648"]["status"], "PLANNED")
        self.assertEqual(self.webui._active_hands["hand_CHO-649"]["status"], "PLANNED")
        self.assertEqual(self.webui._active_hands["hand_CHO-650"]["status"], "PLANNED")

        # None of the PLANNED hands are treated as executing by The Eyes / Nose
        self.assertEqual(len(self.webui.get_executing_hands()), 0)

        # When CHO-648 transitions to RUNNING via single dispatch_task, it upgrades hand_CHO-648 in-place
        session = SessionHandle(session_id="sess_647", channel="C_TEST", thread_ts="1774901928.392839")
        from golem.protocol import FinishEvent

        observed_mid_run_states = {}

        async def fake_stream(sess, prompt):
            observed_mid_run_states["CHO-648"] = self.webui._active_hands["hand_CHO-648"]["status"]
            observed_mid_run_states["CHO-649"] = self.webui._active_hands["hand_CHO-649"]["status"]
            observed_mid_run_states["CHO-650"] = self.webui._active_hands["hand_CHO-650"]["status"]
            observed_mid_run_states["executing_keys"] = list(self.webui.get_executing_hands().keys())
            yield FinishEvent(status="SUCCESS", response="Phase 2a complete")

        self.gateway._stream_backstage_events = fake_stream
        with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock):
            await self.gateway._execute_backstage_task(
                "Execute CHO-648 Phase 2a",
                "localhost",
                "/tmp",
                session=session,
                subtask_issue_id="CHO-648",
            )

        # Mid-run: CHO-648 was RUNNING while CHO-649 & CHO-650 remained PLANNED
        self.assertEqual(observed_mid_run_states["CHO-648"], "RUNNING")
        self.assertEqual(observed_mid_run_states["CHO-649"], "PLANNED")
        self.assertEqual(observed_mid_run_states["CHO-650"], "PLANNED")
        self.assertEqual(observed_mid_run_states["executing_keys"], ["hand_CHO-648"])

        # Post-run: CHO-648 is retained as EXIT_0 (past hand) with settled_at recorded, while 649 & 650 remain PLANNED
        self.assertEqual(self.webui._active_hands["hand_CHO-648"]["status"], "EXIT_0")
        self.assertIsNotNone(self.webui._active_hands["hand_CHO-648"].get("settled_at"))
        self.assertEqual(self.webui._active_hands["hand_CHO-649"]["status"], "PLANNED")
        self.assertEqual(self.webui._active_hands["hand_CHO-650"]["status"], "PLANNED")


if __name__ == "__main__":
    unittest.main()

