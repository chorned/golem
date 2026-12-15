#!/usr/bin/env python3
"""
tests/test_webui_activity_view.py
Comprehensive Unit, Integration & Mock-CDP E2E Suite for the Option 6 WebUI Overhaul:
Interactive `Activity View` Cockpit (:8765) — Linear CHO-1059 (CHO-1060..CHO-1063).

Validates:
1. Dashboard Approvals Queue & SQLite WAL Future Wakeup (`GET/POST /api/approvals`, `/resolve`),
   principal ownership enforcement (`403 principal_mismatch`), and `execute_gated_mutation` E2E.
2. Mid-Flight Hand Steering (`POST /api/hands/{id}/steer` -> `SessionHandle.pending_steering_notes`),
   PTY Blocker Input (`/input`), OS `SIGSTOP`/`SIGCONT` Pause/Resume (`/pause`, `/resume`),
   Clear Settled (`/api/hands/clear_settled`), and Manual Nose Sniff (`/api/nose/sniff`).
3. 1 FPS Chrome CDP Browser Mirror (`golem/webui/cdp_mirror.py`) against a real local aiohttp
   JSON-RPC + WebSocket CDP server: tab discovery, SHA-256 frame delta hash-gating (0 redundant frames),
   human 2FA takeover click/type/key/navigate/reload actions, XSS/scheme guardrails, and Simulator parity.
4. Unified SQLite Activity & Proof Artifact Ledger (`GET /api/activity`) and Tactile Textile /
   Felt Appliqué aesthetics + `webui_links.txt` navigation links across `/` and `/wiki`.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Tuple

import aiohttp
from aiohttp import web

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from golem.approvals import ApprovalGate, execute_gated_mutation
from golem.outbox import OutboxManager
from golem.state import TaskLedger
from golem.webui.cdp_mirror import is_safe_navigation_url
from golem.webui.server import WebUIServer


def _get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _read_sse_until(resp: aiohttp.ClientResponse, event_name: str, timeout: float = 3.0) -> Any:
    """Read SSE stream until `event_name` arrives and return parsed JSON payload."""
    cur_event = ""
    data_lines: List[str] = []

    async def _consume() -> Any:
        nonlocal cur_event
        async for raw in resp.content:
            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if line.startswith(":"):
                continue
            if line.startswith("event: "):
                cur_event = line[7:].strip()
            elif line.startswith("data: "):
                data_lines.append(line[6:])
            elif line == "" and data_lines:
                joined = "\n".join(data_lines)
                data_lines.clear()
                if cur_event == event_name:
                    return json.loads(joined)

    return await asyncio.wait_for(_consume(), timeout=timeout)


class _DummySession:
    def __init__(self, session_id: str, channel: str, thread_ts: str) -> None:
        self.session_id = session_id
        self.channel = channel
        self.thread_ts = thread_ts
        self.pending_steering_notes: List[str] = []
        self._active_backstage_hand: Dict[str, Any] = {}


class _DummyRouter:
    def __init__(self) -> None:
        self.sessions: Dict[str, _DummySession] = {}


class TestActivityViewApprovalsAndGate(unittest.IsolatedAsyncioTestCase):
    """Verify WebUI ApprovalGate listing, SSE push, principal enforcement, and Future wakeup."""

    async def asyncSetUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmpdir.name, "tasks.db")
        self.outbox_dir = Path(self._tmpdir.name) / "outbox"
        self.ledger = TaskLedger(db_path=self.db_path)
        self.gate = ApprovalGate(ledger=self.ledger)
        self.outbox = OutboxManager(root_dir=self.outbox_dir)

        self.port = _get_free_port()
        self.server = WebUIServer(host="127.0.0.1", port=self.port)
        self.server.task_ledger = self.ledger
        self.server.approval_gate = self.gate
        await self.server.start()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.http = aiohttp.ClientSession()

    async def asyncTearDown(self) -> None:
        await self.http.close()
        await self.server.stop()
        self._tmpdir.cleanup()

    async def test_webui_approval_wakes_gated_mutation_and_streams_sse(self) -> None:
        """Approving a pending gate via POST /api/approvals/{id}/resolve wakes execute_gated_mutation."""
        async with self.http.get(f"{self.base_url}/events") as sse_resp:
            await _read_sse_until(sse_resp, "connected")

            mutated_calls: List[Dict[str, Any]] = []

            async def mutator(payload: Dict[str, Any]) -> Dict[str, Any]:
                mutated_calls.append(payload)
                return {"deployed": True, "env": payload["env"]}

            async def verifier(m_res: Dict[str, Any], payload: Dict[str, Any]) -> Dict[str, Any]:
                return {"verified": m_res["deployed"], "http_200": True}

            mutation_task = asyncio.create_task(
                execute_gated_mutation(
                    action_summary="Deploy nginx ingress config on oci-machine",
                    payload={"env": "prod", "host": "oci-machine"},
                    mutator_fn=mutator,
                    verifier_fn=verifier,
                    channel="C_OPS",
                    thread_ts="1700000.123",
                    principal_id="carl",
                    task_id="task_deploy_1",
                    gate=self.gate,
                    outbox=self.outbox,
                )
            )

            # 1. SSE immediately receives approval_requested
            req_ev = await _read_sse_until(sse_resp, "approval_requested")
            aid = req_ev["approval_id"]
            self.assertEqual(req_ev["principal_id"], "carl")
            self.assertEqual(req_ev["status"], "pending")
            self.assertIsNotNone(req_ev["remaining_seconds"])

            # 2. GET /api/approvals and GET /api/status reflect pending item
            async with self.http.get(f"{self.base_url}/api/approvals?status=pending") as r_list:
                self.assertEqual(r_list.status, 200)
                list_data = await r_list.json()
                self.assertEqual(list_data["pending_count"], 1)
                self.assertEqual(list_data["approvals"][0]["approval_id"], aid)

            async with self.http.get(f"{self.base_url}/api/status") as r_st:
                st_data = await r_st.json()
                self.assertEqual(st_data["approvals"]["pending_count"], 1)

            # 3. Cross-principal resolution is blocked with HTTP 403
            async with self.http.post(
                f"{self.base_url}/api/approvals/{aid}/resolve",
                json={"decision": "approved", "principal_id": "intruder"},
            ) as r_bad:
                self.assertEqual(r_bad.status, 403)
                bad_data = await r_bad.json()
                self.assertFalse(bad_data["ok"])
                self.assertEqual(bad_data["reason"], "principal_mismatch")

            self.assertEqual(len(mutated_calls), 0)

            # 4. Owner approval via WebUI succeeds and wakes mutation_task
            async with self.http.post(
                f"{self.base_url}/api/approvals/{aid}/resolve",
                json={"decision": "approved"},
            ) as r_ok:
                self.assertEqual(r_ok.status, 200)
                ok_data = await r_ok.json()
                self.assertTrue(ok_data["ok"])
                self.assertTrue(ok_data["approved"])

            res_ev = await _read_sse_until(sse_resp, "approval_resolved")
            self.assertEqual(res_ev["approval_id"], aid)
            self.assertEqual(res_ev["status"], "approved")

            outcome = await asyncio.wait_for(mutation_task, timeout=3.0)
            self.assertEqual(outcome["status"], "verified")
            self.assertTrue(outcome["approved"])
            self.assertEqual(len(mutated_calls), 1)

            # 5. Re-resolving returns 409 already_resolved
            async with self.http.post(
                f"{self.base_url}/api/approvals/{aid}/resolve",
                json={"decision": "rejected"},
            ) as r_dup:
                self.assertEqual(r_dup.status, 409)
                dup_data = await r_dup.json()
                self.assertEqual(dup_data["reason"], "already_resolved")

    async def test_post_create_and_reject_approval_via_rest(self) -> None:
        """POST /api/approvals stages a gate and rejecting transitions status cleanly."""
        async with self.http.post(
            f"{self.base_url}/api/approvals",
            json={
                "action_summary": "Drop staging Redis cache",
                "principal_id": "carl",
                "payload": {"db": 2},
                "ttl_seconds": 120,
            },
        ) as resp:
            self.assertEqual(resp.status, 200)
            created = await resp.json()
            self.assertTrue(created["ok"])
            aid = created["approval_id"]

        async with self.http.post(
            f"{self.base_url}/api/approvals/{aid}/resolve",
            json={"decision": "rejected", "principal_id": "carl"},
        ) as r_rej:
            self.assertEqual(r_rej.status, 200)
            rej_data = await r_rej.json()
            self.assertTrue(rej_data["ok"])
            self.assertFalse(rej_data["approved"])
            self.assertEqual(rej_data["status"], "rejected")


class TestMidFlightHandSteeringAndControls(unittest.IsolatedAsyncioTestCase):
    """Verify Hand steering note routing, PTY input delivery, SIGSTOP/SIGCONT pause/resume, and cleanup."""

    async def asyncSetUp(self) -> None:
        self.port = _get_free_port()
        self.server = WebUIServer(host="127.0.0.1", port=self.port)
        self.router = _DummyRouter()
        self.server.session_router = self.router
        await self.server.start()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.http = aiohttp.ClientSession()

    async def asyncTearDown(self) -> None:
        await self.http.close()
        await self.server.stop()

    async def test_steer_hand_routes_to_session_and_pty_input_unblocks(self) -> None:
        """POST /api/hands/{id}/steer populates SessionHandle.pending_steering_notes and /input delivers PTY lines."""
        sess = _DummySession("sess_1", "C_DEV", "171111.222")
        self.router.sessions["C_DEV:171111.222"] = sess

        pty_received: List[str] = []
        self.server.register_active_hand(
            pane_id="w8:p2",
            node="localhost",
            command="pytest tests/",
            pid=None,
            worker="agy",
            status="BLOCKED",
            channel="C_DEV",
            thread_ts="171111.222",
            mirror=False,
            input_handler=lambda txt: pty_received.append(txt),
        )

        # 1. Queue steering note without PTY delivery
        async with self.http.post(
            f"{self.base_url}/api/hands/w8:p2/steer",
            json={"note": "Focus on auth token expiry edge cases first", "deliver_pty": False},
        ) as r_steer:
            self.assertEqual(r_steer.status, 200)
            s_data = await r_steer.json()
            self.assertTrue(s_data["ok"])
            self.assertEqual(s_data["steering_count"], 1)
            self.assertIn("sess_1", s_data["routed_sessions"])

        self.assertEqual(sess.pending_steering_notes, ["Focus on auth token expiry edge cases first"])
        self.assertIn("[STEERING NOTE]", self.server.active_hands["w8:p2"]["buffer_tail"])

        # 2. Send PTY input 'y' to unblock BLOCKED hand
        async with self.http.post(
            f"{self.base_url}/api/hands/w8:p2/input",
            json={"input": "y"},
        ) as r_in:
            self.assertEqual(r_in.status, 200)
            in_data = await r_in.json()
            self.assertTrue(in_data["ok"])
            self.assertTrue(in_data["delivered"])
            self.assertEqual(in_data["status"], "RUNNING")

        self.assertEqual(pty_received, ["y\n"])
        self.assertEqual(self.server.active_hands["w8:p2"]["status"], "RUNNING")

    async def test_pause_resume_real_subprocess_and_clear_settled(self) -> None:
        """POST /pause and /resume send SIGSTOP/SIGCONT to a real local child process; clear_settled sweeps finished hands."""
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
        )
        try:
            self.server.register_active_hand(
                pane_id="proc-hand",
                node="localhost",
                command="sleep 30",
                pid=proc.pid,
                mirror=False,
            )
            self.server.register_active_hand(
                pane_id="done-hand",
                node="localhost",
                command="echo ok",
                pid=None,
                mirror=False,
            )
            self.server.settle_active_hand("done-hand", exit_code=0, status="EXIT_0")

            # Pause running subprocess
            async with self.http.post(f"{self.base_url}/api/hands/proc-hand/pause") as r_p:
                self.assertEqual(r_p.status, 200)
                p_data = await r_p.json()
                self.assertTrue(p_data["ok"])
                self.assertEqual(p_data["status"], "PAUSED")
                self.assertTrue(p_data["signaled"])

            # Clear settled removes done-hand but keeps paused proc-hand!
            async with self.http.post(f"{self.base_url}/api/hands/clear_settled") as r_c:
                self.assertEqual(r_c.status, 200)
                c_data = await r_c.json()
                self.assertIn("done-hand", c_data["cleared"])
                self.assertIn("proc-hand", self.server.active_hands)

            # Resume paused subprocess
            async with self.http.post(f"{self.base_url}/api/hands/proc-hand/resume") as r_r:
                self.assertEqual(r_r.status, 200)
                r_data = await r_r.json()
                self.assertTrue(r_data["ok"])
                self.assertEqual(r_data["status"], "RUNNING")
                self.assertTrue(r_data["signaled"])
        finally:
            proc.kill()
            proc.wait(timeout=3.0)

    async def test_manual_nose_sniff_endpoint(self) -> None:
        """POST /api/nose/sniff executes a fresh Nose check and returns telemetry."""
        async with self.http.post(f"{self.base_url}/api/nose/sniff") as resp:
            self.assertEqual(resp.status, 200)
            data = await resp.json()
            self.assertTrue(data["ok"])
            self.assertIn("nose", data)
            self.assertIn("verdict_summary", data["nose"])

    async def test_headless_agy_stream_detaches_idle_runner_pane_mirror(self) -> None:
        """Regression for agy-* Hands stuck on 'hermes@hermes AGY %' (LIVE PANE r1):
        streaming agent events automatically detaches any idle shell PaneMirror watch."""
        self.server.register_active_hand(
            pane_id="agy-826489",
            node="hermes",
            command="Rank unwatched Plex movies",
            pid=41290,
            worker="agy",
            herdr_pane_id="w14:p2",
            mirror=True,
        )
        self.assertIn("agy-826489", self.server._pane_targets)

        # Streaming the initial headless spawn / thought event detaches idle shell PaneMirror
        self.server.update_hand_buffer(
            pane_id="agy-826489",
            delta="🚀 [21:41:50] Spawned agy on hermes: Rank unwatched Plex movies\n▸ [THOUGHT] Reading Plex plist...\n",
            node="hermes",
        )
        await asyncio.sleep(0.05)
        self.assertNotIn("agy-826489", self.server._pane_targets)
        self.assertNotIn("agy-826489", self.server._pane_mirror.attached)
        self.assertIn("▸ [THOUGHT] Reading Plex plist...", self.server.active_hands["agy-826489"]["buffer_tail"])

        async with self.http.get(f"{self.base_url}/") as resp:
            html = await resp.text()
            self.assertIn("isIdleShellPromptSnapshot", html)
            self.assertIn("activateHandStreamMode", html)
            self.assertIn("● LIVE STREAM", html)


class TestCDPBrowserMirrorAndHumanTakeover(unittest.IsolatedAsyncioTestCase):
    """Verify 1 fps Chrome CDP live mirror, SHA-256 hash-gating, and human 2FA takeover against a real local WS server."""

    async def asyncSetUp(self) -> None:
        # Spin up a real local Mock Chrome CDP HTTP + WebSocket Server
        self.cdp_port = _get_free_port()
        self.cdp_commands: List[Tuple[str, Dict[str, Any]]] = []
        self.current_pixel_payload = b"\x89PNG\r\n\x1a\nMOCK_FRAME_INITIAL"
        self.tab_url = "https://accounts.example.com/oauth/login"

        cdp_app = web.Application()
        cdp_app.router.add_get("/json/list", self._handle_mock_cdp_list)
        cdp_app.router.add_get("/devtools/page/tab1", self._handle_mock_cdp_ws)
        self._cdp_runner = web.AppRunner(cdp_app, access_log=None)
        await self._cdp_runner.setup()
        self._cdp_site = web.TCPSite(self._cdp_runner, "127.0.0.1", self.cdp_port)
        await self._cdp_site.start()

        self.port = _get_free_port()
        self.server = WebUIServer(host="127.0.0.1", port=self.port)
        await self.server.start()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.http = aiohttp.ClientSession()

    async def asyncTearDown(self) -> None:
        await self.http.close()
        await self.server.stop()
        await self._cdp_site.stop()
        await self._cdp_runner.cleanup()

    async def _handle_mock_cdp_list(self, request: web.Request) -> web.Response:
        return web.json_response([
            {
                "id": "tab1",
                "type": "page",
                "title": "OAuth 2FA Verification",
                "url": self.tab_url,
                "webSocketDebuggerUrl": f"ws://127.0.0.1:{self.cdp_port}/devtools/page/tab1",
            }
        ])

    async def _handle_mock_cdp_ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                req = json.loads(msg.data)
                req_id = req["id"]
                method = req["method"]
                params = req.get("params") or {}
                self.cdp_commands.append((method, params))
                if method == "Page.captureScreenshot":
                    b64 = base64.b64encode(self.current_pixel_payload).decode("ascii")
                    await ws.send_str(json.dumps({"id": req_id, "result": {"data": b64}}))
                elif method == "Page.navigate":
                    self.tab_url = params.get("url", self.tab_url)
                    self.current_pixel_payload = f"FRAME_NAV_{self.tab_url}".encode("utf-8")
                    await ws.send_str(json.dumps({"id": req_id, "result": {"frameId": "f1"}}))
                elif method in ("Input.dispatchMouseEvent", "Input.insertText", "Input.dispatchKeyEvent", "Page.reload"):
                    if method == "Input.insertText":
                        self.current_pixel_payload = f"FRAME_TYPED_{params.get('text')}".encode("utf-8")
                    elif method == "Input.dispatchMouseEvent" and params.get("type") == "mouseReleased":
                        self.current_pixel_payload = f"FRAME_CLICK_{params.get('x')}_{params.get('y')}".encode("utf-8")
                    await ws.send_str(json.dumps({"id": req_id, "result": {}}))
                else:
                    await ws.send_str(json.dumps({"id": req_id, "result": {}}))
        return ws

    def test_safe_navigation_url_guardrail(self) -> None:
        self.assertTrue(is_safe_navigation_url("https://status.horned.se/health"))
        self.assertTrue(is_safe_navigation_url("http://127.0.0.1:8765/wiki"))
        self.assertFalse(is_safe_navigation_url("javascript:alert(1)"))
        self.assertFalse(is_safe_navigation_url("file:///etc/passwd"))
        self.assertFalse(is_safe_navigation_url(""))

    async def test_cdp_discovery_sha256_hash_gating_and_human_2fa_takeover(self) -> None:
        """Verify CDP endpoint registration, SHA-256 unchanged frame dedup, and click/type/navigate takeover."""
        # 1. Register mock CDP endpoint
        async with self.http.post(
            f"{self.base_url}/api/browser/endpoints",
            json={"url": f"http://127.0.0.1:{self.cdp_port}"},
        ) as resp:
            self.assertEqual(resp.status, 200)
            ep_data = await resp.json()
            self.assertTrue(ep_data["ok"])
            self.assertEqual(len(ep_data["tabs"]), 1)
            self.assertEqual(ep_data["tabs"][0]["target_id"], "cdp:tab1")

        # 2. Fetch initial frame (auto-captures rev 1)
        async with self.http.get(f"{self.base_url}/api/browser/frame/cdp:tab1") as f_resp:
            self.assertEqual(f_resp.status, 200)
            self.assertEqual(f_resp.headers.get("X-Golem-Frame-Rev"), "1")
            raw = await f_resp.read()
            self.assertEqual(raw, b"\x89PNG\r\n\x1a\nMOCK_FRAME_INITIAL")

        # 3. Re-capturing identical pixels increments skipped_unchanged, NOT rev!
        async with self.http.post(
            f"{self.base_url}/api/browser/action",
            json={"target_id": "cdp:tab1", "action": "capture"},
        ) as c_resp:
            self.assertEqual(c_resp.status, 200)
            c_data = await c_resp.json()
            self.assertFalse(c_data["frame_changed"])
            self.assertEqual(c_data["target"]["rev"], 1)
            self.assertGreaterEqual(c_data["target"]["skipped_unchanged"], 1)

        # 4. Action with human_takeover=False is blocked (403)
        async with self.http.post(
            f"{self.base_url}/api/browser/action",
            json={"target_id": "cdp:tab1", "action": "click", "x": 100, "y": 100, "human_takeover": False},
        ) as b_resp:
            self.assertEqual(b_resp.status, 403)

        # 5. Unsafe navigation scheme is blocked (400)
        async with self.http.post(
            f"{self.base_url}/api/browser/action",
            json={"target_id": "cdp:tab1", "action": "navigate", "url": "javascript:evil()", "human_takeover": True},
        ) as u_resp:
            self.assertEqual(u_resp.status, 400)

        # 6. Human 2FA Takeover: Click + Type 2FA code -> dispatches CDP events & captures new frame rev!
        async with self.http.post(
            f"{self.base_url}/api/browser/action",
            json={"target_id": "cdp:tab1", "action": "click", "x": 240, "y": 180, "human_takeover": True},
        ) as click_resp:
            self.assertEqual(click_resp.status, 200)
            click_data = await click_resp.json()
            self.assertTrue(click_data["ok"])
            self.assertTrue(click_data["frame_changed"])
            self.assertEqual(click_data["target"]["rev"], 2)

        async with self.http.post(
            f"{self.base_url}/api/browser/action",
            json={"target_id": "cdp:tab1", "action": "type", "text": "849201", "submit": True, "human_takeover": True},
        ) as type_resp:
            self.assertEqual(type_resp.status, 200)
            type_data = await type_resp.json()
            self.assertTrue(type_data["ok"])
            self.assertEqual(type_data["target"]["rev"], 3)

        methods_called = [m for m, _ in self.cdp_commands]
        self.assertIn("Input.dispatchMouseEvent", methods_called)
        self.assertIn("Input.insertText", methods_called)
        self.assertIn("Input.dispatchKeyEvent", methods_called)

    async def test_simulator_publishes_and_cleans_up_browser_viewport(self) -> None:
        """Starting HandSimulator also publishes `sim:fleet-browser` frame and removes it on stop."""
        async with self.http.post(f"{self.base_url}/api/simulate_hands", json={"count": 3}) as r1:
            self.assertEqual(r1.status, 200)

        async with self.http.get(f"{self.base_url}/api/browser/tabs") as r_tabs:
            tabs_data = await r_tabs.json()
            tab_ids = [t["target_id"] for t in tabs_data["tabs"]]
            self.assertIn("sim:fleet-browser", tab_ids)

        async with self.http.delete(f"{self.base_url}/api/simulate_hands") as r2:
            self.assertEqual(r2.status, 200)

        async with self.http.get(f"{self.base_url}/api/browser/tabs") as r_tabs_after:
            tabs_after = await r_tabs_after.json()
            self.assertNotIn("sim:fleet-browser", [t["target_id"] for t in tabs_after["tabs"]])


class TestUnifiedActivityLedgerAndAestheticsLinks(unittest.IsolatedAsyncioTestCase):
    """Verify /api/activity ledger aggregation, Stoneforge Tactile Textile tokens, and webui_links.txt preservation."""

    async def asyncSetUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmpdir.name, "tasks.db")
        self.links_file = os.path.join(self._tmpdir.name, "webui_links.txt")
        Path(self.links_file).write_text(
            "Status | https://status.horned.se\nCode | https://code.horned.se\n",
            encoding="utf-8",
        )
        self._prev_links_env = os.environ.get("GOLEM_WEBUI_LINKS_FILE")
        os.environ["GOLEM_WEBUI_LINKS_FILE"] = self.links_file

        self.ledger = TaskLedger(db_path=self.db_path)
        self.gate = ApprovalGate(ledger=self.ledger)
        self.port = _get_free_port()
        self.server = WebUIServer(host="127.0.0.1", port=self.port)
        self.server.task_ledger = self.ledger
        self.server.approval_gate = self.gate
        await self.server.start()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.http = aiohttp.ClientSession()

    async def asyncTearDown(self) -> None:
        await self.http.close()
        await self.server.stop()
        if self._prev_links_env is None:
            os.environ.pop("GOLEM_WEBUI_LINKS_FILE", None)
        else:
            os.environ["GOLEM_WEBUI_LINKS_FILE"] = self._prev_links_env
        self._tmpdir.cleanup()

    async def test_activity_feed_aggregates_tasks_approvals_artifacts_and_hands(self) -> None:
        self.ledger.record_task(
            task_id="t_101",
            session_id="s_1",
            channel="C1",
            thread_ts="1.1",
            command="pytest tests/test_webui_activity_view.py",
            node="hermes",
            worker="agy",
            status="running",
            principal_id="carl",
        )
        self.ledger.record_artifact(
            artifact_id="art_1",
            task_id="t_101",
            channel="C1",
            thread_ts="1.1",
            rel_path="apr_1_proof.json",
            abs_path="/tmp/apr_1_proof.json",
            sha256="ab" * 32,
            size_bytes=512,
        )
        self.gate.request_approval(
            task_id="t_101",
            principal_id="carl",
            channel="C1",
            thread_ts="1.1",
            action_summary="Publish release tag v1.2.0",
        )
        self.server.register_active_hand("w1:p2", "hermes", "pytest", 999, mirror=False)

        async with self.http.get(f"{self.base_url}/api/activity") as resp:
            self.assertEqual(resp.status, 200)
            feed = await resp.json()
            self.assertTrue(feed["ok"])
            self.assertEqual(len(feed["tasks"]), 1)
            self.assertEqual(feed["tasks"][0]["task_id"], "t_101")
            self.assertEqual(len(feed["artifacts"]), 1)
            self.assertEqual(feed["pending_approvals_count"], 1)
            self.assertEqual(len(feed["hands"]), 1)

    async def test_cockpit_and_wiki_preserve_textile_aesthetics_and_custom_links(self) -> None:
        # 1. Verify Cockpit (GET /)
        async with self.http.get(f"{self.base_url}/") as resp:
            self.assertEqual(resp.status, 200)
            html = await resp.text()
            for token in (
                "--burlap-canvas: #C8AE85",
                "--felt-forest: #244332",
                "--felt-teal: #0D3B4C",
                "--pocket-bg: #171922",
                "--yarn-cream: #F6EFE2",
                'id="cockpit-ribbon"',
                'id="anchor-approvals"',
                'id="anchor-browser"',
                'id="sensory-triad-grid"',
                'id="activity-card"',
                'href="/wiki"',
                'href="https://status.horned.se"',
                'href="https://code.horned.se"',
            ):
                self.assertIn(token, html, f"Missing expected cockpit token: {token}")
            self.assertEqual(re.findall(r"<script[^>]+src=", html, flags=re.I), [])
            self.assertEqual(re.findall(r"<link[^>]+href=", html, flags=re.I), [])

        # 2. Verify Wiki (GET /wiki) shares textile palette & custom links
        async with self.http.get(f"{self.base_url}/wiki") as w_resp:
            self.assertEqual(w_resp.status, 200)
            w_html = await w_resp.text()
            self.assertIn("--burlap-canvas: #C8AE85", w_html)
            self.assertIn('href="/"', w_html)
            self.assertIn('href="https://status.horned.se"', w_html)
            self.assertIn('href="https://code.horned.se"', w_html)
            self.assertEqual(re.findall(r"<script[^>]+src=", w_html, flags=re.I), [])
            self.assertEqual(re.findall(r"<link[^>]+href=", w_html, flags=re.I), [])


if __name__ == "__main__":
    unittest.main()
