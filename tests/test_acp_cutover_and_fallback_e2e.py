#!/usr/bin/env python3
"""
tests/test_acp_cutover_and_fallback_e2e.py
E2E #4 (`CHO-1047`): Default Non-Regression, AcpAdapter Eyes/Nose/Helpers,
Cross-Pool Failover + Fail-Loud Boundaries, and Crash-Safe ApprovalGate Rehydration.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tests  # noqa: F401
import golem.acp_client as acp_mod
from golem.acp_client import clear_exhausted_models, is_model_exhausted, shutdown_shared_acp_client
from golem.approvals import ApprovalGate
from golem.bus import ShoulderTapEventBus
from golem.config import get_active_engine
from golem.eyes import EyesTaskObserver
from golem.ingress import IngressGateway
from golem.llm_client import _resolve_organ_backend
from golem.mouth import synthesize_email_briefing
from golem.nose import NoseSentinel
from golem.router import SessionRouter
from golem.state import TaskLedger

MOCK_ACP_SERVER = str(ROOT_DIR / "tests" / "mock_acp_server.py")


class CutoverSlackClient:
    def __init__(self) -> None:
        self.posts: List[Dict[str, Any]] = []
        self.reactions_added: List[Dict[str, Any]] = []
        self.reactions_removed: List[Dict[str, Any]] = []
        self._seq = 0

    async def chat_postMessage(self, *, channel: str, text: str, thread_ts: str | None = None, **kwargs: Any) -> Dict[str, Any]:
        self._seq += 1
        ts = f"700.{self._seq}"
        self.posts.append({"channel": channel, "thread_ts": thread_ts, "text": text, "ts": ts})
        return {"ok": True, "ts": ts, "channel": channel}

    async def reactions_add(self, *, channel: str, timestamp: str, name: str, **kwargs: Any) -> Dict[str, Any]:
        self.reactions_added.append({"channel": channel, "ts": timestamp, "name": name})
        return {"ok": True}

    async def reactions_remove(self, *, channel: str, timestamp: str, name: str, **kwargs: Any) -> Dict[str, Any]:
        self.reactions_removed.append({"channel": channel, "ts": timestamp, "name": name})
        return {"ok": True}

    async def assistant_threads_setStatus(self, *, channel_id: str, thread_ts: str, status: str, **kwargs: Any) -> Dict[str, Any]:
        return {"ok": True}


@pytest.mark.asyncio
async def test_default_gemini_non_regression_spawns_zero_acp_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "gemini")
    monkeypatch.setenv("GOLEM_ENGINE", "antigravity")
    monkeypatch.setattr("golem.config._get_file_env", lambda: {})

    assert _resolve_organ_backend("mouth") == "gemini"
    assert _resolve_organ_backend("eyes") == "gemini"
    assert _resolve_organ_backend("nose") == "gemini"
    assert get_active_engine() == "antigravity"

    fake_resp = {"candidates": [{"content": {"role": "model", "parts": [{"text": "Gemini default alive"}]}}]}
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="antigravity")
    gateway = IngressGateway(router=router, nose_sentinel=NoseSentinel())
    monkeypatch.setattr(gateway, "_call_gemini_api", AsyncMock(return_value=fake_resp))
    slack = CutoverSlackClient()

    await gateway.handle_message(
        {
            "channel": "D_DEF",
            "thread_ts": "10.1",
            "ts": "10.10",
            "user": "U_CARL",
            "text": "Quick default ping",
        },
        slack,
    )

    assert len(slack.posts) == 1
    assert slack.posts[0]["text"] == "Gemini default alive"
    assert acp_mod._SHARED_ACP_CLIENT is None


@pytest.mark.asyncio
async def test_acp_adapter_eyes_nose_and_email_synthesis_preserve_cost_gates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_BACKEND", "acp")
    monkeypatch.setenv("EYES_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("NOSE_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("WORKHORSE_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    assert _resolve_organ_backend("eyes") == "acp"
    assert _resolve_organ_backend("nose") == "acp"
    assert _resolve_organ_backend("mouth") == "acp"

    try:
        # 1. EyesTaskObserver classification + SHA-256 delta hash gate (0 ACP calls on heartbeat-only diff)
        eyes = EyesTaskObserver(model="gemini-4-hydrogen", pane="runner")
        spy_count = 0
        orig_new_sess = acp_mod.get_shared_acp_client().new_session

        async def _counting_new_session(*args: Any, **kwargs: Any) -> str:
            nonlocal spy_count
            spy_count += 1
            return await orig_new_sess(*args, **kwargs)

        monkeypatch.setattr(acp_mod.get_shared_acp_client(), "new_session", _counting_new_session)

        verdict1 = await eyes.classify_buffer("Waiting on OAuth: http://127.0.0.1:8123/auth")
        assert verdict1["state"] == "BLOCKER"
        assert verdict1["blocker_type"] == "oauth"
        assert verdict1["blocker_url"] == "http://127.0.0.1:8123/auth"
        assert spy_count == 1

        # Repeating same content with advancing heartbeat must consume 0 ACP turns
        verdict_cached = await eyes.classify_buffer(
            "⏳ [HEARTBEAT +10s] Worker active...\nWaiting on OAuth: http://127.0.0.1:8123/auth"
        )
        assert verdict_cached["skipped"] is True
        assert spy_count == 1

        verdict2 = await eyes.classify_buffer("pytest passed 50 tests exit_0 COMPLETED")
        assert verdict2["state"] == "COMPLETED"
        assert spy_count == 2

        # 2. NoseSentinel quiescent gate (0 ACP calls) + anomaly evaluation via AcpAdapter
        nose = NoseSentinel()
        nose.evaluator.model = "gemini-4-hydrogen"
        quiescent = await nose.evaluator.evaluate(
            error_logs=[],
            deltas=[{"benign": True, "target": "personal-laptop", "severity": "info", "description": "laptop sleep"}],
        )
        assert quiescent is None
        assert spy_count == 2  # Still 2 -> 0 tokens on quiescent cycle

        anomaly = await nose.evaluator.evaluate(
            error_logs=["CRITICAL Traceback: daemon crash_loop restarting every 2s"],
            deltas=[],
        )
        assert anomaly is not None
        assert anomaly.smells_off is True
        assert anomaly.category == "crash_loop"
        assert spy_count == 3

        # 3. Single-shot helper keyless synthesis over AcpAdapter
        briefing, action = await synthesize_email_briefing(
            sender="events@example.com",
            subject="Concert presale tomorrow",
            body="Tickets go on sale tomorrow at 10am.",
        )
        assert "Acknowledged task" in briefing
        assert action
        assert spy_count == 4
    finally:
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_shared_cross_pool_quota_fallback_and_fail_loud_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clear_exhausted_models()
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("EYES_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("MOUTH_FALLBACK_MODELS", "claude-sonnet-5-5-high,claude-opus-4-6")
    monkeypatch.setenv("EYES_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("EYES_FALLBACK_MODELS", "claude-sonnet-5-5-high")
    monkeypatch.setenv("MOCK_ACP_QUOTA_MODELS", "gemini-4-hydrogen")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = CutoverSlackClient()

    try:
        # 1. Mouth hits quota on gemini-4-hydrogen -> fails over to claude-sonnet-5-5-high -> marks registry
        await gateway.handle_message(
            {
                "channel": "D_QF",
                "thread_ts": "20.1",
                "ts": "20.10",
                "user": "U_CARL",
                "text": "Quick failover check",
            },
            slack,
        )
        assert "claude-sonnet-5-5-high" in slack.posts[-1]["text"]
        assert is_model_exhausted("gemini-4-hydrogen")

        # 2. Eyes shares _EXHAUSTED_MODELS and skips directly to claude-sonnet-5-5-high (0 wasted calls)
        seen_models: List[str] = []
        client = acp_mod.get_shared_acp_client()
        orig_new_sess = client.new_session

        async def _capture_model(*args: Any, **kwargs: Any) -> str:
            seen_models.append(str(kwargs.get("model") or ""))
            return await orig_new_sess(*args, **kwargs)

        monkeypatch.setattr(client, "new_session", _capture_model)
        eyes = EyesTaskObserver(model="gemini-4-hydrogen", pane="runner")
        eyes_verdict = await eyes.classify_buffer("Fatal Traceback exit code 1")
        assert eyes_verdict["state"] == "ERROR"
        assert seen_models == ["claude-sonnet-5-5-high"]

        # 3. Fail-loud boundary: fatal ACP failure on Mouth posts ERR-... card + :boom: (never silent mock)
        await gateway.handle_message(
            {
                "channel": "D_QF",
                "thread_ts": "20.2",
                "ts": "20.20",
                "user": "U_CARL",
                "text": "[ACP_FATAL_ERROR] Force fatal runtime failure",
            },
            slack,
        )
        err_post = slack.posts[-1]["text"]
        assert "Mouth ACP Execution Failed" in err_post
        assert "ERR-" in err_post
        assert any(r["name"] == "boom" and r["ts"] == "20.20" for r in slack.reactions_added)

        # 4. Fail-loud boundary on Eyes when ACP fails fatally
        eyes_fatal = await eyes.classify_buffer("[ACP_FATAL_ERROR] Fresh buffer triggering fatal ACP error")
        assert eyes_fatal["state"] == "ERROR"
        assert eyes_fatal.get("_error", {}).get("_error") is True
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_approval_gate_rehydration_across_simulated_daemon_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "tasks.db"
    ledger1 = TaskLedger(db_path=str(db_path))
    gate1 = ApprovalGate(ledger=ledger1)

    aid_valid = gate1.request_approval(
        task_id="hand_restart_1",
        principal_id="carl",
        channel="C_APR",
        thread_ts="30.1",
        action_summary="Deploy nginx config",
        payload={"cmd": "nginx -t"},
        ttl_seconds=600.0,
        approval_id="apr_valid_restart",
    )
    aid_expired = gate1.request_approval(
        task_id="hand_restart_2",
        principal_id="carl",
        channel="C_APR",
        thread_ts="30.2",
        action_summary="Stale expired request",
        payload={"cmd": "echo old"},
        ttl_seconds=1.0,
        approval_id="apr_expired_restart",
    )
    # Force expiry timestamp in SQLite to the past before simulated restart
    with ledger1._get_connection() as conn:
        conn.execute("UPDATE approvals SET expires_at = 1.0 WHERE approval_id = ?", (aid_expired,))
        conn.commit()

    # Simulated daemon reboot: fresh TaskLedger + fresh ApprovalGate instance
    ledger2 = TaskLedger(db_path=str(db_path))
    gate2 = ApprovalGate(ledger=ledger2)
    rehydrated = gate2.rehydrate_pending()
    rehydrated_ids = {rec.approval_id for rec in rehydrated}

    assert aid_valid in rehydrated_ids
    assert aid_expired not in rehydrated_ids
    exp_rec = gate2.get_approval(aid_expired)
    assert exp_rec is not None and exp_rec.status == "expired"

    # Waiter created by rehydrate_pending() resolves cleanly on operator Slack approval
    async def _approve_soon() -> None:
        await asyncio.sleep(0.03)
        res = gate2.resolve(approval_id=aid_valid, decision="approved", actor_principal_id="carl")
        assert res["ok"] is True

    t = asyncio.create_task(_approve_soon())
    outcome = await gate2.wait_for_approval(aid_valid, timeout=3.0)
    await t
    assert outcome.approved is True
    assert outcome.status == "approved"
