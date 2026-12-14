#!/usr/bin/env python3
"""
tests/test_acp_mouth_mcp_e2e.py
E2E #2 (`CHO-1046`): Full Slack IngressGateway -> MOUTH_BACKEND=acp -> LoopbackMouthMCPServer.

Tests against real subprocess `tests/mock_acp_server.py` (no mocked ACP/MCP boundaries):
1. Both direct HTTP MCP and `mcp_stdio_proxy.py` stdio transport, Bearer 401 auth enforcement,
   all 13 Mouth tools in `tools/list` with lowercase JSON schema types, and dynamic `AGENTS.md` /
   `GEMINI.md` regeneration when `~/.golem/wiki/` changes.
2. MCP-layer guardrails: `MAX_CONSECUTIVE_READ_ONLY_HOPS` (3), single-shot `check_eyes`, and
   `compact_tool_output()` truncation on large (>12k char) `read_project_file` results.
3. Fail-closed permission lockdown: deterministic `reject_once` on rogue built-in shell/write
   `session/request_permission` attempts while `golem-mouth/*` MCP calls succeed in the same turn.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import urllib.error
import urllib.request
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
from golem.mouth_acp import get_mouth_workspace_dir
from golem.nose import NoseSentinel
from golem.router import SessionRouter
from golem.wiki import GolemWiki

MOCK_ACP_SERVER = str(ROOT_DIR / "tests" / "mock_acp_server.py")


class FakeSlackClient:
    """In-memory Slack AsyncWebClient recording messages, updates, and reactions."""

    def __init__(self) -> None:
        self.posts: List[Dict[str, Any]] = []
        self.updates: List[Dict[str, Any]] = []
        self.reactions_added: List[Dict[str, Any]] = []
        self.reactions_removed: List[Dict[str, Any]] = []
        self.assistant_statuses: List[Dict[str, Any]] = []
        self._seq = 0

    async def chat_postMessage(self, *, channel: str, text: str, thread_ts: str | None = None, **kwargs: Any) -> Dict[str, Any]:
        self._seq += 1
        msg_ts = f"200.{self._seq}"
        rec = {"channel": channel, "thread_ts": thread_ts, "text": text, "ts": msg_ts}
        self.posts.append(rec)
        return {"ok": True, "ts": msg_ts, "channel": channel}

    async def chat_update(self, *, channel: str, ts: str, text: str, **kwargs: Any) -> Dict[str, Any]:
        rec = {"channel": channel, "ts": ts, "text": text}
        self.updates.append(rec)
        return {"ok": True, "ts": ts, "channel": channel}

    async def reactions_add(self, *, channel: str, timestamp: str, name: str, **kwargs: Any) -> Dict[str, Any]:
        self.reactions_added.append({"channel": channel, "ts": timestamp, "name": name})
        return {"ok": True}

    async def reactions_remove(self, *, channel: str, timestamp: str, name: str, **kwargs: Any) -> Dict[str, Any]:
        self.reactions_removed.append({"channel": channel, "ts": timestamp, "name": name})
        return {"ok": True}

    async def assistant_threads_setStatus(self, *, channel_id: str, thread_ts: str, status: str, **kwargs: Any) -> Dict[str, Any]:
        self.assistant_statuses.append({"channel": channel_id, "thread_ts": thread_ts, "status": status})
        return {"ok": True}


def _http_post_raw(url: str, payload: Dict[str, Any], headers: Dict[str, str] | None = None) -> tuple[int, str]:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read().decode("utf-8", errors="replace")


@pytest.mark.asyncio
async def test_mouth_acp_both_mcp_transports_auth_and_wiki_refresh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    wiki = GolemWiki()
    wiki.write("context/rules/hermes.md", "# Hermes Invariant\nAlways run tests before deploy.\n", commit_msg="Add hermes invariant rule")

    bus = ShoulderTapEventBus()
    nose = NoseSentinel(bus=bus)
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=nose, bot_user_id="B_GOLEM")
    slack = FakeSlackClient()

    try:
        for idx, transport in enumerate(("http", "stdio"), start=1):
            monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", transport)
            await gateway.shutdown_mouth_mcp_server()
            await shutdown_shared_acp_client()

            thread_ts = f"100.{idx}"
            await gateway.handle_message(
                {
                    "channel": "D_MOUTH",
                    "thread_ts": thread_ts,
                    "ts": f"100.{idx}0",
                    "user": "U_CARL",
                    "text": (
                        '[MCP_CALL:check_nose:{}] '
                        '[MCP_CALL:consult_memory:{"path":"context/rules/hermes.md"}] '
                        "Give me a quick telemetry + rule check"
                    ),
                },
                slack,
            )

            # Workspace lock & dynamic instruction check
            ws = get_mouth_workspace_dir()
            agents_md = (ws / "AGENTS.md").read_text(encoding="utf-8")
            gemini_md = (ws / "GEMINI.md").read_text(encoding="utf-8")
            assert "hermes.md" in agents_md
            assert "Always run tests before deploy." in gemini_md
            settings = json.loads((ws / ".gemini" / "settings.json").read_text(encoding="utf-8"))
            assert "command(*)" in settings["permissions"]["deny"]
            assert "write_file(*)" in settings["permissions"]["deny"]

            # Bearer auth 401 & all 13 MCP tools in tools/list
            mcp_srv = gateway._mouth_mcp_server
            assert mcp_srv is not None and mcp_srv.is_running
            status_unauth, _ = await asyncio.to_thread(
                _http_post_raw, mcp_srv.url, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
            )
            assert status_unauth == 401

            status_ok, raw_list = await asyncio.to_thread(
                _http_post_raw,
                mcp_srv.url,
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                {"Authorization": f"Bearer {mcp_srv.token}"},
            )
            assert status_ok == 200
            tools = json.loads(raw_list)["result"]["tools"]
            names = {t["name"] for t in tools}
            assert len(names) == 13
            assert {"dispatch_task", "dispatch_subtasks", "settle_linear_subtasks", "check_eyes", "check_nose"} <= names
            for t in tools:
                assert t["inputSchema"]["type"] == "object"

            post = slack.posts[-1]
            assert "Completed MCP turn (2 call(s)" in post["text"]
            assert "Always run tests before deploy." in post["text"]
            assert any(r["name"] == "white_check_mark" for r in slack.reactions_added)

        # Wiki mtime update triggers automatic AGENTS.md / GEMINI.md refresh on next turn
        wiki_rule = Path(os.environ["GOLEM_WIKI_DIR"]) / "context" / "rules" / "hermes.md"
        wiki_rule.write_text("# Hermes Invariant\nNever restart prod unannounced.\n", encoding="utf-8")
        os.utime(wiki_rule, (wiki_rule.stat().st_atime + 5.0, wiki_rule.stat().st_mtime + 5.0))

        monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
        await gateway.handle_message(
            {
                "channel": "D_MOUTH",
                "thread_ts": "100.3",
                "ts": "100.30",
                "user": "U_CARL",
                "text": "Quick greeting after wiki update",
            },
            slack,
        )
        refreshed = (get_mouth_workspace_dir() / "AGENTS.md").read_text(encoding="utf-8")
        assert "Never restart prod unannounced." in refreshed
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_mcp_hop_cap_single_shot_eyes_and_output_compaction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    huge_file = tmp_path / "huge_telemetry.log"
    lines = [f"line-{i:04d}: " + ("x" * 70) for i in range(250)]
    huge_file.write_text("\n".join(lines), encoding="utf-8")
    assert len(huge_file.read_text(encoding="utf-8")) > 12000

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = FakeSlackClient()

    try:
        read_args = json.dumps({"path": str(huge_file), "max_lines": 500})
        prompt = (
            "[MCP_CALL:check_eyes:{}] "
            "[MCP_CALL:check_eyes:{}] "
            f"[MCP_CALL:read_project_file:{read_args}] "
            "[MCP_CALL:check_nose:{}] "
            "[MCP_CALL:check_nose:{}]"
        )
        await gateway.handle_message(
            {
                "channel": "D_CAP",
                "thread_ts": "200.1",
                "ts": "200.10",
                "user": "U_CARL",
                "text": prompt,
            },
            slack,
        )
        reply = "\n".join(p["text"] for p in slack.posts)
        assert "SINGLE_SHOT_LIMIT" in reply
        assert "HOP_CAP_REACHED" in reply
        assert "truncated for context hygiene" in reply
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_rogue_builtin_tool_permission_rejected_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))

    logged_lines: List[str] = []
    monkeypatch.setattr(gateway, "_broadcast_mouth_log", lambda text, model=None: logged_lines.append(str(text)))
    slack = FakeSlackClient()

    try:
        await gateway.handle_message(
            {
                "channel": "D_LOCK",
                "thread_ts": "300.1",
                "ts": "300.10",
                "user": "U_CARL",
                "text": "[TRY_ROGUE_BUILTIN] [MCP_CALL:check_nose:{}] Check fleet health safely",
            },
            slack,
        )
        assert any("[SECURITY LOCKDOWN]" in line and "run_command" in line for line in logged_lines)
        reply = slack.posts[-1]["text"]
        assert "Completed MCP turn (1 call(s)" in reply
        assert "check_nose" in reply
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()
