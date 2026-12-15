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


@pytest.mark.asyncio
async def test_mouth_acp_recovers_from_empty_abort_after_lockdown_and_denies_builtin_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Regression test for ERR-C3CC356C:
    1. Mouth workspace & sensory --gemini-dir deny built-in file read/search tools (`read_file(*)`).
    2. When real `agy acp` aborts a turn with empty response text after `[SECURITY LOCKDOWN]`
       rejects a built-in file access (`File ../first-mate/app.py`), `_run_mouth_turn_acp`
       recovers cleanly with a single MCP-only retry instead of posting `EmptyAcpResponse`.
    """
    from golem.acp_client import ensure_sensory_acp_gemini_dir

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
                "channel": "D_REC",
                "thread_ts": "301.1",
                "ts": "301.10",
                "user": "U_CARL",
                "text": "[TRY_ROGUE_BUILTIN_ABORT] Why is desktop-pc reported offline?",
            },
            slack,
        )

        # Verify workspace & sensory settings deny built-in read_file
        ws = get_mouth_workspace_dir()
        settings = json.loads((ws / ".gemini" / "settings.json").read_text(encoding="utf-8"))
        assert "read_file(*)" in settings["permissions"]["deny"]
        assert "read_file" in settings["tools"]["exclude"]
        sensory_dir = ensure_sensory_acp_gemini_dir()
        sensory_settings = json.loads((sensory_dir / "antigravity-cli" / "settings.json").read_text(encoding="utf-8"))
        assert "read_file(*)" in sensory_settings["permissions"]["deny"]

        # Verify lockdown triggered and Mouth recovered via MCP without EmptyAcpResponse
        assert any("[SECURITY LOCKDOWN]" in line and "File ../first-mate/app.py" in line for line in logged_lines)
        assert len(slack.posts) == 1
        assert "EmptyAcpResponse" not in slack.posts[-1]["text"]
        assert "Mouth ACP Execution Failed" not in slack.posts[-1]["text"]
        assert "Recovered via MCP check_nose after lockdown" in slack.posts[-1]["text"]
        assert any(r["name"] == "white_check_mark" and r["ts"] == "301.10" for r in slack.reactions_added)
        assert slack.assistant_statuses and slack.assistant_statuses[-1]["status"] == ""
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()


@pytest.mark.asyncio
async def test_mouth_workspace_prevents_24kb_truncation_deduplicates_and_syncs_mid_session_wiki(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Verify long-term memory & system prompt integrity under ACP:
    1. Small wiki: AGENTS.md <= 22 KB, ACP contract precedes wiki, GEMINI.md symlinks to AGENTS.md.
    2. Large (>24 KB) Tier 1 wiki: splits cleanly across AGENTS.md, GEMINI.md, and
       .agents/rules/wiki-tier1-*.md with every file <= 22,000 bytes and zero dropped content;
       shrinking the wiki prunes stale overflow files.
    3. Warm Mouth ACP session: mid-session wiki updates inject a refreshed snapshot into the next turn.
    """
    from golem.mouth_acp import (
        _MAX_RULE_FILE_BYTES,
        clear_mouth_workspace_cache,
        ensure_mouth_workspace,
    )

    # 1. Small wiki -> symlink deduplication + contract before wiki
    wiki = GolemWiki()
    wiki.write("context/rules/hermes.md", "# Hermes\nKeep backups verified.\n", commit_msg="small rule")
    clear_mouth_workspace_cache()
    ws = ensure_mouth_workspace(force=True)
    agents_file = ws / "AGENTS.md"
    gemini_file = ws / "GEMINI.md"
    assert len(agents_file.read_bytes()) <= _MAX_RULE_FILE_BYTES
    assert gemini_file.is_symlink()
    assert gemini_file.resolve() == agents_file.resolve()
    agents_txt = agents_file.read_text(encoding="utf-8")
    assert agents_txt.index("## ACP LIAISON EXECUTION & MCP TOOL CONTRACT") < agents_txt.index("### OPERATIONAL WIKI PERIPHERAL VISION")

    # 2. Large Tier 1 wiki (>35 KB) -> chunked <= 22 KB per file, zero lost pages, no duplication
    big_markers = []
    for idx in range(1, 5):
        marker = f"TIER1_UNIQUE_MARKER_{idx:02d}_END"
        big_markers.append(marker)
        body = f"# Large Rule {idx}\n" + (f"rule-{idx}-line: " + ("A" * 100) + "\n") * 90 + f"{marker}\n"
        wiki.write(f"context/rules/large_{idx:02d}.md", body, commit_msg=f"add large rule {idx}")

    clear_mouth_workspace_cache()
    ws = ensure_mouth_workspace(force=True)
    assert not (ws / "GEMINI.md").is_symlink()
    rules_dir = ws / ".agents" / "rules"
    overflow_files = sorted(rules_dir.glob("wiki-tier1-*.md"))
    assert len(overflow_files) >= 1

    all_rule_files = [ws / "AGENTS.md", ws / "GEMINI.md", *overflow_files]
    combined_tier1 = ""
    for rf in all_rule_files:
        raw_bytes = rf.read_bytes()
        assert len(raw_bytes) <= _MAX_RULE_FILE_BYTES, f"{rf.name} exceeded {_MAX_RULE_FILE_BYTES} bytes ({len(raw_bytes)})"
        if rf.name != "AGENTS.md":
            combined_tier1 += rf.read_text(encoding="utf-8") + "\n"

    agents_large = (ws / "AGENTS.md").read_text(encoding="utf-8")
    assert "## ACP LIAISON EXECUTION & MCP TOOL CONTRACT" in agents_large
    assert "<peripheral_vision_index>" in agents_large
    assert "TIER1_UNIQUE_MARKER_01_END" not in agents_large  # No duplication between AGENTS.md and GEMINI.md
    for marker in big_markers:
        assert marker in combined_tier1, f"Lost Tier 1 memory marker {marker}"

    # Shrinking wiki prunes stale overflow rule files
    wiki_root = Path(os.environ["GOLEM_WIKI_DIR"])
    for idx in range(1, 5):
        p = wiki_root / "context" / "rules" / f"large_{idx:02d}.md"
        if p.exists():
            p.unlink()
    clear_mouth_workspace_cache()
    ensure_mouth_workspace(force=True)
    assert list(rules_dir.glob("wiki-tier1-*.md")) == []
    assert (ws / "GEMINI.md").is_symlink()

    # 3. Warm Mouth ACP session receives mid-session wiki update on next turn
    monkeypatch.setenv("MOUTH_BACKEND", "acp")
    monkeypatch.setenv("GOLEM_ENGINE", "acp")
    monkeypatch.setenv("GOLEM_ACP_MCP_TRANSPORT", "http")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("MOUTH_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("GOLEM_ACP_CMD", f"{sys.executable} {MOCK_ACP_SERVER}")

    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), engine="acp", bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus, nose_sentinel=NoseSentinel(bus=bus))
    slack = FakeSlackClient()

    seen_prompts: List[str] = []
    from golem.acp_client import get_shared_acp_client
    client_acp = get_shared_acp_client()
    orig_prompt_once = client_acp.prompt_once

    async def _spy_prompt_once(sid: str, prompt_text: str, **kwargs: Any) -> Dict[str, Any]:
        seen_prompts.append(prompt_text)
        return await orig_prompt_once(sid, prompt_text, **kwargs)

    monkeypatch.setattr(client_acp, "prompt_once", _spy_prompt_once)

    try:
        await gateway.handle_message(
            {
                "channel": "D_MEM",
                "thread_ts": "400.1",
                "ts": "400.10",
                "user": "U_CARL",
                "text": "Turn 1 hello",
            },
            slack,
        )
        sess = router.sessions["D_MEM:400.1"]
        sid_1 = sess.mouth_acp_session_id
        assert sid_1

        # Commit a new Tier 1 rule mid-thread
        wiki.write(
            "context/rules/mid_session_rule.md",
            "# Mid Session Rule\nAlways check ZFS scrub status before snapshots.\n",
            commit_msg="mid-session wiki update",
        )
        new_file = wiki_root / "context" / "rules" / "mid_session_rule.md"
        os.utime(new_file, (new_file.stat().st_atime + 5.0, new_file.stat().st_mtime + 5.0))

        await gateway.handle_message(
            {
                "channel": "D_MEM",
                "thread_ts": "400.1",
                "ts": "400.20",
                "user": "U_CARL",
                "text": "Turn 2 follow-up",
            },
            slack,
        )
        assert sess.mouth_acp_session_id == sid_1
        assert len(seen_prompts) >= 2
        assert "[Long-Term Wiki Memory Updated — Current Snapshot]" in seen_prompts[-1]
        assert "Always check ZFS scrub status before snapshots." in seen_prompts[-1]
    finally:
        await gateway.shutdown_mouth_mcp_server()
        await shutdown_shared_acp_client()
