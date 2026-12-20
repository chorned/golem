#!/usr/bin/env python3
"""
tests/test_cho1130_mcp_tool_hardening.py
Comprehensive hardening tests for CHO-1130 across all 13 `golem-mouth` MCP tool handlers,
`LoopbackMouthMCPServer` HTTP/JSON-RPC boundary, REST branch in `IngressGateway._run_mouth_turn`,
and `LinearBridge.create_plan_with_subtasks`.
"""

from __future__ import annotations

import asyncio
import json
import socket
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Tuple
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from golem.bus import ShoulderTapEventBus
from golem.ingress import (
    IngressGateway,
    _THREAD_PLAN_CACHE,
    _handle_read_project_file,
    execute_tool,
)
from golem.linear_bridge import LinearBridge, normalize_plan_subtasks
from golem.mouth_mcp import LoopbackMouthMCPServer
from golem.router import SessionRouter
from golem.session import SessionHandle
from golem.wiki import GolemWiki


def _http_post_mcp(
    srv: LoopbackMouthMCPServer,
    payload: Dict[str, Any],
    extra_headers: Dict[str, str] | None = None,
) -> Tuple[int, Dict[str, Any]]:
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {srv.token}",
        **(extra_headers or {}),
    }
    req = urllib.request.Request(
        srv.url,
        data=json.dumps(payload).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return int(resp.status), json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {"raw": raw}
        return int(exc.code), parsed


def _call_mcp_tool(
    srv: LoopbackMouthMCPServer,
    name: str,
    arguments: Any,
    extra_headers: Dict[str, str] | None = None,
) -> Tuple[int, bool, Dict[str, Any]]:
    status, rpc = _http_post_mcp(
        srv,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
        extra_headers=extra_headers,
    )
    assert status == 200, f"Expected HTTP 200 (never 500) for {name}({arguments!r}), got {status}: {rpc}"
    res = rpc["result"]
    is_err = bool(res.get("isError"))
    body = json.loads(res["content"][0]["text"])
    return status, is_err, body


# ---------------------------------------------------------------------------
# 1. LinearBridge.create_plan_with_subtasks & normalize_plan_subtasks
# ---------------------------------------------------------------------------


def test_normalize_plan_subtasks_aliases_and_validation() -> None:
    # Dict subtasks -> "title: description" string
    assert normalize_plan_subtasks([
        {"title": "Step 1", "description": "Inspect logs"},
        {"title": "Step 2"},
        {"description": "Verify output"},
        "Step 4 plain",
    ]) == [
        "Step 1: Inspect logs",
        "Step 2",
        "Verify output",
        "Step 4 plain",
    ]
    # Avoid duplicating title when description already starts with title
    assert normalize_plan_subtasks([{"title": "Audit", "description": "Audit all containers"}]) == [
        "Audit all containers"
    ]
    # Single string or single dict coerced to list
    assert normalize_plan_subtasks("Single step") == ["Single step"]
    assert normalize_plan_subtasks({"title": "Solo", "description": "Do it"}) == ["Solo: Do it"]

    # Invalid inputs raise ValueError / TypeError
    with pytest.raises(ValueError):
        normalize_plan_subtasks([])
    with pytest.raises(ValueError):
        normalize_plan_subtasks([{}])
    with pytest.raises(ValueError):
        normalize_plan_subtasks("")
    with pytest.raises(TypeError):
        normalize_plan_subtasks(123)
    with pytest.raises(TypeError):
        normalize_plan_subtasks([123])


@pytest.mark.asyncio
async def test_linear_bridge_create_plan_with_dict_subtasks_and_validation() -> None:
    bridge = LinearBridge(api_key="mock_key", project_slug="golem-brain-109337da0931")
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = {"in progress": "st-prog", "planned": "st-plan"}

    parent_resp = {"issueCreate": {"issue": {"id": "p-1", "identifier": "CHO-900", "url": "http://p", "title": "Plan"}}}
    c1 = {"issueCreate": {"issue": {"id": "c-1", "identifier": "CHO-901", "url": "http://c1", "title": "[1/2] S1"}}}
    c2 = {"issueCreate": {"issue": {"id": "c-2", "identifier": "CHO-902", "url": "http://c2", "title": "[2/2] S2"}}}

    mock_exec = AsyncMock(side_effect=[parent_resp, c1, c2])
    with patch.object(bridge, "execute_query", mock_exec):
        plan = await bridge.create_plan_with_subtasks(
            parent_title="Harden MCP",
            parent_description="All 13 tools",
            subtasks=[
                {"title": "Audit ingress", "description": "Check all handlers"},
                {"title": "Add tests"},
            ],
        )

    assert plan["parent"]["identifier"] == "CHO-900"
    assert len(plan["subtasks"]) == 2
    child_titles = [call[0][1]["input"]["title"] for call in mock_exec.call_args_list[1:]]
    assert "[1/2] Audit ingress: Check all handlers" in child_titles
    assert "[2/2] Add tests" in child_titles

    # Invalid arguments raise ValueError / TypeError cleanly before GraphQL
    with pytest.raises(ValueError):
        await bridge.create_plan_with_subtasks("", "desc", ["S1"])
    with pytest.raises(TypeError):
        await bridge.create_plan_with_subtasks(123, "desc", ["S1"])  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        await bridge.create_plan_with_subtasks("Title", "desc", 999)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 2. All 13 golem-mouth MCP tools over real HTTP LoopbackMouthMCPServer
#    (Zero HTTP 500s on bad args, missing files, sandbox errors, WikiErrors)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_all_13_mcp_tools_bad_args_never_return_http_500(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOLEM_WIKI_DIR", str(tmp_path / "wiki"))
    bus = ShoulderTapEventBus()
    router = SessionRouter(default_target_cwd=str(tmp_path), bus=bus)
    gateway = IngressGateway(router=router, sensory_bus=bus)
    gateway.linear_bridge = None
    monkeypatch.setattr(gateway, "_get_linear_bridge", lambda: None)

    srv = LoopbackMouthMCPServer(gateway=gateway)
    await srv.start()
    try:
        cases = [
            # 1. read_project_file
            ("read_project_file", {}),
            ("read_project_file", {"path": 123}),
            ("read_project_file", {"path": "foo\x00bar"}),
            ("read_project_file", {"path": str(tmp_path), "max_lines": -5}),
            ("read_project_file", {"path": str(tmp_path), "max_lines": True}),
            ("read_project_file", {"path": str(tmp_path), "max_lines": "not_an_int"}),
            ("read_project_file", {"path": str(tmp_path), "pattern": 42}),
            # 2. consult_memory
            ("consult_memory", {}),
            ("consult_memory", {"path": ["a.md"]}),
            ("consult_memory", {"path": "bad\x00path.md"}),
            ("consult_memory", {"path": "../../etc/passwd"}),
            # 3. check_eyes
            ("check_eyes", {"pane": 123}),
            # 4. check_nose
            ("check_nose", {"trigger_fresh_sniff": "not-a-bool"}),
            ("check_nose", {"trigger_fresh_sniff": [1]}),
            # 5. share_artifact (ValueError, FileNotFoundError, SandboxSecurityError/PermissionError, TypeError)
            ("share_artifact", {}),
            ("share_artifact", {"artifact_id": "missing_art_999"}),
            ("share_artifact", {"path": "/etc/passwd"}),
            ("share_artifact", {"path": 123}),
            # 6. propose_memory_update (ValueError, TypeError, WikiSecurityError)
            ("propose_memory_update", {}),
            ("propose_memory_update", {"changes": []}),
            ("propose_memory_update", {"changes": "not-a-list"}),
            ("propose_memory_update", {"changes": [{"rel_path": "context/a.md"}]}),  # missing content
            ("propose_memory_update", {"changes": [{"rel_path": "../../escape.md", "content": "x"}]}),
            # 7. plan_task_with_subtasks (bridge=None + bad args)
            ("plan_task_with_subtasks", {}),
            ("plan_task_with_subtasks", {"parent_title": 123, "subtasks": ["a"]}),
            ("plan_task_with_subtasks", {"parent_title": "Plan", "subtasks": 123}),
            # 8. check_linear_task_status (bridge=None + bad args)
            ("check_linear_task_status", {"query": ["CHO-1"]}),
            ("check_linear_task_status", {"query": "CHO-1"}),
            # 9. settle_linear_subtasks (bridge=None + bad args)
            ("settle_linear_subtasks", {"issue_keys": 123}),
            ("settle_linear_subtasks", {"issue_keys": ["CHO-1"]}),
            # 10. approve_linear_task (bridge=None + bad args)
            ("approve_linear_task", {"issue_key": 123}),
            ("approve_linear_task", {"issue_key": "CHO-1"}),
            # 11. cancel_active_task
            ("cancel_active_task", {"reason": 123}),
            # 12. dispatch_subtasks
            ("dispatch_subtasks", {"execution_mode": "invalid", "subtasks": []}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": "not-a-list"}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": "abc", "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": True, "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": []}),
            # 13. dispatch_task
            ("dispatch_task", {}),
            ("dispatch_task", {"task_description": 123}),
            ("dispatch_task", {"task_description": "run", "target_node": 99}),
            ("dispatch_task", {"task_description": "run", "subtask_issue_ids": 99}),
            # Unknown / empty tool name & malformed arguments
            ("nonexistent_tool", {}),
            ("", {}),
            ("read_project_file", [1, 2, 3]),
            ("read_project_file", "not valid json"),
        ]

        for tool_name, tool_args in cases:
            http_status, is_err, body = await asyncio.to_thread(_call_mcp_tool, srv, tool_name, tool_args)
            assert http_status == 200
            assert is_err is True, f"Expected isError=True for {tool_name}({tool_args!r}), got {body}"
            assert body.get("status") == "ERROR", f"Expected status=ERROR for {tool_name}({tool_args!r}), got {body}"
            assert body.get("error"), f"Expected non-empty error for {tool_name}({tool_args!r}), got {body}"

        # Malformed Content-Length returns HTTP 400 (never 500)
        def _send_bad_content_length() -> bytes:
            with socket.create_connection(("127.0.0.1", srv.port), timeout=5.0) as sock:
                raw_req = (
                    f"POST /mcp HTTP/1.1\r\n"
                    f"Host: 127.0.0.1:{srv.port}\r\n"
                    f"Authorization: Bearer {srv.token}\r\n"
                    f"Content-Length: notanint\r\n\r\n"
                ).encode("ascii")
                sock.sendall(raw_req)
                return sock.recv(4096)

        raw_resp = await asyncio.to_thread(_send_bad_content_length)
        assert raw_resp.startswith(b"HTTP/1.1 400 ")

        # Unexpected exception raised by gateway._execute_tool_call still yields HTTP 200 isError=True
        monkeypatch.setattr(gateway, "_execute_tool_call", AsyncMock(side_effect=RuntimeError("boom")))
        http_status, is_err, body = await asyncio.to_thread(_call_mcp_tool, srv, "check_eyes", {})
        assert http_status == 200
        assert is_err is True
        assert body["status"] == "ERROR"
        assert "boom" in body["error"]
    finally:
        await srv.stop()


# ---------------------------------------------------------------------------
# 3. Safe alias normalizations & bridge-is-None guards
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_alias_normalizations_across_tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    wiki_dir = tmp_path / "wiki"
    monkeypatch.setenv("GOLEM_WIKI_DIR", str(wiki_dir))
    wiki = GolemWiki(wiki_dir=str(wiki_dir))
    wiki.write("context/rules/test.md", "# Rule\nStay safe.\n", commit_msg="init")

    gateway = IngressGateway()
    mock_bridge = MagicMock()
    mock_bridge.create_plan_with_subtasks = AsyncMock(
        return_value={
            "parent": {"id": "p1", "identifier": "CHO-500", "url": "http://p", "title": "My Plan"},
            "subtasks": [
                {"id": "s1", "identifier": "CHO-501", "title": "[1/2] First"},
                {"id": "s2", "identifier": "CHO-502", "title": "[2/2] Second"},
            ],
        }
    )
    mock_bridge.get_issue = AsyncMock(
        return_value={"ok": True, "id": "u1", "identifier": "CHO-500", "title": "My Plan", "state": {"name": "In Progress"}}
    )
    mock_bridge.settle_subtask_and_evaluate_parent = AsyncMock(
        return_value={"subtask_settled": True, "parent_settled": False}
    )
    mock_bridge.approve_and_complete_tree = AsyncMock(return_value=True)
    gateway.linear_bridge = mock_bridge

    session = SessionHandle(session_id="C_ALIAS:1.1", channel="C_ALIAS", thread_ts="1.1", target_cwd=str(tmp_path))

    # 1. plan_task_with_subtasks: title/description -> parent_title/parent_description & dict subtasks -> string
    plan_res = await gateway._execute_tool_call(
        "plan_task_with_subtasks",
        {
            "title": "My Plan",
            "description": "Full scope",
            "subtasks": [
                {"title": "First", "description": "Do step one"},
                {"title": "Second"},
            ],
        },
        session=session,
        channel="C_ALIAS",
        thread_ts="1.1",
    )
    assert plan_res["status"] == "PLAN_CREATED"
    assert plan_res["parent_key"] == "CHO-500"
    call_args = mock_bridge.create_plan_with_subtasks.call_args[0]
    assert call_args[0] == "My Plan"
    assert "Full scope" in call_args[1]
    assert call_args[2] == ["First: Do step one", "Second"]

    # 2. check_linear_task_status: issue_key / ticket_key / id -> query
    for alias_key in ("issue_key", "ticket_key", "id"):
        mock_bridge.get_issue.reset_mock()
        chk = await gateway._execute_tool_call(
            "check_linear_task_status",
            {alias_key: "CHO-500"},
            session=session,
        )
        assert chk["status"] == "SUCCESS"
        assert chk["mode"] == "issue"
        mock_bridge.get_issue.assert_awaited_once_with("CHO-500")

    # 3. settle_linear_subtasks: subtask_keys / keys -> issue_keys, summary -> completion_summary, single-string -> list
    for alias_payload, expected_keys in [
        ({"subtask_keys": ["CHO-501"], "summary": "Done via subtask_keys"}, ["CHO-501"]),
        ({"keys": ["CHO-502"], "summary": "Done via keys"}, ["CHO-502"]),
        ({"issue_keys": "CHO-501", "summary": "Single string"}, ["CHO-501"]),
        ({"issue_keys": "CHO-501, CHO-502", "summary": "Comma string"}, ["CHO-501", "CHO-502"]),
    ]:
        mock_bridge.settle_subtask_and_evaluate_parent.reset_mock()
        s_res = await gateway._execute_tool_call(
            "settle_linear_subtasks",
            alias_payload,
            session=session,
            channel="C_ALIAS",
            thread_ts="1.1",
        )
        assert s_res["status"] == "SUCCESS"
        assert s_res["settled_keys"] == expected_keys
        called_ids = [
            c.kwargs["subtask_id"] for c in mock_bridge.settle_subtask_and_evaluate_parent.call_args_list
        ]
        assert called_ids == expected_keys
        assert alias_payload["summary"] in mock_bridge.settle_subtask_and_evaluate_parent.call_args_list[0].kwargs["output_tail"]

    # 4. approve_linear_task: parent_key -> issue_key
    mock_bridge.approve_and_complete_tree.reset_mock()
    app_res = await gateway._execute_tool_call(
        "approve_linear_task",
        {"parent_key": "CHO-500", "signoff_comment": "Ship it"},
        session=session,
        channel="C_ALIAS",
        thread_ts="1.1",
    )
    assert app_res["status"] == "SUCCESS"
    mock_bridge.approve_and_complete_tree.assert_awaited_once_with("CHO-500", "Ship it")

    # 5. propose_memory_update: path -> rel_path
    prop_res = await gateway._execute_tool_call(
        "propose_memory_update",
        {
            "summary": "Update rule via path alias",
            "changes": [{"tier": "fact", "path": "context/rules/test.md", "content": "# Rule\nUpdated.\n"}],
        },
        session=session,
    )
    assert prop_res["status"] == "SUCCESS"
    assert prop_res["changes_count"] == 1
    assert session.pending_memory_proposal.changes[0].rel_path == "context/rules/test.md"

    # 6. consult_memory: rel_path -> path
    mem_res = await gateway._execute_tool_call("consult_memory", {"rel_path": "context/rules/test.md"})
    assert mem_res["status"] == "SUCCESS"
    assert "Stay safe." in mem_res["content"]

    # 7. dispatch_subtasks: string subtask_index coercion ("2" -> CHO-502)
    captured_subtasks: list[dict[str, Any]] = []

    async def _fake_backstage(**kwargs: Any) -> Dict[str, Any]:
        captured_subtasks.extend(kwargs.get("subtasks", []))
        return {"status": "SUCCESS", "output_tail": "ok"}

    gateway._execute_backstage_task = AsyncMock(side_effect=_fake_backstage)
    ds_res = await gateway._execute_tool_call(
        "dispatch_subtasks",
        {
            "execution_mode": "parallel",
            "subtasks": [{"subtask_index": "2", "task_brief": "Run step 2"}],
        },
        session=session,
        channel="C_ALIAS",
        thread_ts="1.1",
    )
    assert ds_res["status"] == "SUCCESS"
    assert captured_subtasks[0]["subtask_index"] == 2
    assert captured_subtasks[0]["issue_key"] == "CHO-502"

    # 8. check_nose: string "false" coerces to False (not True!)
    mock_nose = MagicMock()
    mock_nose.get_telemetry_digest = MagicMock(return_value={"smells_off": False, "verdict_summary": "clean"})
    gateway.nose_sentinel = mock_nose
    nose_res = await gateway._execute_tool_call("check_nose", {"trigger_fresh_sniff": "false"})
    assert nose_res["smells_off"] is False
    mock_nose.get_telemetry_digest.assert_called_once_with(trigger_fresh_sniff=False)

    _THREAD_PLAN_CACHE.pop("C_ALIAS:1.1", None)


# ---------------------------------------------------------------------------
# 4. approve_linear_task: post-success cached state mutation invariant
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_approve_linear_task_only_mutates_cache_after_bridge_success() -> None:
    gateway = IngressGateway()
    mock_bridge = MagicMock()
    mock_bridge.approve_and_complete_tree = AsyncMock(side_effect=RuntimeError("Linear 503"))
    gateway.linear_bridge = mock_bridge

    thread_ref = "C_APP:99.1"
    session = SessionHandle(session_id=thread_ref, channel="C_APP", thread_ts="99.1")
    cached_plan = {
        "parent": {"identifier": "CHO-700", "state": "Claimed Fixed"},
        "subtasks": [
            {"identifier": "CHO-701", "state": "Claimed Fixed"},
            {"identifier": "CHO-702", "state": "Claimed Fixed"},
        ],
    }
    session.linear_plan_cache = cached_plan
    _THREAD_PLAN_CACHE[thread_ref] = cached_plan

    try:
        # Failure case: bridge raises -> cached state MUST remain "Claimed Fixed"
        err_res = await gateway._execute_tool_call(
            "approve_linear_task",
            {"parent_key": "CHO-700"},
            session=session,
            channel="C_APP",
            thread_ts="99.1",
        )
        assert err_res["status"] == "ERROR"
        assert err_res["is_error"] is True
        assert cached_plan["parent"]["state"] == "Claimed Fixed"
        assert all(st["state"] == "Claimed Fixed" for st in cached_plan["subtasks"])

        # Bridge returns False -> cached state MUST remain "Claimed Fixed"
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=False)
        false_res = await gateway._execute_tool_call(
            "approve_linear_task",
            {"parent_key": "CHO-700"},
            session=session,
            channel="C_APP",
            thread_ts="99.1",
        )
        assert false_res["status"] == "ERROR"
        assert cached_plan["parent"]["state"] == "Claimed Fixed"

        # Success case: bridge returns True -> cached state mutates to "Completed"
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=True)
        ok_res = await gateway._execute_tool_call(
            "approve_linear_task",
            {"parent_key": "CHO-700"},
            session=session,
            channel="C_APP",
            thread_ts="99.1",
        )
        assert ok_res["status"] == "SUCCESS"
        assert cached_plan["parent"]["state"] == "Completed"
        assert all(st["state"] == "Completed" for st in cached_plan["subtasks"])
    finally:
        _THREAD_PLAN_CACHE.pop(thread_ref, None)


# ---------------------------------------------------------------------------
# 5. REST branch parity in IngressGateway._run_mouth_turn (around L7450)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_rest_branch_hardening_aliases_and_post_success_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "rest")
    monkeypatch.setenv("GOLEM_WIKI_DIR", str(tmp_path / "wiki"))

    gateway = IngressGateway()
    mock_bridge = MagicMock()
    mock_bridge.approve_and_complete_tree = AsyncMock(side_effect=RuntimeError("Linear network fail"))
    gateway.linear_bridge = mock_bridge

    thread_ref = "C_REST:50.1"
    session = SessionHandle(session_id=thread_ref, channel="C_REST", thread_ts="50.1", target_cwd=str(tmp_path))
    cached_plan = {
        "parent": {"identifier": "CHO-800", "state": "Claimed Fixed"},
        "subtasks": [{"identifier": "CHO-801", "state": "Claimed Fixed"}],
    }
    session.linear_plan_cache = cached_plan
    _THREAD_PLAN_CACHE[thread_ref] = cached_plan

    client = AsyncMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "50.2"})
    client.reactions_add = AsyncMock(return_value={"ok": True})
    client.reactions_remove = AsyncMock(return_value={"ok": True})

    turn1_approve = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "approve_linear_task",
                                "args": {"parent_key": "CHO-800"},
                            }
                        }
                    ]
                },
                "finishReason": "STOP",
            }
        ]
    }
    turn2_reply = {
        "candidates": [
            {
                "content": {"parts": [{"text": "Linear failed, ticket left unchanged."}]},
                "finishReason": "STOP",
            }
        ]
    }

    try:
        with patch("golem.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
             patch("golem.ingress.set_assistant_status", new_callable=AsyncMock):
            mock_gemini.side_effect = [turn1_approve, turn2_reply]
            await gateway._run_mouth_turn(
                session=session,
                prompt="Approve CHO-800",
                client=client,
                channel="C_REST",
                thread_ts="50.1",
                ts="50.1",
                is_imessage=False,
            )

        mock_bridge.approve_and_complete_tree.assert_awaited_once_with("CHO-800", "Approved by Carl.")
        # Cached state must NOT be mutated on failure in REST branch either
        assert cached_plan["parent"]["state"] == "Claimed Fixed"
        assert cached_plan["subtasks"][0]["state"] == "Claimed Fixed"
    finally:
        _THREAD_PLAN_CACHE.pop(thread_ref, None)


@pytest.mark.asyncio
async def test_rest_branch_aliases_for_plan_check_propose_and_subtask_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MOUTH_BACKEND", "rest")
    wiki_dir = tmp_path / "wiki"
    monkeypatch.setenv("GOLEM_WIKI_DIR", str(wiki_dir))
    GolemWiki(wiki_dir=str(wiki_dir)).write("context/rules/r.md", "# R\nv1\n", commit_msg="init")

    gateway = IngressGateway()
    mock_bridge = MagicMock()
    mock_bridge.create_plan_with_subtasks = AsyncMock(
        return_value={
            "parent": {"id": "p1", "identifier": "CHO-810", "url": "http://p", "title": "Rest Plan"},
            "subtasks": [
                {"id": "s1", "identifier": "CHO-811", "title": "[1/2] A"},
                {"id": "s2", "identifier": "CHO-812", "title": "[2/2] B"},
            ],
        }
    )
    mock_bridge.get_issue = AsyncMock(
        return_value={"ok": True, "id": "p1", "identifier": "CHO-810", "title": "Rest Plan", "state": {"name": "In Progress"}}
    )
    gateway.linear_bridge = mock_bridge

    captured_dispatches: list[dict[str, Any]] = []

    async def _fake_backstage(**kwargs: Any) -> Dict[str, Any]:
        captured_dispatches.append(dict(kwargs))
        return {"status": "SUCCESS", "output_tail": "done"}

    gateway._execute_backstage_task = AsyncMock(side_effect=_fake_backstage)

    client = AsyncMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "51.2"})
    client.reactions_add = AsyncMock(return_value={"ok": True})
    client.reactions_remove = AsyncMock(return_value={"ok": True})

    thread_ref = "C_REST2:51.1"
    session = SessionHandle(session_id=thread_ref, channel="C_REST2", thread_ts="51.1", target_cwd=str(tmp_path))

    def _fn_turn(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        return {"candidates": [{"content": {"parts": [{"functionCall": {"name": name, "args": args}}]}, "finishReason": "STOP"}]}

    final_turn = {"candidates": [{"content": {"parts": [{"text": "All REST aliases worked."}]}, "finishReason": "STOP"}]}

    try:
        with patch("golem.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
             patch("golem.ingress.set_assistant_status", new_callable=AsyncMock):
            # 1) plan_task_with_subtasks with title/description + dict subtasks -> dispatch_subtasks with string subtask_index
            mock_gemini.side_effect = [
                _fn_turn("plan_task_with_subtasks", {
                    "title": "Rest Plan",
                    "description": "Scope via alias",
                    "subtasks": [{"title": "A", "description": "Do A"}, {"title": "B"}],
                }),
                _fn_turn("dispatch_subtasks", {
                    "execution_mode": "parallel",
                    "subtasks": [{"subtask_index": "2", "task_brief": "Run B"}],
                }),
                final_turn,
            ]
            await gateway._run_mouth_turn(
                session=session,
                prompt="Plan and run",
                client=client,
                channel="C_REST2",
                thread_ts="51.1",
                ts="51.1",
                is_imessage=False,
            )

        assert mock_bridge.create_plan_with_subtasks.call_args[0][0] == "Rest Plan"
        assert mock_bridge.create_plan_with_subtasks.call_args[0][2] == ["A: Do A", "B"]
        assert captured_dispatches[0]["subtasks"][0]["subtask_index"] == 2
        assert captured_dispatches[0]["subtasks"][0]["issue_key"] == "CHO-812"

        # 2) check_linear_task_status with ticket_key alias + propose_memory_update with path alias
        with patch("golem.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
             patch("golem.ingress.set_assistant_status", new_callable=AsyncMock):
            mock_gemini.side_effect = [
                _fn_turn("check_linear_task_status", {"ticket_key": "CHO-810"}),
                _fn_turn("propose_memory_update", {
                    "summary": "Update via REST",
                    "changes": [{"tier": "fact", "path": "context/rules/r.md", "content": "# R\nv2\n"}],
                }),
                final_turn,
            ]
            await gateway._run_mouth_turn(
                session=session,
                prompt="Check and propose",
                client=client,
                channel="C_REST2",
                thread_ts="51.1",
                ts="51.2",
                is_imessage=False,
            )

        mock_bridge.get_issue.assert_awaited_once_with("CHO-810")
        assert session.pending_memory_proposal.changes[0].rel_path == "context/rules/r.md"
    finally:
        _THREAD_PLAN_CACHE.pop(thread_ref, None)


@pytest.mark.asyncio
async def test_mcp_server_accepts_json_string_arguments(tmp_path: Path) -> None:
    sample = tmp_path / "hello.txt"
    sample.write_text("hello mcp", encoding="utf-8")

    gateway = IngressGateway()
    srv = LoopbackMouthMCPServer(gateway=gateway)
    await srv.start()
    try:
        http_status, is_err, body = await asyncio.to_thread(
            _call_mcp_tool, srv, "read_project_file", json.dumps({"path": str(sample)})
        )
        assert http_status == 200
        assert is_err is False
        assert body["status"] == "SUCCESS"
        assert body["content"] == "hello mcp"
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_standalone_read_and_execute_tool_hardening(tmp_path: Path) -> None:
    res_null = await _handle_read_project_file({"path": f"{tmp_path}/bad\x00name"})
    assert res_null["status"] == "ERROR"
    assert res_null["is_error"] is True

    res_bad_args = await execute_tool("dispatch_task", "not-a-dict")  # type: ignore[arg-type]
    assert res_bad_args["status"] == "ERROR"
    assert res_bad_args["is_error"] is True
