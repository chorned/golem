#!/usr/bin/env python3
"""
tests/test_cho1132_mouth_mcp_contract_and_handlers.py
Unit tests for CHO-1132 covering:
1. `_ACP_LIAISON_MCP_CONTRACT` exact parameter signatures for all 13 `golem-mouth`
   MCP tools (matching `get_mouth_tools_declaration()` / `get_mcp_tools_definitions()`,
   required vs optional `?` markers, nested object fields, enums) and the `<22,000`
   UTF-8 byte rule-file limit across generated Mouth workspace files.
2. All 13 hardened `golem-mouth` handlers (`IngressGateway._execute_tool_call`,
   standalone `execute_tool`, REST branch in `_run_mouth_turn`, and
   `LoopbackMouthMCPServer` HTTP/JSON-RPC boundary) and
   `LinearBridge.create_plan_with_subtasks` / `normalize_plan_subtasks`:
   - Guessed alias fallbacks across handlers
   - Dict subtasks and single-string subtask normalization
   - Single-string & comma-separated `issue_keys` coercion
   - Malformed / empty arguments returning structured ERROR with no unhandled exceptions
   - `bridge is None` guards across all 4 Linear tools
   - `approve_linear_task` post-success cache mutation invariant (MCP + REST paths)

Compatible with both `.venv/bin/python -m unittest` and `.venv/bin/pytest`.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, MagicMock, patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

import tests  # noqa: F401
import golem.outbox as outbox_mod
import golem.wiki as wiki_mod
from golem.bus import ShoulderTapEventBus
from golem.ingress import (
    IngressGateway,
    _THREAD_PLAN_CACHE,
    execute_tool,
    get_mouth_tools_declaration,
)
from golem.linear_bridge import LinearBridge, normalize_plan_subtasks
from golem.memory.peripheral import clear_peripheral_vision_cache
from golem.mouth import BASE_CHIEF_OF_STAFF_INSTRUCTION
from golem.mouth_acp import (
    _ACP_LIAISON_MCP_CONTRACT,
    _FALLBACK_MOUTH_MCP_TOOLS,
    _MAX_RULE_FILE_BYTES,
    clear_mouth_workspace_cache,
    ensure_mouth_workspace,
)
from golem.mouth_mcp import LoopbackMouthMCPServer, get_mcp_tools_definitions
from golem.router import SessionRouter
from golem.session import SessionHandle
from golem.wiki import GolemWiki


def _split_top_level_csv(expr: str) -> List[str]:
    """Split a comma-separated parameter list while respecting nested `{}`/`[]`/`()`."""
    parts: List[str] = []
    depth = 0
    buf: List[str] = []
    for ch in expr:
        if ch in "{[(":
            depth += 1
            buf.append(ch)
        elif ch in "}])":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            item = "".join(buf).strip()
            if item:
                parts.append(item)
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_contract_signatures(contract: str) -> Dict[str, str]:
    """Extract `{tool_name: raw_params_expr}` from bullet lines in `_ACP_LIAISON_MCP_CONTRACT`."""
    sigs: Dict[str, str] = {}
    for line in contract.splitlines():
        m = re.match(r"^\s*-\s*`([a-z_]+)\((.*)\)`\s*[—-]", line)
        if m:
            sigs[m.group(1)] = m.group(2).strip()
    return sigs


def _parse_param_specs(params_expr: str) -> Dict[str, Tuple[bool, str]]:
    """Parse `name[?]: type` items into `{name: (is_optional, type_str)}`."""
    out: Dict[str, Tuple[bool, str]] = {}
    for item in _split_top_level_csv(params_expr):
        if ":" not in item:
            continue
        lhs, rhs = item.split(":", 1)
        lhs = lhs.strip()
        is_opt = lhs.endswith("?")
        name = lhs[:-1].strip() if is_opt else lhs
        out[name] = (is_opt, rhs.strip())
    return out


def _http_post_mcp(
    srv: LoopbackMouthMCPServer,
    payload: Dict[str, Any],
) -> Tuple[int, Dict[str, Any]]:
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {srv.token}",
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
) -> Tuple[int, bool, Dict[str, Any]]:
    status, rpc = _http_post_mcp(
        srv,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
    )
    res = rpc["result"]
    is_err = bool(res.get("isError"))
    body = json.loads(res["content"][0]["text"])
    return status, is_err, body


# ---------------------------------------------------------------------------
# 1. _ACP_LIAISON_MCP_CONTRACT Parameter Signatures & <22,000-Byte Limit
# ---------------------------------------------------------------------------


class TestAcpLiaisonMcpContract(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="golem_cho1132_contract_")
        self.tmp_path = Path(self._tmpdir.name)
        self._saved_env = {
            k: os.environ.get(k)
            for k in ("GOLEM_WIKI_DIR", "GOLEM_MOUTH_WORKSPACE_DIR")
        }
        self._orig_default_wiki = wiki_mod.DEFAULT_WIKI_DIR
        self.wiki_dir = self.tmp_path / "wiki"
        self.ws_dir = self.tmp_path / "mouth-workspace"
        os.environ["GOLEM_WIKI_DIR"] = str(self.wiki_dir)
        os.environ["GOLEM_MOUTH_WORKSPACE_DIR"] = str(self.ws_dir)
        wiki_mod.DEFAULT_WIKI_DIR = self.wiki_dir
        clear_mouth_workspace_cache()
        clear_peripheral_vision_cache()

    def tearDown(self) -> None:
        wiki_mod.DEFAULT_WIKI_DIR = self._orig_default_wiki
        for k, v in self._saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        clear_mouth_workspace_cache()
        clear_peripheral_vision_cache()
        self._tmpdir.cleanup()

    def test_contract_covers_all_13_golem_mouth_tools_and_exact_parameter_signatures(self) -> None:
        decls = get_mouth_tools_declaration()[0]["functionDeclarations"]
        mcp_defs = get_mcp_tools_definitions()
        sigs = _parse_contract_signatures(_ACP_LIAISON_MCP_CONTRACT)

        decl_names = {d["name"] for d in decls}
        mcp_names = {d["name"] for d in mcp_defs}
        contract_names = set(sigs.keys())

        self.assertEqual(len(decl_names), 13)
        self.assertEqual(decl_names, mcp_names)
        self.assertEqual(decl_names, set(_FALLBACK_MOUTH_MCP_TOOLS))
        self.assertEqual(
            contract_names,
            decl_names,
            f"Contract signatures drifted from declarations: missing={decl_names - contract_names}, extra={contract_names - decl_names}",
        )

        # Verify every parameter name and required vs optional (?) marker for all 13 tools
        for decl in decls:
            name = decl["name"]
            params_schema = decl.get("parameters") or {}
            props = params_schema.get("properties") or {}
            required_set = set(params_schema.get("required") or [])

            parsed_params = _parse_param_specs(sigs[name])
            self.assertEqual(
                set(parsed_params.keys()),
                set(props.keys()),
                f"Top-level parameter mismatch for '{name}': contract={set(parsed_params.keys())} vs schema={set(props.keys())}",
            )

            for prop_name in props:
                is_opt, _type_str = parsed_params[prop_name]
                if prop_name in required_set:
                    self.assertFalse(
                        is_opt,
                        f"Required parameter '{name}.{prop_name}' must not have '?' in _ACP_LIAISON_MCP_CONTRACT",
                    )
                else:
                    self.assertTrue(
                        is_opt,
                        f"Optional parameter '{name}.{prop_name}' must have '?' in _ACP_LIAISON_MCP_CONTRACT",
                    )

        # Verify nested object parameter signatures for dispatch_subtasks.subtasks & propose_memory_update.changes
        ds_params = _parse_param_specs(sigs["dispatch_subtasks"])
        ds_subtask_type = ds_params["subtasks"][1]
        m_ds = re.search(r"\{(.*)\}\[\]", ds_subtask_type)
        self.assertIsNotNone(m_ds, f"Expected array-of-object signature for dispatch_subtasks.subtasks: {ds_subtask_type}")
        ds_nested = _parse_param_specs(m_ds.group(1))
        ds_schema_sub = next(d for d in decls if d["name"] == "dispatch_subtasks")["parameters"]["properties"]["subtasks"]["items"]
        self.assertEqual(set(ds_nested.keys()), set(ds_schema_sub["properties"].keys()))
        for k in ds_schema_sub["properties"]:
            expected_opt = k not in set(ds_schema_sub.get("required") or [])
            self.assertEqual(ds_nested[k][0], expected_opt, f"Nested optionality mismatch for dispatch_subtasks.subtasks.{k}")

        pm_params = _parse_param_specs(sigs["propose_memory_update"])
        pm_changes_type = pm_params["changes"][1]
        m_pm = re.search(r"\{(.*)\}\[\]", pm_changes_type)
        self.assertIsNotNone(m_pm, f"Expected array-of-object signature for propose_memory_update.changes: {pm_changes_type}")
        pm_nested = _parse_param_specs(m_pm.group(1))
        pm_schema_chg = next(d for d in decls if d["name"] == "propose_memory_update")["parameters"]["properties"]["changes"]["items"]
        self.assertEqual(set(pm_nested.keys()), set(pm_schema_chg["properties"].keys()))
        for k in pm_schema_chg["properties"]:
            expected_opt = k not in set(pm_schema_chg.get("required") or [])
            self.assertEqual(pm_nested[k][0], expected_opt, f"Nested optionality mismatch for propose_memory_update.changes.{k}")

        # Verify key enums and schema-JSON read_file warning are present
        dt_target_node_type = _parse_param_specs(sigs["dispatch_task"])["target_node"][1]
        for node in ("hermes", "desktop-pc", "oci-machine", "personal-laptop"):
            self.assertIn(f'"{node}"', dt_target_node_type)
        self.assertIn('"parallel"|"sequential"', ds_params["execution_mode"][1])
        for tier in ("fact", "capability", "skill", "flow", "logbook"):
            self.assertIn(f'"{tier}"', pm_nested["tier"][1])
        self.assertIn("never call built-in `read_file` on MCP schema JSONs", _ACP_LIAISON_MCP_CONTRACT)

    def test_contract_and_generated_workspace_rule_files_strictly_under_22000_bytes(self) -> None:
        self.assertEqual(_MAX_RULE_FILE_BYTES, 22_000)

        contract_bytes = len(_ACP_LIAISON_MCP_CONTRACT.encode("utf-8"))
        self.assertLess(contract_bytes, 22_000, f"_ACP_LIAISON_MCP_CONTRACT is {contract_bytes} bytes (>= 22,000)")

        core_instruction = f"{BASE_CHIEF_OF_STAFF_INSTRUCTION.strip()}\n\n{_ACP_LIAISON_MCP_CONTRACT.strip()}\n"
        core_bytes = len(core_instruction.encode("utf-8"))
        self.assertLess(
            core_bytes,
            22_000,
            f"Core instruction (BASE_CHIEF_OF_STAFF_INSTRUCTION + _ACP_LIAISON_MCP_CONTRACT) is {core_bytes} bytes (>= 22,000)",
        )

        # Standard wiki workspace
        wiki = GolemWiki(wiki_dir=str(self.wiki_dir))
        wiki.write("context/rules/hermes.md", "# Hermes\nKeep backups verified.\n", commit_msg="init")
        ws = ensure_mouth_workspace(self.ws_dir, force=True)

        agents_bytes = (ws / "AGENTS.md").read_bytes()
        gemini_bytes = (ws / "GEMINI.md").read_bytes()
        self.assertLess(len(agents_bytes), 22_000)
        self.assertLess(len(gemini_bytes), 22_000)
        agents_text = agents_bytes.decode("utf-8")
        self.assertIn(_ACP_LIAISON_MCP_CONTRACT, agents_text)

        # Oversized (>35 KB) Tier 1 wiki still keeps AGENTS.md and every overflow file < 22,000 bytes
        for idx in range(1, 5):
            body = f"# Big Rule {idx}\n" + (f"rule-{idx}-entry: " + ("X" * 100) + "\n") * 90
            wiki.write(f"context/rules/big_{idx:02d}.md", body, commit_msg=f"big rule {idx}")

        clear_mouth_workspace_cache()
        clear_peripheral_vision_cache()
        ws = ensure_mouth_workspace(self.ws_dir, force=True)

        rule_files = [ws / "AGENTS.md", ws / "GEMINI.md", *sorted((ws / ".agents" / "rules").glob("wiki-tier1-*.md"))]
        self.assertGreaterEqual(len(rule_files), 3)
        for rf in rule_files:
            size = len(rf.read_bytes())
            self.assertLess(size, 22_000, f"Generated rule file {rf.name} is {size} bytes (must be < 22,000)")
        self.assertIn(_ACP_LIAISON_MCP_CONTRACT, (ws / "AGENTS.md").read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# 2. LinearBridge.create_plan_with_subtasks & normalize_plan_subtasks
# ---------------------------------------------------------------------------


class TestLinearBridgeCreatePlanWithSubtasks(unittest.IsolatedAsyncioTestCase):
    def test_normalize_plan_subtasks_aliases_single_inputs_and_dedup(self) -> None:
        self.assertEqual(
            normalize_plan_subtasks([
                {"title": "Step 1", "description": "Inspect logs"},
                {"name": "Step 2", "task_brief": "Run pytest"},
                {"role_name": "Step 3", "details": "Check diff"},
                {"task": "Step 4", "body": "Verify output"},
                {"summary": "Step 5"},
                {"description": "Description only"},
                {"title": "Audit", "description": "Audit every container"},
                "  Plain string step  ",
                "   ",
            ]),
            [
                "Step 1: Inspect logs",
                "Step 2: Run pytest",
                "Step 3: Check diff",
                "Step 4: Verify output",
                "Step 5",
                "Description only",
                "Audit every container",
                "Plain string step",
            ],
        )
        # Single string, single dict, and tuple coercion
        self.assertEqual(normalize_plan_subtasks("Solo subtask"), ["Solo subtask"])
        self.assertEqual(
            normalize_plan_subtasks({"title": "Solo", "description": "Execute solo"}),
            ["Solo: Execute solo"],
        )
        self.assertEqual(normalize_plan_subtasks(("A", "B")), ["A", "B"])

    def test_normalize_plan_subtasks_rejects_malformed_and_empty_inputs(self) -> None:
        for bad_val in (None, "", "   ", [], ["", "  "], [{}], [{"title": "  ", "description": ""}]):
            with self.subTest(bad_val=bad_val):
                with self.assertRaises(ValueError):
                    normalize_plan_subtasks(bad_val)

        for bad_type in (123, 3.14, [123], [{"title": 123}], [{"description": ["list"]}]):
            with self.subTest(bad_type=bad_type):
                with self.assertRaises(TypeError):
                    normalize_plan_subtasks(bad_type)

    async def test_create_plan_with_subtasks_dict_and_single_string_subtasks(self) -> None:
        bridge = LinearBridge(api_key="mock_key", project_slug="golem-brain-109337da0931")
        bridge._project_id_cache = "proj-1"
        bridge._team_id_cache = "team-1"
        bridge._state_cache = {"in progress": "st-prog", "planned": "st-plan"}

        parent_resp = {"issueCreate": {"issue": {"id": "p-1", "identifier": "CHO-900", "url": "http://p", "title": "Plan"}}}
        c1 = {"issueCreate": {"issue": {"id": "c-1", "identifier": "CHO-901", "url": "http://c1", "title": "[1/2] Audit: Check handlers"}}}
        c2 = {"issueCreate": {"issue": {"id": "c-2", "identifier": "CHO-902", "url": "http://c2", "title": "[2/2] Tests"}}}

        mock_exec = AsyncMock(side_effect=[parent_resp, c1, c2])
        with patch.object(bridge, "execute_query", mock_exec):
            plan = await bridge.create_plan_with_subtasks(
                parent_title="  Harden MCP  ",
                parent_description="All 13 tools",
                subtasks=[
                    {"title": "Audit", "description": "Check handlers"},
                    {"name": "Tests"},
                ],
            )

        self.assertEqual(plan["parent"]["identifier"], "CHO-900")
        self.assertEqual(len(plan["subtasks"]), 2)
        parent_input = mock_exec.call_args_list[0][0][1]["input"]
        self.assertEqual(parent_input["title"], "Harden MCP")
        child_titles = [call[0][1]["input"]["title"] for call in mock_exec.call_args_list[1:]]
        self.assertEqual(child_titles, ["[1/2] Audit: Check handlers", "[2/2] Tests"])

        # Single-string subtask coercion
        single_exec = AsyncMock(side_effect=[parent_resp, c1])
        with patch.object(bridge, "execute_query", single_exec):
            single_plan = await bridge.create_plan_with_subtasks(
                parent_title="Single Step Plan",
                parent_description="Scope",
                subtasks="Run verification suite",  # type: ignore[arg-type]
            )
        self.assertEqual(len(single_plan["subtasks"]), 1)
        self.assertEqual(single_exec.call_args_list[1][0][1]["input"]["title"], "[1/1] Run verification suite")

    async def test_create_plan_with_subtasks_validates_before_graphql_and_handles_existing_parent(self) -> None:
        bridge = LinearBridge(api_key="mock_key", project_slug="golem-brain-109337da0931")
        bridge._project_id_cache = "proj-1"
        bridge._team_id_cache = "team-1"
        bridge._state_cache = {"in progress": "st-prog", "planned": "st-plan"}

        mock_exec = AsyncMock()
        with patch.object(bridge, "execute_query", mock_exec):
            with self.assertRaises(ValueError):
                await bridge.create_plan_with_subtasks("", "desc", ["S1"])
            with self.assertRaises(ValueError):
                await bridge.create_plan_with_subtasks("Title", "desc", [])
            with self.assertRaises(ValueError):
                await bridge.create_plan_with_subtasks("Title", "desc", [{}])
            with self.assertRaises(TypeError):
                await bridge.create_plan_with_subtasks(123, "desc", ["S1"])  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                await bridge.create_plan_with_subtasks("Title", 456, ["S1"])  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                await bridge.create_plan_with_subtasks("Title", "desc", 999)  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                await bridge.create_plan_with_subtasks("Title", "desc", ["S1"], parent_key=123)  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                await bridge.create_plan_with_subtasks("Title", "desc", ["S1"], related_issue_key=123)  # type: ignore[arg-type]
        mock_exec.assert_not_awaited()

        # Existing parent_key resolves even when parent_title is empty
        existing_issue = {"id": "p-exist", "identifier": "CHO-950", "title": "Existing", "url": "http://p950"}
        get_resp = {"issue": existing_issue}
        update_resp = {"issueUpdate": {"issue": existing_issue}}
        child_resp = {"issueCreate": {"issue": {"id": "c-951", "identifier": "CHO-951", "title": "[1/1] Extra", "url": "http://c951"}}}
        with patch.object(bridge, "execute_query", AsyncMock(side_effect=[get_resp, update_resp, child_resp])):
            plan = await bridge.create_plan_with_subtasks(
                parent_title="",
                parent_description="Updated scope",
                subtasks=["Extra"],
                parent_key="CHO-950",
            )
        self.assertEqual(plan["parent"]["identifier"], "CHO-950")
        self.assertEqual(len(plan["subtasks"]), 1)

        # Unresolved parent_key with empty parent_title raises ValueError cleanly without creating an orphan parent
        unresolved_exec = AsyncMock(return_value={"issue": None})
        with patch.object(bridge, "execute_query", unresolved_exec):
            with self.assertRaises(ValueError):
                await bridge.create_plan_with_subtasks(
                    parent_title="",
                    parent_description="Scope",
                    subtasks=["Extra"],
                    parent_key="CHO-999",
                )
        self.assertEqual(unresolved_exec.await_count, 1)


# ---------------------------------------------------------------------------
# 3. All 13 Hardened golem-mouth Handlers
# ---------------------------------------------------------------------------


class TestAll13HardenedMouthHandlers(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="golem_cho1132_handlers_")
        self.tmp_path = Path(self._tmpdir.name)
        self._saved_env = {
            k: os.environ.get(k)
            for k in ("GOLEM_WIKI_DIR", "GOLEM_OUTBOX_DIR", "MOUTH_BACKEND")
        }
        self._orig_default_wiki = wiki_mod.DEFAULT_WIKI_DIR
        self.wiki_dir = self.tmp_path / "wiki"
        self.outbox_dir = self.tmp_path / "outbox"
        self.outbox_dir.mkdir(parents=True, exist_ok=True)
        os.environ["GOLEM_WIKI_DIR"] = str(self.wiki_dir)
        os.environ["GOLEM_OUTBOX_DIR"] = str(self.outbox_dir)
        wiki_mod.DEFAULT_WIKI_DIR = self.wiki_dir
        outbox_mod._DEFAULT_OUTBOX_MANAGER = None
        clear_peripheral_vision_cache()
        self._cached_threads: List[str] = []

    def tearDown(self) -> None:
        for ref in self._cached_threads:
            _THREAD_PLAN_CACHE.pop(ref, None)
        wiki_mod.DEFAULT_WIKI_DIR = self._orig_default_wiki
        outbox_mod._DEFAULT_OUTBOX_MANAGER = None
        for k, v in self._saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        clear_peripheral_vision_cache()
        self._tmpdir.cleanup()

    def _make_gateway(self, *, bridge: Any = None) -> IngressGateway:
        bus = ShoulderTapEventBus()
        router = SessionRouter(default_target_cwd=str(self.tmp_path), bus=bus)
        gw = IngressGateway(router=router, sensory_bus=bus)
        gw.linear_bridge = bridge
        if bridge is None:
            gw._get_linear_bridge = lambda: None  # type: ignore[method-assign]
        return gw

    async def test_bridge_is_none_guards_for_all_four_linear_tools(self) -> None:
        gateway = self._make_gateway(bridge=None)
        session = SessionHandle(session_id="C_NONE:1.1", channel="C_NONE", thread_ts="1.1", target_cwd=str(self.tmp_path))

        linear_calls = [
            ("plan_task_with_subtasks", {"parent_title": "Plan", "parent_description": "Desc", "subtasks": ["S1"]}),
            ("check_linear_task_status", {"query": "CHO-1"}),
            ("check_linear_task_status", {}),
            ("settle_linear_subtasks", {"issue_keys": ["CHO-1"], "completion_summary": "Done"}),
            ("approve_linear_task", {"issue_key": "CHO-1", "signoff_comment": "Approved"}),
        ]

        for tool_name, args in linear_calls:
            with self.subTest(tool=tool_name, args=args):
                res = await gateway._execute_tool_call(
                    tool_name,
                    args,
                    session=session,
                    channel="C_NONE",
                    thread_ts="1.1",
                )
                self.assertIsInstance(res, dict)
                self.assertEqual(res.get("status"), "ERROR")
                self.assertTrue(res.get("is_error"))
                self.assertEqual(res.get("error_type"), "RuntimeError")
                self.assertIn("LinearBridge", res.get("error", ""))

    async def test_all_13_handlers_malformed_and_empty_args_return_structured_error(self) -> None:
        mock_bridge = MagicMock()
        mock_bridge.create_plan_with_subtasks = AsyncMock(return_value="not-a-dict")
        mock_bridge.get_issue = AsyncMock(side_effect=RuntimeError("Linear 502"))
        mock_bridge.settle_subtask_and_evaluate_parent = AsyncMock(side_effect=RuntimeError("Linear timeout"))
        mock_bridge.approve_and_complete_tree = AsyncMock(side_effect=RuntimeError("Linear 503"))

        gateway = self._make_gateway(bridge=mock_bridge)
        gateway._execute_backstage_task = AsyncMock(return_value=None)
        session = SessionHandle(session_id="C_BAD:2.1", channel="C_BAD", thread_ts="2.1", target_cwd=str(self.tmp_path))

        bad_cases: List[Tuple[str, Any]] = [
            # 1. dispatch_task
            ("dispatch_task", {}),
            ("dispatch_task", {"task_description": "   "}),
            ("dispatch_task", {"task_description": 123}),
            ("dispatch_task", {"task_description": "ok", "command": 99}),
            ("dispatch_task", {"task_description": "ok", "cwd": ["dir"]}),
            ("dispatch_task", {"task_description": "ok", "target_node": 99}),
            ("dispatch_task", {"task_description": "ok", "worker": 99}),
            ("dispatch_task", {"task_description": "ok", "read_only": "maybe"}),
            ("dispatch_task", {"task_description": "ok", "subtask_issue_id": 123}),
            ("dispatch_task", {"task_description": "ok", "subtask_issue_ids": 123}),
            ("dispatch_task", {"task_description": "ok", "subtask_issue_ids": ["CHO-1", 2]}),
            ("dispatch_task", {"task_description": "backstage returns None"}),
            # 2. dispatch_subtasks
            ("dispatch_subtasks", {}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": []}),
            ("dispatch_subtasks", {"execution_mode": "bogus", "subtasks": [{"task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": 123, "subtasks": [{"task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": "not-a-list"}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": ["not-a-dict"]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": True, "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": 0, "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": -2, "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": "abc", "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"subtask_index": 1.5, "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"issue_key": 123, "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"read_only": "invalid", "task_brief": "x"}]}),
            ("dispatch_subtasks", {"execution_mode": "parallel", "subtasks": [{"task_brief": "backstage None"}]}),
            # 3. read_project_file
            ("read_project_file", {}),
            ("read_project_file", {"path": "   "}),
            ("read_project_file", {"path": 123}),
            ("read_project_file", {"path": f"{self.tmp_path}/bad\x00file"}),
            ("read_project_file", {"path": str(self.tmp_path), "max_lines": True}),
            ("read_project_file", {"path": str(self.tmp_path), "max_lines": 0}),
            ("read_project_file", {"path": str(self.tmp_path), "max_lines": -5}),
            ("read_project_file", {"path": str(self.tmp_path), "max_lines": "nan"}),
            ("read_project_file", {"path": str(self.tmp_path), "pattern": 42}),
            # 4. consult_memory
            ("consult_memory", {}),
            ("consult_memory", {"path": "   "}),
            ("consult_memory", {"path": ["a.md"]}),
            ("consult_memory", {"path": "bad\x00path.md"}),
            ("consult_memory", {"path": "../../etc/passwd"}),
            # 5. check_eyes
            ("check_eyes", {"pane": 123}),
            ("check_eyes", {"pane": ["runner"]}),
            # 6. check_nose
            ("check_nose", {"trigger_fresh_sniff": "maybe"}),
            ("check_nose", {"trigger_fresh_sniff": [1]}),
            ("check_nose", {"trigger_fresh_sniff": 2}),
            # 7. share_artifact
            ("share_artifact", {}),
            ("share_artifact", {"artifact_id": "nonexistent_art_999"}),
            ("share_artifact", {"path": "/etc/passwd"}),
            ("share_artifact", {"path": 123}),
            ("share_artifact", {"title": 123}),
            ("share_artifact", {"artifact_id": 123}),
            # 8. propose_memory_update
            ("propose_memory_update", {}),
            ("propose_memory_update", {"changes": []}),
            ("propose_memory_update", {"changes": "not-a-list"}),
            ("propose_memory_update", {"changes": [123]}),
            ("propose_memory_update", {"changes": [{"rel_path": "context/a.md"}]}),
            ("propose_memory_update", {"changes": [{"rel_path": "context/bad\x00.md", "content": "x"}]}),
            ("propose_memory_update", {"changes": [{"rel_path": "context/a.md", "content": 123}]}),
            ("propose_memory_update", {"changes": [{"rel_path": "context/a.md", "content": "x", "tier": 99}]}),
            ("propose_memory_update", {"changes": [{"rel_path": "../../escape.md", "content": "x"}]}),
            ("propose_memory_update", {"summary": 123, "changes": [{"rel_path": "context/a.md", "content": "x"}]}),
            # 9. plan_task_with_subtasks
            ("plan_task_with_subtasks", {}),
            ("plan_task_with_subtasks", {"parent_title": "   ", "subtasks": ["S1"]}),
            ("plan_task_with_subtasks", {"parent_title": 123, "subtasks": ["S1"]}),
            ("plan_task_with_subtasks", {"parent_title": "Plan", "parent_description": 123, "subtasks": ["S1"]}),
            ("plan_task_with_subtasks", {"parent_title": "Plan", "subtasks": []}),
            ("plan_task_with_subtasks", {"parent_title": "Plan", "subtasks": 123}),
            ("plan_task_with_subtasks", {"parent_title": "Plan", "subtasks": ["S1"]}),  # bridge returns non-dict
            # 10. check_linear_task_status
            ("check_linear_task_status", {"query": ["CHO-1"]}),
            ("check_linear_task_status", {"issue_key": 123}),
            ("check_linear_task_status", {"include_runtime_telemetry": "maybe"}),
            ("check_linear_task_status", {"query": "CHO-1"}),  # bridge raises RuntimeError
            # 11. settle_linear_subtasks
            ("settle_linear_subtasks", {}),  # no issue_keys and no pending subtasks
            ("settle_linear_subtasks", {"issue_keys": 123}),
            ("settle_linear_subtasks", {"issue_keys": ["CHO-1", 42]}),
            ("settle_linear_subtasks", {"issue_keys": ["CHO-1"], "summary": 123}),
            ("settle_linear_subtasks", {"issue_keys": ["CHO-1"]}),  # bridge raises RuntimeError
            # 12. approve_linear_task
            ("approve_linear_task", {}),  # no issue_key and no thread cache
            ("approve_linear_task", {"issue_key": 123}),
            ("approve_linear_task", {"parent_key": ["CHO-1"]}),
            ("approve_linear_task", {"issue_key": "CHO-1", "signoff_comment": 123}),
            ("approve_linear_task", {"issue_key": "CHO-1"}),  # bridge raises RuntimeError
            # 13. cancel_active_task
            ("cancel_active_task", {"reason": 123}),
            # Meta / unknown / malformed envelope
            ("", {}),
            ("unknown_mouth_tool", {}),
            ("check_eyes", "not-a-dict"),
            ("dispatch_task", [1, 2, 3]),
        ]

        for tool_name, tool_args in bad_cases:
            with self.subTest(tool=tool_name, args=tool_args):
                res = await gateway._execute_tool_call(
                    tool_name,
                    tool_args,  # type: ignore[arg-type]
                    session=session,
                    channel="C_BAD",
                    thread_ts="2.1",
                )
                self.assertIsInstance(res, dict)
                self.assertEqual(res.get("status"), "ERROR", f"Unexpected result for {tool_name}({tool_args!r}): {res}")
                self.assertTrue(res.get("is_error"), f"Expected is_error=True for {tool_name}({tool_args!r}): {res}")
                self.assertTrue(res.get("error"), f"Expected non-empty error for {tool_name}({tool_args!r}): {res}")
                self.assertTrue(res.get("error_type"), f"Expected error_type for {tool_name}({tool_args!r}): {res}")

        # cancel_active_task when session.cancel_execution raises still returns structured ERROR
        session.cancel_execution = AsyncMock(side_effect=RuntimeError("cancel boom"))  # type: ignore[method-assign]
        cancel_err = await gateway._execute_tool_call("cancel_active_task", {"reason": "stop"}, session=session)
        self.assertEqual(cancel_err["status"], "ERROR")
        self.assertTrue(cancel_err["is_error"])
        self.assertIn("cancel boom", cancel_err["error"])

        # settle_linear_subtasks mid-batch failure preserves partial settled_keys
        mock_bridge.settle_subtask_and_evaluate_parent = AsyncMock(
            side_effect=[{"subtask_settled": True, "parent_settled": False}, RuntimeError("rate limit")]
        )
        partial_res = await gateway._execute_tool_call(
            "settle_linear_subtasks",
            {"issue_keys": ["CHO-1", "CHO-2"]},
            session=session,
            channel="C_BAD",
            thread_ts="2.1",
        )
        self.assertEqual(partial_res["status"], "ERROR")
        self.assertTrue(partial_res["is_error"])
        self.assertEqual(partial_res["settled_keys"], ["CHO-1"])

    async def test_guessed_alias_fallbacks_and_happy_paths_across_all_13_handlers(self) -> None:
        # Prepare hermetic files for read_project_file, consult_memory, share_artifact
        sample_file = self.tmp_path / "sample.txt"
        sample_file.write_text("line1\nline2\nline3\n", encoding="utf-8")

        wiki = GolemWiki(wiki_dir=str(self.wiki_dir))
        wiki.write("context/rules/cho1132.md", "# Rule\nAlias test verified.\n", commit_msg="init")

        staged_artifact = self.outbox_dir / "briefing.txt"
        staged_artifact.write_text("Executive summary payload", encoding="utf-8")

        mock_bridge = MagicMock()
        mock_bridge.create_plan_with_subtasks = AsyncMock(
            return_value={
                "parent": {"id": "p1", "identifier": "CHO-600", "url": "http://p600", "title": "Plan 600"},
                "subtasks": [
                    {"id": "s1", "identifier": "CHO-601", "title": "[1/2] One"},
                    {"id": "s2", "identifier": "CHO-602", "title": "[2/2] Two"},
                ],
            }
        )
        mock_bridge.get_issue = AsyncMock(
            return_value={"ok": True, "id": "p1", "identifier": "CHO-600", "title": "Plan 600", "state": {"name": "In Progress"}}
        )
        mock_bridge.search_issues = AsyncMock(
            return_value=[{"identifier": "CHO-600", "title": "Plan 600", "state": {"name": "In Progress"}, "url": "http://p600"}]
        )
        mock_bridge.get_project_task_tree = AsyncMock(
            return_value=[{"identifier": "CHO-600", "title": "Plan 600", "state": {"name": "In Progress"}, "children": {"nodes": []}}]
        )
        mock_bridge.settle_subtask_and_evaluate_parent = AsyncMock(
            return_value={"subtask_settled": True, "parent_settled": False}
        )
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=True)

        gateway = self._make_gateway(bridge=mock_bridge)
        mock_nose = MagicMock()
        mock_nose.get_telemetry_digest = MagicMock(return_value={"smells_off": False, "verdict_summary": "nominal"})
        gateway.nose_sentinel = mock_nose

        thread_ref = "C_OK:3.1"
        self._cached_threads.append(thread_ref)
        session = SessionHandle(session_id=thread_ref, channel="C_OK", thread_ts="3.1", target_cwd=str(self.tmp_path))

        # 1. read_project_file: rel_path -> path + max_lines string coercion
        rpf = await gateway._execute_tool_call("read_project_file", {"rel_path": str(sample_file), "max_lines": "2"})
        self.assertEqual(rpf["status"], "SUCCESS")
        self.assertEqual(rpf["content"], "line1\nline2")
        self.assertTrue(rpf["truncated"])

        # 2. consult_memory: rel_path -> path (both gateway._execute_tool_call and standalone execute_tool)
        cm1 = await gateway._execute_tool_call("consult_memory", {"rel_path": "context/rules/cho1132.md"})
        self.assertEqual(cm1["status"], "SUCCESS")
        self.assertIn("Alias test verified.", cm1["content"])

        cm2 = await execute_tool("consult_memory", {"rel_path": "context/rules/cho1132.md"})
        self.assertEqual(cm2["status"], "SUCCESS")
        self.assertIn("Alias test verified.", cm2["content"])

        # 3. share_artifact: rel_path -> path inside isolated outbox
        slack_client = MagicMock()
        slack_client.files_upload_v2 = AsyncMock(return_value={"ok": True, "file": {"id": "F1"}})
        sa = await gateway._execute_tool_call(
            "share_artifact",
            {"rel_path": str(staged_artifact), "title": "Briefing"},
            session=session,
            client=slack_client,
            channel="C_OK",
            thread_ts="3.1",
        )
        self.assertEqual(sa.get("filename"), "briefing.txt")
        self.assertNotEqual(sa.get("status"), "ERROR")

        # 4. check_eyes: happy path with optional pane
        eyes = await gateway._execute_tool_call("check_eyes", {"pane": "runner"}, session=None)
        self.assertEqual(eyes["state"], "IDLE")

        # 5. check_nose: string/int boolean coercion ("false" -> False, "true" -> True)
        nose_false = await gateway._execute_tool_call("check_nose", {"trigger_fresh_sniff": "false"})
        self.assertFalse(nose_false["smells_off"])
        mock_nose.get_telemetry_digest.assert_called_with(trigger_fresh_sniff=False)
        await gateway._execute_tool_call("check_nose", {"trigger_fresh_sniff": "true"})
        mock_nose.get_telemetry_digest.assert_called_with(trigger_fresh_sniff=True)

        # 6. propose_memory_update: path -> rel_path + default summary & tier
        prop = await gateway._execute_tool_call(
            "propose_memory_update",
            {"changes": [{"path": "context/rules/cho1132.md", "content": "# Rule\nUpdated.\n"}]},
            session=session,
        )
        self.assertEqual(prop["status"], "SUCCESS")
        self.assertEqual(prop["changes_count"], 1)
        self.assertEqual(session.pending_memory_proposal.changes[0].rel_path, "context/rules/cho1132.md")
        self.assertEqual(session.pending_memory_proposal.changes[0].tier, "fact")

        # 7. plan_task_with_subtasks: title/description aliases + dict subtasks
        plan = await gateway._execute_tool_call(
            "plan_task_with_subtasks",
            {
                "title": "Plan 600",
                "description": "Full scope",
                "subtasks": [{"title": "One", "description": "Do 1"}, {"title": "Two"}],
            },
            session=session,
            channel="C_OK",
            thread_ts="3.1",
        )
        self.assertEqual(plan["status"], "PLAN_CREATED")
        self.assertEqual(plan["parent_key"], "CHO-600")
        p_args = mock_bridge.create_plan_with_subtasks.call_args[0]
        self.assertEqual(p_args[0], "Plan 600")
        self.assertIn("Full scope", p_args[1])
        self.assertEqual(p_args[2], ["One: Do 1", "Two"])

        # 8. check_linear_task_status: issue_key / ticket_key / id aliases + keyword search + tree list
        for alias in ("issue_key", "ticket_key", "id"):
            mock_bridge.get_issue.reset_mock()
            chk = await gateway._execute_tool_call("check_linear_task_status", {alias: "CHO-600"}, session=session)
            self.assertEqual(chk["status"], "SUCCESS")
            self.assertEqual(chk["mode"], "issue")
            mock_bridge.get_issue.assert_awaited_once_with("CHO-600")

        chk_search = await gateway._execute_tool_call("check_linear_task_status", {"query": "Plan 600"}, session=session)
        self.assertEqual(chk_search["mode"], "search")
        chk_tree = await gateway._execute_tool_call("check_linear_task_status", {}, session=session)
        self.assertEqual(chk_tree["status"], "SUCCESS")
        self.assertEqual(len(chk_tree["tasks"]), 1)

        # 9. settle_linear_subtasks: alias keys + single-string & comma-separated issue_keys + summary alias
        for payload, expected_keys in [
            ({"issue_keys": "CHO-601", "summary": "Single string"}, ["CHO-601"]),
            ({"issue_keys": "CHO-601, CHO-602", "summary": "Comma string"}, ["CHO-601", "CHO-602"]),
            ({"subtask_keys": ["CHO-601"], "summary": "Via subtask_keys"}, ["CHO-601"]),
            ({"keys": ["CHO-602"], "summary": "Via keys"}, ["CHO-602"]),
            ({"issue_key": "CHO-601", "summary": "Via issue_key"}, ["CHO-601"]),
            ({"subtask_key": "CHO-602", "summary": "Via subtask_key"}, ["CHO-602"]),
        ]:
            mock_bridge.settle_subtask_and_evaluate_parent.reset_mock()
            s_res = await gateway._execute_tool_call(
                "settle_linear_subtasks",
                payload,
                session=session,
                channel="C_OK",
                thread_ts="3.1",
            )
            self.assertEqual(s_res["status"], "SUCCESS")
            self.assertEqual(s_res["settled_keys"], expected_keys)
            called_ids = [c.kwargs["subtask_id"] for c in mock_bridge.settle_subtask_and_evaluate_parent.call_args_list]
            self.assertEqual(called_ids, expected_keys)
            self.assertIn(
                payload["summary"],
                mock_bridge.settle_subtask_and_evaluate_parent.call_args_list[0].kwargs["output_tail"],
            )

        # 10. approve_linear_task: parent_key / parent_issue_key / ticket_key + comment alias
        for alias in ("parent_key", "parent_issue_key", "ticket_key"):
            mock_bridge.approve_and_complete_tree.reset_mock()
            a_res = await gateway._execute_tool_call(
                "approve_linear_task",
                {alias: "CHO-600", "comment": f"Approved via {alias}"},
                session=session,
                channel="C_OK",
                thread_ts="3.1",
            )
            self.assertEqual(a_res["status"], "SUCCESS")
            mock_bridge.approve_and_complete_tree.assert_awaited_once_with("CHO-600", f"Approved via {alias}")

        # 11. dispatch_subtasks: parent_key + description->task_brief + string subtask_index + string read_only
        captured_ds: Dict[str, Any] = {}

        async def _fake_ds(**kwargs: Any) -> Dict[str, Any]:
            captured_ds.clear()
            captured_ds.update(kwargs)
            return {"status": "SUCCESS", "output_tail": "ds ok"}

        gateway._execute_backstage_task = AsyncMock(side_effect=_fake_ds)
        ds_res = await gateway._execute_tool_call(
            "dispatch_subtasks",
            {
                "parent_key": "CHO-600",
                "execution_mode": "parallel",
                "subtasks": [{"subtask_index": "2", "description": "Inspect step 2", "read_only": "true"}],
            },
            session=session,
            channel="C_OK",
            thread_ts="3.1",
        )
        self.assertEqual(ds_res["status"], "SUCCESS")
        self.assertEqual(captured_ds["parent_issue_key"], "CHO-600")
        self.assertEqual(captured_ds["subtasks"][0]["subtask_index"], 2)
        self.assertEqual(captured_ds["subtasks"][0]["issue_key"], "CHO-602")
        self.assertEqual(captured_ds["subtasks"][0]["task_brief"], "Inspect step 2")
        self.assertIs(captured_ds["subtasks"][0]["read_only"], True)

        # 12. dispatch_task: command fallback + string read_only + single-string subtask_issue_ids
        captured_dt: Dict[str, Any] = {}

        async def _fake_dt(**kwargs: Any) -> Dict[str, Any]:
            captured_dt.clear()
            captured_dt.update(kwargs)
            return {"status": "SUCCESS", "output_tail": "dt ok"}

        gateway._execute_backstage_task = AsyncMock(side_effect=_fake_dt)
        dt_res = await gateway._execute_tool_call(
            "dispatch_task",
            {
                "command": "pytest -q",
                "read_only": "true",
                "subtask_issue_ids": "CHO-601, CHO-602",
            },
            session=session,
            channel="C_OK",
            thread_ts="3.1",
        )
        self.assertEqual(dt_res["status"], "SUCCESS")
        self.assertEqual(captured_dt["task_description"], "pytest -q")
        self.assertIs(captured_dt["read_only"], True)
        self.assertEqual(captured_dt["subtask_issue_ids"], ["CHO-601", "CHO-602"])

        # 13. cancel_active_task: calls session.cancel_execution and returns CANCELLED
        session.cancel_execution = AsyncMock(return_value=None)  # type: ignore[method-assign]
        c_res = await gateway._execute_tool_call("cancel_active_task", {"reason": "User aborted"}, session=session)
        self.assertEqual(c_res["status"], "CANCELLED")
        session.cancel_execution.assert_awaited_once()

    async def test_approve_linear_task_post_success_caching_mcp_and_rest(self) -> None:
        mock_bridge = MagicMock()
        gateway = self._make_gateway(bridge=mock_bridge)
        webui = MagicMock()
        webui.clear_settled_hands = MagicMock()
        gateway.webui_server = webui

        # --- Part A: MCP / _execute_tool_call path ---
        thread_ref = "C_CACHE:10.1"
        self._cached_threads.append(thread_ref)
        session = SessionHandle(session_id=thread_ref, channel="C_CACHE", thread_ts="10.1", target_cwd=str(self.tmp_path))
        cached_plan = {
            "parent": {"identifier": "CHO-710", "state": "Claimed Fixed"},
            "subtasks": [
                {"identifier": "CHO-711", "state": "Claimed Fixed"},
                {"identifier": "CHO-712", "state": "Claimed Fixed"},
            ],
        }
        session.linear_plan_cache = cached_plan
        _THREAD_PLAN_CACHE[thread_ref] = cached_plan

        # 1. Bridge raises -> cache MUST NOT mutate, webui NOT cleared
        mock_bridge.approve_and_complete_tree = AsyncMock(side_effect=RuntimeError("Linear 503"))
        err_res = await gateway._execute_tool_call(
            "approve_linear_task",
            {"parent_key": "CHO-710"},
            session=session,
            channel="C_CACHE",
            thread_ts="10.1",
        )
        self.assertEqual(err_res["status"], "ERROR")
        self.assertTrue(err_res["is_error"])
        self.assertEqual(cached_plan["parent"]["state"], "Claimed Fixed")
        self.assertTrue(all(st["state"] == "Claimed Fixed" for st in cached_plan["subtasks"]))
        webui.clear_settled_hands.assert_not_called()

        # 2. Bridge returns False -> cache MUST NOT mutate, webui NOT cleared
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=False)
        false_res = await gateway._execute_tool_call(
            "approve_linear_task",
            {"issue_key": "CHO-710"},
            session=session,
            channel="C_CACHE",
            thread_ts="10.1",
        )
        self.assertEqual(false_res["status"], "ERROR")
        self.assertEqual(cached_plan["parent"]["state"], "Claimed Fixed")
        self.assertTrue(all(st["state"] == "Claimed Fixed" for st in cached_plan["subtasks"]))
        webui.clear_settled_hands.assert_not_called()

        # 3. Bridge returns True -> cache mutates to Completed & webui cleared
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=True)
        ok_res = await gateway._execute_tool_call(
            "approve_linear_task",
            {},  # omitted issue_key resolves from thread cache
            session=session,
            channel="C_CACHE",
            thread_ts="10.1",
        )
        self.assertEqual(ok_res["status"], "SUCCESS")
        self.assertEqual(ok_res["issue_key"], "CHO-710")
        self.assertEqual(cached_plan["parent"]["state"], "Completed")
        self.assertTrue(all(st["state"] == "Completed" for st in cached_plan["subtasks"]))
        webui.clear_settled_hands.assert_called_once_with(parent_key="CHO-710")

        # --- Part B: REST branch in _run_mouth_turn ---
        os.environ["MOUTH_BACKEND"] = "rest"
        rest_ref = "C_RESTCACHE:11.1"
        self._cached_threads.append(rest_ref)
        rest_session = SessionHandle(session_id=rest_ref, channel="C_RESTCACHE", thread_ts="11.1", target_cwd=str(self.tmp_path))
        rest_cache = {
            "parent": {"identifier": "CHO-720", "state": "Claimed Fixed"},
            "subtasks": [{"identifier": "CHO-721", "state": "Claimed Fixed"}],
        }
        rest_session.linear_plan_cache = rest_cache
        _THREAD_PLAN_CACHE[rest_ref] = rest_cache

        slack_client = AsyncMock()
        slack_client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "11.2"})
        slack_client.reactions_add = AsyncMock(return_value={"ok": True})
        slack_client.reactions_remove = AsyncMock(return_value={"ok": True})

        approve_call_turn = {
            "candidates": [{
                "content": {"parts": [{"functionCall": {"name": "approve_linear_task", "args": {"parent_key": "CHO-720"}}}]},
                "finishReason": "STOP",
            }]
        }
        done_turn = {
            "candidates": [{
                "content": {"parts": [{"text": "Done."}]},
                "finishReason": "STOP",
            }]
        }

        # Failure in REST branch -> cache stays "Claimed Fixed"
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=False)
        with patch("golem.ingress.call_gemini_api", AsyncMock(side_effect=[approve_call_turn, done_turn])), \
             patch("golem.ingress.set_assistant_status", AsyncMock()):
            await gateway._run_mouth_turn(
                session=rest_session,
                prompt="Approve CHO-720",
                client=slack_client,
                channel="C_RESTCACHE",
                thread_ts="11.1",
                ts="11.1",
                is_imessage=False,
            )
        self.assertEqual(rest_cache["parent"]["state"], "Claimed Fixed")
        self.assertEqual(rest_cache["subtasks"][0]["state"], "Claimed Fixed")

        # Success in REST branch -> cache transitions to "Completed"
        mock_bridge.approve_and_complete_tree = AsyncMock(return_value=True)
        with patch("golem.ingress.call_gemini_api", AsyncMock(side_effect=[approve_call_turn, done_turn])), \
             patch("golem.ingress.set_assistant_status", AsyncMock()):
            await gateway._run_mouth_turn(
                session=rest_session,
                prompt="Approve CHO-720 again",
                client=slack_client,
                channel="C_RESTCACHE",
                thread_ts="11.1",
                ts="11.3",
                is_imessage=False,
            )
        self.assertEqual(rest_cache["parent"]["state"], "Completed")
        self.assertEqual(rest_cache["subtasks"][0]["state"], "Completed")

    async def test_mcp_http_boundary_returns_200_structured_error_for_all_13_tools(self) -> None:
        gateway = self._make_gateway(bridge=None)
        srv = LoopbackMouthMCPServer(gateway=gateway)
        await srv.start()
        try:
            # All 13 tools invoked with malformed args over real loopback HTTP never return HTTP 500
            mcp_bad_calls = [
                ("dispatch_task", {}),
                ("dispatch_subtasks", {"execution_mode": "invalid", "subtasks": []}),
                ("read_project_file", {}),
                ("consult_memory", {"path": "../../etc/passwd"}),
                ("check_eyes", {"pane": 99}),
                ("check_nose", {"trigger_fresh_sniff": "invalid"}),
                ("share_artifact", {"path": "/etc/passwd"}),
                ("propose_memory_update", {"changes": []}),
                ("plan_task_with_subtasks", {"parent_title": "Plan", "subtasks": ["S1"]}),
                ("check_linear_task_status", {"query": "CHO-1"}),
                ("settle_linear_subtasks", {"issue_keys": "CHO-1"}),
                ("approve_linear_task", {"issue_key": "CHO-1"}),
                ("cancel_active_task", {"reason": 99}),
                ("read_project_file", "not-json"),
                ("read_project_file", [1, 2]),
            ]
            for tool_name, tool_args in mcp_bad_calls:
                with self.subTest(tool=tool_name, args=tool_args):
                    status, is_err, body = await asyncio.to_thread(_call_mcp_tool, srv, tool_name, tool_args)
                    self.assertEqual(status, 200)
                    self.assertTrue(is_err)
                    self.assertEqual(body.get("status"), "ERROR")
                    self.assertTrue(body.get("is_error"))
                    self.assertTrue(body.get("error"))
        finally:
            await srv.stop()


if __name__ == "__main__":
    unittest.main()
