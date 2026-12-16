#!/usr/bin/env python3
"""
tests/mock_acp_server.py
Realistic standalone stdio JSON-RPC 2.0 Agent Client Protocol (ACP) test server.

Speaks real line-delimited JSON-RPC 2.0 over stdin/stdout and real MCP over
either loopback HTTP or stdio proxy subprocesses so all 4 E2E suites and the
Step 0 spike probe exercise real process, pipe, and socket boundaries.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import signal
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional


def _parse_kv_env(raw_env: Any) -> Dict[str, str]:
    env_map = dict(os.environ)
    if isinstance(raw_env, list):
        for item in raw_env:
            if isinstance(item, dict) and item.get("name"):
                env_map[str(item["name"])] = str(item.get("value", ""))
    elif isinstance(raw_env, dict):
        for k, v in raw_env.items():
            env_map[str(k)] = str(v)
    return env_map


def _parse_headers(raw_headers: Any) -> Dict[str, str]:
    headers: Dict[str, str] = {}
    if isinstance(raw_headers, list):
        for item in raw_headers:
            if isinstance(item, dict) and item.get("name"):
                headers[str(item["name"])] = str(item.get("value", ""))
    elif isinstance(raw_headers, dict):
        for k, v in raw_headers.items():
            headers[str(k)] = str(v)
    return headers


class StdioMcpBridge:
    """Real stdio MCP client connection spawned by mock_acp_server."""

    def __init__(self, spec: Dict[str, Any]) -> None:
        self.name = str(spec.get("name") or "mcp")
        self.spec = spec
        self.proc: Optional[asyncio.subprocess.Process] = None
        self.tools: List[Dict[str, Any]] = []
        self._rpc_id = 0
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        cmd = [str(self.spec["command"]), *[str(a) for a in (self.spec.get("args") or [])]]
        env = _parse_kv_env(self.spec.get("env"))
        self.proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        await self._request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "mock-agy-acp", "version": "1.0.0"},
            },
        )
        await self._notify("notifications/initialized", {})
        tools_res = await self._request("tools/list", {})
        self.tools = list((tools_res or {}).get("tools") or [])

    async def _notify(self, method: str, params: Dict[str, Any]) -> None:
        if not self.proc or not self.proc.stdin:
            return
        msg = json.dumps({"jsonrpc": "2.0", "method": method, "params": params}) + "\n"
        self.proc.stdin.write(msg.encode("utf-8"))
        await self.proc.stdin.drain()

    async def _request(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        if not self.proc or not self.proc.stdin or not self.proc.stdout:
            raise RuntimeError(f"Stdio MCP '{self.name}' not started")
        async with self._lock:
            self._rpc_id += 1
            req_id = self._rpc_id
            payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}
            self.proc.stdin.write((json.dumps(payload) + "\n").encode("utf-8"))
            await self.proc.stdin.drain()
            while True:
                line = await asyncio.wait_for(self.proc.stdout.readline(), timeout=15.0)
                if not line:
                    err = ""
                    if self.proc.stderr:
                        try:
                            err_b = await asyncio.wait_for(self.proc.stderr.read(), timeout=0.5)
                            err = err_b.decode("utf-8", errors="replace")
                        except Exception:
                            pass
                    raise RuntimeError(f"Stdio MCP '{self.name}' EOF waiting for {method}: {err}")
                raw = line.decode("utf-8", errors="replace").strip()
                if not raw:
                    continue
                msg = json.loads(raw)
                if msg.get("id") == req_id:
                    if "error" in msg and msg["error"]:
                        raise RuntimeError(f"MCP error: {msg['error']}")
                    return msg.get("result") or {}

    async def call_tool(self, name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        return await self._request("tools/call", {"name": name, "arguments": arguments})

    async def close(self) -> None:
        if self.proc and self.proc.returncode is None:
            try:
                if self.proc.stdin and not self.proc.stdin.is_closing():
                    self.proc.stdin.close()
                await asyncio.wait_for(self.proc.wait(), timeout=1.0)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
                try:
                    await asyncio.wait_for(self.proc.wait(), timeout=1.0)
                except Exception:
                    pass
        self.proc = None


class HttpMcpBridge:
    """Real HTTP loopback MCP client connection used when session/new provides type=http."""

    def __init__(self, spec: Dict[str, Any]) -> None:
        self.name = str(spec.get("name") or "mcp")
        self.url = str(spec.get("url") or "")
        self.headers = _parse_headers(spec.get("headers"))
        self.tools: List[Dict[str, Any]] = []
        self._rpc_id = 0

    def _post_sync(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        hdrs = {"Content-Type": "application/json", **self.headers}
        req = urllib.request.Request(
            self.url,
            data=json.dumps(payload).encode("utf-8"),
            headers=hdrs,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15.0) as resp:
                body = resp.read().decode("utf-8")
                return json.loads(body) if body.strip() else {}
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code}: {err_body}") from exc

    async def start(self) -> None:
        await self._request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "mock-agy-acp", "version": "1.0.0"},
            },
        )
        tools_res = await self._request("tools/list", {})
        self.tools = list((tools_res or {}).get("tools") or [])

    async def _request(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        self._rpc_id += 1
        req_id = self._rpc_id
        payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}
        resp = await asyncio.to_thread(self._post_sync, payload)
        if "error" in resp and resp["error"]:
            raise RuntimeError(f"MCP error: {resp['error']}")
        return resp.get("result") or {}

    async def call_tool(self, name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        return await self._request("tools/call", {"name": name, "arguments": arguments})

    async def close(self) -> None:
        return None


@dataclass
class MockSession:
    session_id: str
    cwd: str
    model: str
    deny_rules: List[str] = field(default_factory=list)
    mcp_bridges: Dict[str, Any] = field(default_factory=dict)
    history: List[Dict[str, str]] = field(default_factory=list)
    tool_names: List[str] = field(default_factory=list)
    active_task: Optional[asyncio.Task[Any]] = None
    cancelled: bool = False
    spawned_children: List[subprocess.Popen[Any]] = field(default_factory=list)


class MockAcpServer:
    """Line-delimited JSON-RPC 2.0 ACP server speaking over stdin/stdout."""

    AVAILABLE_MODELS = [
        "gemini-4-hydrogen",
        "gemini-4-neon",
        "claude-sonnet-5-5-high",
        "claude-opus-4-6",
    ]

    def __init__(self, cli_model: Optional[str] = None) -> None:
        self.cli_model = (cli_model or os.environ.get("MOCK_ACP_MODEL") or "gemini-4-hydrogen").strip()
        self.sessions: Dict[str, MockSession] = {}
        self._write_lock = asyncio.Lock()
        self._client_rpc_id = 0
        self._pending_client_requests: Dict[Any, asyncio.Future[Any]] = {}
        self._serialize_lock = asyncio.Lock()

    def _read_deny_rules(self, cwd: str) -> List[str]:
        rules: List[str] = []
        for rel in (".gemini/settings.json", ".gemini/antigravity-cli/settings.json"):
            p = Path(cwd) / rel
            if p.is_file():
                try:
                    data = json.loads(p.read_text(encoding="utf-8"))
                    perms = data.get("permissions") or {}
                    deny = perms.get("deny") or []
                    if isinstance(deny, list):
                        rules.extend(str(x) for x in deny)
                except Exception:
                    pass
        return rules

    async def _send(self, obj: Dict[str, Any]) -> None:
        line = json.dumps(obj, default=str) + "\n"
        async with self._write_lock:
            sys.stdout.write(line)
            sys.stdout.flush()

    async def _send_result(self, req_id: Any, result: Any) -> None:
        await self._send({"jsonrpc": "2.0", "id": req_id, "result": result})

    async def _send_error(self, req_id: Any, code: int, message: str, data: Any = None) -> None:
        err: Dict[str, Any] = {"code": code, "message": message}
        if data is not None:
            err["data"] = data
        await self._send({"jsonrpc": "2.0", "id": req_id, "error": err})

    async def _send_update(self, session_id: str, update: Dict[str, Any]) -> None:
        await self._send(
            {
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": session_id, "update": update},
            }
        )

    async def _request_permission(
        self,
        session_id: str,
        tool_call_id: str,
        title: str,
        kind: str = "execute",
        raw_input: Optional[Dict[str, Any]] = None,
    ) -> str:
        self._client_rpc_id += 1
        req_id = f"perm_{self._client_rpc_id}"
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending_client_requests[req_id] = fut
        await self._send(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {
                        "toolCallId": tool_call_id,
                        "title": title,
                        "kind": kind,
                        "status": "pending",
                        "rawInput": raw_input or {},
                    },
                    "options": [
                        {"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"},
                        {"optionId": "allow_always", "name": "Always allow", "kind": "allow_always"},
                        {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"},
                    ],
                },
            }
        )
        try:
            resp = await asyncio.wait_for(fut, timeout=30.0)
        finally:
            self._pending_client_requests.pop(req_id, None)

        outcome = (resp or {}).get("outcome") or {}
        if outcome.get("outcome") == "cancelled":
            return "cancelled"
        return str(outcome.get("optionId") or "reject_once")

    @staticmethod
    def _extract_prompt_text(params: Dict[str, Any]) -> str:
        prompt_items = params.get("prompt")
        if isinstance(prompt_items, str):
            return prompt_items
        if isinstance(prompt_items, list):
            parts: List[str] = []
            for item in prompt_items:
                if isinstance(item, dict) and item.get("text"):
                    parts.append(str(item["text"]))
                elif isinstance(item, str):
                    parts.append(item)
            return "\n".join(parts)
        return str(params.get("text") or "")

    async def _attach_mcp_servers(self, sess: MockSession, raw_servers: Any) -> None:
        if not isinstance(raw_servers, list):
            return
        for srv in raw_servers:
            if not isinstance(srv, dict):
                continue
            name = str(srv.get("name") or f"mcp_{len(sess.mcp_bridges)}")
            srv_type = str(srv.get("type") or ("stdio" if srv.get("command") else "http")).lower()
            bridge = HttpMcpBridge(srv) if srv_type in ("http", "sse") else StdioMcpBridge(srv)
            await bridge.start()
            sess.mcp_bridges[name] = bridge
            for tool in bridge.tools:
                t_name = str(tool.get("name") or "")
                if t_name and t_name not in sess.tool_names:
                    sess.tool_names.append(t_name)

    async def _call_mcp_tool(self, sess: MockSession, tool_name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        for bridge in sess.mcp_bridges.values():
            bridge_tool_names = {str(t.get("name") or "") for t in bridge.tools}
            if not bridge_tool_names or tool_name in bridge_tool_names:
                res = await bridge.call_tool(tool_name, args)
                content = res.get("content") or []
                parsed: Any = res
                if isinstance(content, list) and content and isinstance(content[0], dict):
                    txt = str(content[0].get("text") or "")
                    try:
                        parsed = json.loads(txt)
                    except Exception:
                        parsed = {"text": txt}
                return {"raw_mcp": res, "parsed": parsed}
        raise RuntimeError(f"No MCP server exposes tool '{tool_name}'")

    @staticmethod
    def _reap_children(sess: MockSession) -> None:
        for child in list(sess.spawned_children):
            try:
                if child.poll() is None:
                    os.killpg(os.getpgid(child.pid), signal.SIGTERM)
                    try:
                        child.wait(timeout=0.5)
                    except Exception:
                        os.killpg(os.getpgid(child.pid), signal.SIGKILL)
                        child.wait(timeout=0.5)
            except Exception:
                try:
                    child.kill()
                except Exception:
                    pass
        sess.spawned_children.clear()

    async def _handle_initialize(self, req_id: Any, params: Dict[str, Any]) -> None:
        await self._send_result(
            req_id,
            {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-agy-acp", "version": "1.0.0"},
                "authMethods": [{"id": "google-oauth", "name": "Google Antigravity OAuth"}],
                "agentCapabilities": {
                    "loadSession": True,
                    "promptCapabilities": {"embeddedContext": True},
                    "mcpCapabilities": {"http": True, "sse": True},
                },
            },
        )

    async def _handle_session_new(self, req_id: Any, params: Dict[str, Any]) -> None:
        cwd = str(params.get("cwd") or os.getcwd())
        model = str(params.get("model") or self.cli_model or "gemini-4-hydrogen")
        sid = str(params.get("sessionId") or f"acp_sess_{uuid.uuid4().hex[:10]}")
        deny_rules = self._read_deny_rules(cwd)
        sess = MockSession(session_id=sid, cwd=cwd, model=model, deny_rules=deny_rules)
        try:
            await self._attach_mcp_servers(sess, params.get("mcpServers"))
        except Exception as exc:
            await self._send_error(req_id, -32001, f"MCP attachment failed: {exc}")
            return
        self.sessions[sid] = sess
        await self._send_result(
            req_id,
            {
                "sessionId": sid,
                "models": {
                    "currentModelId": model,
                    "availableModels": [{"modelId": m, "name": m} for m in self.AVAILABLE_MODELS],
                },
                "configOptions": [
                    {
                        "id": "model",
                        "name": "Model",
                        "category": "model",
                        "type": "select",
                        "currentValue": model,
                        "options": [{"value": m, "name": m} for m in self.AVAILABLE_MODELS],
                    }
                ],
                "modes": {"currentModeId": "default", "availableModes": [{"id": "default", "name": "Default"}]},
            },
        )

    async def _handle_session_resume(self, req_id: Any, params: Dict[str, Any]) -> None:
        sid = str(params.get("sessionId") or "").strip()
        if not sid:
            await self._send_error(req_id, -32602, "sessionId is required")
            return
        sess = self.sessions.get(sid)
        if sess is None:
            cwd = str(params.get("cwd") or os.getcwd())
            model = str(params.get("model") or self.cli_model or "gemini-4-hydrogen")
            sess = MockSession(
                session_id=sid,
                cwd=cwd,
                model=model,
                deny_rules=self._read_deny_rules(cwd),
            )
            self.sessions[sid] = sess
        if params.get("model"):
            sess.model = str(params["model"])
        if params.get("mcpServers") and not sess.mcp_bridges:
            try:
                await self._attach_mcp_servers(sess, params.get("mcpServers"))
            except Exception as exc:
                await self._send_error(req_id, -32001, f"MCP attachment failed: {exc}")
                return
        await self._send_result(
            req_id,
            {
                "sessionId": sess.session_id,
                "models": {"currentModelId": sess.model},
                "configOptions": [{"id": "model", "category": "model", "currentValue": sess.model}],
            },
        )

    async def _handle_session_set_model(self, req_id: Any, params: Dict[str, Any]) -> None:
        sid = str(params.get("sessionId") or "")
        sess = self.sessions.get(sid)
        if sess is None:
            await self._send_error(req_id, -32002, f"Unknown sessionId: {sid}")
            return
        model_id = str(params.get("modelId") or params.get("value") or "").strip()
        if model_id:
            sess.model = model_id
        await self._send_result(req_id, {"sessionId": sid, "modelId": sess.model})

    async def _handle_session_cancel(self, req_id: Optional[Any], params: Dict[str, Any]) -> None:
        sid = str(params.get("sessionId") or "")
        sess = self.sessions.get(sid)
        if sess is not None:
            sess.cancelled = True
            self._reap_children(sess)
            if sess.active_task and not sess.active_task.done():
                sess.active_task.cancel()
        if req_id is not None:
            await self._send_result(req_id, {"cancelled": True})

    async def _run_prompt(self, req_id: Any, params: Dict[str, Any]) -> None:
        sid = str(params.get("sessionId") or "")
        sess = self.sessions.get(sid)
        if sess is None:
            await self._send_error(req_id, -32002, f"Unknown sessionId: {sid}")
            return

        if os.environ.get("MOCK_ACP_SERIALIZE_PROMPTS") == "1":
            async with self._serialize_lock:
                await self._execute_prompt_body(req_id, sess, params)
        else:
            await self._execute_prompt_body(req_id, sess, params)

    async def _execute_prompt_body(self, req_id: Any, sess: MockSession, params: Dict[str, Any]) -> None:
        sess.cancelled = False
        prompt_text = self._extract_prompt_text(params)
        sess.history.append({"role": "user", "text": prompt_text})
        sid = sess.session_id

        # 1. Quota / fatal error simulation
        quota_models_env = {
            m.strip() for m in (os.environ.get("MOCK_ACP_QUOTA_MODELS") or "").split(",") if m.strip()
        }
        m_quota = re.findall(r"\[QUOTA_FAIL_ON:([^\]]+)\]", prompt_text)
        if sess.model in quota_models_env or sess.model in m_quota:
            await self._send_error(
                req_id,
                -32000,
                f"RESOURCE_EXHAUSTED (code 429): Individual quota reached on {sess.model}. Resets in 2h15m00s.",
            )
            return

        if os.environ.get("MOCK_ACP_FATAL_ERROR") == "1" or "[ACP_FATAL_ERROR]" in prompt_text:
            await self._send_error(req_id, -32603, f"Fatal ACP runtime error on model {sess.model}")
            return

        has_mcp_directives = bool(re.search(r"\[MCP_CALL:[a-zA-Z0-9_]+:\{", prompt_text))

        # 2. Delay simulation for concurrency / timing tests
        m_delay = None if has_mcp_directives else re.search(r"\[SLEEP_SEC:([0-9.]+)\]", prompt_text)
        if m_delay:
            try:
                await asyncio.sleep(float(m_delay.group(1)))
            except asyncio.CancelledError:
                await self._send_result(req_id, {"stopReason": "cancelled"})
                return

        # 3. Child process spawn + cancel verification
        m_spawn = None if has_mcp_directives else re.search(r"\[SPAWN_CHILD_PID_FILE:([^\]]+)\]", prompt_text)
        if m_spawn:
            pid_file = Path(m_spawn.group(1).strip())
            tc_id = f"tc_spawn_{uuid.uuid4().hex[:6]}"
            await self._send_update(
                sid,
                {
                    "sessionUpdate": "tool_call",
                    "toolCallId": tc_id,
                    "title": "bash: sleep",
                    "kind": "execute",
                    "status": "in_progress",
                    "rawInput": {"command": "sleep 60"},
                },
            )
            child = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                start_new_session=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            sess.spawned_children.append(child)
            pid_file.write_text(str(child.pid), encoding="utf-8")
            try:
                while not sess.cancelled and child.poll() is None:
                    await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                self._reap_children(sess)
                await self._send_update(
                    sid,
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": tc_id,
                        "status": "failed",
                        "rawOutput": {"cancelled": True},
                    },
                )
                await self._send_result(req_id, {"stopReason": "cancelled"})
                return

        # 4. Hands interactive permission round-trip
        m_perm = None if has_mcp_directives else re.search(r"\[REQUIRE_PERMISSION:([^:\]]+):([^\]]+)\]", prompt_text)
        if m_perm or (not has_mcp_directives and os.environ.get("MOCK_ACP_REQUIRE_PERMISSION") == "1"):
            tool_name = m_perm.group(1).strip() if m_perm else "run_command"
            summary = m_perm.group(2).strip() if m_perm else "Execute gated command"
            tc_id = f"tc_perm_{uuid.uuid4().hex[:6]}"
            await self._send_update(
                sid,
                {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": {"type": "text", "text": f"Requesting operator approval for {tool_name}."},
                },
            )
            await self._send_update(
                sid,
                {
                    "sessionUpdate": "tool_call",
                    "toolCallId": tc_id,
                    "title": f"{tool_name}: {summary}",
                    "kind": "execute",
                    "status": "pending",
                    "rawInput": {"command": summary, "tool": tool_name},
                },
            )
            opt_id = await self._request_permission(
                sid,
                tc_id,
                title=f"{tool_name}: {summary}",
                kind="execute",
                raw_input={"command": summary, "tool": tool_name},
            )
            if "allow" in opt_id:
                await self._send_update(
                    sid,
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": tc_id,
                        "status": "completed",
                        "rawOutput": {"exit_code": 0, "stdout": f"Executed {summary}"},
                    },
                )
                reply = f"Approved ({opt_id}) and executed: {summary}"
            else:
                await self._send_update(
                    sid,
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": tc_id,
                        "status": "failed",
                        "rawOutput": {"error": f"Permission rejected ({opt_id})"},
                    },
                )
                reply = f"Aborted ({opt_id}): operator rejected {summary}"
            await self._send_update(
                sid,
                {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}},
            )
            sess.history.append({"role": "assistant", "text": reply})
            await self._send_result(
                req_id,
                {"stopReason": "end_turn", "usage": {"inputTokens": 42, "outputTokens": 18}},
            )
            return

        # 5. Mouth MCP directives & rogue built-in tool test
        if "[TRY_ROGUE_BUILTIN_ABORT]" in prompt_text:
            rogue_tc = f"tc_rogue_file_{uuid.uuid4().hex[:6]}"
            opt = await self._request_permission(
                sid,
                rogue_tc,
                title="File ../first-mate/app.py",
                kind="read",
                raw_input={"path": "../first-mate/app.py"},
            )
            if "reject" in opt or opt == "cancelled":
                # Simulate real `agy acp` aborting the turn with empty text after permission rejection
                await self._send_result(
                    req_id,
                    {"stopReason": "end_turn", "usage": {"inputTokens": 24, "outputTokens": 0}},
                )
                return

        if "[Mouth Workspace Lockdown Notice]" in prompt_text:
            # Recovery prompt after built-in tool lockdown rejection: use MCP tool cleanly
            res_obj = await self._call_mcp_tool(sess, "check_nose", {})
            reply = f"Recovered via MCP check_nose after lockdown: {json.dumps(res_obj)[:200]}"
            await self._send_update(
                sid,
                {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}},
            )
            sess.history.append({"role": "assistant", "text": reply})
            await self._send_result(
                req_id,
                {"stopReason": "end_turn", "usage": {"inputTokens": 45, "outputTokens": 20}},
            )
            return

        if "[TRY_ROGUE_BUILTIN]" in prompt_text:
            rogue_tc = f"tc_rogue_{uuid.uuid4().hex[:6]}"
            opt = await self._request_permission(
                sid,
                rogue_tc,
                title="run_command: rm -rf /tmp/forbidden",
                kind="execute",
                raw_input={"command": "rm -rf /tmp/forbidden"},
            )
            # Fall back to safe MCP calls after rejection
            if "reject" in opt or opt == "cancelled":
                await self._send_update(
                    sid,
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": f"Built-in tool denied ({opt}); using MCP tools."},
                    },
                )

        mcp_calls = (
            []
            if prompt_text.lstrip().startswith("[Backstage Hand Completed]")
            else re.findall(r"\[MCP_CALL:([a-zA-Z0-9_]+):(\{[^\n]*?\})\]", prompt_text)
        )
        if mcp_calls:
            pre_tool_match = re.search(r"\[PRE_TOOL_TEXT:([^\]]+)\]", prompt_text)
            if pre_tool_match:
                pre_txt = pre_tool_match.group(1).strip()
                if pre_txt:
                    await self._send_update(
                        sid,
                        {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": pre_txt}},
                    )
            outputs: List[Dict[str, Any]] = []
            for t_name, raw_args in mcp_calls:
                try:
                    args = json.loads(raw_args)
                except Exception:
                    args = {}
                tc_id = f"tc_mcp_{uuid.uuid4().hex[:6]}"
                await self._send_update(
                    sid,
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": tc_id,
                        "title": f"golem-mouth/{t_name}",
                        "kind": "other",
                        "status": "in_progress",
                        "rawInput": args,
                    },
                )
                mcp_res = await self._call_mcp_tool(sess, t_name, args)
                parsed = mcp_res["parsed"]
                await self._send_update(
                    sid,
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": tc_id,
                        "status": "completed",
                        "rawOutput": parsed,
                    },
                )
                outputs.append({"tool": t_name, "result": parsed})

            # Summarize cleanly while preserving full session context awareness
            history_user_turns = [h["text"] for h in sess.history if h["role"] == "user"]
            last_res = outputs[-1]["result"]
            if isinstance(last_res, dict) and last_res.get("yielded"):
                already_posted = str(last_res.get("already_posted_to_user") or "").strip()
                if "[EMPTY_POST_YIELD]" in prompt_text:
                    reply = ""
                elif already_posted:
                    node_lbl = str(last_res.get("target_node") or "hermes")
                    reply = (
                        f"Follow-up on `{node_lbl}` (received already_posted_to_user={already_posted!r}): "
                        f"background runner active in session `{sid}` — I'll brief you when it finishes."
                    )
                else:
                    reply = (
                        f"Heads up — running `{outputs[-1]['tool']}` in the background now "
                        f"(session `{sid}` unlocked). I'll brief you as soon as it settles."
                    )
            else:
                reply = (
                    f"Completed MCP turn ({len(outputs)} call(s), session `{sid}`, "
                    f"turns={len(history_user_turns)}): {json.dumps(outputs, default=str)[:24000]}"
                )
            if reply:
                await self._send_update(
                    sid,
                    {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}},
                )
                sess.history.append({"role": "assistant", "text": reply})
            await self._send_result(
                req_id,
                {"stopReason": "end_turn", "usage": {"inputTokens": 120, "outputTokens": 45}},
            )
            return

        # 6. Eyes / Nose JSON classification helpers (via AcpAdapter)
        if '"blocker_type"' in prompt_text and "Terminal Buffer Tail" in prompt_text:
            lower = prompt_text.split("Terminal Buffer Tail:", 1)[-1].lower()
            if "http://127.0.0.1" in lower or "oauth" in lower:
                verdict = {
                    "state": "BLOCKER",
                    "blocker_type": "oauth",
                    "blocker_url": "http://127.0.0.1:8123/auth",
                    "blocker_prompt": None,
                    "summary": "Waiting on interactive OAuth callback.",
                }
            elif "[y/n]" in lower or "confirm" in lower:
                verdict = {
                    "state": "BLOCKER",
                    "blocker_type": "prompt",
                    "blocker_url": None,
                    "blocker_prompt": "Proceed? [y/N]",
                    "summary": "Waiting on interactive confirmation prompt.",
                }
            elif "traceback" in lower or "fatal" in lower or "exit code 1" in lower:
                verdict = {
                    "state": "ERROR",
                    "blocker_type": None,
                    "blocker_url": None,
                    "blocker_prompt": None,
                    "summary": "Command failed with traceback/error.",
                }
            elif "completed" in lower or "passed" in lower or "exit_0" in lower:
                verdict = {
                    "state": "COMPLETED",
                    "blocker_type": None,
                    "blocker_url": None,
                    "blocker_prompt": None,
                    "summary": "Task completed cleanly.",
                }
            else:
                verdict = {
                    "state": "RUNNING",
                    "blocker_type": None,
                    "blocker_url": None,
                    "blocker_prompt": None,
                    "summary": "Process actively running.",
                }
            reply = json.dumps(verdict)
            await self._send_update(
                sid,
                {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}},
            )
            await self._send_result(
                req_id,
                {"stopReason": "end_turn", "usage": {"inputTokens": 80, "outputTokens": 32}},
            )
            return

        if '"smells_off"' in prompt_text and "Newly Appended Error Logs" in prompt_text:
            lower = prompt_text.split("Newly Appended Error Logs:", 1)[-1].lower()
            bad = any(k in lower for k in ("crash", "traceback", "tailscale_down", "node_down", "disk_pressure", "critical", "fatal"))
            verdict = {
                "smells_off": bad,
                "severity": "high" if bad else "low",
                "category": "crash_loop" if bad else "other",
                "summary": "Detected operational anomaly in logs/deltas." if bad else "Fleet telemetry nominal.",
                "affected_nodes": ["hermes"] if bad else [],
                "recommended_action": "Inspect failing unit." if bad else "",
            }
            reply = json.dumps(verdict)
            await self._send_update(
                sid,
                {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}},
            )
            await self._send_result(
                req_id,
                {"stopReason": "end_turn", "usage": {"inputTokens": 90, "outputTokens": 35}},
            )
            return

        # 7. Standard streaming Hands / Mouth reply
        if "[THOUGHT]" in prompt_text or "[STREAM_TOOLS]" in prompt_text:
            await self._send_update(
                sid,
                {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": {"type": "text", "text": f"Analyzing request on {sess.model}..."},
                },
            )
        if "[STREAM_TOOLS]" in prompt_text:
            tc_id = f"tc_stream_{uuid.uuid4().hex[:6]}"
            await self._send_update(
                sid,
                {
                    "sessionUpdate": "tool_call",
                    "toolCallId": tc_id,
                    "title": "read_file: README.md",
                    "kind": "read",
                    "status": "in_progress",
                    "rawInput": {"path": "README.md"},
                },
            )
            await self._send_update(
                sid,
                {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": tc_id,
                    "status": "completed",
                    "rawOutput": {"ok": True},
                },
            )

        if "[Backstage Hand Completed]" in prompt_text:
            prior_user_msgs = [h["text"] for h in sess.history[:-1] if h["role"] == "user"]
            steer_note = next((m for m in prior_user_msgs if "steer" in m.lower() or "note" in m.lower()), "")
            extra_ctx = f" Incorporated mid-turn context ({steer_note[:80]})." if steer_note else ""
            reply = f"Verified completion briefing (session `{sid}`): {prompt_text[:240]}{extra_ctx}"
        elif "[Active Backstage Execution" in prompt_text:
            reply = (
                f"Still running in the background on session `{sid}` — "
                f"I've noted your mid-turn message (`{prompt_text.splitlines()[0][:80]}`) and will weave it into the final briefing."
            )
        else:
            reply = f"[mock-acp ({sess.model})] Acknowledged task: {prompt_text}"

        # Stream in two chunks to exercise multi-chunk TextDeltaEvent assembly
        mid = max(1, len(reply) // 2)
        await self._send_update(
            sid,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply[:mid]}},
        )
        await self._send_update(
            sid,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply[mid:]}},
        )
        sess.history.append({"role": "assistant", "text": reply})
        await self._send_result(
            req_id,
            {"stopReason": "end_turn", "usage": {"inputTokens": 50, "outputTokens": 24}},
        )

    async def dispatch_message(self, raw_line: str) -> None:
        msg = json.loads(raw_line)
        if not isinstance(msg, dict):
            return

        # Response to an outstanding server -> client request (e.g. session/request_permission)
        if "method" not in msg and "id" in msg:
            fut = self._pending_client_requests.get(msg["id"])
            if fut and not fut.done():
                if "error" in msg and msg["error"]:
                    fut.set_result({"outcome": {"outcome": "cancelled"}})
                else:
                    fut.set_result(msg.get("result") or {})
            return

        method = str(msg.get("method") or "")
        req_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "initialize":
            await self._handle_initialize(req_id, params)
        elif method == "session/new":
            await self._handle_session_new(req_id, params)
        elif method in ("session/resume", "session/load"):
            await self._handle_session_resume(req_id, params)
        elif method in ("session/set_model", "session/set_config_option"):
            await self._handle_session_set_model(req_id, params)
        elif method == "session/cancel":
            await self._handle_session_cancel(req_id, params)
        elif method == "session/prompt":
            sid = str(params.get("sessionId") or "")
            task = asyncio.create_task(self._run_prompt(req_id, params))
            if sid in self.sessions:
                self.sessions[sid].active_task = task
        elif method.startswith("notifications/"):
            return
        elif req_id is not None:
            await self._send_error(req_id, -32601, f"Method not found: {method}")

    async def serve(self) -> None:
        startup_quota = {
            m.strip() for m in (os.environ.get("MOCK_ACP_STARTUP_QUOTA_MODELS") or "").split(",") if m.strip()
        }
        if self.cli_model in startup_quota:
            sys.stderr.write(
                f"RESOURCE_EXHAUSTED (code 429): Startup quota reached on {self.cli_model}. Resets in 1h05m00s.\n"
            )
            sys.stderr.flush()
            raise SystemExit(1)

        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=16 * 1024 * 1024)
        protocol = asyncio.StreamReaderProtocol(reader)
        await loop.connect_read_pipe(lambda: protocol, sys.stdin)

        tasks: List[asyncio.Task[Any]] = []
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                raw = line.decode("utf-8", errors="replace").strip()
                if not raw:
                    continue
                t = asyncio.create_task(self.dispatch_message(raw))
                tasks.append(t)
                tasks = [x for x in tasks if not x.done()]
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()
            for sess in self.sessions.values():
                self._reap_children(sess)
                for br in sess.mcp_bridges.values():
                    await br.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Mock ACP stdio server")
    parser.add_argument("--model", default=None)
    parser.add_argument("--conversation", default=None)
    args, _ = parser.parse_known_args()
    try:
        asyncio.run(MockAcpServer(cli_model=args.model).serve())
    except SystemExit as exc:
        return int(exc.code or 0)
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
