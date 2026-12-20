#!/usr/bin/env python3
"""
golem/mouth_mcp.py
In-Process Loopback MCP Server for ACP Mouth Liaison Turns.

Runs directly inside Golem's asyncio event loop using Python's stdlib TCP server
(`127.0.0.1:0`) secured with a random per-process Bearer token and thread/principal scope
headers (`X-Golem-Session-Id`, `X-Golem-Thread-Ref`, `X-Golem-Principal-Id`, `X-Golem-Turn-Id`).

Exposes all 13 Mouth tools declared in `get_mouth_tools_declaration()`, enforces hop caps,
single-shot `check_eyes`, `compact_tool_output()`, active-Hand re-entrancy guards, and
non-blocking 3.0s yield with ShoulderTapEventBus completion wake-ups.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import hmac
import inspect
import json
import logging
import os
import secrets
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from golem.bus import ShoulderTapAlert
from golem.mouth_acp import MouthTurnContext
from golem.principals import CURRENT_PRINCIPAL, resolve_principal
from golem.session import CURRENT_SESSION, SessionState

logger = logging.getLogger("Golem.MouthMCP")

LINEAGE = "Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."

_SCHEMA_TYPE_MAP = {
    "OBJECT": "object",
    "STRING": "string",
    "INTEGER": "integer",
    "NUMBER": "number",
    "BOOLEAN": "boolean",
    "ARRAY": "array",
}


def _normalize_json_schema(node: Any) -> Any:
    """Recursively convert Gemini uppercase schema types to standard JSON Schema lowercase types."""
    if isinstance(node, list):
        return [_normalize_json_schema(item) for item in node]
    if not isinstance(node, dict):
        return node
    out: Dict[str, Any] = {}
    for k, v in node.items():
        if k == "type" and isinstance(v, str):
            out[k] = _SCHEMA_TYPE_MAP.get(v.upper(), v.lower())
        else:
            out[k] = _normalize_json_schema(v)
    return out


def get_mcp_tools_definitions() -> List[Dict[str, Any]]:
    """Build MCP `tools/list` definitions for all 13 tools in `get_mouth_tools_declaration()`."""
    from golem.ingress import get_mouth_tools_declaration

    tools: List[Dict[str, Any]] = []
    for group in get_mouth_tools_declaration():
        for decl in group.get("functionDeclarations", []):
            if not isinstance(decl, dict) or not decl.get("name"):
                continue
            params = decl.get("parameters") or {"type": "object", "properties": {}}
            tools.append({
                "name": str(decl["name"]),
                "description": str(decl.get("description") or ""),
                "inputSchema": _normalize_json_schema(params),
            })
    return tools


def _normalize_tool_result(raw: Any, tool_name: str, tool_args: Dict[str, Any]) -> Dict[str, Any]:
    if raw is None:
        return {"status": "SUCCESS"}
    if isinstance(raw, dict):
        return dict(raw)
    if hasattr(raw, "get_structured_summary"):
        try:
            summary = raw.get_structured_summary()
            if isinstance(summary, dict):
                return summary
        except Exception:
            pass
    return {
        "status": str(getattr(raw, "turn_status", "SUCCESS") or "SUCCESS"),
        "target_node": getattr(raw, "target_node", None) or tool_args.get("target_node") or "hermes",
        "cwd": getattr(raw, "cwd", None),
        "output_tail": str(getattr(raw, "output_tail", None) or getattr(raw, "final_response", "") or "")[-8000:],
        "summary": str(getattr(raw, "final_response", "") or "")[-500:],
        "is_error": str(getattr(raw, "turn_status", "SUCCESS") or "").upper() in ("ERROR", "FAILED"),
        "has_awaiting_input": bool(getattr(raw, "has_awaiting_input", False)),
        "awaiting_input_prompt": str(getattr(raw, "awaiting_input_prompt", "") or ""),
        "steering_notes_drained": list(getattr(raw, "steering_notes_drained", []) or []),
    }


class LoopbackMouthMCPServer:
    """In-process Bearer-authenticated loopback HTTP MCP server wired directly to IngressGateway."""

    def __init__(self, gateway: Any, token: Optional[str] = None) -> None:
        self.gateway = gateway
        self.token: str = token or secrets.token_urlsafe(32)
        self._server: Optional[asyncio.AbstractServer] = None
        self.port: int = 0
        self._turn_contexts: Dict[str, MouthTurnContext] = {}
        self._session_contexts: Dict[str, MouthTurnContext] = {}
        self._background_tasks: Set[asyncio.Task[Any]] = set()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/mcp"

    @property
    def is_running(self) -> bool:
        return self._server is not None and self._server.is_serving()

    async def start(self) -> int:
        if self.is_running and self.port > 0:
            return self.port
        self._server = await asyncio.start_server(self._handle_connection, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        self.port = int(sock.getsockname()[1])
        logger.info("LoopbackMouthMCPServer listening on %s", self.url)
        return self.port

    async def stop(self) -> None:
        for task in list(self._background_tasks):
            if not task.done():
                task.cancel()
        if self._background_tasks:
            await asyncio.gather(*list(self._background_tasks), return_exceptions=True)
        self._background_tasks.clear()
        self._turn_contexts.clear()
        self._session_contexts.clear()

        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None
        self.port = 0

    def register_turn_context(self, ctx: MouthTurnContext) -> None:
        self._turn_contexts[ctx.turn_id] = ctx
        if ctx.session_id:
            self._session_contexts[ctx.session_id] = ctx

    def unregister_turn_context(self, ctx: MouthTurnContext) -> None:
        self._turn_contexts.pop(ctx.turn_id, None)
        if ctx.session_id and self._session_contexts.get(ctx.session_id) is ctx:
            self._session_contexts.pop(ctx.session_id, None)

    def build_mcp_server_spec(
        self,
        *,
        session_id: str,
        thread_ref: str,
        principal_id: str,
        turn_id: str = "",
        transport: Optional[str] = None,
    ) -> Dict[str, Any]:
        mode = (transport or os.environ.get("GOLEM_ACP_MCP_TRANSPORT") or "http").strip().lower()
        if mode == "stdio":
            proxy_path = str(Path(__file__).with_name("mcp_stdio_proxy.py"))
            return {
                "name": "golem-mouth",
                "command": sys.executable,
                "args": [proxy_path],
                "env": [
                    {"name": "GOLEM_MCP_URL", "value": self.url},
                    {"name": "GOLEM_MCP_TOKEN", "value": self.token},
                    {"name": "GOLEM_MCP_SESSION_ID", "value": session_id},
                    {"name": "GOLEM_MCP_THREAD_REF", "value": thread_ref},
                    {"name": "GOLEM_MCP_PRINCIPAL_ID", "value": principal_id},
                    {"name": "GOLEM_MCP_TURN_ID", "value": turn_id},
                ],
            }
        return {
            "type": "http",
            "name": "golem-mouth",
            "url": self.url,
            "headers": [
                {"name": "Authorization", "value": f"Bearer {self.token}"},
                {"name": "X-Golem-Session-Id", "value": session_id},
                {"name": "X-Golem-Thread-Ref", "value": thread_ref},
                {"name": "X-Golem-Principal-Id", "value": principal_id},
                {"name": "X-Golem-Turn-Id", "value": turn_id},
            ],
        }

    def _resolve_turn_context(self, headers: Dict[str, str]) -> Optional[MouthTurnContext]:
        turn_id = headers.get("x-golem-turn-id", "").strip()
        if turn_id and turn_id in self._turn_contexts:
            return self._turn_contexts[turn_id]
        session_id = headers.get("x-golem-session-id", "").strip()
        if session_id and session_id in self._session_contexts:
            return self._session_contexts[session_id]
        if session_id and getattr(self.gateway, "router", None) is not None:
            sessions_map = getattr(self.gateway.router, "sessions", {}) or {}
            sess = sessions_map.get(session_id)
            if sess is not None:
                return MouthTurnContext(
                    turn_id=turn_id or f"hdr_{session_id}",
                    session_id=session_id,
                    session=sess,
                    client=None,
                    channel=str(getattr(sess, "channel", "") or ""),
                    thread_ts=str(getattr(sess, "thread_ts", "") or ""),
                    ts="",
                    is_imessage=bool(getattr(sess, "is_imessage", False)),
                    principal_id=headers.get("x-golem-principal-id", "") or str(getattr(sess, "principal_id", "default")),
                    thread_ref=headers.get("x-golem-thread-ref", "") or session_id,
                )
        return None

    async def _send_http_response(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        reason: str,
        payload: Any,
    ) -> None:
        body = json.dumps(payload, default=str).encode("utf-8")
        resp = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("ascii") + body
        writer.write(resp)
        await writer.drain()

    async def _handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            header_blob = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=15.0)
        except Exception:
            writer.close()
            return

        try:
            head_text = header_blob.decode("iso-8859-1")
            lines = head_text.split("\r\n")
            req_line = lines[0].split(" ", 2)
            method = req_line[0].upper() if len(req_line) >= 1 else ""
            path = req_line[1].split("?", 1)[0] if len(req_line) >= 2 else "/"

            headers: Dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            auth_header = headers.get("authorization", "")
            expected_auth = f"Bearer {self.token}"
            if not auth_header or not hmac.compare_digest(auth_header, expected_auth):
                await self._send_http_response(writer, 401, "Unauthorized", {"error": "Unauthorized"})
                return

            if method != "POST" or path not in ("/mcp", "/"):
                await self._send_http_response(writer, 404, "Not Found", {"error": f"Unknown endpoint {method} {path}"})
                return

            try:
                content_len = int(headers.get("content-length", "0") or "0")
                if content_len < 0:
                    raise ValueError("Negative Content-Length")
            except ValueError as exc:
                await self._send_http_response(
                    writer,
                    400,
                    "Bad Request",
                    {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": f"Invalid Content-Length: {exc}"}},
                )
                return

            body_bytes = await asyncio.wait_for(reader.readexactly(content_len), timeout=15.0) if content_len > 0 else b""
            rpc = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
            resp_obj = await self._handle_rpc(rpc, headers)
            await self._send_http_response(writer, 200, "OK", resp_obj)
        except json.JSONDecodeError as exc:
            await self._send_http_response(
                writer,
                400,
                "Bad Request",
                {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}},
            )
        except Exception as exc:
            logger.debug("LoopbackMouthMCPServer connection error: %s", exc)
            try:
                await self._send_http_response(
                    writer,
                    500,
                    "Internal Server Error",
                    {"jsonrpc": "2.0", "id": None, "error": {"code": -32603, "message": str(exc)}},
                )
            except Exception:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_rpc(self, msg: Any, headers: Dict[str, str]) -> Dict[str, Any]:
        if not isinstance(msg, dict):
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}}

        req_id = msg.get("id")
        method = str(msg.get("method") or "")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "golem-mouth", "version": "1.0.0"},
                },
            }
        if method in ("notifications/initialized", "initialized"):
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}
        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": get_mcp_tools_definitions()}}
        if method == "tools/call":
            raw_name = params.get("name")
            if not isinstance(raw_name, str) or not raw_name.strip():
                err_payload = {
                    "status": "ERROR",
                    "is_error": True,
                    "error": "Tool 'name' must be a non-empty string.",
                    "error_type": "ValueError",
                }
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(err_payload, default=str)}],
                        "isError": True,
                    },
                }
            tool_name = raw_name.strip()
            raw_arguments = params.get("arguments")
            tool_args: Optional[Dict[str, Any]] = None
            arg_err: Optional[Dict[str, Any]] = None
            if raw_arguments is None:
                tool_args = {}
            elif isinstance(raw_arguments, dict):
                tool_args = dict(raw_arguments)
            elif isinstance(raw_arguments, str):
                stripped = raw_arguments.strip()
                if not stripped:
                    tool_args = {}
                else:
                    try:
                        parsed = json.loads(stripped)
                        if isinstance(parsed, dict):
                            tool_args = parsed
                        else:
                            arg_err = {
                                "status": "ERROR",
                                "is_error": True,
                                "error": f"Invalid arguments for tool '{tool_name}': expected JSON object, got {type(parsed).__name__}.",
                                "error_type": "TypeError",
                            }
                    except json.JSONDecodeError as exc:
                        arg_err = {
                            "status": "ERROR",
                            "is_error": True,
                            "error": f"Invalid JSON arguments for tool '{tool_name}': {exc}",
                            "error_type": "ValueError",
                        }
            else:
                arg_err = {
                    "status": "ERROR",
                    "is_error": True,
                    "error": f"Invalid arguments for tool '{tool_name}': expected object, got {type(raw_arguments).__name__}.",
                    "error_type": "TypeError",
                }

            if arg_err is not None:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(arg_err, default=str)}],
                        "isError": True,
                    },
                }

            ctx = self._resolve_turn_context(headers)
            try:
                result = await self._dispatch_tool_call(tool_name, tool_args or {}, headers, ctx)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("LoopbackMouthMCPServer tool '%s' raised unhandled error: %s", tool_name, exc, exc_info=True)
                result = {
                    "status": "ERROR",
                    "is_error": True,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                }
            is_err = bool(
                isinstance(result, dict)
                and (
                    result.get("is_error")
                    or (result.get("status") == "ERROR" and not result.get("yielded"))
                )
            )
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(result, default=str)}],
                    "isError": is_err,
                },
            }

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    async def _dispatch_tool_call(
        self,
        tool_name: str,
        tool_args: Dict[str, Any],
        headers: Dict[str, str],
        ctx: Optional[MouthTurnContext],
    ) -> Dict[str, Any]:
        from golem.ingress import (
            MAX_CONSECUTIVE_READ_ONLY_HOPS,
            READ_ONLY_HOP_TOOLS,
            _THREAD_REF,
            compact_tool_output,
        )

        session = ctx.session if ctx is not None else None
        channel = (ctx.channel if ctx is not None else "") or ""
        thread_ts = (ctx.thread_ts if ctx is not None else "") or ""
        thread_ref = (
            headers.get("x-golem-thread-ref", "").strip()
            or (ctx.thread_ref if ctx is not None else "")
            or (f"{channel}:{thread_ts}" if channel and thread_ts else "")
        )
        principal_id = (
            headers.get("x-golem-principal-id", "").strip()
            or (ctx.principal_id if ctx is not None else "")
            or (str(getattr(session, "principal_id", "") or "") if session is not None else "")
            or "default"
        )
        p_ctx = resolve_principal(explicit_principal_id=principal_id)

        tok_sess = CURRENT_SESSION.set(session)
        tok_prin = CURRENT_PRINCIPAL.set(p_ctx)
        tok_ref = _THREAD_REF.set(thread_ref)
        try:
            # 1. Hard read-only hop cap
            if ctx is not None and tool_name in READ_ONLY_HOP_TOOLS:
                if ctx.consecutive_read_only >= MAX_CONSECUTIVE_READ_ONLY_HOPS:
                    return {
                        "status": "HOP_CAP_REACHED",
                        "blocked": True,
                        "message": (
                            f"Maximum consecutive read-only inspection hops ({MAX_CONSECUTIVE_READ_ONLY_HOPS}) "
                            "reached this turn. Synthesize your answer for Carl or call an action tool."
                        ),
                    }

            # 2. Single-shot check_eyes enforcement per turn
            if ctx is not None and tool_name == "check_eyes":
                if ctx.check_eyes_called:
                    return {
                        "status": "SINGLE_SHOT_LIMIT",
                        "blocked": True,
                        "message": (
                            "check_eyes may only be called once per turn. "
                            "Synthesize the live status update for Carl immediately."
                        ),
                    }
                ctx.check_eyes_called = True

            # Update read-only streak counters cleanly
            if ctx is not None:
                if tool_name in READ_ONLY_HOP_TOOLS:
                    ctx.consecutive_read_only += 1
                else:
                    ctx.consecutive_read_only = 0

            # 3. Non-blocking dispatch_task / dispatch_subtasks with active-Hand re-entrancy guard & 3.0s yield
            if tool_name in ("dispatch_task", "dispatch_subtasks"):
                try:
                    res = await self._execute_dispatch_with_yield(
                        tool_name=tool_name,
                        tool_args=tool_args,
                        ctx=ctx,
                        session=session,
                        channel=channel,
                        thread_ts=thread_ts,
                        thread_ref=thread_ref,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("MCP dispatch '%s' failed: %s", tool_name, exc, exc_info=True)
                    res = {
                        "status": "ERROR",
                        "is_error": True,
                        "error": str(exc),
                        "error_type": type(exc).__name__,
                    }
            else:
                try:
                    raw_res = await self.gateway._execute_tool_call(
                        tool_name=tool_name,
                        tool_args=dict(tool_args),
                        session=session,
                        client=ctx.client if ctx is not None else None,
                        channel=channel or None,
                        thread_ts=thread_ts or None,
                    )
                    norm = _normalize_tool_result(raw_res, tool_name, tool_args)
                    res = compact_tool_output(tool_name, norm)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("MCP tool '%s' raised exception: %s", tool_name, exc, exc_info=True)
                    res = {
                        "status": "ERROR",
                        "is_error": True,
                        "error": str(exc),
                        "error_type": type(exc).__name__,
                    }
                if ctx is not None:
                    ctx.executed_tools.append(tool_name)
                    ctx.last_tool_name = tool_name
                    ctx.last_tool_args = dict(tool_args)
                    ctx.last_tool_result = dict(res) if isinstance(res, dict) else {"result": res}

            if ctx is not None and tool_name not in ("dispatch_task", "dispatch_subtasks"):
                pass
            elif ctx is not None and isinstance(res, dict):
                ctx.executed_tools.append(tool_name)
                ctx.last_tool_name = tool_name
                ctx.last_tool_args = dict(tool_args)
                ctx.last_tool_result = dict(res)

            return res if isinstance(res, dict) else {"result": res}
        finally:
            _THREAD_REF.reset(tok_ref)
            CURRENT_PRINCIPAL.reset(tok_prin)
            CURRENT_SESSION.reset(tok_sess)

    async def _execute_dispatch_with_yield(
        self,
        *,
        tool_name: str,
        tool_args: Dict[str, Any],
        ctx: Optional[MouthTurnContext],
        session: Any,
        channel: str,
        thread_ts: str,
        thread_ref: str,
    ) -> Dict[str, Any]:
        from golem.ingress import _THREAD_REF, compact_tool_output

        # Active-Hand re-entrancy guard
        active_hand = getattr(session, "_active_backstage_hand", None) if session is not None else None
        if isinstance(active_hand, dict):
            brief = str(
                tool_args.get("task_description")
                or tool_args.get("command")
                or ""
            ).strip()
            if brief:
                if not hasattr(session, "pending_steering_notes") or not isinstance(session.pending_steering_notes, list):
                    session.pending_steering_notes = []
                if brief not in session.pending_steering_notes:
                    session.pending_steering_notes.append(brief[:500])
            pane = active_hand.get("pane_id") or "runner"
            started_at = float(active_hand.get("started_at") or time.time())
            elapsed_s = max(1, int(time.time() - started_at))
            return {
                "status": "ALREADY_RUNNING",
                "already_running_reentrant": True,
                "steering_recorded": bool(brief),
                "pane_id": pane,
                "elapsed_seconds": elapsed_s,
                "active_command": str(active_hand.get("command") or "")[:300],
                "message": (
                    f"Backstage Hand '{pane}' is already running (elapsed {elapsed_s}s). "
                    "Do NOT spawn a second Hand or poll check_eyes; answer Carl with live status and "
                    "wait for completion."
                ),
            }

        # Immediate (<1s) instant ack: flush pre-tool text to Slack as Message 1 before waiting the 3.0s yield window
        if ctx is not None and not ctx.interim_ack_posted and ctx.post_interim_ack is not None:
            if not (ctx.pre_tool_text or "").strip():
                await asyncio.sleep(0)
            ack_text = (ctx.pre_tool_text or "").strip()
            if ack_text:
                async with ctx._interim_ack_lock:
                    if not ctx.interim_ack_posted:
                        try:
                            posted_ts = await ctx.post_interim_ack(ack_text)
                            ctx.interim_ack_posted = True
                            if posted_ts:
                                ctx.interim_ack_ts = str(posted_ts)
                        except Exception as ack_exc:
                            logger.warning("Failed posting instant pre-tool ack: %s", ack_exc)

        yield_timeout = float(os.environ.get("GOLEM_ACP_YIELD_TIMEOUT", "3.0"))
        yielded_flag = [False]
        client = ctx.client if ctx is not None else None
        trigger_ts = ctx.ts if ctx is not None else ""
        is_imessage = bool(ctx.is_imessage) if ctx is not None else False
        principal_id = ctx.principal_id if ctx is not None else "default"

        bg_args = dict(tool_args)
        bg_args["suppress_auto_yield_ack"] = True
        bg_args["yield_timeout"] = yield_timeout

        async def _run_hand_detached() -> Dict[str, Any]:
            p_ctx = resolve_principal(explicit_principal_id=principal_id)
            tok_s = CURRENT_SESSION.set(session)
            tok_p = CURRENT_PRINCIPAL.set(p_ctx)
            tok_r = _THREAD_REF.set(thread_ref)
            published_completion = False
            try:
                raw_res = await self.gateway._execute_tool_call(
                    tool_name=tool_name,
                    tool_args=bg_args,
                    session=session,
                    client=client,
                    channel=channel or None,
                    thread_ts=thread_ts or None,
                )
                norm = _normalize_tool_result(raw_res, tool_name, tool_args)
                compacted = compact_tool_output(tool_name, norm)
            except asyncio.CancelledError:
                if yielded_flag[0] and client and channel and thread_ts:
                    try:
                        from golem.ingress import set_assistant_status
                        await set_assistant_status(client, channel, thread_ts, "")
                    except Exception:
                        pass
                raise
            except Exception as exc:
                logger.warning("ACP background Hand '%s' failed: %s", tool_name, exc, exc_info=True)
                compacted = {
                    "status": "ERROR",
                    "is_error": True,
                    "error": str(exc),
                    "target_node": tool_args.get("target_node") or "hermes",
                    "summary": str(exc)[:500],
                }
            finally:
                _THREAD_REF.reset(tok_r)
                CURRENT_PRINCIPAL.reset(tok_p)
                CURRENT_SESSION.reset(tok_s)

            if yielded_flag[0]:
                # Drain any mid-turn steering notes cleanly without dropping drained notes from _execute_backstage_task
                steering_notes: List[str] = []
                if isinstance(compacted, dict):
                    for n in compacted.pop("steering_notes_drained", []) or []:
                        if n and str(n) not in steering_notes:
                            steering_notes.append(str(n))
                if session is not None and isinstance(getattr(session, "pending_steering_notes", None), list):
                    for n in session.pending_steering_notes:
                        if n and str(n) not in steering_notes:
                            steering_notes.append(str(n))
                    session.pending_steering_notes.clear()

                # Clear active backstage hand pointer
                if session is not None:
                    cur_hand = getattr(session, "_active_backstage_hand", None)
                    if isinstance(cur_hand, dict) and cur_hand.get("acp_bg_task") is asyncio.current_task():
                        session._active_backstage_hand = None
                    elif cur_hand is not None and getattr(session, "_active_backstage_hand", None) is not None:
                        session._active_backstage_hand = None

                cancelled = bool(
                    session is not None
                    and (
                        getattr(session, "_cancelled_mid_turn", False)
                        or getattr(session, "state", None) == SessionState.CLOSED
                    )
                )
                if not cancelled and getattr(self.gateway, "bus", None) is not None:
                    if tool_name == "dispatch_task" and hasattr(self.gateway, "_record_hand_result_to_linear"):
                        try:
                            task_desc = str(tool_args.get("task_description") or tool_args.get("command") or "")
                            self.gateway._record_hand_result_to_linear(
                                task_desc,
                                str(tool_args.get("target_node") or "hermes"),
                                compacted,
                            )
                        except Exception:
                            pass

                    alert = ShoulderTapAlert(
                        alert_type="completion",
                        source="runner",
                        session_id=getattr(session, "session_id", None) or thread_ref,
                        channel=channel or None,
                        thread_ts=thread_ts or None,
                        summary=f"Backstage {tool_name} settled",
                        data={
                            "acp_hand_completion": True,
                            "tool_name": tool_name,
                            "tool_args": dict(tool_args),
                            "result": compacted,
                            "steering_notes": steering_notes,
                            "trigger_ts": trigger_ts,
                            "is_imessage": is_imessage,
                            "client": client,
                        },
                    )
                    self.gateway.bus.publish(alert)
                    published_completion = True

                if not published_completion and client and channel and thread_ts:
                    try:
                        from golem.ingress import set_assistant_status
                        await set_assistant_status(client, channel, thread_ts, "")
                    except Exception:
                        pass

            return compacted if isinstance(compacted, dict) else {"result": compacted}

        bg_task = asyncio.create_task(_run_hand_detached())
        self._background_tasks.add(bg_task)

        def _on_bg_done(t: asyncio.Task[Any]) -> None:
            self._background_tasks.discard(t)
            if yielded_flag[0] and session is not None:
                cur_hand = getattr(session, "_active_backstage_hand", None)
                if isinstance(cur_hand, dict) and cur_hand.get("acp_bg_task") is t:
                    session._active_backstage_hand = None

        bg_task.add_done_callback(_on_bg_done)

        done, _ = await asyncio.wait({bg_task}, timeout=yield_timeout)
        if bg_task in done:
            try:
                return bg_task.result()
            except asyncio.CancelledError:
                return {"status": "CANCELLED", "cancelled": True, "is_error": True}

        # Yielded at 3.0s: register active hand pointer & unlock Mouth session immediately
        yielded_flag[0] = True
        if ctx is not None:
            ctx.yielded_background_hand = True
            ctx.background_hand_tool = tool_name

        if session is not None:
            existing_meta = getattr(session, "_active_backstage_hand", None)
            if isinstance(existing_meta, dict):
                existing_meta["acp_bg_task"] = bg_task
                existing_meta.setdefault("worker_task", bg_task)
                existing_meta.setdefault("trigger_ts", trigger_ts)
            else:
                session._active_backstage_hand = {
                    "pane_id": f"hand_{getattr(session, 'session_id', 'acp')}",
                    "task_id": getattr(session, "session_id", "acp"),
                    "command": str(tool_args.get("task_description") or tool_args.get("command") or tool_name),
                    "worker": str(tool_args.get("worker") or "agy"),
                    "node": str(tool_args.get("target_node") or "hermes"),
                    "started_at": time.time(),
                    "worker_task": bg_task,
                    "acp_bg_task": bg_task,
                    "trigger_ts": trigger_ts,
                }

        target_node = str(tool_args.get("target_node") or "hermes")
        already_posted = (
            (ctx.pre_tool_text or "").strip()
            if (ctx is not None and ctx.interim_ack_posted)
            else ""
        )
        if already_posted:
            yield_msg = (
                f"Backstage Hand '{tool_name}' is running asynchronously (>{yield_timeout:.1f}s) on '{target_node}'. "
                f"Carl ALREADY received your instant Message 1: \"{already_posted}\". "
                "Do NOT repeat or paraphrase Message 1. Send a brief, complementary 1-sentence follow-up adding "
                "new concrete context (such as target node, specific files/checks underway, or next step) and end "
                "your turn now so mid-turn Slack replies stay unlocked; ShoulderTapEventBus will wake this session "
                "automatically with results once finished."
            )
        else:
            yield_msg = (
                f"Backstage Hand '{tool_name}' is running asynchronously (>{yield_timeout:.1f}s). "
                "Post a brief natural heads-up to Carl and end your turn now so mid-turn Slack replies stay unlocked; "
                "ShoulderTapEventBus will wake this session automatically with results once finished."
            )

        return {
            "status": "RUNNING",
            "yielded": True,
            "target_node": target_node,
            "already_posted_to_user": already_posted,
            "message": yield_msg,
        }


__all__ = [
    "LINEAGE",
    "get_mcp_tools_definitions",
    "LoopbackMouthMCPServer",
]
