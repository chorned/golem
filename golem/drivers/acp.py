#!/usr/bin/env python3
"""
golem/drivers/acp.py
Unified Agent Client Protocol (ACP) execution driver (The Hands).

Implements BaseAgentDriver over golem/acp_client.py, emits strongly typed AgentEvent
instances, hooks session/request_permission directly into SQLite ApprovalGate, and shares
process-wide cross-pool quota failover state with Mouth, Eyes, and Nose.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import re
from typing import Any, AsyncGenerator, Awaitable, Callable, Dict, List, Optional, Union

from golem.acp_client import (
    AcpClient,
    AcpQuotaError,
    AcpRpcError,
    AcpTransportError,
    get_shared_acp_client,
    is_model_exhausted,
    is_quota_error,
    mark_model_exhausted,
    resolve_acp_command,
    select_healthy_model,
)
from golem.approvals import ApprovalGate, get_default_approval_gate
from golem.drivers.base import BaseAgentDriver
from golem.principals import CURRENT_PRINCIPAL, get_current_principal
from golem.protocol import (
    AgentEvent,
    AwaitingInputEvent,
    FinishEvent,
    StatusUpdateEvent,
    TextDeltaEvent,
    ThoughtDeltaEvent,
    ToolEndEvent,
    ToolStartEvent,
)

logger = logging.getLogger("Golem.Agent.Drivers.ACP")

ApprovalNotifyCallback = Callable[
    [str, str, Dict[str, Any]],
    Union[Optional[str], Awaitable[Optional[str]]],
]


def _extract_tool_name(tool_call: Dict[str, Any]) -> str:
    raw = str(tool_call.get("title") or tool_call.get("kind") or tool_call.get("toolCallId") or "tool")
    if ":" in raw:
        return raw.split(":", 1)[0].strip() or raw
    return raw


def _parse_extra_args_model_and_conv(extra_args: List[str]) -> tuple[Optional[str], Optional[str]]:
    model: Optional[str] = None
    conv: Optional[str] = None
    i = 0
    while i < len(extra_args):
        arg = extra_args[i]
        if arg == "--model" and i + 1 < len(extra_args):
            model = extra_args[i + 1]
            i += 2
            continue
        if arg == "--conversation" and i + 1 < len(extra_args):
            conv = extra_args[i + 1]
            i += 2
            continue
        i += 1
    return model, conv


class AcpAgentDriver(BaseAgentDriver):
    """
    Backstage Hands driver executing over Agent Client Protocol (`agy acp`, Claude Code ACP, OpenCode ACP).
    Routes `session/request_permission` into Golem's crash-safe SQLite ApprovalGate instead of
    passing `--dangerously-skip-permissions`.
    """

    def __init__(
        self,
        cwd: str,
        model: Optional[str] = None,
        extra_args: Optional[List[str]] = None,
        env: Optional[Dict[str, str]] = None,
        *,
        engine: str = "acp",
        acp_bin: Optional[str] = None,
        acp_cmd: Optional[Union[str, List[str]]] = None,
        fallback_models: Optional[List[str]] = None,
        acp_client: Optional[AcpClient] = None,
        approval_gate: Optional[ApprovalGate] = None,
        approval_notify_cb: Optional[ApprovalNotifyCallback] = None,
        approval_timeout: Optional[float] = 3600.0,
        channel: str = "",
        thread_ts: str = "",
        principal_id: Optional[str] = None,
        mcp_servers: Optional[List[Dict[str, Any]]] = None,
        **kwargs: Any,
    ) -> None:
        self._engine_name: str = (engine or "acp").strip().lower()
        arg_model, arg_conv = _parse_extra_args_model_and_conv(list(extra_args or []))

        resolved_model = model if model is not None else arg_model
        if resolved_model is None:
            try:
                from golem.config import get_engine_model
                resolved_model = get_engine_model(self._engine_name) or None
            except ImportError:
                resolved_model = None

        if fallback_models is None:
            if os.environ.get("FIRSTMATE_TEST_MODE") != "1" and os.environ.get("GOLEM_TEST_MODE") != "1":
                try:
                    from golem.config import get_engine_fallback_models
                    fallback_models = get_engine_fallback_models(self._engine_name)
                except ImportError:
                    fallback_models = []
            else:
                fallback_models = []

        selected_model, remaining_fallbacks = select_healthy_model(resolved_model, list(fallback_models or []))
        if resolved_model and selected_model and selected_model != resolved_model:
            logger.warning(
                "ACP model '%s' is quota-exhausted; starting on '%s' instead.",
                resolved_model,
                selected_model,
            )

        super().__init__(
            cwd=cwd,
            model=selected_model,
            extra_args=extra_args,
            env=env,
            **kwargs,
        )
        self.acp_bin: Optional[str] = acp_bin
        self.acp_cmd: Optional[Union[str, List[str]]] = acp_cmd
        self.fallback_models: List[str] = remaining_fallbacks
        self.fallback_history: List[Dict[str, str]] = []
        self._acp_client: Optional[AcpClient] = acp_client
        self._approval_gate: Optional[ApprovalGate] = approval_gate
        self.approval_notify_cb: Optional[ApprovalNotifyCallback] = approval_notify_cb
        self.approval_timeout: Optional[float] = approval_timeout
        self.channel: str = channel
        self.thread_ts: str = thread_ts
        self.principal_id: Optional[str] = principal_id
        self.mcp_servers: List[Dict[str, Any]] = list(mcp_servers or [])

        if arg_conv and not self.conversation_id:
            self.conversation_id = arg_conv

        self._is_alive: bool = False
        self._turn_event_queue: Optional[asyncio.Queue[AgentEvent]] = None
        self._lock: asyncio.Lock = asyncio.Lock()
        self._active_turn_cancelled: bool = False

    @property
    def engine_name(self) -> str:
        return self._engine_name

    @property
    def is_alive(self) -> bool:
        return self._is_alive

    @property
    def acp_client(self) -> AcpClient:
        if self._acp_client is None:
            self._acp_client = get_shared_acp_client()
        return self._acp_client

    @property
    def approval_gate(self) -> ApprovalGate:
        if self._approval_gate is None:
            self._approval_gate = get_default_approval_gate()
        return self._approval_gate

    def _resolve_command(self) -> List[str]:
        cmd = resolve_acp_command(
            engine=self._engine_name,
            explicit_cmd=self.acp_cmd,
            explicit_bin=self.acp_bin,
        )
        # Forward --model only when launching mock_acp_server.py (`agy acp` takes models via JSON-RPC)
        if self.model and "--model" not in cmd:
            base_name = os.path.basename(cmd[-1] if cmd else "")
            if base_name == "mock_acp_server.py":
                cmd = [*cmd, "--model", self.model]
        return cmd

    def _resolve_principal_and_thread(self) -> tuple[str, str, str, str]:
        sess = None
        try:
            from golem.session import get_current_session
            sess = get_current_session()
        except Exception:
            sess = None

        principal_id = self.principal_id or ""
        if not principal_id:
            p_ctx = CURRENT_PRINCIPAL.get()
            if p_ctx is not None:
                principal_id = p_ctx.principal_id
            elif sess is not None and getattr(sess, "principal_id", None):
                principal_id = str(sess.principal_id)
            else:
                principal_id = get_current_principal().principal_id

        channel = self.channel or (str(getattr(sess, "channel", "") or "") if sess is not None else "")
        thread_ts = self.thread_ts or (str(getattr(sess, "thread_ts", "") or "") if sess is not None else "")
        task_id = (
            (str(getattr(sess, "session_id", "") or "") if sess is not None else "")
            or self.conversation_id
            or "acp_hand"
        )
        return principal_id or "default", channel, thread_ts, task_id

    async def _handle_permission_request(self, params: Dict[str, Any]) -> str:
        """
        Bridge ACP `session/request_permission` into Golem's persistent SQLite ApprovalGate.
        Parks cleanly on an asyncio.Future (zero LLM tokens) until Slack/BlueBubbles resolves.
        """
        tool_call = params.get("toolCall") or {}
        tool_name = _extract_tool_name(tool_call)
        title = str(tool_call.get("title") or tool_name)
        raw_input = tool_call.get("rawInput") if isinstance(tool_call.get("rawInput"), dict) else {}
        summary = f"ACP Hand permission request: {title}"

        principal_id, channel, thread_ts, task_id = self._resolve_principal_and_thread()
        payload: Dict[str, Any] = {
            "session_id": params.get("sessionId") or self.conversation_id,
            "tool_call_id": tool_call.get("toolCallId"),
            "tool_name": tool_name,
            "kind": tool_call.get("kind"),
            "title": title,
            "raw_input": raw_input,
        }

        approval_id = self.approval_gate.request_approval(
            task_id=task_id,
            principal_id=principal_id,
            channel=channel,
            thread_ts=thread_ts,
            action_summary=summary,
            payload=payload,
            ttl_seconds=self.approval_timeout or 3600.0,
        )

        if self._turn_event_queue is not None:
            await self._turn_event_queue.put(
                StatusUpdateEvent(
                    status="awaiting_approval",
                    detail=f"Awaiting approval ({approval_id}) for {title}",
                    conversation_id=self.conversation_id,
                )
            )

        if self.approval_notify_cb is not None:
            try:
                ref = self.approval_notify_cb(approval_id, summary, payload)
                if inspect.isawaitable(ref):
                    ref = await ref
                if isinstance(ref, str) and ref.strip():
                    self.approval_gate.attach_message_ref(approval_id, ref.strip())
            except Exception as exc:
                logger.warning("approval_notify_cb failed for %s: %s", approval_id, exc)

        res = await self.approval_gate.wait_for_approval(approval_id, timeout=self.approval_timeout)
        if res.approved:
            return "allow_once"
        return "reject_once"

    async def start_session(self) -> None:
        if self._is_alive and self.conversation_id:
            return
        cmd = self._resolve_command()
        if self.conversation_id:
            sid = await self.acp_client.resume_session(
                session_id=self.conversation_id,
                cwd=self.cwd,
                mcp_servers=self.mcp_servers,
                model=self.model,
                permission_handler=self._handle_permission_request,
                dedicated=True,
                engine=self._engine_name,
                cmd_override=cmd,
                env_override=self.env,
                strip_linear_key=True,
            )
        else:
            sid = await self.acp_client.new_session(
                cwd=self.cwd,
                mcp_servers=self.mcp_servers,
                model=self.model,
                permission_handler=self._handle_permission_request,
                dedicated=True,
                engine=self._engine_name,
                cmd_override=cmd,
                env_override=self.env,
                strip_linear_key=True,
            )
        self.conversation_id = sid
        self._is_alive = True

    def _set_resume_args(self, conversation_id: Optional[str]) -> None:
        cleaned: List[str] = []
        skip = False
        for a in self.extra_args:
            if skip:
                skip = False
                continue
            if a == "--conversation":
                skip = True
                continue
            cleaned.append(a)
        if conversation_id:
            cleaned.extend(["--conversation", conversation_id])
        self.extra_args = cleaned

    async def _switch_to_fallback_model(self, reason: str) -> Optional[str]:
        old_model = self.model
        mark_model_exhausted(old_model, reason)
        while self.fallback_models and is_model_exhausted(self.fallback_models[0]):
            self.fallback_models.pop(0)
        if not self.fallback_models:
            return None
        new_model = self.fallback_models.pop(0)
        conv_id = self.conversation_id
        try:
            await self.terminate_session()
        except Exception as exc:
            logger.debug("terminate_session during ACP fallback raised: %s", exc)
        self.model = new_model
        self.conversation_id = conv_id
        self._set_resume_args(conv_id)
        self.fallback_history.append({"from": old_model or "", "to": new_model, "reason": reason[:300]})
        logger.warning(
            "ACP quota exhausted on '%s'; switching to fallback model '%s' (session=%s): %s",
            old_model,
            new_model,
            conv_id,
            reason[:200],
        )
        return new_model

    async def send_prompt(self, prompt: str) -> AsyncGenerator[AgentEvent, None]:
        while True:
            quota_reason: Optional[str] = None
            try:
                async for ev in self._stream_turn_impl(prompt):
                    if (
                        isinstance(ev, FinishEvent)
                        and ev.status == "ERROR"
                        and is_quota_error(ev.error or ev.response)
                    ):
                        mark_model_exhausted(self.model, str(ev.error or ev.response))
                        if self.fallback_models:
                            quota_reason = str(ev.error or ev.response)
                            break
                    yield ev
            except (AcpQuotaError, AcpTransportError, AcpRpcError) as exc:
                msg = str(exc)
                if is_quota_error(msg):
                    mark_model_exhausted(self.model, msg)
                    if self.fallback_models:
                        quota_reason = msg
                    else:
                        yield FinishEvent(
                            response="",
                            status="ERROR",
                            error=msg,
                            conversation_id=self.conversation_id,
                        )
                        return
                else:
                    raise

            if quota_reason is None:
                return

            new_model = await self._switch_to_fallback_model(quota_reason)
            if new_model is None:
                yield FinishEvent(
                    response="",
                    status="ERROR",
                    error=quota_reason,
                    conversation_id=self.conversation_id,
                )
                return
            yield StatusUpdateEvent(
                status="model_fallback",
                detail=f"Quota exhausted; switched to {new_model} and retrying.",
                conversation_id=self.conversation_id,
            )

    async def _stream_turn_impl(self, prompt: str) -> AsyncGenerator[AgentEvent, None]:
        async with self._lock:
            self._active_turn_cancelled = False
            if not self._is_alive or not self.conversation_id:
                await self.start_session()

            assert self.conversation_id
            yield StatusUpdateEvent(
                status="working",
                detail=f"ACP executing turn with model={self.model or 'default'}",
                conversation_id=self.conversation_id,
            )

            accumulated_text: List[str] = []
            active_tools: Dict[str, Dict[str, Any]] = {}
            perm_queue: asyncio.Queue[AgentEvent] = asyncio.Queue()
            self._turn_event_queue = perm_queue

            async def _drain_perm_events() -> List[AgentEvent]:
                out: List[AgentEvent] = []
                while not perm_queue.empty():
                    out.append(perm_queue.get_nowait())
                return out

            try:
                import contextlib
                async with contextlib.aclosing(self.acp_client.prompt_stream(self.conversation_id, prompt)) as stream:
                    async for update in stream:
                        for pe in await _drain_perm_events():
                            yield pe

                        if update.get("_terminal"):
                            result = update.get("result") or {}
                            stop_reason = str(result.get("stopReason") or "end_turn")
                            full_text = "".join(accumulated_text)
                            if stop_reason == "cancelled" or self._active_turn_cancelled:
                                yield FinishEvent(
                                    response=full_text,
                                    status="ERROR",
                                    error="Cancelled",
                                    usage=result.get("usage"),
                                    conversation_id=self.conversation_id,
                                )
                            else:
                                yield FinishEvent(
                                    response=full_text,
                                    status="SUCCESS",
                                    usage=result.get("usage"),
                                    conversation_id=self.conversation_id,
                                )
                            return

                        kind = str(update.get("sessionUpdate") or "")
                        content = update.get("content")
                        text_chunk = content.get("text", "") if isinstance(content, dict) else ""

                        if kind == "agent_thought_chunk" and text_chunk:
                            yield ThoughtDeltaEvent(
                                thought=str(text_chunk),
                                conversation_id=self.conversation_id,
                            )
                        elif kind == "agent_message_chunk" and text_chunk:
                            accumulated_text.append(str(text_chunk))
                            yield TextDeltaEvent(
                                text_delta=str(text_chunk),
                                conversation_id=self.conversation_id,
                            )
                        elif kind == "tool_call":
                            tc_id = str(update.get("toolCallId") or "")
                            t_name = _extract_tool_name(update)
                            raw_in = update.get("rawInput") if isinstance(update.get("rawInput"), dict) else {}
                            active_tools[tc_id] = {"name": t_name, "input": raw_in}
                            yield ToolStartEvent(
                                tool_name=t_name,
                                tool_call_id=tc_id or None,
                                parameters=raw_in,
                                conversation_id=self.conversation_id,
                            )
                        elif kind == "tool_call_update":
                            tc_id = str(update.get("toolCallId") or "")
                            status = str(update.get("status") or "").lower()
                            meta = active_tools.get(tc_id, {})
                            t_name = str(meta.get("name") or _extract_tool_name(update))
                            if status in ("completed", "failed", "error", "cancelled"):
                                active_tools.pop(tc_id, None)
                                yield ToolEndEvent(
                                    tool_name=t_name,
                                    tool_call_id=tc_id or None,
                                    output=update.get("rawOutput"),
                                    is_error=(status in ("failed", "error", "cancelled")),
                                    conversation_id=self.conversation_id,
                                )
                                if t_name in ("ask_question", "ask_permission"):
                                    params = meta.get("input") or {}
                                    yield AwaitingInputEvent(
                                        prompt=params.get("question") or params.get("prompt"),
                                        choices=params.get("choices"),
                                        tool_name=t_name,
                                        conversation_id=self.conversation_id,
                                    )
                        elif kind in ("current_mode_update", "plan"):
                            yield StatusUpdateEvent(
                                status="working",
                                detail=str(update.get("currentModeId") or update.get("entries") or kind),
                                conversation_id=self.conversation_id,
                            )
            finally:
                self._turn_event_queue = None

    async def cancel_turn(self) -> None:
        """Send session/cancel to the active ACP session without destroying conversation_id."""
        self._active_turn_cancelled = True
        if self.conversation_id:
            await self.acp_client.cancel_session(self.conversation_id)

    async def terminate_session(self) -> None:
        """Cancel any active turn and tear down the dedicated ACP subprocess group cleanly."""
        self._is_alive = False
        sid = self.conversation_id
        if sid:
            try:
                await self.acp_client.cancel_session(sid, grace_timeout=1.0)
            except Exception:
                pass
            try:
                await self.acp_client.close_session(sid)
            except Exception as exc:
                logger.debug("Error closing ACP session '%s': %s", sid, exc)


__all__ = ["AcpAgentDriver"]
