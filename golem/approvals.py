#!/usr/bin/env python3
"""
golem/approvals.py
Crash-Safe SQLite WAL Approval Gate & Opt-In Mutator -> Verifier Workflow Hook.

Replaces volatile in-memory approval relays with persistent SQLite WAL approval
records backed by non-polling asyncio.Future waiters (zero idle LLM tokens).
Supports Slack Block Kit actions / reactions and BlueBubbles iMessage Tapbacks,
enforcing principal ownership before executing gated external mutations.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Union

from golem.outbox import OutboxManager, get_default_outbox_manager
from golem.state import TaskLedger, get_default_task_ledger

logger = logging.getLogger("Golem.Approvals")

_APPROVAL_DECISIONS = frozenset({"approved", "rejected", "expired"})


@dataclass
class ApprovalRecord:
    """Persistent approval state mapped to a SQLite WAL row."""

    approval_id: str
    task_id: Optional[str]
    principal_id: str
    channel: str
    thread_ts: str
    message_ref: Optional[str]
    action_summary: str
    payload: Dict[str, Any] = field(default_factory=dict)
    status: str = "pending"
    created_at: float = 0.0
    expires_at: Optional[float] = None
    resolved_at: Optional[float] = None
    resolved_by: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        now = time.time()
        rem: Optional[float] = None
        if self.status == "pending" and self.expires_at is not None:
            rem = max(0.0, round(float(self.expires_at) - now, 1))
        return {
            "approval_id": self.approval_id,
            "task_id": self.task_id,
            "principal_id": self.principal_id,
            "channel": self.channel,
            "thread_ts": self.thread_ts,
            "message_ref": self.message_ref,
            "action_summary": self.action_summary,
            "payload": dict(self.payload or {}),
            "status": self.status,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "remaining_seconds": rem,
            "resolved_at": self.resolved_at,
            "resolved_by": self.resolved_by,
        }

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "ApprovalRecord":
        payload = row.get("payload")
        if not isinstance(payload, dict):
            raw_json = row.get("payload_json")
            try:
                payload = json.loads(raw_json) if raw_json else {}
            except Exception:
                payload = {}
        return cls(
            approval_id=str(row.get("approval_id") or ""),
            task_id=row.get("task_id"),
            principal_id=str(row.get("principal_id") or "default"),
            channel=str(row.get("channel") or ""),
            thread_ts=str(row.get("thread_ts") or ""),
            message_ref=row.get("message_ref"),
            action_summary=str(row.get("action_summary") or ""),
            payload=payload,
            status=str(row.get("status") or "pending"),
            created_at=float(row.get("created_at") or 0.0),
            expires_at=float(row["expires_at"]) if row.get("expires_at") is not None else None,
            resolved_at=float(row["resolved_at"]) if row.get("resolved_at") is not None else None,
            resolved_by=row.get("resolved_by"),
        )


@dataclass
class ApprovalResult:
    """Outcome returned to callers waiting on or resolving an ApprovalGate."""

    approval_id: str
    approved: bool
    status: str
    principal_id: str
    resolved_by: Optional[str] = None
    reason: str = ""
    record: Optional[ApprovalRecord] = None


class ApprovalGate:
    """
    Crash-safe async approval gate backed by SQLite TaskLedger.

    - Parks callers on per-approval asyncio.Future objects (zero polling / zero LLM tokens).
    - Survives daemon restarts via rehydrate_pending(), which restores still-valid pending rows
      and expires overdue ones cleanly.
    - Enforces principal ownership when actors approve or reject via Slack or BlueBubbles.
    """

    def __init__(self, ledger: Optional[TaskLedger] = None) -> None:
        self.ledger: TaskLedger = ledger or get_default_task_ledger()
        self._waiters: Dict[str, asyncio.Future] = {}

    def _get_or_create_waiter(self, approval_id: str) -> Optional[asyncio.Future]:
        fut = self._waiters.get(approval_id)
        if fut is not None and not fut.done():
            return fut
        try:
            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            self._waiters[approval_id] = fut
            return fut
        except RuntimeError:
            return None

    def request_approval(
        self,
        *,
        task_id: Optional[str],
        principal_id: str,
        channel: str,
        thread_ts: str,
        action_summary: str,
        payload: Optional[Dict[str, Any]] = None,
        message_ref: Optional[str] = None,
        ttl_seconds: float = 3600.0,
        approval_id: Optional[str] = None,
    ) -> str:
        """Persist a new pending approval request in SQLite and register an idle Future waiter."""
        aid = approval_id or f"apr_{int(time.time())}_{uuid.uuid4().hex[:8]}"
        expires_at = (time.time() + float(ttl_seconds)) if ttl_seconds and ttl_seconds > 0 else None
        self.ledger.create_approval(
            approval_id=aid,
            channel=channel,
            thread_ts=thread_ts,
            action_summary=action_summary,
            task_id=task_id,
            principal_id=(principal_id or "default").strip() or "default",
            message_ref=message_ref,
            payload=payload or {},
            expires_at=expires_at,
        )
        self._get_or_create_waiter(aid)
        rec = self.get_approval(aid)
        _notify_webui_approval("approval_requested", rec)
        return aid

    def list_approvals(
        self,
        *,
        status: Optional[str] = "pending",
        principal_id: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """List approvals from SQLite, sweeping any overdue pending items to expired first."""
        now = time.time()
        for pending_row in self.ledger.list_pending_approvals(limit=200):
            exp = pending_row.get("expires_at")
            if exp is not None and float(exp) <= now:
                aid = str(pending_row["approval_id"])
                expired_row = self.ledger.resolve_approval(aid, "expired", resolved_by="system:expiry")
                rec = ApprovalRecord.from_row(expired_row or pending_row)
                self._finish_waiter(
                    aid,
                    ApprovalResult(
                        approval_id=aid,
                        approved=False,
                        status="expired",
                        principal_id=rec.principal_id,
                        resolved_by="system:expiry",
                        reason="expired",
                        record=rec,
                    ),
                )
                _notify_webui_approval("approval_resolved", rec)
        return self.ledger.list_approvals(status=status, principal_id=principal_id, limit=limit)

    def attach_message_ref(self, approval_id: str, message_ref: str) -> bool:
        """Associate an outbound Slack message_ts or BlueBubbles message GUID with an approval."""
        return self.ledger.update_approval_message_ref(approval_id, message_ref)

    def get_approval(self, approval_id: str) -> Optional[ApprovalRecord]:
        row = self.ledger.get_approval(approval_id)
        return ApprovalRecord.from_row(row) if row else None

    def find_by_message_ref(
        self,
        message_ref: str,
        *,
        channel: Optional[str] = None,
        pending_only: bool = True,
    ) -> Optional[ApprovalRecord]:
        row = self.ledger.get_approval_by_message_ref(
            message_ref=message_ref,
            channel=channel,
            pending_only=pending_only,
        )
        return ApprovalRecord.from_row(row) if row else None

    def rehydrate_pending(self) -> List[ApprovalRecord]:
        """
        Rehydrate pending approvals from SQLite after daemon restart.
        Expires stale entries past expires_at and attaches fresh Futures to active rows.
        """
        now = time.time()
        rehydrated: List[ApprovalRecord] = []
        for row in self.ledger.list_pending_approvals(limit=200):
            aid = str(row["approval_id"])
            exp = row.get("expires_at")
            if exp is not None and float(exp) <= now:
                self.ledger.resolve_approval(aid, "expired", resolved_by="system:expiry")
                continue
            self._get_or_create_waiter(aid)
            rehydrated.append(ApprovalRecord.from_row(row))
        return rehydrated

    def resolve(
        self,
        *,
        approval_id: Optional[str] = None,
        message_ref: Optional[str] = None,
        decision: str,
        actor_principal_id: str = "default",
        channel: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Resolve a pending approval request after enforcing principal ownership.
        Returns a structured outcome dictionary; never mutates DB on principal_mismatch.
        """
        norm_decision = (decision or "").strip().lower()
        if norm_decision in ("approve", "approved", "yes"):
            norm_decision = "approved"
        elif norm_decision in ("reject", "rejected", "no", "deny", "denied"):
            norm_decision = "rejected"
        elif norm_decision not in _APPROVAL_DECISIONS:
            return {"ok": False, "reason": "invalid_decision", "decision": decision}

        row: Optional[Dict[str, Any]] = None
        if approval_id:
            row = self.ledger.get_approval(approval_id)
        if row is None and message_ref:
            row = self.ledger.get_approval_by_message_ref(
                message_ref=message_ref,
                channel=channel,
                pending_only=False,
            )
        if row is None:
            return {"ok": False, "reason": "not_found"}

        aid = str(row["approval_id"])
        owner_pid = str(row.get("principal_id") or "default").strip() or "default"
        actor_pid = (actor_principal_id or "default").strip() or "default"

        if owner_pid != "default" and actor_pid != owner_pid:
            logger.warning(
                "ApprovalGate blocked cross-principal resolution of %s: owner=%s actor=%s",
                aid,
                owner_pid,
                actor_pid,
            )
            return {
                "ok": False,
                "reason": "principal_mismatch",
                "approval_id": aid,
                "owner_principal_id": owner_pid,
                "actor_principal_id": actor_pid,
            }

        cur_status = str(row.get("status") or "pending")
        if cur_status != "pending":
            return {
                "ok": False,
                "reason": "already_resolved",
                "approval_id": aid,
                "status": cur_status,
                "record": ApprovalRecord.from_row(row),
            }

        exp = row.get("expires_at")
        if exp is not None and float(exp) <= time.time():
            expired_row = self.ledger.resolve_approval(aid, "expired", resolved_by="system:expiry")
            rec = ApprovalRecord.from_row(expired_row or row)
            self._finish_waiter(
                aid,
                ApprovalResult(
                    approval_id=aid,
                    approved=False,
                    status="expired",
                    principal_id=owner_pid,
                    resolved_by="system:expiry",
                    reason="expired",
                    record=rec,
                ),
            )
            _notify_webui_approval("approval_resolved", rec)
            return {"ok": False, "reason": "expired", "approval_id": aid, "status": "expired", "record": rec}

        updated_row = self.ledger.resolve_approval(aid, norm_decision, resolved_by=actor_pid)
        rec = ApprovalRecord.from_row(updated_row or row)
        result = ApprovalResult(
            approval_id=aid,
            approved=(norm_decision == "approved"),
            status=norm_decision,
            principal_id=owner_pid,
            resolved_by=actor_pid,
            reason=norm_decision,
            record=rec,
        )
        self._finish_waiter(aid, result)
        _notify_webui_approval("approval_resolved", rec)
        return {
            "ok": True,
            "reason": norm_decision,
            "approval_id": aid,
            "status": norm_decision,
            "approved": result.approved,
            "record": rec,
        }

    def _finish_waiter(self, approval_id: str, result: ApprovalResult) -> None:
        fut = self._waiters.get(approval_id)
        if fut is not None and not fut.done():
            loop = fut.get_loop()
            if not loop.is_closed():
                try:
                    running = asyncio.get_running_loop()
                except RuntimeError:
                    running = None
                if running is loop:
                    fut.set_result(result)
                else:
                    loop.call_soon_threadsafe(lambda: fut.done() or fut.set_result(result))

    async def wait_for_approval(
        self,
        approval_id: str,
        timeout: Optional[float] = None,
    ) -> ApprovalResult:
        """Await settlement of an approval request without polling SQLite."""
        row = self.ledger.get_approval(approval_id)
        if row is None:
            return ApprovalResult(
                approval_id=approval_id,
                approved=False,
                status="not_found",
                principal_id="default",
                reason="not_found",
            )

        status = str(row.get("status") or "pending")
        owner_pid = str(row.get("principal_id") or "default")
        if status != "pending":
            return ApprovalResult(
                approval_id=approval_id,
                approved=(status == "approved"),
                status=status,
                principal_id=owner_pid,
                resolved_by=row.get("resolved_by"),
                reason=status,
                record=ApprovalRecord.from_row(row),
            )

        now = time.time()
        exp = row.get("expires_at")
        remaining_exp = (float(exp) - now) if exp is not None else None
        effective_timeout = timeout
        if remaining_exp is not None:
            if remaining_exp <= 0:
                self.ledger.resolve_approval(approval_id, "expired", resolved_by="system:expiry")
                return ApprovalResult(
                    approval_id=approval_id,
                    approved=False,
                    status="expired",
                    principal_id=owner_pid,
                    resolved_by="system:expiry",
                    reason="expired",
                    record=self.get_approval(approval_id),
                )
            effective_timeout = min(remaining_exp, timeout) if timeout is not None else remaining_exp

        fut = self._get_or_create_waiter(approval_id)
        if fut is None:
            raise RuntimeError("wait_for_approval must be awaited inside a running asyncio event loop")

        # Double-check DB in case settlement raced before waiter registration
        latest = self.ledger.get_approval(approval_id)
        if latest and latest.get("status") != "pending":
            l_status = str(latest["status"])
            res = ApprovalResult(
                approval_id=approval_id,
                approved=(l_status == "approved"),
                status=l_status,
                principal_id=str(latest.get("principal_id") or "default"),
                resolved_by=latest.get("resolved_by"),
                reason=l_status,
                record=ApprovalRecord.from_row(latest),
            )
            self._finish_waiter(approval_id, res)
            return res

        try:
            if effective_timeout is not None:
                res = await asyncio.wait_for(asyncio.shield(fut), timeout=max(0.001, effective_timeout))
            else:
                res = await asyncio.shield(fut)
            return res
        except asyncio.TimeoutError:
            self.ledger.resolve_approval(approval_id, "expired", resolved_by="system:timeout")
            expired_rec = self.get_approval(approval_id)
            res = ApprovalResult(
                approval_id=approval_id,
                approved=False,
                status="expired",
                principal_id=owner_pid,
                resolved_by="system:timeout",
                reason="expired",
                record=expired_rec,
            )
            self._finish_waiter(approval_id, res)
            _notify_webui_approval("approval_resolved", expired_rec)
            return res
        finally:
            self._waiters.pop(approval_id, None)


def _notify_webui_approval(event_name: str, record: Optional[ApprovalRecord]) -> None:
    """Non-blocking notification hook broadcasting approval state changes to active WebUI SSE clients."""
    if record is None:
        return
    try:
        from golem.webui.server import get_active_webui_server
        srv = get_active_webui_server()
        if srv is not None:
            payload = record.to_dict()
            srv.broadcast(event_name, payload)
            if event_name == "approval_requested":
                srv.append_organ_log(
                    "eyes",
                    f"[BLOCKER] ApprovalGate requested ({record.approval_id}) for {record.principal_id}: {record.action_summary}",
                )
            elif event_name == "approval_resolved":
                srv.append_organ_log(
                    "mouth",
                    f"[APPROVAL] {record.approval_id} -> {record.status.upper()} (by {record.resolved_by or 'operator'}): {record.action_summary}",
                )
    except Exception as exc:
        logger.debug("WebUI approval broadcast skipped: %s", exc)


_DEFAULT_APPROVAL_GATE: Optional[ApprovalGate] = None


def get_default_approval_gate(ledger: Optional[TaskLedger] = None) -> ApprovalGate:
    """Return process-wide singleton ApprovalGate (or custom instance if ledger overridden)."""
    global _DEFAULT_APPROVAL_GATE
    if ledger is not None:
        return ApprovalGate(ledger=ledger)
    if _DEFAULT_APPROVAL_GATE is None:
        _DEFAULT_APPROVAL_GATE = ApprovalGate(ledger=get_default_task_ledger())
    return _DEFAULT_APPROVAL_GATE


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def execute_gated_mutation(
    *,
    action_summary: str,
    payload: Dict[str, Any],
    mutator_fn: Callable[[Dict[str, Any]], Union[Any, Awaitable[Any]]],
    verifier_fn: Callable[[Any, Dict[str, Any]], Union[Any, Awaitable[Any]]],
    channel: str,
    thread_ts: str,
    principal_id: str = "default",
    task_id: Optional[str] = None,
    session_id: Optional[str] = None,
    message_ref: Optional[str] = None,
    ttl_seconds: float = 3600.0,
    timeout: Optional[float] = None,
    notify_cb: Optional[Callable[[str, str, Dict[str, Any]], Union[Optional[str], Awaitable[Optional[str]]]]] = None,
    gate: Optional[ApprovalGate] = None,
    outbox: Optional[OutboxManager] = None,
) -> Dict[str, Any]:
    """
    Generic opt-in Mutator -> Verifier workflow hook for external side effects:
      1. Stage approval intent in SQLite WAL via ApprovalGate.
      2. Notify operator via notify_cb (optionally returning message_ref to bind).
      3. Park until ApprovalGate settles (zero LLM tokens while parked).
      4. Execute mutator_fn ONLY when explicitly approved.
      5. Execute read-only verifier_fn and stage verification proof into OutboxManager.
    """
    effective_gate = gate or get_default_approval_gate()
    approval_id = effective_gate.request_approval(
        task_id=task_id,
        principal_id=principal_id,
        channel=channel,
        thread_ts=thread_ts,
        action_summary=action_summary,
        payload=payload,
        message_ref=message_ref,
        ttl_seconds=ttl_seconds,
    )

    if notify_cb is not None:
        notified_ref = await _maybe_await(notify_cb(approval_id, action_summary, payload))
        if isinstance(notified_ref, str) and notified_ref.strip():
            effective_gate.attach_message_ref(approval_id, notified_ref.strip())

    approval_res = await effective_gate.wait_for_approval(approval_id, timeout=timeout)
    if not approval_res.approved:
        return {
            "status": approval_res.status,
            "approved": False,
            "approval": approval_res,
            "mutation_result": None,
            "verification_result": None,
            "proof_artifact": None,
        }

    mutation_result = await _maybe_await(mutator_fn(payload))
    verification_result = await _maybe_await(verifier_fn(mutation_result, payload))

    effective_outbox = outbox or get_default_outbox_manager()
    effective_sess = session_id or task_id or f"approval_{approval_id}"

    proof_artifact: Optional[Dict[str, Any]] = None
    content_or_path: Union[bytes, str]
    filename: str
    if isinstance(verification_result, dict) and verification_result.get("screenshot_bytes"):
        content_or_path = verification_result["screenshot_bytes"]
        filename = str(verification_result.get("filename") or f"{approval_id}_proof.png")
    elif isinstance(verification_result, dict) and verification_result.get("artifact_path"):
        content_or_path = str(verification_result["artifact_path"])
        filename = str(verification_result.get("filename") or f"{approval_id}_proof.bin")
    else:
        proof_doc = {
            "approval_id": approval_id,
            "principal_id": principal_id,
            "action_summary": action_summary,
            "mutation_result": mutation_result,
            "verification_result": verification_result,
            "verified_at": time.time(),
        }
        content_or_path = json.dumps(proof_doc, indent=2, default=str).encode("utf-8")
        filename = f"{approval_id}_verification_proof.json"

    try:
        meta = effective_outbox.stage_artifact(
            session_id=effective_sess,
            content_or_path=content_or_path,
            filename=filename,
            origin_host="local",
            channel=channel,
            thread_ts=thread_ts,
            staged_by="approval_verifier",
            tags=["approval_proof", principal_id],
        )
        proof_artifact = meta.to_dict() if hasattr(meta, "to_dict") else {"filename": filename}
    except Exception as exc:
        logger.warning("Failed staging verification proof artifact for %s: %s", approval_id, exc)

    return {
        "status": "verified",
        "approved": True,
        "approval": approval_res,
        "mutation_result": mutation_result,
        "verification_result": verification_result,
        "proof_artifact": proof_artifact,
    }
