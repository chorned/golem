#!/usr/bin/env python3
"""
Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.

golem/state.py
SQLite WAL Task Ledger & Startup Reconciliation:
  - Database at ~/.golem/state/tasks.db (configurable via GOLEM_STATE_DB).
  - WAL mode (PRAGMA journal_mode=WAL) with 0600 file permissions.
  - Tables: tasks, artifacts, thread_pointers.
  - Two-way reconciliation against Herdr pane state.
  - 15-minute TTL sweep for stale or orphaned execution handles.
  - Executive startup handoff briefing.
"""

from __future__ import annotations

import os
import sys
import time
import json
import sqlite3
import logging
from typing import Dict, Any, Optional, List

logger = logging.getLogger("Golem.State")

DEFAULT_STATE_DIR = os.path.expanduser("~/.golem/state")
DEFAULT_DB_PATH = os.path.join(DEFAULT_STATE_DIR, "tasks.db")
_TEST_FALLBACK_DB_PATH: Optional[str] = None


def _resolve_default_db_path() -> str:
    """Resolve TaskLedger DB path, diverting to a temp directory during tests if GOLEM_STATE_DB is unset."""
    global _TEST_FALLBACK_DB_PATH
    env_db = os.environ.get("GOLEM_STATE_DB") or os.environ.get("TASKS_DB_PATH")
    if env_db:
        return env_db
    in_test = (
        os.environ.get("GOLEM_TEST_MODE") == "1"
        or os.environ.get("FIRSTMATE_TEST_MODE") == "1"
        or "pytest" in sys.modules
        or "unittest" in sys.modules
    )
    if in_test:
        if _TEST_FALLBACK_DB_PATH is None:
            import atexit
            import shutil
            import tempfile
            tmp_dir = tempfile.mkdtemp(prefix="golem_test_state_")
            atexit.register(shutil.rmtree, tmp_dir, True)
            _TEST_FALLBACK_DB_PATH = os.path.join(tmp_dir, "tasks.db")
        return _TEST_FALLBACK_DB_PATH
    return DEFAULT_DB_PATH


class TaskLedger:
    """
    Persistent SQLite Task Ledger managing tasks, artifacts, and thread state
    under WAL mode with secure 0600 permissions.
    """

    def __init__(self, db_path: Optional[str] = None):
        self.db_path = os.path.abspath(db_path or _resolve_default_db_path())
        self._init_db()

    def _ensure_permissions(self) -> None:
        """Enforce 0700 on state directory and 0600 on sqlite files."""
        parent = os.path.dirname(self.db_path)
        try:
            if os.path.exists(parent):
                os.chmod(parent, 0o700)
            if os.path.exists(self.db_path):
                os.chmod(self.db_path, 0o600)
            for ext in ("-wal", "-shm"):
                aux = self.db_path + ext
                if os.path.exists(aux):
                    os.chmod(aux, 0o600)
        except OSError as e:
            logger.debug(f"TaskLedger: error enforcing file permissions: {e}")

    def _get_connection(self) -> sqlite3.Connection:
        """Open a SQLite connection with WAL journal mode and foreign keys enabled."""
        os.makedirs(os.path.dirname(self.db_path), mode=0o700, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        self._ensure_permissions()
        return conn

    def _init_db(self) -> None:
        """Create tables and indexes if they do not exist."""
        with self._get_connection() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    thread_ts TEXT NOT NULL,
                    command TEXT NOT NULL,
                    terminal_id TEXT,
                    node TEXT NOT NULL DEFAULT 'localhost',
                    worker TEXT NOT NULL DEFAULT 'agy',
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    exit_code INTEGER,
                    error TEXT,
                    metadata TEXT,
                    principal_id TEXT NOT NULL DEFAULT 'default'
                );
                CREATE INDEX IF NOT EXISTS idx_tasks_session ON tasks(session_id);
                CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
                CREATE INDEX IF NOT EXISTS idx_tasks_terminal ON tasks(terminal_id);

                CREATE TABLE IF NOT EXISTS artifacts (
                    artifact_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    thread_ts TEXT NOT NULL,
                    rel_path TEXT NOT NULL,
                    abs_path TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    FOREIGN KEY (task_id) REFERENCES tasks(task_id) ON DELETE CASCADE
                );
                CREATE INDEX IF NOT EXISTS idx_artifacts_task ON artifacts(task_id);
                CREATE INDEX IF NOT EXISTS idx_artifacts_channel_thread ON artifacts(channel, thread_ts);

                CREATE TABLE IF NOT EXISTS thread_pointers (
                    channel TEXT NOT NULL,
                    thread_ts TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    active_task_id TEXT,
                    updated_at REAL NOT NULL,
                    principal_id TEXT NOT NULL DEFAULT 'default',
                    PRIMARY KEY (channel, thread_ts)
                );

                CREATE TABLE IF NOT EXISTS approvals (
                    approval_id TEXT PRIMARY KEY,
                    task_id TEXT,
                    principal_id TEXT NOT NULL DEFAULT 'default',
                    channel TEXT NOT NULL,
                    thread_ts TEXT NOT NULL,
                    message_ref TEXT,
                    action_summary TEXT NOT NULL,
                    payload_json TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    resolved_at REAL,
                    resolved_by TEXT
                );
            """)
            # Idempotent schema migrations for pre-existing databases
            task_cols = {row[1] for row in conn.execute("PRAGMA table_info(tasks);").fetchall()}
            if "principal_id" not in task_cols:
                conn.execute("ALTER TABLE tasks ADD COLUMN principal_id TEXT NOT NULL DEFAULT 'default';")
            tp_cols = {row[1] for row in conn.execute("PRAGMA table_info(thread_pointers);").fetchall()}
            if "principal_id" not in tp_cols:
                conn.execute("ALTER TABLE thread_pointers ADD COLUMN principal_id TEXT NOT NULL DEFAULT 'default';")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_principal ON tasks(principal_id);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_approvals_status ON approvals(status);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_approvals_message_ref ON approvals(message_ref);")
        self._ensure_permissions()

    def record_task(
        self,
        task_id: str,
        session_id: str,
        channel: str,
        thread_ts: str,
        command: str,
        terminal_id: Optional[str] = None,
        node: str = "localhost",
        worker: str = "agy",
        status: str = "queued",
        metadata: Optional[Dict[str, Any]] = None,
        principal_id: str = "default",
    ) -> Dict[str, Any]:
        """Insert or replace a task record in the ledger."""
        now = time.time()
        norm_principal = (principal_id or "default").strip() or "default"
        meta_json = json.dumps(metadata or {})
        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO tasks (
                    task_id, session_id, channel, thread_ts, command,
                    terminal_id, node, worker, status, created_at, updated_at, metadata, principal_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    status=excluded.status,
                    terminal_id=coalesce(excluded.terminal_id, tasks.terminal_id),
                    updated_at=excluded.updated_at,
                    metadata=excluded.metadata,
                    principal_id=excluded.principal_id;
                """,
                (
                    task_id, session_id, channel, thread_ts, command,
                    terminal_id, node, worker, status, now, now, meta_json, norm_principal
                ),
            )
            # Also update thread pointer
            conn.execute(
                """
                INSERT INTO thread_pointers (channel, thread_ts, session_id, active_task_id, updated_at, principal_id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel, thread_ts) DO UPDATE SET
                    session_id=excluded.session_id,
                    active_task_id=excluded.active_task_id,
                    updated_at=excluded.updated_at,
                    principal_id=excluded.principal_id;
                """,
                (
                    channel,
                    thread_ts,
                    session_id,
                    task_id if status in ("queued", "running") else None,
                    now,
                    norm_principal,
                ),
            )
        return self.get_task(task_id) or {}

    def update_task_status(
        self,
        task_id: str,
        status: str,
        exit_code: Optional[int] = None,
        error: Optional[str] = None,
        terminal_id: Optional[str] = None,
    ) -> bool:
        """Update status, exit_code, error, and terminal coordinate for a task."""
        now = time.time()
        with self._get_connection() as conn:
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?,
                    exit_code = coalesce(?, exit_code),
                    error = coalesce(?, error),
                    terminal_id = coalesce(?, terminal_id),
                    updated_at = ?
                WHERE task_id = ?;
                """,
                (status, exit_code, error, terminal_id, now, task_id),
            )
            updated = cur.rowcount > 0
            if updated and status in ("completed", "failed", "abandoned"):
                # Clear active_task_id on thread pointer if this was active
                conn.execute(
                    """
                    UPDATE thread_pointers
                    SET active_task_id = NULL, updated_at = ?
                    WHERE active_task_id = ?;
                    """,
                    (now, task_id),
                )
            return updated

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve a task record by task_id."""
        with self._get_connection() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?;", (task_id,)).fetchone()
            if row is None:
                return None
            d = dict(row)
            if d.get("metadata"):
                try:
                    d["metadata"] = json.loads(d["metadata"])
                except Exception:
                    pass
            return d

    def list_tasks(
        self,
        status: Optional[str] = None,
        session_id: Optional[str] = None,
        channel: Optional[str] = None,
        principal_id: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """Query tasks with optional status, session, channel, and principal filtering."""
        query = "SELECT * FROM tasks WHERE 1=1"
        params: List[Any] = []
        if status:
            query += " AND status = ?"
            params.append(status)
        if session_id:
            query += " AND session_id = ?"
            params.append(session_id)
        if channel:
            query += " AND channel = ?"
            params.append(channel)
        if principal_id:
            query += " AND principal_id = ?"
            params.append(principal_id)
        query += " ORDER BY updated_at DESC LIMIT ?"
        params.append(limit)

        with self._get_connection() as conn:
            rows = conn.execute(query, params).fetchall()
            results = []
            for r in rows:
                d = dict(r)
                if d.get("metadata"):
                    try:
                        d["metadata"] = json.loads(d["metadata"])
                    except Exception:
                        pass
                results.append(d)
            return results

    def record_artifact(
        self,
        artifact_id: str,
        task_id: str,
        channel: str,
        thread_ts: str,
        rel_path: str,
        abs_path: str,
        sha256: str,
        size_bytes: int,
    ) -> Dict[str, Any]:
        """Record a sandboxed artifact generated by a task."""
        now = time.time()
        with self._get_connection() as conn:
            # Ensure foreign key requirement is satisfied by stubbing task if needed
            conn.execute(
                """
                INSERT OR IGNORE INTO tasks (
                    task_id, session_id, channel, thread_ts, command, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'artifact_staging', 'completed', ?, ?);
                """,
                (task_id, channel or "default", channel or "default", thread_ts or "default", now, now),
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO artifacts (
                    artifact_id, task_id, channel, thread_ts, rel_path, abs_path, sha256, size_bytes, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (artifact_id, task_id, channel, thread_ts, rel_path, abs_path, sha256, size_bytes, now),
            )
        return {
            "artifact_id": artifact_id,
            "task_id": task_id,
            "channel": channel,
            "thread_ts": thread_ts,
            "rel_path": rel_path,
            "abs_path": abs_path,
            "sha256": sha256,
            "size_bytes": size_bytes,
            "created_at": now,
        }

    def get_artifact(self, artifact_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve a specific artifact record by artifact_id."""
        with self._get_connection() as conn:
            row = conn.execute("SELECT * FROM artifacts WHERE artifact_id = ?;", (artifact_id,)).fetchone()
            return dict(row) if row else None

    def get_artifacts_for_thread(self, channel: str, thread_ts: str) -> List[Dict[str, Any]]:
        """Retrieve all artifacts linked to a specific channel thread."""
        with self._get_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM artifacts WHERE channel = ? AND thread_ts = ? ORDER BY created_at ASC;",
                (channel, thread_ts),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_last_artifact_for_thread(self, channel: str, thread_ts: str) -> Optional[Dict[str, Any]]:
        """Retrieve the most recent artifact linked to a specific channel thread."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM artifacts WHERE channel = ? AND thread_ts = ? ORDER BY created_at DESC LIMIT 1;",
                (channel, thread_ts),
            ).fetchone()
            return dict(row) if row else None

    def list_recent_artifacts(
        self,
        task_id: Optional[str] = None,
        limit: int = 30,
    ) -> List[Dict[str, Any]]:
        """List recent recorded artifacts across threads, optionally filtered by task_id."""
        query = "SELECT * FROM artifacts WHERE 1=1"
        params: List[Any] = []
        if task_id:
            query += " AND task_id = ?"
            params.append(task_id)
        query += " ORDER BY created_at DESC LIMIT ?;"
        params.append(max(1, int(limit)))
        with self._get_connection() as conn:
            rows = conn.execute(query, params).fetchall()
            return [dict(r) for r in rows]

    def set_thread_pointer(
        self,
        channel: str,
        thread_ts: str,
        session_id: str,
        active_task_id: Optional[str] = None,
        principal_id: str = "default",
    ) -> None:
        """Register or update active session and task pointer for a Slack/iMessage thread."""
        now = time.time()
        norm_principal = (principal_id or "default").strip() or "default"
        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO thread_pointers (channel, thread_ts, session_id, active_task_id, updated_at, principal_id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel, thread_ts) DO UPDATE SET
                    session_id=excluded.session_id,
                    active_task_id=excluded.active_task_id,
                    updated_at=excluded.updated_at,
                    principal_id=excluded.principal_id;
                """,
                (channel, thread_ts, session_id, active_task_id, now, norm_principal),
            )

    def get_thread_pointer(self, channel: str, thread_ts: str) -> Optional[Dict[str, Any]]:
        """Retrieve thread pointer metadata by channel and thread_ts."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM thread_pointers WHERE channel = ? AND thread_ts = ?;",
                (channel, thread_ts),
            ).fetchone()
            return dict(row) if row else None

    def sweep_stale_tasks(self, ttl_seconds: float = 900.0) -> int:
        """
        15-minute TTL sweep: marks un-updated queued or running tasks older than ttl_seconds as abandoned.
        Returns count of swept tasks.
        """
        cutoff = time.time() - ttl_seconds
        now = time.time()
        with self._get_connection() as conn:
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'abandoned',
                    error = 'Task execution timed out (15m TTL exceeded)',
                    updated_at = ?
                WHERE status IN ('queued', 'running') AND updated_at < ?;
                """,
                (now, cutoff),
            )
            swept_count = cur.rowcount
            if swept_count > 0:
                conn.execute(
                    """
                    UPDATE thread_pointers
                    SET active_task_id = NULL, updated_at = ?
                    WHERE active_task_id IN (
                        SELECT task_id FROM tasks WHERE status = 'abandoned'
                    );
                    """,
                    (now,),
                )
            return swept_count

    def reconcile_with_herdr(
        self,
        herdr_panes: List[Dict[str, Any]],
        grace_period_seconds: float = 30.0,
    ) -> Dict[str, Any]:
        """
        Reconcile running tasks against live Herdr panes.
        If a running task's terminal_id is not in active Herdr panes, marks it as abandoned/failed.
        """
        active_terminal_ids = set()
        for p in herdr_panes:
            pid = p.get("id") or p.get("pane_id") or p.get("terminal_id") or p.get("name")
            if pid:
                active_terminal_ids.add(str(pid))

        running_tasks = self.list_tasks(status="running", limit=200)
        reconciled = 0
        abandoned = 0
        now = time.time()

        for t in running_tasks:
            tid = t.get("terminal_id")
            updated = t.get("updated_at", 0)
            # If task has a terminal_id and it's missing from Herdr
            if tid and tid not in active_terminal_ids:
                if (now - updated) > grace_period_seconds:
                    self.update_task_status(
                        task_id=t["task_id"],
                        status="abandoned",
                        error=f"Herdr pane '{tid}' terminated unexpectedly across restart",
                    )
                    abandoned += 1
                    reconciled += 1
            elif tid and tid in active_terminal_ids:
                # Live pane confirmed
                reconciled += 1

        active_count = len(self.list_tasks(status="running", limit=200))
        return {
            "checked": len(running_tasks),
            "reconciled": reconciled,
            "abandoned": abandoned,
            "active": active_count,
        }

    def generate_startup_briefing(self, reconciliation_summary: Dict[str, Any]) -> str:
        """Generate an executive startup handoff briefing in Slack mrkdwn format."""
        active = reconciliation_summary.get("active", 0)
        abandoned = reconciliation_summary.get("abandoned", 0)
        checked = reconciliation_summary.get("checked", 0)

        lines = ["*Executive Startup Handoff Briefing*"]
        if active == 0 and abandoned == 0:
            lines.append("• *Status:* Clean reboot. 0 stale tasks; fleet ready on standby.")
        else:
            lines.append(f"• *Status:* Reconciled {checked} task(s) across Herdr mesh.")
            if active > 0:
                lines.append(f"• *Active Hands:* `{active}` background task(s) actively running.")
            if abandoned > 0:
                lines.append(f"• *Recovered / Abandoned:* `{abandoned}` stale task(s) cleaned up.")

        return "\n".join(lines)


    @staticmethod
    def normalize_message_ref(message_ref: Optional[str]) -> str:
        """Canonicalize Slack ts or BlueBubbles associatedMessageGuid (strip p:0/ or bp: prefix)."""
        raw = (message_ref or "").strip()
        if not raw:
            return ""
        import re as _re
        raw = _re.sub(r"^(?:p:\d+/|bp:)", "", raw, flags=_re.IGNORECASE)
        return raw.strip()

    @staticmethod
    def _decode_approval_row(row: Any) -> Optional[Dict[str, Any]]:
        if row is None:
            return None
        d = dict(row)
        raw_payload = d.get("payload_json")
        if raw_payload:
            try:
                d["payload"] = json.loads(raw_payload)
            except Exception:
                d["payload"] = {}
        else:
            d["payload"] = {}
        return d

    def create_approval(
        self,
        approval_id: str,
        channel: str,
        thread_ts: str,
        action_summary: str,
        *,
        task_id: Optional[str] = None,
        principal_id: str = "default",
        message_ref: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
        expires_at: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Persist a new pending approval request in SQLite WAL."""
        now = time.time()
        norm_principal = (principal_id or "default").strip() or "default"
        payload_str = json.dumps(payload or {})
        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO approvals (
                    approval_id, task_id, principal_id, channel, thread_ts,
                    message_ref, action_summary, payload_json, status,
                    created_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                ON CONFLICT(approval_id) DO UPDATE SET
                    message_ref=coalesce(excluded.message_ref, approvals.message_ref),
                    action_summary=excluded.action_summary,
                    payload_json=excluded.payload_json,
                    expires_at=coalesce(excluded.expires_at, approvals.expires_at);
                """,
                (
                    approval_id,
                    task_id,
                    norm_principal,
                    channel,
                    thread_ts,
                    message_ref,
                    action_summary,
                    payload_str,
                    now,
                    expires_at,
                ),
            )
        return self.get_approval(approval_id) or {}

    def get_approval(self, approval_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve an approval record by approval_id."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM approvals WHERE approval_id = ?;",
                (approval_id,),
            ).fetchone()
            return self._decode_approval_row(row)

    def get_approval_by_message_ref(
        self,
        message_ref: str,
        channel: Optional[str] = None,
        pending_only: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Look up an approval by Slack ts or BlueBubbles message GUID (handles p:0/ & bp: prefixes)."""
        raw_ref = (message_ref or "").strip()
        if not raw_ref:
            return None
        canon_ref = self.normalize_message_ref(raw_ref)
        with self._get_connection() as conn:
            query = "SELECT * FROM approvals WHERE 1=1"
            params: List[Any] = []
            if pending_only:
                query += " AND status = 'pending'"
            if channel:
                query += " AND channel = ?"
                params.append(channel)
            query += " ORDER BY created_at DESC;"
            rows = conn.execute(query, params).fetchall()
            for r in rows:
                stored_ref = (r["message_ref"] or "").strip()
                if not stored_ref:
                    continue
                if stored_ref == raw_ref or self.normalize_message_ref(stored_ref) == canon_ref:
                    return self._decode_approval_row(r)
        return None

    def list_pending_approvals(
        self,
        principal_id: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """List all pending approval records."""
        return self.list_approvals(status="pending", principal_id=principal_id, limit=limit)

    def list_approvals(
        self,
        status: Optional[str] = None,
        principal_id: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """
        List approval records with optional status ('pending', 'approved', 'rejected', 'expired', or 'all'/None)
        and principal_id filtering. Pending items include computed `remaining_seconds`.
        """
        norm_status = (status or "").strip().lower()
        query = "SELECT * FROM approvals WHERE 1=1"
        params: List[Any] = []
        if norm_status and norm_status != "all":
            query += " AND status = ?"
            params.append(norm_status)
        if principal_id:
            query += " AND principal_id = ?"
            params.append(principal_id)
        if norm_status == "pending":
            query += " ORDER BY created_at ASC LIMIT ?;"
        else:
            query += " ORDER BY CASE WHEN status = 'pending' THEN 0 ELSE 1 END, created_at DESC LIMIT ?;"
        params.append(max(1, int(limit)))
        now = time.time()
        with self._get_connection() as conn:
            rows = conn.execute(query, params).fetchall()
            out: List[Dict[str, Any]] = []
            for r in rows:
                d = self._decode_approval_row(r)
                if d is None:
                    continue
                exp = d.get("expires_at")
                if d.get("status") == "pending" and exp is not None:
                    d["remaining_seconds"] = max(0.0, round(float(exp) - now, 1))
                else:
                    d["remaining_seconds"] = None
                out.append(d)
            return out

    def update_approval_message_ref(self, approval_id: str, message_ref: str) -> bool:
        """Bind a Slack message_ts or BlueBubbles message GUID to an existing approval row."""
        with self._get_connection() as conn:
            cur = conn.execute(
                "UPDATE approvals SET message_ref = ? WHERE approval_id = ?;",
                (message_ref, approval_id),
            )
            return cur.rowcount > 0

    def resolve_approval(
        self,
        approval_id: str,
        status: str,
        resolved_by: str,
    ) -> Optional[Dict[str, Any]]:
        """Atomically transition a pending approval to 'approved', 'rejected', or 'expired'."""
        now = time.time()
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE approvals
                SET status = ?,
                    resolved_at = ?,
                    resolved_by = ?
                WHERE approval_id = ? AND status = 'pending';
                """,
                (status, now, resolved_by, approval_id),
            )
        return self.get_approval(approval_id)


_DEFAULT_TASK_LEDGER: Optional[TaskLedger] = None


def get_default_task_ledger() -> TaskLedger:
    """Return or initialize global default TaskLedger instance."""
    global _DEFAULT_TASK_LEDGER
    if _DEFAULT_TASK_LEDGER is None:
        _DEFAULT_TASK_LEDGER = TaskLedger()
    return _DEFAULT_TASK_LEDGER
