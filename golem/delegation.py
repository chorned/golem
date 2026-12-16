#!/usr/bin/env python3
"""
golem/delegation.py — Isolated ACP worker delegation with native git worktrees.

Manages pluggable backstage worker delegation (`agy`, `acp`, `opencode`, `hermes`,
`claude_code`) using native `git worktree` branch isolation and Agent Client Protocol
(`AcpAgentDriver`) execution—with zero external PTY multiplexer dependencies.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import builtins
import inspect
import logging
import os
import re
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

if not hasattr(builtins, "SecurityError"):
    class SecurityError(ValueError):
        pass
    builtins.SecurityError = SecurityError

from golem.config import get_default_hand_worker
from golem.normalizer import (
    strip_ansi,
    strip_box_drawing,
    strip_prompt_echoes,
    strip_terminal_chrome,
    strip_tui_debris,
)

logger = logging.getLogger("Golem.Execution.Delegation")

SCRATCHPAD_BLOCK_PATTERN = re.compile(r"<scratchpad>.*?</scratchpad>", re.DOTALL | re.IGNORECASE)
SCRATCHPAD_LINE_PATTERN = re.compile(r"^\s*\[?(?:scratchpad|internal\s+trace|thought)\]?.*$", re.IGNORECASE)
_SAFE_BRANCH_RE = re.compile(r"^[A-Za-z0-9._/-]+$")


def sanitize_worker_output(raw_text: str) -> str:
    """
    Clean and sanitize worker output before delivery:
    - Strips internal scratchpads (<scratchpad>...</scratchpad>, [scratchpad] ...)
    - Strips ANSI escape sequences, VT100 box-drawing glyphs, spinners, and prompt echoes
    - Consolidates excess whitespace
    """
    if not raw_text:
        return ""

    text = SCRATCHPAD_BLOCK_PATTERN.sub("", raw_text)
    lines = [line for line in text.splitlines() if not SCRATCHPAD_LINE_PATTERN.match(line)]
    text = "\n".join(lines)

    text = strip_terminal_chrome(text)
    text = strip_box_drawing(text)
    text = strip_tui_debris(text)
    text = strip_prompt_echoes(text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text


async def _run_git(args: List[str], cwd: str, timeout: float = 15.0) -> Tuple[int, str, str]:
    """Run a non-interactive git subprocess and return (returncode, stdout, stderr)."""
    proc = await asyncio.create_subprocess_exec(
        "git",
        *args,
        cwd=cwd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        try:
            proc.kill()
            await proc.wait()
        except Exception:
            pass
        return -1, "", f"git {' '.join(args[:2])} timed out after {timeout:.0f}s"
    return (
        int(proc.returncode or 0),
        out_b.decode("utf-8", errors="replace").strip(),
        err_b.decode("utf-8", errors="replace").strip(),
    )


async def create_git_worktree(
    repo_cwd: str,
    branch_name: str,
    worktrees_root: Optional[str] = None,
) -> Tuple[bool, str, str]:
    """
    Provision an isolated git worktree on a new branch `branch_name`.
    Returns `(ok, worktree_path, error_message)`.
    """
    if not branch_name or not _SAFE_BRANCH_RE.match(branch_name) or ".." in branch_name or branch_name.startswith("-"):
        return False, "", f"Unsafe branch name: {branch_name!r}"

    rc_top, top_out, top_err = await _run_git(["rev-parse", "--show-toplevel"], cwd=repo_cwd)
    if rc_top != 0 or not top_out:
        return False, "", top_err or f"Not a git repository: {repo_cwd}"

    repo_root = Path(top_out).resolve()
    base_dir = Path(worktrees_root).expanduser() if worktrees_root else (repo_root / ".golem" / "worktrees")
    base_dir.mkdir(parents=True, exist_ok=True)
    safe_dir_name = branch_name.replace("/", "-")
    wt_path = base_dir / safe_dir_name

    rc, out, err = await _run_git(["worktree", "add", "-b", branch_name, str(wt_path)], cwd=str(repo_root))
    if rc != 0:
        return False, "", err or out or f"git worktree add failed with exit code {rc}"
    return True, str(wt_path), ""


async def remove_git_worktree(repo_cwd: str, worktree_path: str, force: bool = True) -> bool:
    """Remove a provisioned git worktree cleanly."""
    args = ["worktree", "remove"]
    if force:
        args.append("--force")
    args.append(worktree_path)
    rc, _, _ = await _run_git(args, cwd=repo_cwd)
    return rc == 0


class WorkerDelegator:
    """
    Manages pluggable backstage worker delegation over Agent Client Protocol (ACP)
    with native `git worktree` branch isolation.
    Supports: `agy`, `acp`, `opencode`, `opencode-dev`, `hermes`, `hermes-worker`, `claude_code`, `claude`.
    """

    SUPPORTED_WORKERS = [
        "agy",
        "acp",
        "antigravity",
        "opencode",
        "opencode-dev",
        "hermes",
        "hermes-worker",
        "claude_code",
        "claude",
    ]

    def __init__(
        self,
        base_repo: Optional[str] = None,
        driver_factory: Optional[Callable[..., Any]] = None,
        webui_server: Optional[Any] = None,
        worktrees_root: Optional[str] = None,
    ) -> None:
        self.base_repo = base_repo or os.getcwd()
        self.driver_factory = driver_factory
        self.webui_server = webui_server
        self.worktrees_root = worktrees_root

    @classmethod
    def normalize_worker_name(cls, worker: Optional[str]) -> str:
        """Strip whitespace and lowercase worker name; standardizes 'antigravity' to 'agy'."""
        if not worker or not isinstance(worker, str):
            return get_default_hand_worker()
        w = worker.strip().lower()
        if w == "antigravity":
            return "agy"
        return w or get_default_hand_worker()

    @classmethod
    def validate_worker(cls, worker: str) -> str:
        """
        Validate worker name against shell injection / path traversal hazards and
        verify against the supported worker catalog.
        """
        if not worker or not isinstance(worker, str):
            raise ValueError("Worker name must be a non-empty string.")
        if any(c in worker for c in [";", "&", "|", "`", "$", "\n", "\r", "\t"]):
            raise ValueError(f"Dangerous characters detected in worker name: {worker}")
        if ".." in worker or "/" in worker or "\\" in worker:
            raise ValueError(f"Path traversal detected in worker name: {worker}")
        norm = cls.normalize_worker_name(worker)
        if norm not in cls.SUPPORTED_WORKERS:
            raise ValueError(f"Unknown worker '{worker}'. Supported: {cls.SUPPORTED_WORKERS}")
        return norm

    @staticmethod
    def _worker_to_engine(worker: str) -> str:
        mapping = {
            "agy": "acp",
            "acp": "acp",
            "antigravity": "acp",
            "opencode": "opencode",
            "opencode-dev": "opencode",
            "hermes": "hermes",
            "hermes-worker": "hermes",
            "claude_code": "claude_code",
            "claude": "claude_code",
        }
        return mapping.get(worker, "acp")

    def _resolve_webui(self) -> Optional[Any]:
        if self.webui_server is not None:
            return self.webui_server
        try:
            from golem.webui.server import get_active_webui_server
            return get_active_webui_server()
        except Exception:
            return None

    async def handoff(
        self,
        subagent: Optional[str] = None,
        task: str = "",
        cwd: Optional[str] = None,
        node: str = "hermes",
        timeout_ms: int = 120000,
        isolate_branch: bool = True,
        worker: Optional[str] = None,
        channel: str = "",
        thread_ts: str = "",
        principal_id: Optional[str] = None,
        cleanup_worktree: bool = False,
    ) -> Dict[str, Any]:
        """
        Delegate a task to an ACP-backed worker (`agy`, `opencode`, `hermes`, `claude_code`),
        optionally provisioning a native `git worktree` branch for coding isolation.
        """
        effective_worker = worker if worker is not None else (
            subagent if subagent is not None else get_default_hand_worker()
        )
        target_worker = self.validate_worker(effective_worker)
        target_cwd = cwd or self.base_repo
        if target_cwd and ".." in Path(target_cwd).parts:
            raise ValueError(f"Unsafe working directory path traversal rejected: {target_cwd!r}")
        engine = self._worker_to_engine(target_worker)

        ts = int(time.time())
        should_isolate = bool(isolate_branch and target_worker in ("opencode", "opencode-dev", "claude_code", "claude"))
        branch_name = f"task-{ts}-{target_worker}" if should_isolate else "main"
        effective_cwd = target_cwd
        created_worktree: Optional[str] = None

        if should_isolate:
            ok, wt_path, err_msg = await create_git_worktree(
                repo_cwd=target_cwd,
                branch_name=branch_name,
                worktrees_root=self.worktrees_root,
            )
            if not ok:
                logger.error("Git worktree isolation failed for %s: %s", target_worker, err_msg)
                return {
                    "status": "error",
                    "error": f"Worktree isolation failed: {err_msg}",
                    "worker": target_worker,
                    "subagent": target_worker,
                    "branch": branch_name,
                    "node": node,
                    "cwd": target_cwd,
                    "worktree_path": None,
                    "output": "",
                    "raw_output": err_msg,
                }
            effective_cwd = wt_path
            created_worktree = wt_path

        hand_id = f"{target_worker}-{ts % 1000000:06d}"
        webui = self._resolve_webui()
        if webui is not None and hasattr(webui, "register_active_hand"):
            try:
                res = webui.register_active_hand(
                    pane_id=hand_id,
                    node=node,
                    command=task,
                    pid=os.getpid(),
                    worker=target_worker,
                    channel=channel or None,
                    thread_ts=thread_ts or None,
                )
                if inspect.isawaitable(res):
                    await res
            except Exception as exc:
                logger.debug("WebUI register_active_hand skipped for %s: %s", hand_id, exc)

        if self.driver_factory is not None:
            driver = self.driver_factory(engine=engine, cwd=effective_cwd, worker=target_worker)
        else:
            from golem.drivers import create_driver
            driver = create_driver(
                engine=engine,
                cwd=effective_cwd,
                channel=channel,
                thread_ts=thread_ts,
                principal_id=principal_id,
            )

        timeout_sec = max(5.0, float(timeout_ms) / 1000.0)
        chunks: List[str] = []
        final_text = ""
        turn_status = "SUCCESS"
        error_text = ""

        async def _consume() -> None:
            nonlocal final_text, turn_status, error_text
            if hasattr(driver, "start"):
                st_res = driver.start()
                if inspect.isawaitable(st_res):
                    await st_res
            send_fn = (
                getattr(driver, "send_turn", None)
                or getattr(driver, "stream_turn", None)
                or getattr(driver, "send_prompt", None)
            )
            if send_fn is None:
                raise AttributeError(f"Driver {driver} does not provide send_turn/send_prompt")
            async for ev in send_fn(task):
                ev_type = getattr(ev, "event_type", None) or (ev.get("event_type") if isinstance(ev, dict) else None)
                delta = ""
                if ev_type == "text_delta":
                    delta = getattr(ev, "text_delta", "") or (ev.get("text_delta", "") if isinstance(ev, dict) else "")
                    if delta:
                        chunks.append(delta)
                elif ev_type in ("thought_delta", "thought"):
                    th = getattr(ev, "thought", "") or getattr(ev, "text", "")
                    if th:
                        delta = f"▸ [THOUGHT] {th}\n"
                elif ev_type == "tool_start":
                    tname = getattr(ev, "tool_name", "tool")
                    delta = f"● [TOOL START] {tname}\n"
                elif ev_type == "tool_end":
                    tname = getattr(ev, "tool_name", "tool")
                    delta = f"✔ [TOOL END] {tname}\n"
                elif ev_type == "finish":
                    turn_status = str(getattr(ev, "status", "SUCCESS") or "SUCCESS")
                    final_text = str(getattr(ev, "response", "") or "")
                    error_text = str(getattr(ev, "error", "") or "")
                    break

                if delta and webui is not None:
                    try:
                        if hasattr(webui, "update_hand_buffer"):
                            u_res = webui.update_hand_buffer(pane_id=hand_id, delta=delta, node=node)
                            if inspect.isawaitable(u_res):
                                await u_res
                        if hasattr(webui, "broadcast"):
                            b_res = webui.broadcast("hand_buffer", {"pane_id": hand_id, "delta": delta})
                            if inspect.isawaitable(b_res):
                                await b_res
                    except Exception:
                        pass

        try:
            await asyncio.wait_for(_consume(), timeout=timeout_sec)
        except asyncio.TimeoutError:
            turn_status = "ERROR"
            error_text = f"ACP worker '{target_worker}' timed out after {timeout_sec:.1f}s"
            if hasattr(driver, "cancel_turn"):
                try:
                    c_res = driver.cancel_turn()
                    if inspect.isawaitable(c_res):
                        await asyncio.wait_for(c_res, timeout=3.0)
                except Exception:
                    pass
        except Exception as exc:
            turn_status = "ERROR"
            error_text = str(exc)
        finally:
            if hasattr(driver, "stop"):
                try:
                    sp = driver.stop()
                    if inspect.isawaitable(sp):
                        await asyncio.wait_for(sp, timeout=5.0)
                except Exception:
                    pass
            elif hasattr(driver, "terminate_session"):
                try:
                    tm = driver.terminate_session()
                    if inspect.isawaitable(tm):
                        await asyncio.wait_for(tm, timeout=5.0)
                except Exception:
                    pass

            if webui is not None and hasattr(webui, "settle_active_hand"):
                try:
                    ok_exit = turn_status.upper() == "SUCCESS"
                    s_res = webui.settle_active_hand(
                        pane_id=hand_id,
                        exit_code=0 if ok_exit else 1,
                        status="EXIT_0" if ok_exit else "FAILED",
                        node=node,
                    )
                    if inspect.isawaitable(s_res):
                        await s_res
                except Exception:
                    pass

            if cleanup_worktree and created_worktree:
                await remove_git_worktree(target_cwd, created_worktree)

        raw_output = final_text or "".join(chunks) or error_text
        clean_output = sanitize_worker_output(raw_output)
        status = "completed" if turn_status.upper() == "SUCCESS" else "error"
        if not clean_output and status == "completed":
            clean_output = f"Worker `{target_worker}` finished task successfully on branch `{branch_name}`."

        result: Dict[str, Any] = {
            "status": status,
            "worker": target_worker,
            "subagent": target_worker,
            "engine": engine,
            "branch": branch_name,
            "node": node,
            "cwd": effective_cwd,
            "worktree_path": created_worktree,
            "hand_id": hand_id,
            "output": clean_output,
            "summary": clean_output,
            "raw_output": raw_output,
        }
        if error_text:
            result["error"] = error_text
        return result


__all__ = [
    "WorkerDelegator",
    "create_git_worktree",
    "remove_git_worktree",
    "sanitize_worker_output",
    "get_default_hand_worker",
]
