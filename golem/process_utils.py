#!/usr/bin/env python3
"""
golem/process_utils.py — Process-group reaping and pipe-deadlock-safe stream teardown.

Ensures child/grandchild subprocess trees are cleanly terminated (SIGTERM -> SIGKILL
on process group) and pipe transports are closed so backgrounded processes cannot
deadlock asyncio stdout/stderr readers.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import signal
import subprocess
import time
from dataclasses import dataclass
from typing import Any, Optional, Tuple

DEFAULT_STREAM_IDLE_TIMEOUT = float(os.environ.get("GOLEM_STREAM_IDLE_TIMEOUT", "300.0"))


@dataclass
class ExecutionHandle:
    """Lightweight handle tracking an active or settled backstage execution."""

    status: str = "completed"  # "running" | "completed" | "error"
    pane: str = "runner"
    command: str = ""
    pid: Optional[int] = None
    returncode: Optional[int] = None
    stdout: str = ""
    stderr: str = ""
    message: str = ""
    task_id: str = ""
    opaque_coordinate: str = ""
    output_tail: str = ""
    linear_issue_id: Optional[str] = None


TaskHandle = ExecutionHandle


def _force_close_proc_pipes(proc: Any) -> None:
    """Close standard streams and underlying asyncio pipe transports on a process."""
    if proc is None:
        return
    for stream_name in ("stdin", "stdout", "stderr"):
        stream = getattr(proc, stream_name, None)
        if stream is not None:
            if hasattr(stream, "close") and callable(stream.close):
                try:
                    stream.close()
                except Exception:
                    pass
            transport = getattr(stream, "_transport", None)
            if transport is not None and hasattr(transport, "close"):
                try:
                    transport.close()
                except Exception:
                    pass
    proc_transport = getattr(proc, "_transport", None)
    if proc_transport is not None:
        pipes = getattr(proc_transport, "_pipes", None)
        if isinstance(pipes, dict):
            for pipe_proto in list(pipes.values()):
                pipe_tr = getattr(pipe_proto, "pipe", None)
                if pipe_tr is not None and hasattr(pipe_tr, "close"):
                    try:
                        pipe_tr.close()
                    except Exception:
                        pass
        if hasattr(proc_transport, "close"):
            try:
                proc_transport.close()
            except Exception:
                pass


def reap_process_tree(proc: Any, timeout: float = 3.0) -> None:
    """
    Reap a spawned subprocess and its entire process group (pgid) so lingering
    child/grandchild processes cannot hold stdout/stderr pipes open indefinitely.
    """
    if proc is None:
        return

    pid = getattr(proc, "pid", None)
    has_poll = hasattr(proc, "poll") and callable(proc.poll)
    is_running = (proc.poll() is None) if has_poll else (getattr(proc, "returncode", None) is None)

    pgid: Optional[int] = None
    if isinstance(pid, int) and pid > 0:
        try:
            pgid = os.getpgid(pid)
        except (ProcessLookupError, PermissionError, OSError):
            pgid = pid

    own_pgid = os.getpgrp() if hasattr(os, "getpgrp") else None

    if is_running:
        try:
            if pgid is not None and pgid > 0 and pgid != own_pgid:
                os.killpg(pgid, signal.SIGTERM)
            elif hasattr(proc, "terminate"):
                proc.terminate()
            if has_poll and hasattr(proc, "wait") and not inspect.iscoroutinefunction(proc.wait):
                proc.wait(timeout=timeout)
        except (ProcessLookupError, subprocess.TimeoutExpired, TimeoutError, PermissionError, OSError):
            try:
                if pgid is not None and pgid > 0 and pgid != own_pgid:
                    os.killpg(pgid, signal.SIGKILL)
                elif hasattr(proc, "kill"):
                    proc.kill()
            except (ProcessLookupError, PermissionError, OSError):
                pass
            if has_poll and hasattr(proc, "wait") and not inspect.iscoroutinefunction(proc.wait):
                try:
                    proc.wait(timeout=max(0.1, min(1.0, timeout)))
                except Exception:
                    pass

    if pgid is not None and pgid > 0 and pgid != own_pgid:
        try:
            os.killpg(pgid, 0)
            try:
                os.killpg(pgid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError, OSError):
                pass
            try:
                os.killpg(pgid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                pass
        except (ProcessLookupError, PermissionError, OSError):
            pass

    _force_close_proc_pipes(proc)


async def async_reap_process_tree(proc: Any, timeout: float = 3.0) -> None:
    """
    Async version of reap_process_tree for asyncio.subprocess.Process instances.
    """
    if proc is None:
        return

    pid = getattr(proc, "pid", None)
    has_poll = hasattr(proc, "poll") and callable(proc.poll)
    is_running = (proc.poll() is None) if has_poll else (getattr(proc, "returncode", None) is None)

    pgid: Optional[int] = None
    if isinstance(pid, int) and pid > 0:
        try:
            pgid = os.getpgid(pid)
        except (ProcessLookupError, PermissionError, OSError):
            pgid = pid

    own_pgid = os.getpgrp() if hasattr(os, "getpgrp") else None

    if is_running:
        try:
            if pgid is not None and pgid > 0 and pgid != own_pgid:
                os.killpg(pgid, signal.SIGTERM)
            elif hasattr(proc, "terminate"):
                proc.terminate()
            if hasattr(proc, "wait") and inspect.iscoroutinefunction(proc.wait):
                await asyncio.wait_for(proc.wait(), timeout=timeout)
            elif has_poll and hasattr(proc, "wait"):
                proc.wait(timeout=timeout)
        except (ProcessLookupError, asyncio.TimeoutError, subprocess.TimeoutExpired, TimeoutError, PermissionError, OSError):
            try:
                if pgid is not None and pgid > 0 and pgid != own_pgid:
                    os.killpg(pgid, signal.SIGKILL)
                elif hasattr(proc, "kill"):
                    proc.kill()
            except (ProcessLookupError, PermissionError, OSError):
                pass
            _force_close_proc_pipes(proc)
            if hasattr(proc, "wait") and inspect.iscoroutinefunction(proc.wait):
                try:
                    await asyncio.wait_for(proc.wait(), timeout=max(0.1, min(1.0, timeout)))
                except Exception:
                    pass

    if pgid is not None and pgid > 0 and pgid != own_pgid:
        try:
            os.killpg(pgid, 0)
            try:
                os.killpg(pgid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError, OSError):
                pass
            try:
                os.killpg(pgid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                pass
        except (ProcessLookupError, PermissionError, OSError):
            pass

    _force_close_proc_pipes(proc)


async def _wait_for_leader_exit(proc: Any, poll_interval: float = 0.02) -> Optional[int]:
    """Wait for leader process exit without blocking on child-inherited pipe EOF."""
    while True:
        rc = getattr(proc, "returncode", None)
        if rc is not None:
            return rc
        transport = getattr(proc, "_transport", None)
        if transport is not None:
            t_rc = getattr(transport, "_returncode", None)
            if t_rc is not None:
                return t_rc
        pid = getattr(proc, "pid", None)
        if isinstance(pid, int) and pid > 0:
            stat_path = f"/proc/{pid}/stat"
            if os.path.exists(stat_path):
                try:
                    with open(stat_path, "r", encoding="utf-8") as fh:
                        stat_text = fh.read()
                    after_comm = stat_text.rsplit(")", 1)[-1].split()
                    if after_comm and after_comm[0] == "Z":
                        return 0
                except Exception:
                    pass
            else:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return getattr(proc, "returncode", None) or 0
                except PermissionError:
                    pass
        await asyncio.sleep(poll_interval)


async def read_stream_with_teardown(
    proc: Any,
    timeout: Optional[float] = None,
    idle_timeout: float = DEFAULT_STREAM_IDLE_TIMEOUT,
    post_exit_grace: float = 0.05,
    heartbeat_callback: Optional[Any] = None,
    reap_on_exit: bool = True,
) -> Tuple[bytes, bytes]:
    """Read stdout/stderr from a subprocess with post-exit pipe deadlock defense and idle timeout."""
    if not isinstance(proc, asyncio.subprocess.Process):
        eff_to = timeout if timeout is not None else idle_timeout
        return await asyncio.wait_for(proc.communicate(), timeout=max(0.05, eff_to))

    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    last_activity = [time.monotonic()]
    start_mono = time.monotonic()

    async def _pump_stream(reader: Optional[asyncio.StreamReader], sink: list[bytes]) -> None:
        if reader is None:
            return
        while True:
            try:
                chunk = await reader.read(4096)
                if not chunk:
                    break
                sink.append(chunk)
                last_activity[0] = time.monotonic()
            except (asyncio.CancelledError, Exception):
                break

    out_task = asyncio.create_task(_pump_stream(proc.stdout, stdout_chunks))
    err_task = asyncio.create_task(_pump_stream(proc.stderr, stderr_chunks))
    wait_task = asyncio.create_task(_wait_for_leader_exit(proc))

    poll_step = min(0.05, max(0.01, (timeout or idle_timeout) / 4.0))
    try:
        while True:
            if out_task.done() and err_task.done():
                if not wait_task.done():
                    try:
                        await asyncio.wait_for(wait_task, timeout=post_exit_grace)
                    except asyncio.TimeoutError:
                        pass
                break

            if wait_task.done():
                try:
                    await asyncio.wait_for(
                        asyncio.gather(out_task, err_task),
                        timeout=post_exit_grace,
                    )
                except asyncio.TimeoutError:
                    if reap_on_exit:
                        await async_reap_process_tree(proc, timeout=0.5)
                break

            now = time.monotonic()
            if timeout is not None and (now - start_mono) >= timeout:
                raise asyncio.TimeoutError(f"Command exceeded timeout of {timeout}s")

            idle_elapsed = now - last_activity[0]
            if idle_timeout is not None and idle_elapsed >= idle_timeout:
                hb_alive = bool(callable(heartbeat_callback) and heartbeat_callback())
                if not hb_alive:
                    await async_reap_process_tree(proc, timeout=1.0)
                    raise asyncio.TimeoutError(
                        f"Stream idle timeout ({idle_timeout}s) exceeded with zero bytes emitted"
                    )
                last_activity[0] = now

            await asyncio.wait(
                [out_task, err_task, wait_task],
                timeout=poll_step,
                return_when=asyncio.FIRST_COMPLETED,
            )
    finally:
        for t in (out_task, err_task, wait_task):
            if not t.done():
                t.cancel()
                try:
                    await t
                except (asyncio.CancelledError, Exception):
                    pass
        if wait_task.done() and reap_on_exit:
            await async_reap_process_tree(proc, timeout=0.5)

    return b"".join(stdout_chunks), b"".join(stderr_chunks)


__all__ = [
    "DEFAULT_STREAM_IDLE_TIMEOUT",
    "_force_close_proc_pipes",
    "reap_process_tree",
    "async_reap_process_tree",
    "_wait_for_leader_exit",
    "read_stream_with_teardown",
]
