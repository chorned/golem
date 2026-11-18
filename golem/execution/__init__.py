#!/usr/bin/env python3
"""
golem.execution - Dual-Pane Execution Harness & Herdr Fleet Mesh.
Decouples conversational orchestration from terminal execution across the fleet.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from typing import Dict, Any, Optional

from golem.config import get_default_hand_worker
from golem.execution.harness import DualPaneHarness
from golem.execution.runner import (
    ExecutionHandle,
    RunnerExecutor,
    reap_process_tree,
    async_reap_process_tree,
    read_stream_with_teardown,
)
from golem.execution.buffer import RunnerBufferObserver
from golem.execution.delegation import WorkerDelegator, sanitize_worker_output
from golem.execution.mesh import (
    FleetMesh,
    TOPOLOGY_SPECS,
    NODE_ALIASES,
    wrap_windows_command,
)


async def herdr_pane_run(
    pane: str = "runner",
    command: str = "",
    workspace: Optional[str] = None,
    yield_timeout: float = 3.0,
) -> Any:
    """Canonical runner execution delegating to RunnerExecutor."""
    executor = RunnerExecutor()
    return await executor.run_command(pane=pane, command=command, yield_timeout=yield_timeout)


async def herdr_agent_read(
    pane: str = "runner",
    lines: int = 30,
) -> str:
    """Canonical buffer reading delegating to RunnerBufferObserver."""
    observer = RunnerBufferObserver()
    return await observer.read_buffer(pane=pane, lines=lines)


async def herdr_handoff(
    subagent: Optional[str] = None,
    task: str = "",
    cwd: Optional[str] = None,
    node: str = "hermes",
    timeout_ms: int = 120000,
    isolate_branch: bool = True,
    worker: Optional[str] = None,
) -> Dict[str, Any]:
    """Canonical worker delegation delegating to WorkerDelegator."""
    delegator = WorkerDelegator()
    return await delegator.handoff(
        subagent=subagent,
        task=task,
        cwd=cwd,
        node=node,
        timeout_ms=timeout_ms,
        isolate_branch=isolate_branch,
        worker=worker,
    )


__all__ = [
    # Dual-Pane Harness
    "DualPaneHarness",
    # Runner Execution
    "ExecutionHandle",
    "RunnerExecutor",
    "reap_process_tree",
    "async_reap_process_tree",
    "read_stream_with_teardown",
    # Buffer Observation & Blocker Detection
    "RunnerBufferObserver",
    # Subagent Delegation Sandbox
    "WorkerDelegator",
    "sanitize_worker_output",
    # Fleet Mesh & Concurrency
    "FleetMesh",
    "TOPOLOGY_SPECS",
    "NODE_ALIASES",
    "wrap_windows_command",
    # Canonical Execution Tools
    "herdr_pane_run",
    "herdr_agent_read",
    "herdr_handoff",
    "get_default_hand_worker",
]
