#!/usr/bin/env python3
"""
golem.execution - ACP Worker Delegation, Process Management & SSH/Tailscale Fleet.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from typing import Dict, Any, Optional

from golem.config import get_default_hand_worker
from golem.process_utils import (
    reap_process_tree,
    async_reap_process_tree,
    read_stream_with_teardown,
)
from golem.invariants import get_preflight_node_invariants
from golem.buffer import RunnerBufferObserver
from golem.delegation import (
    WorkerDelegator,
    sanitize_worker_output,
    create_git_worktree,
    remove_git_worktree,
)
from golem.fleet import (
    FleetManager,
    TOPOLOGY_SPECS,
    NODE_ALIASES,
    wrap_windows_command,
    format_fleet_update_report,
)


async def delegate_worker(
    subagent: Optional[str] = None,
    task: str = "",
    cwd: Optional[str] = None,
    node: str = "hermes",
    timeout_ms: int = 120000,
    isolate_branch: bool = True,
    worker: Optional[str] = None,
) -> Dict[str, Any]:
    """Canonical ACP worker delegation delegating to WorkerDelegator."""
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
    # Process Utilities
    "reap_process_tree",
    "async_reap_process_tree",
    "read_stream_with_teardown",
    # Preflight Invariants
    "get_preflight_node_invariants",
    # Buffer Observation & Blocker Detection
    "RunnerBufferObserver",
    # ACP Subagent Delegation & Native Git Worktrees
    "WorkerDelegator",
    "sanitize_worker_output",
    "create_git_worktree",
    "remove_git_worktree",
    "delegate_worker",
    # Pure SSH / Tailscale Fleet Management
    "FleetManager",
    "TOPOLOGY_SPECS",
    "NODE_ALIASES",
    "wrap_windows_command",
    "format_fleet_update_report",
    "get_default_hand_worker",
]
