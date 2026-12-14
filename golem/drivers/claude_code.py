#!/usr/bin/env python3
"""
golem/drivers/claude_code.py
ACP-backed driver for Claude Code CLI engine.

Supports dynamic model resolution (`CLAUDE_CODE_MODEL`), headless ACP session lifecycle,
SQLite ApprovalGate permission bridging, and typed AgentEvent streaming.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import os
import shutil
from typing import Any, Dict, List, Optional

from golem.config import get_engine_model
from golem.drivers.acp import AcpAgentDriver


class ClaudeCodeDriver(AcpAgentDriver):
    """Claude Code CLI execution driver backed by Agent Client Protocol (ACP)."""

    def __init__(
        self,
        cwd: str,
        model: Optional[str] = None,
        extra_args: Optional[List[str]] = None,
        env: Optional[Dict[str, str]] = None,
        claude_bin: Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        resolved_model = model or get_engine_model("claude_code") or None
        resolved_bin = (
            claude_bin
            or os.environ.get("CLAUDE_CODE_BIN")
            or shutil.which("claude-code-acp")
            or shutil.which("claude")
        )
        super().__init__(
            cwd=cwd,
            model=resolved_model,
            extra_args=extra_args,
            env=env,
            engine="claude_code",
            acp_bin=resolved_bin,
            **kwargs,
        )
        self.claude_bin: str = resolved_bin or "/usr/local/bin/claude"
        self.available_tools: List[str] = [
            "bash",
            "glob",
            "grep",
            "read_file",
            "edit_file",
            "write_file",
        ]
