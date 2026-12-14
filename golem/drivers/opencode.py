#!/usr/bin/env python3
"""
golem/drivers/opencode.py
ACP-backed driver for OpenCode CLI engine.

Supports dynamic model resolution (`OPENCODE_MODEL`), headless ACP session lifecycle,
SQLite ApprovalGate permission bridging, and typed AgentEvent streaming.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import os
import shutil
from typing import Any, Dict, List, Optional

from golem.config import get_engine_model
from golem.drivers.acp import AcpAgentDriver


class OpenCodeDriver(AcpAgentDriver):
    """OpenCode CLI execution driver backed by Agent Client Protocol (ACP)."""

    def __init__(
        self,
        cwd: str,
        model: Optional[str] = None,
        extra_args: Optional[List[str]] = None,
        env: Optional[Dict[str, str]] = None,
        opencode_bin: Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        resolved_model = model or get_engine_model("opencode") or None
        resolved_bin = (
            opencode_bin
            or os.environ.get("OPENCODE_BIN")
            or shutil.which("opencode")
            or os.path.expanduser("~/.local/bin/opencode")
        )
        super().__init__(
            cwd=cwd,
            model=resolved_model,
            extra_args=extra_args,
            env=env,
            engine="opencode",
            acp_bin=resolved_bin,
            **kwargs,
        )
        self.opencode_bin: str = resolved_bin
        self.available_tools: List[str] = [
            "bash",
            "file_editor",
            "code_search",
        ]
