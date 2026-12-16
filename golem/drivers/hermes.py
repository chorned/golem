#!/usr/bin/env python3
"""
golem/drivers/hermes.py
ACP-backed driver for Nous Research Hermes Agent CLI (`hermes acp`).

Supports dynamic model resolution (`HERMES_MODEL`), headless ACP session lifecycle,
SQLite ApprovalGate permission bridging, and typed AgentEvent streaming.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import os
import shutil
from typing import Any, Dict, List, Optional

from golem.config import get_engine_model
from golem.drivers.acp import AcpAgentDriver


class HermesDriver(AcpAgentDriver):
    """Hermes Agent CLI execution driver backed by Agent Client Protocol (ACP)."""

    def __init__(
        self,
        cwd: str,
        model: Optional[str] = None,
        extra_args: Optional[List[str]] = None,
        env: Optional[Dict[str, str]] = None,
        hermes_bin: Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        resolved_model = model or get_engine_model("hermes") or None
        resolved_bin = (
            hermes_bin
            or os.environ.get("HERMES_BIN")
            or shutil.which("hermes")
            or os.path.expanduser("~/.local/bin/hermes")
        )
        super().__init__(
            cwd=cwd,
            model=resolved_model,
            extra_args=extra_args,
            env=env,
            engine="hermes",
            acp_bin=resolved_bin,
            **kwargs,
        )
        self.hermes_bin: str = resolved_bin
        self.available_tools: List[str] = [
            "terminal",
            "file_editor",
            "mcp",
        ]
