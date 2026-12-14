#!/usr/bin/env python3
"""
golem/mouth_acp.py
Locked-Down Mouth ACP Workspace Generator, Turn Context, and Programmatic Permission Lockdown.

Manages `~/.golem/mouth-workspace/` (overridable via GOLEM_MOUTH_WORKSPACE_DIR):
- Compiles AGENTS.md and GEMINI.md from BASE_CHIEF_OF_STAFF_INSTRUCTION + compile_peripheral_vision()
  whenever ~/.golem/wiki/ changes.
- Writes project-scoped deny/exclude rules blocking built-in shell and file-write tools.
- Provides a fail-closed ACP `session/request_permission` handler that only allows `golem-mouth/*`
  MCP tools and deterministically rejects rogue built-in shell or file-write attempts.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple, Union

logger = logging.getLogger("Golem.MouthACP")

LINEAGE = "Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh."

_MOUTH_DENY_RULES: List[str] = [
    "command(*)",
    "run_command(*)",
    "bash(*)",
    "write_file(*)",
    "edit_file(*)",
    "delete_file(*)",
]

_MOUTH_ALLOW_RULES: List[str] = [
    "mcp__golem-mouth__*",
    "golem-mouth/*",
]

_MOUTH_EXCLUDE_TOOLS: List[str] = [
    "run_command",
    "command",
    "bash",
    "shell",
    "write_file",
    "edit_file",
    "delete_file",
]

_BUILTIN_FORBIDDEN_TOOLS = frozenset({
    "run_command",
    "command",
    "bash",
    "sh",
    "shell",
    "exec",
    "execute_command",
    "write_file",
    "write_to_file",
    "edit_file",
    "replace_file_content",
    "multi_replace_file_content",
    "delete_file",
    "rm",
})

_FALLBACK_MOUTH_MCP_TOOLS = frozenset({
    "dispatch_task",
    "dispatch_subtasks",
    "read_project_file",
    "consult_memory",
    "check_eyes",
    "check_nose",
    "share_artifact",
    "propose_memory_update",
    "plan_task_with_subtasks",
    "check_linear_task_status",
    "settle_linear_subtasks",
    "approve_linear_task",
    "cancel_active_task",
})

_ACP_LIAISON_MCP_CONTRACT = """
## ACP LIAISON EXECUTION & MCP TOOL CONTRACT

You are running as **The Mouth (Front-of-House Liaison)** over Agent Client Protocol (`agy acp`) inside an intentionally locked-down liaison workspace (`~/.golem/mouth-workspace`).

### Strict Security & Tool Boundaries
- Built-in CLI shell and file-mutation tools (`run_command`, `command`, `bash`, `write_file`, `edit_file`, `delete_file`) are **DISABLED** in this workspace. Never attempt to call them; Golem enforces this both via project `deny` rules and programmatic `session/request_permission` rejection.
- Execute **all** operational actions, inspections, wiki consultations, Linear tracking, and Hand dispatches strictly through the `golem-mouth` MCP server tools:
  - `dispatch_task` / `dispatch_subtasks` — delegate cohesive execution objectives backstage to Hands.
  - `read_project_file` / `consult_memory` — fast non-mutating inspection & wiki runbook loading.
  - `check_eyes` (single-shot per turn) / `check_nose` — structured sensory telemetry inspection.
  - `plan_task_with_subtasks` / `check_linear_task_status` / `settle_linear_subtasks` / `approve_linear_task` — Linear lifecycle ownership.
  - `propose_memory_update` / `share_artifact` / `cancel_active_task` — memory distillation, outbox sharing, and active task cancellation.

### Non-Blocking 3.0s Yield & Mid-Turn Slack Continuity
- When `dispatch_task` or `dispatch_subtasks` returns `{"status": "RUNNING", "yielded": true, ...}`, the Hand is running asynchronously in the background (>3.0s).
- **Immediately** emit a concise, natural 1-sentence Slack heads-up to Carl and **end your turn** so the thread session remains unlocked for mid-turn check-ins and steering notes.
- If Carl replies mid-turn while `[Active Backstage Execution ...]` is running, answer warmly using live sensory context without spawning a duplicate Hand.
- When the background Hand finishes, `ShoulderTapEventBus` will wake this same ACP session with `[Backstage Hand Completed]`; synthesize the final Slack mrkdwn executive briefing (including `[SEND_FILE: <path>]` for artifacts when needed).
""".strip()

# ws_dir_str -> (wiki_root_str, wiki_mtime, wiki_md_count)
_WORKSPACE_REFRESH_CACHE: Dict[str, Tuple[str, float, int]] = {}


def get_mouth_workspace_dir() -> Path:
    """Resolve dedicated Mouth ACP workspace directory."""
    raw = (os.environ.get("GOLEM_MOUTH_WORKSPACE_DIR") or "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".golem" / "mouth-workspace"


def _wiki_fingerprint() -> Tuple[str, float, int]:
    from golem.memory.peripheral import get_wiki_latest_mtime
    from golem.wiki import DEFAULT_WIKI_DIR

    root = Path(os.environ.get("GOLEM_WIKI_DIR") or DEFAULT_WIKI_DIR)
    mtime = get_wiki_latest_mtime(root)
    count = 0
    if root.exists():
        count = sum(
            1
            for p in root.glob("**/*.md")
            if "logbook" not in p.parts and not p.name.startswith(".") and ".git" not in p.parts
        )
    return str(root), mtime, count


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def ensure_mouth_workspace(
    workspace_dir: Optional[Union[str, Path]] = None,
    *,
    force: bool = False,
) -> Path:
    """
    Create or refresh the locked-down Mouth ACP workspace (`AGENTS.md`, `GEMINI.md`,
    and project-scoped `.gemini/settings.json` + `.gemini/antigravity-cli/settings.json`).
    Rebuilds instructions whenever `~/.golem/wiki/` mtime or markdown file count changes.
    """
    ws = Path(workspace_dir or get_mouth_workspace_dir()).expanduser()
    ws_key = str(ws)
    fp = _wiki_fingerprint()
    required_files = (
        ws / "AGENTS.md",
        ws / "GEMINI.md",
        ws / ".gemini" / "settings.json",
        ws / ".gemini" / "antigravity-cli" / "settings.json",
    )
    if (
        not force
        and _WORKSPACE_REFRESH_CACHE.get(ws_key) == fp
        and all(f.is_file() for f in required_files)
    ):
        return ws

    ws.mkdir(parents=True, exist_ok=True)

    from golem.mouth import build_mouth_system_instruction

    base_instruction = build_mouth_system_instruction()
    full_instruction = f"{base_instruction.strip()}\n\n{_ACP_LIAISON_MCP_CONTRACT}\n"
    _atomic_write_text(ws / "AGENTS.md", full_instruction)
    _atomic_write_text(ws / "GEMINI.md", full_instruction)

    settings_payload = {
        "permissions": {
            "allow": list(_MOUTH_ALLOW_RULES),
            "deny": list(_MOUTH_DENY_RULES),
        },
        "tools": {
            "exclude": list(_MOUTH_EXCLUDE_TOOLS),
        },
    }
    settings_json = json.dumps(settings_payload, indent=2) + "\n"
    for rel in (".gemini/settings.json", ".gemini/antigravity-cli/settings.json"):
        _atomic_write_text(ws / rel, settings_json)

    _WORKSPACE_REFRESH_CACHE[ws_key] = fp
    return ws


def clear_mouth_workspace_cache() -> None:
    """Reset cached wiki fingerprint for Mouth workspace regeneration (used in tests)."""
    _WORKSPACE_REFRESH_CACHE.clear()


@dataclass
class MouthTurnContext:
    """Per-turn state shared between IngressGateway and LoopbackMouthMCPServer."""

    turn_id: str
    session_id: str
    session: Any
    client: Any
    channel: str
    thread_ts: str
    ts: str
    is_imessage: bool = False
    principal_id: str = "default"
    thread_ref: str = ""
    is_completion_wakeup: bool = False
    consecutive_read_only: int = 0
    check_eyes_called: bool = False
    yielded_background_hand: bool = False
    background_hand_tool: str = ""
    executed_tools: List[str] = field(default_factory=list)
    last_tool_name: str = ""
    last_tool_args: Dict[str, Any] = field(default_factory=dict)
    last_tool_result: Dict[str, Any] = field(default_factory=dict)
    rejected_builtin_tools: List[str] = field(default_factory=list)


def _allowed_mouth_mcp_tool_names() -> frozenset[str]:
    try:
        from golem.ingress import get_mouth_tools_declaration

        names = set()
        for group in get_mouth_tools_declaration():
            for decl in group.get("functionDeclarations", []):
                if isinstance(decl, dict) and decl.get("name"):
                    names.add(str(decl["name"]).strip().lower())
        if names:
            return frozenset(names)
    except Exception:
        pass
    return _FALLBACK_MOUTH_MCP_TOOLS


def make_mouth_permission_handler(
    turn_ctx_getter: Optional[Callable[[], Optional[MouthTurnContext]]] = None,
    log_callback: Optional[Callable[[str], Any]] = None,
) -> Callable[[Dict[str, Any]], Awaitable[str]]:
    """
    Build a fail-closed ACP `session/request_permission` callback for Mouth sessions.
    Auto-approves only `golem-mouth/*` MCP tool calls and deterministically rejects
    built-in shell or file-write/edit/delete tool attempts.
    """
    allowed_mcp = _allowed_mouth_mcp_tool_names()

    async def _handler(params: Dict[str, Any]) -> str:
        tool_call = params.get("toolCall") if isinstance(params, dict) else {}
        if not isinstance(tool_call, dict):
            tool_call = {}

        title = str(tool_call.get("title") or "").strip()
        kind = str(tool_call.get("kind") or "").strip().lower()
        raw_input = tool_call.get("rawInput") if isinstance(tool_call.get("rawInput"), dict) else {}
        explicit_tool = str(raw_input.get("tool") or "").strip().lower()

        title_low = title.lower()
        base = title_low
        if ":" in base:
            base = base.split(":", 1)[0].strip()
        for prefix in ("golem-mouth/", "mcp__golem-mouth__"):
            if base.startswith(prefix):
                base = base[len(prefix):]

        is_forbidden_builtin = (
            kind in ("execute", "edit", "delete", "write")
            or base in _BUILTIN_FORBIDDEN_TOOLS
            or explicit_tool in _BUILTIN_FORBIDDEN_TOOLS
        )
        is_allowed_mcp = (
            not is_forbidden_builtin
            and (
                title_low.startswith("golem-mouth/")
                or title_low.startswith("mcp__golem-mouth__")
                or base in allowed_mcp
            )
        )

        if is_allowed_mcp:
            return "allow_once"

        ctx = turn_ctx_getter() if callable(turn_ctx_getter) else None
        denied_label = title or kind or "unknown_tool"
        if ctx is not None:
            ctx.rejected_builtin_tools.append(denied_label)
        msg = f"[SECURITY LOCKDOWN] Rejected built-in ACP tool request in Mouth workspace: {denied_label}"
        logger.warning(msg)
        if callable(log_callback):
            try:
                log_callback(msg)
            except Exception:
                pass
        return "reject_once"

    return _handler


__all__ = [
    "LINEAGE",
    "get_mouth_workspace_dir",
    "ensure_mouth_workspace",
    "clear_mouth_workspace_cache",
    "MouthTurnContext",
    "make_mouth_permission_handler",
]
