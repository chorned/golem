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

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple, Union

logger = logging.getLogger("Golem.MouthACP")

LINEAGE = "Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."

_MOUTH_DENY_RULES: List[str] = [
    "command(*)",
    "run_command(*)",
    "bash(*)",
    "write_file(*)",
    "edit_file(*)",
    "delete_file(*)",
    "read_file(*)",
    "view_file(*)",
    "grep_search(*)",
    "find_by_name(*)",
    "list_dir(*)",
    "glob(*)",
    "search_files(*)",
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
    "read_file",
    "view_file",
    "grep_search",
    "find_by_name",
    "list_dir",
    "glob",
    "search_files",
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
    "read_file",
    "view_file",
    "grep_search",
    "find_by_name",
    "list_dir",
    "glob",
    "search_files",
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
- Built-in CLI shell, file-mutation, and local file-reading/search tools (`run_command`, `command`, `bash`, `write_file`, `edit_file`, `delete_file`, `read_file`, `view_file`, `grep_search`, `find_by_name`, `list_dir`) are **DISABLED** in this workspace. Never attempt to call built-in file or shell tools (including reading paths like `../first-mate/...` directly); Golem enforces this both via project `deny` rules and programmatic `session/request_permission` rejection.
- Execute **all** operational actions, repo file inspections, wiki consultations, Linear tracking, and Hand dispatches strictly through the `golem-mouth` MCP server tools using these exact parameter signatures (`?` = optional; never call built-in `read_file` on MCP schema JSONs):
  - `dispatch_task(task_description: str, command?: str, cwd?: str, target_node?: "hermes"|"desktop-pc"|"oci-machine"|"personal-laptop", worker?: str, read_only?: bool, subtask_issue_id?: str, subtask_issue_ids?: str[])` — delegate one cohesive objective backstage to a Hand.
  - `dispatch_subtasks(execution_mode: "parallel"|"sequential", subtasks: {task_brief: str, subtask_index?: int, issue_key?: str, role_name?: str, target_node?: str, read_only?: bool}[], parent_issue_key?: str)` — run planned subtasks across Hands.
  - `read_project_file(path: str, max_lines?: int, pattern?: str)` — non-mutating local file read or directory listing.
  - `consult_memory(path: str)` — load a `~/.golem/wiki/` document by relative path.
  - `check_eyes(pane?: str)` — inspect active runner buffer via The Eyes (single-shot per turn).
  - `check_nose(trigger_fresh_sniff?: bool)` — inspect fleet health telemetry via The Nose.
  - `plan_task_with_subtasks(parent_title: str, parent_description: str, subtasks: str[], parent_key?: str, related_issue_key?: str)` — create Linear parent + plain-string child subtasks.
  - `check_linear_task_status(query?: str)` — fetch issue by key/UUID, search keywords, or omit for top-10 `Golem_Brain` trees.
  - `settle_linear_subtasks(issue_keys: str[], completion_summary?: str)` — mark completed subtasks (and parent when all done) `Claimed Fixed`.
  - `approve_linear_task(issue_key?: str, signoff_comment?: str)` — mark approved parent + subtasks `Completed` (only after explicit Carl approval).
  - `propose_memory_update(summary: str, changes: {tier: "fact"|"capability"|"skill"|"flow"|"logbook", rel_path: str, content: str}[])` — stage wiki updates for approval.
  - `share_artifact(path?: str, artifact_id?: str, title?: str)` — share a `~/.golem/outbox/` artifact in chat.
  - `cancel_active_task(reason?: str)` — stop the active backstage Hand execution in this thread.

### Instant `<1s` Ack, Non-Blocking 3.0s Yield & Mid-Turn Slack Continuity
- **Message 1 (Instant `<1s` Ack):** When calling `dispatch_task` or `dispatch_subtasks`, include a crisp, natural 1-sentence acknowledgment alongside the tool call. Golem flushes that pre-tool text to Slack immediately (`<1s`) as Message 1 as soon as dispatch begins.
- **Message 2 (Context-Aware Post-Yield Follow-Up):** When `dispatch_task` or `dispatch_subtasks` runs >3.0s and returns `{"status": "RUNNING", "yielded": true, "already_posted_to_user": "...", ...}`, inspect `already_posted_to_user`:
  - If `already_posted_to_user` is non-empty, Carl **already saw** Message 1. **Never** repeat or paraphrase it. Instead, emit a short, complementary 1-sentence follow-up adding new concrete context (e.g., target node, specific files/checks underway, or what happens next) as Message 2 and **end your turn** so the thread session stays unlocked.
  - If `already_posted_to_user` is empty (no pre-tool text was emitted), emit a concise, natural 1-sentence Slack heads-up to Carl and **end your turn**.
- If Carl replies mid-turn while `[Active Backstage Execution ...]` is running, answer warmly using live sensory context without spawning a duplicate Hand.
- When the background Hand finishes, `ShoulderTapEventBus` will wake this same ACP session with `[Backstage Hand Completed]`; synthesize the final Slack mrkdwn executive briefing (including `[SEND_FILE: <path>]` for artifacts when needed).
""".strip()

# Antigravity enforces a 24,000-byte per-file rule truncation cap (docs/rules.md).
# Keep every generated workspace rule file strictly under 22,000 UTF-8 bytes so
# neither the ACP MCP contract nor Tier 1 wiki memory is ever silently truncated.
_MAX_RULE_FILE_BYTES: int = 22_000

# ws_dir_str -> (wiki_root_str, wiki_mtime, wiki_md_count, contract_hash)
_WORKSPACE_REFRESH_CACHE: Dict[str, Tuple[str, float, int, str]] = {}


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


def get_mouth_wiki_fingerprint() -> Tuple[str, float, int]:
    """Public accessor for the current ~/.golem/wiki/ fingerprint (root, latest_mtime, md_count)."""
    return _wiki_fingerprint()


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _atomic_symlink(link_path: Path, target_rel: str) -> None:
    """Create or replace a relative symlink so Antigravity deduplicates identical rule paths."""
    link_path.parent.mkdir(parents=True, exist_ok=True)
    if link_path.is_symlink():
        try:
            if os.readlink(link_path) == target_rel:
                return
        except OSError:
            pass
    tmp = link_path.with_name(f".{link_path.name}.tmp.{os.getpid()}")
    try:
        if tmp.exists() or tmp.is_symlink():
            tmp.unlink()
        os.symlink(target_rel, tmp)
        os.replace(tmp, link_path)
    except OSError:
        # Fallback on platforms disallowing symlinks
        target_file = link_path.parent / target_rel
        if target_file.is_file():
            _atomic_write_text(link_path, target_file.read_text(encoding="utf-8"))


def _split_peripheral_vision_sections(peripheral_vision: str) -> Tuple[str, str]:
    """
    Split compiled peripheral vision into:
      1. Compact Tier 1+2 `<peripheral_vision_index>` block
      2. Full Tier 1 `context/*` `<wiki_page>` content block
    """
    marker = "### FULL CORE CONTEXT & NODE RULES (TIER 1 LOADED IN FULL)"
    if marker not in peripheral_vision:
        return peripheral_vision.strip(), ""
    idx_part, tier1_part = peripheral_vision.split(marker, 1)
    idx_clean = (
        idx_part.strip()
        + "\n\nOPERATIONAL MEMORY NOTE: Tier 1 full core context and node rules (`context/*`) are loaded "
        "in companion workspace rule files (`GEMINI.md` / `.agents/rules/wiki-tier1-*.md`). "
        "Tier 2 domain skills and runbooks indexed above must be loaded on demand via `consult_memory(path=...)`.\n"
        "</peripheral_vision_knowledge>"
    )
    tier1_clean = f"<peripheral_vision_tier1_context>\n{marker}\n{tier1_part.strip()}"
    if not tier1_clean.endswith("</peripheral_vision_knowledge>"):
        tier1_clean += "\n</peripheral_vision_tier1_context>"
    return idx_clean, tier1_clean


def _chunk_markdown_by_bytes(text: str, max_bytes: int = _MAX_RULE_FILE_BYTES) -> List[str]:
    """Split markdown text on page/line boundaries so every chunk stays <= max_bytes UTF-8 bytes."""
    raw = text.strip()
    if not raw:
        return []
    if len(raw.encode("utf-8")) <= max_bytes:
        return [raw + "\n"]

    # Prefer splitting between <wiki_page ...>...</wiki_page> blocks first, then lines
    blocks: List[str] = []
    if "</wiki_page>" in raw:
        parts = raw.split("</wiki_page>")
        for i, part in enumerate(parts):
            piece = part + ("</wiki_page>" if i < len(parts) - 1 else "")
            if piece.strip():
                blocks.append(piece.strip())
    else:
        blocks = [raw]

    chunks: List[str] = []
    current = ""

    def _flush() -> None:
        nonlocal current
        if current.strip():
            chunks.append(current.strip() + "\n")
        current = ""

    for blk in blocks:
        blk_bytes = len(blk.encode("utf-8"))
        if blk_bytes > max_bytes:
            # Oversized single page/block: split cleanly on line boundaries
            for line in blk.splitlines(keepends=True):
                line_bytes = len(line.encode("utf-8"))
                if line_bytes > max_bytes:
                    # Extreme single line without newlines: slice safely on UTF-8 boundaries
                    encoded = line.encode("utf-8")
                    start = 0
                    while start < len(encoded):
                        piece = encoded[start : start + max_bytes - 16].decode("utf-8", errors="ignore")
                        if current and len((current + piece).encode("utf-8")) > max_bytes:
                            _flush()
                        current += piece
                        start += max(1, len(piece.encode("utf-8")))
                    continue
                if current and len((current + line).encode("utf-8")) > max_bytes:
                    _flush()
                current += line
            if current and not current.endswith("\n"):
                current += "\n"
            continue

        sep = "\n\n" if current else ""
        candidate = current + sep + blk
        if current and len(candidate.encode("utf-8")) > max_bytes:
            _flush()
            current = blk
        else:
            current = candidate

    _flush()
    return chunks


def _prune_stale_wiki_rule_files(rules_dir: Path, keep_names: set[str]) -> None:
    if not rules_dir.is_dir():
        return
    for p in rules_dir.glob("wiki-tier1-*.md"):
        if p.name not in keep_names:
            try:
                p.unlink()
            except OSError:
                pass


def ensure_mouth_workspace(
    workspace_dir: Optional[Union[str, Path]] = None,
    *,
    force: bool = False,
) -> Path:
    """
    Create or refresh the locked-down Mouth ACP workspace (`AGENTS.md`, `GEMINI.md`,
    optional overflow `.agents/rules/wiki-tier1-*.md`, and project-scoped
    `.gemini/settings.json` + `.gemini/antigravity-cli/settings.json`).

    Respects Antigravity's 24 KB per-file rule limit (`_MAX_RULE_FILE_BYTES = 22_000`)
    and resolved-path deduplication:
    - Places `_ACP_LIAISON_MCP_CONTRACT` immediately after `BASE_CHIEF_OF_STAFF_INSTRUCTION`
      so it can never be pushed past the truncation cap by large wiki content.
    - When total instruction + peripheral vision fits in <= 22 KB, writes `AGENTS.md` and
      symlinks `GEMINI.md -> AGENTS.md` (deduplicated to 1x token cost by Antigravity).
    - When larger than 22 KB, keeps core prompt + ACP contract + `<peripheral_vision_index>`
      in `AGENTS.md`, writes Tier 1 `context/*` pages into `GEMINI.md` and overflow
      `.agents/rules/wiki-tier1-02.md`, ... (each <= 22 KB, zero duplication, zero truncation).
    """
    ws = Path(workspace_dir or get_mouth_workspace_dir()).expanduser()
    ws_key = str(ws)
    from golem.mouth import BASE_CHIEF_OF_STAFF_INSTRUCTION

    core_instruction = f"{BASE_CHIEF_OF_STAFF_INSTRUCTION.strip()}\n\n{_ACP_LIAISON_MCP_CONTRACT.strip()}\n"
    contract_hash = hashlib.sha256(core_instruction.encode("utf-8")).hexdigest()[:16]
    wiki_fp = _wiki_fingerprint()
    fp = (*wiki_fp, contract_hash)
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
    rules_dir = ws / ".agents" / "rules"

    from golem.memory.peripheral import compile_peripheral_vision

    peripheral_vision = compile_peripheral_vision().strip()
    combined = f"{core_instruction}\n{peripheral_vision}\n" if peripheral_vision else core_instruction

    keep_overflow: set[str] = set()
    if len(combined.encode("utf-8")) <= _MAX_RULE_FILE_BYTES:
        _atomic_write_text(ws / "AGENTS.md", combined)
        _atomic_symlink(ws / "GEMINI.md", "AGENTS.md")
    else:
        idx_section, tier1_section = _split_peripheral_vision_sections(peripheral_vision)
        agents_candidate = f"{core_instruction}\n{idx_section}\n" if idx_section else core_instruction
        overflow_input = tier1_section
        if len(agents_candidate.encode("utf-8")) <= _MAX_RULE_FILE_BYTES:
            _atomic_write_text(ws / "AGENTS.md", agents_candidate)
        else:
            _atomic_write_text(ws / "AGENTS.md", core_instruction)
            overflow_input = f"{idx_section}\n\n{tier1_section}".strip()

        chunks = _chunk_markdown_by_bytes(overflow_input, max_bytes=_MAX_RULE_FILE_BYTES)
        if chunks:
            _atomic_write_text(ws / "GEMINI.md", chunks[0])
            for idx_num, extra_chunk in enumerate(chunks[1:], start=2):
                fname = f"wiki-tier1-{idx_num:02d}.md"
                keep_overflow.add(fname)
                _atomic_write_text(rules_dir / fname, extra_chunk)
        else:
            _atomic_symlink(ws / "GEMINI.md", "AGENTS.md")

    _prune_stale_wiki_rule_files(rules_dir, keep_overflow)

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
    pre_tool_text: str = ""
    interim_ack_posted: bool = False
    interim_ack_ts: Optional[str] = None
    post_interim_ack: Optional[Callable[[str], Awaitable[Optional[str]]]] = None
    _interim_ack_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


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
    "_MAX_RULE_FILE_BYTES",
    "get_mouth_workspace_dir",
    "get_mouth_wiki_fingerprint",
    "ensure_mouth_workspace",
    "clear_mouth_workspace_cache",
    "MouthTurnContext",
    "make_mouth_permission_handler",
]
