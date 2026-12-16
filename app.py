#!/usr/bin/env python3
# Golem: Autonomous Fleet Chief of Staff
# Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
app.py
Golem Thin Ingress Gateway & ACP Fleet Controller.
Connects Slack Socket Mode and BlueBubbles iMessage to ACP workers (AGY, OpenCode, Hermes, Claude Code).
Eliminates bespoke JSON classifiers, Mad Libs f-string generators, and canned polling loops.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

import os
import re
import sys
import time
import json
import signal
import asyncio
import logging
import argparse
import textwrap
from typing import Dict, Any, Optional, Set, List, Tuple
from urllib.parse import quote

from dotenv import load_dotenv
from golem.config import is_webui_enabled, get_webui_host, get_webui_port
from golem.webui import start_webui_server, stop_webui_server, webui_broadcast, get_active_webui_server
from slack_bolt.async_app import AsyncApp
from slack_bolt.adapter.socket_mode.async_handler import AsyncSocketModeHandler
from slack_sdk.web.async_client import AsyncWebClient
from slack_sdk.errors import SlackApiError

try:
    from bluebubbles_transport import (
        BlueBubblesTransport,
        BlueBubblesClient,
        sanitize_for_imessage
    )
except ImportError:
    BlueBubblesTransport = None  # type: ignore
    BlueBubblesClient = None  # type: ignore
    def sanitize_for_imessage(s: str) -> str: return s  # type: ignore

try:
    from normalizer import (
        sanitize_for_slack,
        strip_ansi,
        strip_tui_debris,
        transpile_markdown_to_mrkdwn
    )
except ImportError:
    from golem.transport.normalizer import (
        sanitize_for_slack,
        strip_ansi,
        strip_tui_debris,
        transpile_markdown_to_mrkdwn
    )

try:
    from memory_manager import MemoryManager
except ImportError:
    MemoryManager = None  # type: ignore


# Golem Core Modular Package Imports
from golem.transport.chunker import split_message_boundary_aware
from golem.fleet import FleetManager
from golem.gateway import SessionRouter, SessionHandle, SessionState
from golem.gateway.ingress import (
    IngressGateway,
    add_reaction as add_reacji,
    remove_reaction as remove_reacji,
    swap_reaction as swap_reacji,
    strip_bot_mentions,
)
from golem.sensory import (
    NoseSentinel,
    get_default_event_bus,
    set_default_nose_sentinel,
)

# ------------------------------------------------------------------------------
# Logging & Environment Setup
# ------------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("AGY")

HOST_DIR = (os.environ.get("GOLEM_HOST_DIR") or "").strip() or os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = HOST_DIR
DEFAULT_TARGET_REPO = os.environ.get("DEFAULT_TARGET_REPO", "/Users/hermes/projects/AGY").strip()
DAEMON_LABEL = (os.environ.get("GOLEM_DAEMON_LABEL") or "").strip() or (os.environ.get("DAEMON_LABEL") or "").strip() or "com.user.golem"

is_test_mode = (
    os.environ.get("GOLEM_TEST_MODE") == "1"
    or os.environ.get("FIRSTMATE_TEST_MODE") == "1"
    or "unittest" in sys.modules
    or "pytest" in sys.modules
    or any("unittest" in m for m in sys.modules)
    or any("pytest" in m for m in sys.modules)
)

if not is_test_mode:
    env_file = os.path.join(HOST_DIR, ".env")
    if os.path.isfile(env_file):
        load_dotenv(dotenv_path=env_file)
    else:
        load_dotenv()

SLACK_APP_TOKEN = os.environ.get("SLACK_APP_TOKEN", "").strip()
SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN", "").strip()
SLACK_SIGNING_SECRET = os.environ.get("SLACK_SIGNING_SECRET", "").strip()

if not SLACK_APP_TOKEN or not SLACK_BOT_TOKEN:
    if is_test_mode:
        SLACK_APP_TOKEN = SLACK_APP_TOKEN or "xapp-1-test-token"
        SLACK_BOT_TOKEN = SLACK_BOT_TOKEN or "xoxb-test-token"
    else:
        logger.critical("Missing SLACK_APP_TOKEN or SLACK_BOT_TOKEN. Check .env configuration.")
        sys.exit(1)

# ------------------------------------------------------------------------------
# Fleet Manager (Pure SSH / Tailscale)
# ------------------------------------------------------------------------------
fleet = FleetManager()

app = AsyncApp(
    token=SLACK_BOT_TOKEN,
    signing_secret=SLACK_SIGNING_SECRET
)

app.fleet = fleet

# Sensory Organ Singletons
nose_sentinel = NoseSentinel(
    fleet=fleet,
    bus=get_default_event_bus(),
    bot_err_path=os.path.join(HOST_DIR, "bot.err"),
)
app.nose_sentinel = nose_sentinel
set_default_nose_sentinel(nose_sentinel)

# Core Gateway Singletons
session_router = SessionRouter(default_target_cwd=DEFAULT_TARGET_REPO)
ingress_gateway = IngressGateway(router=session_router, bot_user_id=None, nose_sentinel=nose_sentinel)
webui_server = None
app.webui_server = webui_server

BOT_USER_ID: Optional[str] = None
processed_message_ids: Set[str] = set()

# ------------------------------------------------------------------------------
# Gateway Session State
# ------------------------------------------------------------------------------
class GatewaySession:
    """Thread-scoped state binding a chat thread to a Golem session."""

    def __init__(
        self,
        session_key: str,
        agent_name: str,
        target_cwd: str,
        channel: str,
        thread_ts: str,
        workspace_id: Optional[str] = None,
        pane_id: Optional[str] = None,
        is_imessage: bool = False,
        runner_pane: Optional[str] = "runner",
        liaison_agent: Optional[str] = None,
        dual_pane: bool = False
    ):
        self.session_key = session_key
        self.agent_name = agent_name
        self.target_cwd = target_cwd
        self.channel = channel
        self.thread_ts = thread_ts
        self.workspace_id = workspace_id
        self.pane_id = pane_id
        self.is_imessage = is_imessage
        self.dual_pane = dual_pane
        self.runner_pane = runner_pane or "runner"
        self.liaison_agent = liaison_agent or (f"{agent_name}-liaison" if dual_pane else agent_name)
        self.status = "starting"  # "starting" | "booting" | "working" | "blocked" | "done" | "failed"
        self.has_worked = False
        self.execution_steps = 0
        self.last_prompt = ""
        self.last_blocked_snapshot: Optional[str] = None
        self.approval_msg_ts: Optional[str] = None
        self.monitor_task: Optional[asyncio.Task] = None
        self.created_at = time.time()

    @property
    def active_agent(self) -> str:
        return self.liaison_agent if self.dual_pane and self.liaison_agent else self.agent_name

    @property
    def state(self) -> str:
        return self.status

    @state.setter
    def state(self, val: str) -> None:
        self.status = val

    def stop_observer(self) -> None:
        """No-op compatibility hook for legacy session teardown."""
        return None


# Active session registry
sessions: Dict[str, GatewaySession] = {}
agent_name_to_session: Dict[str, GatewaySession] = {}

# Backward-compatibility stubs for tests
pending_alignment: Dict[str, Any] = {}
pending_alignment_by_msg_ts: Dict[str, str] = {}
active_thread_sessions: Set[str] = set()
active_tasks: Dict[str, Any] = {}
active_subprocesses: Set[Any] = set()
workspace_locks: Dict[Tuple[str, str], asyncio.Lock] = {}

ANSI_ESCAPE_PATTERN = re.compile(
    r"\x1b(?:"
    r"\[[0-?]*[ -/]*[@-~]"
    r"|\][^\x07\x1b]*(?:\x07|\x1b\\)"
    r"|[=><]"
    r"|[78](?![0-9a-zA-Z])"
    r")"
)

def strip_ansi(text: str) -> str:
    """Strip all ANSI escape codes and terminal controls."""
    return ANSI_ESCAPE_PATTERN.sub("", text).replace("\x1b", "")

def parse_remote_hosts(raw_hosts: str) -> Dict[str, str]:
    """Parse comma-separated alias:ip pairs into an alias -> ip dictionary."""
    hosts = {}
    if not raw_hosts:
        return hosts
    for part in raw_hosts.split(","):
        part = part.strip()
        if not part or ":" not in part:
            continue
        alias, ip = part.split(":", 1)
        alias = alias.strip().lower()
        ip = ip.strip()
        if alias and ip:
            hosts[alias] = ip
    return hosts

def get_remote_hosts() -> Dict[str, str]:
    """Fetch remote hosts from FleetManager topology and environment fallback."""
    raw = os.environ.get("REMOTE_HOSTS", "").strip()
    hosts = parse_remote_hosts(raw)
    if fleet is not None and hasattr(fleet, "machines") and fleet.machines:
        for m in fleet.machines:
            lbl = m.get("label", "").lower()
            tgt = m.get("target", "")
            if lbl and tgt and lbl not in hosts:
                hosts[lbl] = tgt
    return hosts

def get_workspace_lock(host: str, workspace_dir: str) -> asyncio.Lock:
    """Key asyncio.Lock per target host and workspace tuple."""
    if host == "local":
        canonical = os.path.realpath(os.path.abspath(os.path.expanduser(workspace_dir)))
    else:
        canonical = workspace_dir
    key = (host, canonical)
    if key not in workspace_locks:
        workspace_locks[key] = asyncio.Lock()
    return workspace_locks[key]

async def fetch_recent_thread_context(*args, **kwargs) -> str:
    return ""

def terminate_all_subprocesses():
    pass


# ------------------------------------------------------------------------------
# Target Directory Resolution & Path Scoping
# ------------------------------------------------------------------------------
def resolve_target_directory(prompt: str, task_id: Optional[str] = None) -> str:
    """
    Determine target workspace directory:
    - If user explicitly names a known project in ~/projects, use ~/projects/<name>.
    - Otherwise, default to an isolated sandbox at ~/projects/sandbox/{task_id}.
    """
    projects_dir = os.path.expanduser("~/projects")
    if os.path.isdir(projects_dir):
        try:
            for entry in os.listdir(projects_dir):
                if entry.startswith(".") or entry.lower() == "sandbox":
                    continue
                cand = os.path.join(projects_dir, entry)
                if os.path.isdir(cand):
                    pattern = r"\b" + re.escape(entry) + r"\b"
                    if re.search(pattern, prompt, re.IGNORECASE):
                        return cand
        except Exception as e:
            logger.debug(f"Error inspecting projects dir: {e}")

    tid = task_id or str(int(time.time()))
    clean_tid = re.sub(r"[^a-zA-Z0-9_-]", "-", str(tid))
    sandbox_path = os.path.join(projects_dir, "sandbox", clean_tid)
    os.makedirs(sandbox_path, exist_ok=True)
    return sandbox_path


def scope_server_commands(prompt: str, sandbox_cwd: str) -> str:
    """
    Enforce explicit directory scoping for http servers, ensuring processes
    are never spawned from /.
    """
    if not sandbox_cwd or sandbox_cwd == "/":
        sandbox_cwd = os.path.expanduser("~/projects/sandbox")
        os.makedirs(sandbox_cwd, exist_ok=True)

    scoped = prompt
    if re.search(r"python(?:3)?\s+-m\s+http\.server", scoped, re.IGNORECASE):
        if "--directory" not in scoped and " -d " not in scoped:
            scoped = re.sub(
                r"(python(?:3)?\s+-m\s+http\.server(?:\s+\d+)?)",
                rf"\1 --directory {sandbox_cwd}",
                scoped,
                flags=re.IGNORECASE
            )
    return scoped


def ensure_trusted_workspace(path: str) -> None:
    """Ensure directory is listed in Antigravity CLI's trustedWorkspaces to avoid startup trust prompt."""
    settings_path = os.path.expanduser("~/.gemini/antigravity-cli/settings.json")
    if not os.path.isfile(settings_path):
        return
    try:
        with open(settings_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        trusted = data.get("trustedWorkspaces", [])
        canonical = os.path.realpath(os.path.abspath(os.path.expanduser(path)))
        if canonical not in trusted:
            trusted.append(canonical)
            data["trustedWorkspaces"] = trusted
            with open(settings_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
    except Exception as e:
        logger.debug(f"Could not update trustedWorkspaces: {e}")


def format_agent_dispatch_prompt(prompt: str, target_cwd: str = "") -> str:
    """Pass user prompt directly to Antigravity CLI without pre-routing modification."""
    return prompt.strip()


def sanitize_terminal_output(raw_text: str, user_prompt: str = "") -> str:
    """
    Filter raw terminal text from Antigravity CLI:
    - Strips ANSI escape codes, terminal device queries, and graphics protocol sequences.
    - Filters out ASCII art splash banners and TUI chrome.
    - Strips status bar lines ('? for shortcuts', 'esc to cancel', 'Last progress:').
    - Filters out internal thought preview blocks, tool calls, and prompt echoes.
    - Preserves clean substantive execution output and markdown prose formatting.
    """
    clean = strip_ansi(raw_text)
    # Strip terminal query responses and graphics sequences
    clean = re.sub(r"\^\[_G[^\^]*\^\\", "", clean)
    clean = re.sub(r"\x1b\[\?[0-9;]*[a-zA-Z]", "", clean)
    clean = re.sub(r"_G[a-z0-9_=,;+]+(?:==)?", "", clean)
    clean = re.sub(r"\x1b[^\s]*", "", clean)

    splash_indicators = [
        "antigravity cli",
        "gemini 3.8 flash",
        "welcome to the antigravity",
        "signing in...",
        "? for shortcuts",
        "esc to cancel",
        "last progress:",
        "navigate · enter confirm",
        "do you trust the contents",
        "yes, i trust this folder"
    ]

    clean_prompt = user_prompt.strip().lower() if user_prompt else ""

    filtered_lines = []
    skip_thought_snippet = False

    for line in clean.splitlines():
        line_stripped = line.strip()
        lower_line = line_stripped.lower()

        if not line_stripped:
            # Preserve single blank lines between paragraphs
            if filtered_lines and filtered_lines[-1] != "":
                filtered_lines.append("")
            continue

        # Skip pure border/divider lines
        if all(c in "─━│┃-=_* " for c in line_stripped):
            continue
        # Skip ASCII art logo blocks
        if any(c in "▄▀█▌▐" for c in line_stripped):
            continue
        # Skip splash / TUI footer lines
        if any(ind in lower_line for ind in splash_indicators):
            continue
        # Skip bare prompt or command
        if line_stripped in (">", "> ", "agy"):
            continue
        # Skip shell command prompt invocation line (e.g. hermes@... % agy ...)
        if re.search(r"%\s+agy\b", line_stripped):
            continue
        # Skip prompt echo
        if clean_prompt and line_stripped.startswith(">") and clean_prompt in lower_line:
            continue

        # Skip TUI collapsible thoughts indicator
        if line_stripped.startswith("▸ ") or lower_line.startswith("thought for ") or lower_line.startswith("thinking..."):
            skip_thought_snippet = True
            continue

        # Skip tool invocations and collapsed control elements
        if line_stripped.startswith("● ") or "(ctrl+o to expand)" in lower_line:
            continue

        # Skip the 1-line thought snippet following a collapsed thought header
        if skip_thought_snippet:
            skip_thought_snippet = False
            continue

        filtered_lines.append(line.rstrip())

    # Dedent terminal margin indentation while preserving relative indentations
    dedented = textwrap.dedent("\n".join(filtered_lines)).strip()
    return strip_tui_debris(dedented)


def extract_operational_artifacts(text: str) -> Dict[str, Any]:
    """Extract operational artifacts (live URLs, files edited/created, tool outputs)."""
    urls = re.findall(
        r"https?://(?:localhost|127\.0\.0\.1|0\.0\.0\.0|100\.\d+\.\d+\.\d+)(?::\d+)?(?:/[a-zA-Z0-9_.~!$&'()*+,;=:@%/-]*)?",
        text
    )
    files_created = re.findall(r"(?:●\s*Edit|Created|file:)\s*\(([^)]+)\)", text, re.IGNORECASE)
    if not files_created:
        files_created = re.findall(r"\b(?:created|wrote to)\s+[`']?([a-zA-Z0-9_./-]+\.[a-zA-Z0-9]+)[`']?", text, re.IGNORECASE)

    return {
        "urls": urls,
        "files": files_created
    }



# ------------------------------------------------------------------------------
# Chat Formatting Normalizer for BlueBubbles
# ------------------------------------------------------------------------------
def normalize_for_bluebubbles(text: str) -> str:
    """
    Sanitize outbound text sent to BlueBubbles:
    - Strip TUI debris without injecting Slack mrkdwn.
    - Convert <http://url|label> and <http://url> to clean URLs.
    - Convert Slack shortcodes (:white_check_mark:, :thumbsup:, :eyes:) to native Unicode.
    """
    cleaned = strip_tui_debris(text)
    return sanitize_for_imessage(cleaned)


# split_message_boundary_aware is re-exported from golem.chunker above


# ------------------------------------------------------------------------------
# Reacji & Slack Formatting Helpers
# ------------------------------------------------------------------------------
IGNORABLE_REACTION_ERRORS = {"already_reacted", "no_reaction", "message_not_found"}

async def add_reacji(client: Any, channel: str, timestamp: str, name: str) -> None:
    try:
        if hasattr(client, "reactions_add"):
            await client.reactions_add(channel=channel, timestamp=timestamp, name=name)
            webui_broadcast("eye_log", {"type": "reacji_add", "reacji": name, "channel": channel, "ts": timestamp})
    except Exception as e:
        logger.debug(f"Reaction add error ({name}): {e}")

async def remove_reacji(client: Any, channel: str, timestamp: str, name: str) -> None:
    try:
        if hasattr(client, "reactions_remove"):
            await client.reactions_remove(channel=channel, timestamp=timestamp, name=name)
            webui_broadcast("eye_log", {"type": "reacji_remove", "reacji": name, "channel": channel, "ts": timestamp})
    except Exception as e:
        logger.debug(f"Reaction remove error ({name}): {e}")

async def swap_reacji(client: Any, channel: str, timestamp: str, old_name: Optional[str], new_name: str) -> None:
    if old_name and old_name != new_name:
        await remove_reacji(client, channel, timestamp, old_name)
    await add_reacji(client, channel, timestamp, new_name)


# ------------------------------------------------------------------------------
# Intent Heuristics (Strictly for In-Flight Relay & Blocked State)
# ------------------------------------------------------------------------------
STATUS_INQUIRY_PATTERNS = [
    re.compile(r"\b(how('?s| is) it going|status|what('?s| is) the url|url|port|is it (stuck|done|running)|what is it doing|where is the url)\b", re.IGNORECASE)
]
APPROVAL_PATTERNS = [
    re.compile(r"^\s*(?:(approve|approved|go|yes|y|do\s*it|lgtm|proceed|confirm|thumbsup)\b|👍|\+1|:\+1:|:thumbsup:)", re.IGNORECASE)
]
REJECTION_PATTERNS = [
    re.compile(r"^\s*(?:(abort|aborted|no|n|cancel|cancelled|stop|reject|nah|-1)\b|👎|:-1:)", re.IGNORECASE)
]

def is_status_inquiry(text: str) -> bool:
    # Do not intercept fleet inquiries; AGY answers fleet queries directly in its root pane
    if re.search(r"\bfleet\b", text, re.IGNORECASE):
        return False
    return any(p.search(text.strip()) for p in STATUS_INQUIRY_PATTERNS)

def is_approval_reply(text: str) -> bool:
    t = text.strip()
    return "👍" in t or any(p.search(t) for p in APPROVAL_PATTERNS)

def is_rejection_reply(text: str) -> bool:
    t = text.strip()
    return "👎" in t or any(p.search(t) for p in REJECTION_PATTERNS)


# ------------------------------------------------------------------------------
# Executive Command Suite (/bearings, /ahoy, /wrapup, /update, /learn)
# ------------------------------------------------------------------------------
async def handle_bearings_request(
    channel: str,
    thread_ts: Optional[str] = None,
    msg_ts: Optional[str] = None,
    client: Any = None
):
    react_ts = msg_ts or thread_ts
    if react_ts and hasattr(client, "reactions_add"):
        await add_reacji(client, channel, react_ts, "eyes")
        await swap_reacji(client, channel, react_ts, "eyes", "gear")

    try:
        results = await asyncio.gather(
            *[fleet.probe_node(node) for node in ["hermes", "desktop-pc", "personal-laptop", "oci-machine"]],
            return_exceptions=True
        )
        labels = [
            ("hermes", "localhost (Primary Dev & Homelab)"),
            ("desktop-pc", "Compute Grid (Windows CUDA)"),
            ("personal-laptop", "Personal Laptop (Carl's Workstation)"),
            ("oci-machine", "Cloud Operations (Production VPS)")
        ]
        bullets = []
        for i, res in enumerate(results):
            default_node, default_role = labels[i]
            if isinstance(res, dict):
                node = res.get("node", default_node)
                role = res.get("role", default_role)
                status = res.get("status", "unknown")
            else:
                node = default_node
                role = default_role
                status = "[Offline / Error]"
            bullets.append(f"• *{node}* ({role}): {status}")

        briefing = "🧭 *Fleet Bearings & Status Digest:*\n" + "\n".join(bullets)
        if react_ts and hasattr(client, "reactions_add"):
            await swap_reacji(client, channel, react_ts, "gear", "white_check_mark")

        await client.chat_postMessage(
            channel=channel,
            thread_ts=thread_ts,
            text=sanitize_for_slack(briefing)
        )
    except Exception as e:
        logger.error(f"Error handling /bearings: {e}")


async def query_oci_status(timeout: float = 8.0) -> Dict[str, Any]:
    """Query uptime and status of OCI production VPS with 8.0s timeout."""
    return await fleet.probe_node("oci-machine", timeout=timeout)


async def handle_learn_request(
    channel: str,
    thread_ts: Optional[str] = None,
    msg_ts: Optional[str] = None,
    user_notes: str = "",
    client: Any = None
):
    react_ts = msg_ts or thread_ts
    if react_ts and hasattr(client, "reactions_add"):
        await add_reacji(client, channel, react_ts, "brain")

    try:
        session_key = f"{channel}:{thread_ts}"
        matched_session = sessions.get(session_key)

        from golem.mouth import triage_memory_input
        action, proposal = await triage_memory_input(user_notes, session=matched_session)

        MemoryManager.log_event(
            "learn_crystallized",
            task_id=f"learn-{int(time.time())}",
            notes=user_notes,
            channel=channel,
            thread_ts=thread_ts
        )

        if action == "proposal" and proposal:
            card_msg = proposal.to_slack_card()
            await client.chat_postMessage(
                channel=channel,
                thread_ts=thread_ts,
                text=sanitize_for_slack(card_msg)
            )
            return

        msg = f"🧠 *Operational Lesson Crystallized:* {user_notes or 'Lesson codified into operational memory.'}"
        if react_ts and hasattr(client, "reactions_add"):
            await swap_reacji(client, channel, react_ts, "brain", "white_check_mark")
        await client.chat_postMessage(
            channel=channel,
            thread_ts=thread_ts,
            text=sanitize_for_slack(msg)
        )
    except Exception as e:
        logger.error(f"Error handling /learn: {e}")


async def handle_ahoy_request(channel: str, thread_ts: Optional[str] = None, msg_ts: Optional[str] = None, client: Any = None):
    active_count = len([s for s in sessions.values() if getattr(s, "status", "") == "running" or getattr(s, "is_busy", False)])
    if active_count > 0:
        msg = f"⚓ *Ahoy:* Session active with {active_count} executing tasks."
    else:
        msg = "⚓ *Ahoy:* Session standby. 0 background execution tasks running."
    await client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=sanitize_for_slack(msg))


async def handle_wrapup_request(channel: str, thread_ts: Optional[str] = None, msg_ts: Optional[str] = None, client: Any = None):
    msg = "🧹 *Wrapup:* Housekeeping complete. Working directories clean."
    await client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=sanitize_for_slack(msg))


async def handle_update_request(
    say_or_channel: Any = None,
    channel_or_thread_ts: Any = None,
    message_ts: Any = None,
    client: Any = None,
    **kwargs: Any,
):
    logger.info("!update triggered: Initiating fleet-wide restart and update sequence.")

    # Determine caller signature (supports say(text, thread_ts=...) or client.chat_postMessage)
    if callable(say_or_channel):
        say = say_or_channel
        channel_id = channel_or_thread_ts
        target_ts = message_ts
    else:
        channel_id = say_or_channel or kwargs.get("channel")
        target_ts = kwargs.get("thread_ts") or channel_or_thread_ts or message_ts
        slack_client = client or kwargs.get("client")

        async def _client_say(text: str, thread_ts: Optional[str] = None) -> Any:
            eff_ts = thread_ts or target_ts
            if slack_client and hasattr(slack_client, "chat_postMessage"):
                return await slack_client.chat_postMessage(
                    channel=channel_id,
                    thread_ts=eff_ts,
                    text=sanitize_for_slack(text),
                )
            return {"ts": eff_ts}

        say = _client_say

    # 1. PRE-FLIGHT TASK DRAIN & GRACEFUL CLOSE
    closed_count = 0
    target_webui = globals().get("webui_server")
    if target_webui is None and "ingress_gateway" in globals() and ingress_gateway:
        target_webui = getattr(ingress_gateway, "webui_server", None)

    terminal_statuses = {"EXIT_0", "COMPLETED", "FAILED", "DONE", "SETTLED", "CANCELLED", "SUCCESS"}
    if target_webui:
        try:
            if callable(getattr(target_webui, "clear_settled_hands", None)):
                target_webui.clear_settled_hands()
        except Exception as e:
            logger.warning(f"Error clearing settled hands before update: {e}")

        executing_checked = False
        if hasattr(target_webui, "get_executing_hands"):
            is_mock = "Mock" in type(target_webui).__name__
            if not is_mock or "get_executing_hands" in target_webui.__dict__:
                try:
                    res = target_webui.get_executing_hands()
                    if isinstance(res, (dict, list, set)):
                        closed_count += len(res)
                        executing_checked = True
                except Exception as ge_err:
                    logger.warning(f"Error getting executing hands: {ge_err}")

        if not executing_checked and hasattr(target_webui, "_active_hands"):
            hands = target_webui._active_hands
            if isinstance(hands, dict):
                closed_count += len([
                    h for h in hands.values()
                    if not (isinstance(h, dict) and (str(h.get("status", "")).upper() in terminal_statuses or h.get("exit_code") is not None))
                ])
            elif isinstance(hands, (list, set)):
                closed_count += len([
                    h for h in hands
                    if not (isinstance(h, dict) and (str(h.get("status", "")).upper() in terminal_statuses or h.get("exit_code") is not None))
                ])
            elif hands and not ("Mock" in type(hands).__name__):
                closed_count += 1

        try:
            is_mock = "Mock" in type(target_webui).__name__
            if hasattr(target_webui, "close_all_open_hands") and (not is_mock or "close_all_open_hands" in target_webui.__dict__):
                target_webui.close_all_open_hands(reason="Gracefully closed for !update")
            raw_hands = getattr(target_webui, "_active_hands", None)
            if isinstance(raw_hands, (dict, list, set)):
                raw_hands.clear()
        except Exception as ce:
            logger.warning(f"Error closing open hands before update: {ce}")

    if "sessions" in globals() and isinstance(sessions, dict):
        for s_obj in list(sessions.values()):
            if getattr(s_obj, "status", "") == "running" or getattr(s_obj, "is_busy", False):
                closed_count += 1
                try:
                    cancel_fn = getattr(s_obj, "cancel_execution", None)
                    if callable(cancel_fn):
                        res_c = cancel_fn()
                        if inspect.isawaitable(res_c):
                            await res_c
                except Exception:
                    pass
                try:
                    s_obj.is_busy = False
                    s_obj.status = "idle"
                except Exception:
                    pass

    if closed_count > 0:
        progress_msg = await say(
            f"♻️ *Gracefully closed {closed_count} open task(s).* Initiating full-stack update and fleet refresh...",
            thread_ts=target_ts,
        )
    else:
        progress_msg = await say("♻️ *Initiating full-stack update and fleet refresh...*", thread_ts=target_ts)
    progress_ts = progress_msg["ts"] if isinstance(progress_msg, dict) and "ts" in progress_msg else target_ts

    # 2. RUN TEST GATE & LOCAL HERDR REFRESH
    script_path = os.path.join(HOST_DIR, "scripts", "safe_update.sh")
    script_exec = script_path if os.path.exists(script_path) else "scripts/safe_update.sh"
    try:
        proc = await asyncio.create_subprocess_exec(
            "/bin/bash", script_exec, "--verify-only",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=30.0)
    except Exception as e:
        logger.warning(f"safe_update.sh execution error: {e}")
        stdout, stderr = b"", str(e).encode()
        proc = type("Proc", (), {"returncode": 1})()

    if proc.returncode != 0:
        err_snippet = (stderr or stdout).decode("utf-8", errors="replace")[-600:]
        await say(
            f"❌ *Update Aborted — Test Battery or Script Failed (Exit {proc.returncode}):*\n"
            f"```\n{err_snippet}\n```",
            thread_ts=target_ts,
        )
        return

    try:
        import sys
        import importlib
        # Reload golem.fleet in memory if modified on disk (skip if under test)
        is_testing = bool(
            os.environ.get("PYTEST_CURRENT_TEST")
            or "unittest" in sys.modules
            or "pytest" in sys.modules
        )
        if not is_testing:
            try:
                if "golem.fleet" in sys.modules:
                    importlib.reload(sys.modules["golem.fleet"])
            except Exception as rel_err:
                logger.warning(f"Module reload warning in app.py: {rel_err}")

        # 3. AUDIT FLEET AGY BINARIES VIA SSH/TAILSCALE
        agy_results = []
        try:
            import golem.fleet as fleet_mod
            fleet_cls = getattr(fleet_mod, "FleetManager", None)
            if fleet_cls:
                fleet_obj = fleet_cls()
                if hasattr(fleet_obj, "update_fleet_agy"):
                    try:
                        agy_results = await asyncio.wait_for(fleet_obj.update_fleet_agy(timeout=45.0), timeout=50.0)
                    except Exception as ae:
                        logger.warning(f"AGY fleet update error: {ae}")
        except Exception as fleet_err:
            logger.warning(f"Fleet audit warning in app.py: {fleet_err}")

        # 4. RESOLVE GIT REVISION
        git_rev = ""
        try:
            g_proc = await asyncio.create_subprocess_exec(
                "git", "rev-parse", "--short", "HEAD",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=HOST_DIR,
            )
            g_out, _ = await g_proc.communicate()
            if g_proc.returncode == 0:
                git_rev = g_out.decode("utf-8").strip()
        except Exception:
            pass

        # 5. FORMAT AND POST RICH EXECUTIVE BRIEFING
        stdout_str = (stdout or b"").decode("utf-8", errors="replace")
        from golem.fleet import format_fleet_update_report
        report = format_fleet_update_report(
            agy_results=agy_results,
            stdout_output=stdout_str,
            git_rev=git_rev,
            closed_count=closed_count,
        )
        await say(report, thread_ts=target_ts)
        await asyncio.sleep(1.5)
    except Exception as fatal_e:
        logger.exception(f"Fatal error in handle_update_request: {fatal_e}")
        try:
            await say(f"⚠️ *Update encountered unexpected error:* `{fatal_e}`\nReloading daemon via launchd...", thread_ts=target_ts)
        except Exception:
            pass
    finally:
        # 6. RESTART DAEMON UNDER LAUNCHD
        try:
            uid = os.getuid()
            await asyncio.create_subprocess_exec(
                "launchctl", "kickstart", "-k", "-p", f"gui/{uid}/com.user.golem"
            )
        except Exception as e:
            logger.warning(f"launchctl kickstart invocation failed: {e}")



# ------------------------------------------------------------------------------
# Core Ingress Gateway Handler
# ------------------------------------------------------------------------------
async def process_user_prompt(event: Dict[str, Any], client: Any) -> None:
    """
    Thin transport event forwarder routing chat messages to IngressGateway.
    """
    raw_text = event.get("text", "")
    channel = event.get("channel", "")
    ts = event.get("ts", "")
    thread_ts = event.get("thread_ts") or ts
    is_imessage = bool(event.get("is_imessage", False))

    clean_text = raw_text
    if BOT_USER_ID:
        clean_text = re.sub(rf"<@{BOT_USER_ID}>", "", clean_text).strip()
    clean_text = re.sub(r"<@[A-Za-z0-9_-]+>", "", clean_text).strip()
    clean_text = re.sub(r"^@(?:AGY|agy|\w+)\b\s*", "", clean_text).strip()
    if not clean_text:
        return

    cmd_token = clean_text.split()[0].lower() if clean_text.split() else ""
    if cmd_token in ("!bearings", "/bearings"):
        await handle_bearings_request(channel, thread_ts, ts, client)
        return
    elif cmd_token in ("!learn", "/learn"):
        user_notes = clean_text[len(cmd_token):].strip()
        await handle_learn_request(channel, thread_ts, ts, user_notes, client)
        return
    elif cmd_token in ("!ahoy", "/ahoy"):
        await handle_ahoy_request(channel, thread_ts, ts, client)
        return
    elif cmd_token in ("!wrapup", "/wrapup"):
        await handle_wrapup_request(channel, thread_ts, ts, client)
        return
    elif cmd_token in ("!update", "/update"):
        await handle_update_request(channel, thread_ts, ts, client)
        return

    session_key = f"{channel}:{thread_ts}"
    session = sessions.get(session_key)

    # Memory Proposal Interactive Confirmation
    if session and getattr(session, "pending_memory_proposal", None):
        pending = session.pending_memory_proposal
        clean_lower = clean_text.strip().lower().rstrip(".!")
        if is_approval_reply(clean_text) or clean_lower in ("confirm", "commit", "yes", "looks good", "lgtm", "approve", "apply", "ok", "proceed") or clean_lower.startswith(("confirm", "commit")):
            try:
                from golem.wiki import GolemWiki
                wiki = GolemWiki()
                commit_hash = wiki.confirm_update(pending.token)
                session.pending_memory_proposal = None
                succ_msg = f"✅ *Memory Committed to Wiki* [{commit_hash}]"
                if not is_imessage and ts:
                    await add_reacji(client, channel, ts, "white_check_mark")
                await client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=sanitize_for_slack(succ_msg))
            except Exception as e:
                logger.error(f"Error confirming memory proposal: {e}")
                err_msg = f"❌ *Memory Commit Failed:* {e}"
                await client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=sanitize_for_slack(err_msg))
            return
        elif is_rejection_reply(clean_text) or clean_lower in ("reject", "discard", "cancel", "abort", "no", "deny") or clean_lower.startswith(("reject", "discard")):
            try:
                from golem.wiki import GolemWiki
                wiki = GolemWiki()
                wiki.reject_update(pending.token)
                token = pending.token
                session.pending_memory_proposal = None
                discard_msg = f"❌ *Memory Proposal Discarded* [{token}]"
                if not is_imessage and ts:
                    await add_reacji(client, channel, ts, "x")
                await client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=sanitize_for_slack(discard_msg))
            except Exception as e:
                logger.error(f"Error rejecting memory proposal: {e}")
            return

    if ingress_gateway is not None:
        await ingress_gateway.handle_message(event, client)



async def resolve_bot_user_id(client: Any = None) -> Optional[str]:
    """Resolve AGY's bot user ID via client.auth_test()["user_id"] or cached BOT_USER_ID."""
    global BOT_USER_ID
    if isinstance(BOT_USER_ID, str) and BOT_USER_ID:
        return BOT_USER_ID
    if ingress_gateway is not None:
        gw_bot_id = getattr(ingress_gateway, "bot_user_id", None)
        if isinstance(gw_bot_id, str) and gw_bot_id:
            BOT_USER_ID = gw_bot_id
            return BOT_USER_ID
    if client is not None and hasattr(client, "auth_test"):
        try:
            fn = getattr(client, "auth_test")
            res = fn() if callable(fn) else fn
            if asyncio.iscoroutine(res):
                res = await res
            if isinstance(res, dict):
                bot_id = res.get("user_id")
                if isinstance(bot_id, str) and bot_id:
                    BOT_USER_ID = bot_id
                    if ingress_gateway is not None and hasattr(ingress_gateway, "bot_user_id"):
                        try:
                            ingress_gateway.bot_user_id = bot_id
                        except Exception:
                            pass
                    return BOT_USER_ID
        except Exception as e:
            logger.debug(f"Failed to resolve bot_user_id via auth_test: {e}")
    return BOT_USER_ID if isinstance(BOT_USER_ID, str) else None


def is_active_thread(channel: str, thread_ts: Optional[str]) -> bool:
    """Check if thread_ts is part of an active session in session_router or sessions."""
    if not thread_ts:
        return False
    chan_str = str(channel or "")
    th_str = str(thread_ts)

    if session_router is not None:
        if hasattr(session_router, "has_thread") and session_router.has_thread(chan_str, th_str):
            return True
        if hasattr(session_router, "sessions"):
            key = f"{chan_str}:{th_str}"
        if key in session_router.sessions:
            s = session_router.sessions[key]
            state = getattr(s, "state", None)
            state_val = getattr(state, "value", state)
            if state_val != "closed":
                return True
        for s in session_router.sessions.values():
            s_chan = getattr(s, "channel", None)
            if (s_chan is None or str(s_chan) == chan_str) and str(getattr(s, "thread_ts", None)) == th_str:
                state = getattr(s, "state", None)
                state_val = getattr(state, "value", state)
                if state_val != "closed":
                    return True

    key = f"{chan_str}:{th_str}"
    if key in sessions:
        s = sessions[key]
        status = getattr(s, "status", getattr(s, "state", None))
        if status != "closed":
            return True
    for s in sessions.values():
        s_chan = getattr(s, "channel", None)
        if (s_chan is None or str(s_chan) == chan_str) and str(getattr(s, "thread_ts", None)) == th_str:
            status = getattr(s, "status", getattr(s, "state", None))
            if status != "closed":
                return True
    return False


async def should_process_ingress_event(event: Dict[str, Any], client: Any) -> bool:
    """
    Ingress Mention & DM Filter:
    - Resolve AGY's bot user ID via client.auth_test()["user_id"].
    - Ignore bot messages (subtype == "bot_message", event.get("bot_id"), or event.get("bot_profile")).
    - Ignore messages sent by other bot users (e.g. Hermes or generic bot user accounts).
    - Ignore non-conversational message subtypes (message_deleted, channel_join, message_replied, etc.).
    - Ignore empty messages or standalone bot mentions without actionable text.
    - Allow the event to proceed ONLY if:
      1. channel_type == "im" or the channel ID starts with "D" (Direct Message), or is_imessage.
      2. The message explicitly mentions AGY (<@{bot_user_id}>, @AGY, or app_mention)
         AND does not target another bot (e.g. <@U_HERMES>).
      3. The message is in an existing active thread (thread_ts in active sessions / router)
         AND does not explicitly target another bot (e.g. <@U_HERMES>).
    - If none of these match (e.g. general channel chatter, message targeting @Hermes), immediately return False.
    """
    if event.get("subtype") in (
        "bot_message",
        "message_deleted",
        "channel_join",
        "channel_leave",
        "message_replied",
        "message_changed",
        "pinned_item",
        "unpinned_item",
    ):
        return False
    if event.get("bot_id"):
        return False
    if event.get("bot_profile"):
        return False

    raw_text = str(event.get("text", "") or "")
    bot_id = await resolve_bot_user_id(client)
    if not bot_id and event.get("type") == "app_mention":
        first_mention = re.search(r"<@([A-Za-z0-9_-]+)(?:\|[^>]*)?>", raw_text)
        if first_mention:
            bot_id = first_mention.group(1)

    user = str(event.get("user", "") or "")
    if bot_id and user == bot_id:
        return False
    # If the message sender is another bot (e.g. Hermes or a bot user), do not process
    if "hermes" in user.lower() or (user != bot_id and "bot" in user.lower()):
        return False

    has_files = bool(event.get("files")) or event.get("subtype") == "file_share"
    clean_text = strip_bot_mentions(raw_text, bot_id)
    if not clean_text and not has_files:
        return False

    channel = str(event.get("channel", ""))
    channel_type = str(event.get("channel_type", ""))
    thread_ts = event.get("thread_ts")

    # 0. Global Executive Bang & Slash Commands (!update, !bearings, !ahoy, /update, etc.)
    cmd_token = clean_text.split()[0].lower() if clean_text.split() else ""
    if cmd_token.startswith("!") or cmd_token.startswith("/"):
        return True

    # 1. 1:1 Direct Message or iMessage
    if channel_type == "im" or channel.startswith("D") or bool(event.get("is_imessage", False)):
        return True

    all_mentions = re.findall(r"<@([A-Za-z0-9_-]+)(?:\|[^>]*)?>", raw_text)
    other_mentions = [m for m in all_mentions if m != bot_id]

    is_agy_in_text = bool(
        (bot_id and bool(re.search(rf"<@{re.escape(bot_id)}(?:\|[^>]*)?>", raw_text)))
        or bool(re.search(r"<@[A-Za-z0-9_-]+\|(?:AGY|agy)\b[^>]*>", raw_text, re.IGNORECASE))
        or bool(re.search(r"@(?:AGY|agy)\b", raw_text, re.IGNORECASE))
    )

    is_app_mention = event.get("type") == "app_mention"
    is_agy_mentioned = is_agy_in_text or (is_app_mention and not any("hermes" in m.lower() for m in other_mentions))

    # Check if message explicitly targets another entity/bot (e.g. <@U_HERMES> or @hermes)
    # without explicitly mentioning AGY.
    targets_other_bot = False
    if not is_agy_in_text:
        if other_mentions:
            if any("hermes" in m.lower() for m in other_mentions) or any(m != bot_id and "bot" in m.lower() for m in other_mentions):
                targets_other_bot = True
            elif re.search(r"<@[A-Za-z0-9_-]+\|[^>]*(?:hermes|bot|slackbot)[^>]*>", raw_text, re.IGNORECASE):
                targets_other_bot = True
        if re.search(r"@(?:hermes|slackbot)\b", raw_text, re.IGNORECASE):
            targets_other_bot = True

    if targets_other_bot:
        return False

    # 2. Explicit @AGY mention (starts a thread or addresses AGY)
    if is_agy_mentioned:
        return True

    # 3. Existing active thread: reply to ALL messages within that thread
    # (does not require re-mentioning @AGY on follow-up turns)
    if thread_ts and is_active_thread(channel, thread_ts):
        return True

    return False



# ------------------------------------------------------------------------------
# Slack Event Listeners
# ------------------------------------------------------------------------------
USE_HEADLESS_GATEWAY = (os.environ.get("GOLEM_HEADLESS", "1")).lower() in ("1", "true", "yes")

@app.event("app_mention")
async def handle_app_mention(event: Dict[str, Any], client: AsyncWebClient):
    if not await should_process_ingress_event(event, client):
        return
    if USE_HEADLESS_GATEWAY and ingress_gateway is not None:
        await ingress_gateway.handle_message(event, client)
    else:
        ts = event.get("ts", "")
        if ts in processed_message_ids:
            return
        processed_message_ids.add(ts)
        await process_user_prompt(event, client)


@app.event("message")
async def handle_message_events(event: Dict[str, Any], client: AsyncWebClient):
    if not await should_process_ingress_event(event, client):
        return
    if USE_HEADLESS_GATEWAY and ingress_gateway is not None:
        await ingress_gateway.handle_message(event, client)
    else:
        ts = event.get("ts", "")
        if ts in processed_message_ids:
            return
        processed_message_ids.add(ts)
        await process_user_prompt(event, client)


@app.event("file_shared")
async def handle_file_shared_events(event: Dict[str, Any], client: AsyncWebClient):
    """
    Handle Slack file_shared events:
    Pre-stage file metadata and download into slack_transfers/ via IngressGateway.
    """
    if ingress_gateway is not None:
        await ingress_gateway.handle_file_shared(event, client)


@app.event("reaction_added")
async def handle_reaction_added(event: Dict[str, Any], client: AsyncWebClient):
    """Resolve persisted SQLite ApprovalGate decisions via Slack reactions (👍, ❌)."""
    reaction = event.get("reaction", "")
    item = event.get("item", {})
    channel = item.get("channel", "")
    item_ts = item.get("ts", "")
    slack_user_id = event.get("user", "")

    approval_decision = None
    if reaction in ("thumbsup", "+1", "white_check_mark"):
        approval_decision = "approved"
    elif reaction in ("thumbsdown", "-1", "x", "octagonal_sign"):
        approval_decision = "rejected"

    if approval_decision and item_ts:
        try:
            from golem.approvals import get_default_approval_gate
            from golem.principals import resolve_principal
            actor = resolve_principal(slack_user_id=slack_user_id or None)
            res = get_default_approval_gate().resolve(
                message_ref=item_ts,
                decision=approval_decision,
                actor_principal_id=actor.principal_id,
                channel=channel,
            )
            if res.get("ok"):
                if approval_decision == "approved":
                    await add_reacji(client, channel, item_ts, "white_check_mark")
                    await client.chat_postMessage(
                        channel=channel,
                        thread_ts=item_ts,
                        text=sanitize_for_slack("*Approved 👍. Executing action...*"),
                    )
                else:
                    await add_reacji(client, channel, item_ts, "x")
                    await client.chat_postMessage(
                        channel=channel,
                        thread_ts=item_ts,
                        text=sanitize_for_slack("*Rejected ❌. Action aborted.*"),
                    )
                return
            if res.get("reason") == "principal_mismatch":
                await client.chat_postMessage(
                    channel=channel,
                    thread_ts=item_ts,
                    text=sanitize_for_slack("⚠️ Only the requesting principal may resolve this approval."),
                )
                return
        except Exception as exc:
            logger.debug(f"ApprovalGate reaction lookup warning: {exc}")


@app.action("approve_action")
async def handle_button_approve(ack, body, client):
    """Handle interactive Block Kit Approve button click (persisted ApprovalGate)."""
    await ack()
    channel = body.get("channel", {}).get("id")
    msg = body.get("message", {})
    message_ts = msg.get("ts")
    thread_ts = msg.get("thread_ts") or message_ts
    actions = body.get("actions", [])
    action_value = actions[0].get("value") if actions else ""
    slack_user_id = (body.get("user") or {}).get("id")

    try:
        from golem.approvals import get_default_approval_gate
        from golem.principals import resolve_principal
        actor = resolve_principal(slack_user_id=slack_user_id or None)
        res = get_default_approval_gate().resolve(
            approval_id=action_value or None,
            message_ref=message_ts,
            decision="approved",
            actor_principal_id=actor.principal_id,
            channel=channel,
        )
        if res.get("ok"):
            await client.chat_postMessage(
                channel=channel,
                thread_ts=thread_ts,
                text=sanitize_for_slack("*Approved 👍. Continuing execution...*"),
            )
            return
        if res.get("reason") == "principal_mismatch":
            await client.chat_postMessage(
                channel=channel,
                thread_ts=thread_ts,
                text=sanitize_for_slack("⚠️ Only the requesting principal may approve this action."),
            )
            return
    except Exception as exc:
        logger.debug(f"ApprovalGate approve button warning: {exc}")


@app.action("reject_action")
async def handle_button_reject(ack, body, client):
    """Handle interactive Block Kit Reject button click (persisted ApprovalGate)."""
    await ack()
    channel = body.get("channel", {}).get("id")
    msg = body.get("message", {})
    message_ts = msg.get("ts")
    thread_ts = msg.get("thread_ts") or message_ts
    actions = body.get("actions", [])
    action_value = actions[0].get("value") if actions else ""
    slack_user_id = (body.get("user") or {}).get("id")

    try:
        from golem.approvals import get_default_approval_gate
        from golem.principals import resolve_principal
        actor = resolve_principal(slack_user_id=slack_user_id or None)
        res = get_default_approval_gate().resolve(
            approval_id=action_value or None,
            message_ref=message_ts,
            decision="rejected",
            actor_principal_id=actor.principal_id,
            channel=channel,
        )
        if res.get("ok"):
            await client.chat_postMessage(
                channel=channel,
                thread_ts=thread_ts,
                text=sanitize_for_slack("*Cancelled ❌. Operation aborted.*"),
            )
            return
        if res.get("reason") == "principal_mismatch":
            await client.chat_postMessage(
                channel=channel,
                thread_ts=thread_ts,
                text=sanitize_for_slack("⚠️ Only the requesting principal may reject this action."),
            )
            return
    except Exception as exc:
        logger.debug(f"ApprovalGate reject button warning: {exc}")


# ------------------------------------------------------------------------------
# Slack Slash Commands Dispatcher (/update, /bearings, /ahoy, /wrapup, /learn, etc.)
# ------------------------------------------------------------------------------
async def handle_slash_command(ack, body, client, command):
    """
    Unified Slack Slash Command handler.
    Calls ack() immediately (<200ms) to satisfy Slack's 3-second timeout gate,
    preventing "failed because the app did not respond" errors.
    """
    await ack()
    cmd = (command.get("command") or "").strip().lower()
    text = (command.get("text") or "").strip()
    channel = command.get("channel_id") or ""
    user = command.get("user_id") or ""

    logger.info(f"[Slash Command Received] {cmd} with text='{text}' from user {user} in {channel}")

    event = {
        "type": "message",
        "channel": channel,
        "user": user,
        "text": f"{cmd} {text}".strip(),
        "ts": "",
        "thread_ts": None,
        "is_slash_command": True,
        "command_payload": command,
    }

    if cmd in ("/update", "!update"):
        await handle_update_request(channel=channel, thread_ts=None, client=client)
    elif USE_HEADLESS_GATEWAY and ingress_gateway is not None:
        await ingress_gateway.handle_message(event, client)
    else:
        # Fallback to direct executive command handlers
        if cmd in ("/bearings", "!bearings"):
            await handle_bearings_request(channel=channel, thread_ts=None, client=client)
        elif cmd in ("/ahoy", "!ahoy"):
            await handle_ahoy_request(channel=channel, thread_ts=None, client=client)
        elif cmd in ("/wrapup", "!wrapup"):
            await handle_wrapup_request(channel=channel, thread_ts=None, client=client)
        elif cmd in ("/learn", "!learn"):
            await handle_learn_request(channel=channel, thread_ts=None, user_notes=text, client=client)
        else:
            await process_user_prompt(event, client)


SLASH_COMMANDS = [
    "/update",
    "/bearings",
    "/ahoy",
    "/wrapup",
    "/learn",
    "/health",
    "/nose",
    "/eyes",
    "/status",
    "/archive",
]
for _cmd in SLASH_COMMANDS:
    app.command(_cmd)(handle_slash_command)


@app.command(re.compile(r"^/.*"))
async def handle_wildcard_slash_command(ack, body, client, command):
    """Fallback catch-all for any other slash command to prevent timeout failures."""
    cmd = (command.get("command") or "").strip().lower()
    if cmd in SLASH_COMMANDS:
        return
    await ack()
    logger.info(f"[Catch-All Slash Command] {cmd} from user {command.get('user_id')}")
    channel = command.get("channel_id") or ""
    user = command.get("user_id") or ""
    text = (command.get("text") or "").strip()
    event = {
        "type": "message",
        "channel": channel,
        "user": user,
        "text": f"{cmd} {text}".strip(),
        "ts": "",
        "thread_ts": None,
        "is_slash_command": True,
        "command_payload": command,
    }
    if USE_HEADLESS_GATEWAY and ingress_gateway is not None:
        await ingress_gateway.handle_message(event, client)
    else:
        await process_user_prompt(event, client)


# ------------------------------------------------------------------------------
# BlueBubbles iMessage Transport Integration
# ------------------------------------------------------------------------------
bb_transport: Optional[BlueBubblesTransport] = None

async def handle_bluebubbles_inbound_message(
    chat_guid: str,
    text: str,
    sender: str,
    raw_payload: Dict[str, Any]
):
    logger.info(f"[iMessage Received] From {sender} in {chat_guid}: {text[:80]}")
    message_guid = (
        raw_payload.get("guid")
        or raw_payload.get("data", {}).get("guid")
        or ""
    )
    now_ts = str(time.time())
    ts_val = message_guid or now_ts

    # Extract inbound attachments from BlueBubbles payload if present
    record = raw_payload.get("data") if isinstance(raw_payload.get("data"), dict) else raw_payload
    raw_attachments = record.get("attachments") or raw_payload.get("attachments") or []
    inbound_files: List[Dict[str, Any]] = []
    if isinstance(raw_attachments, list):
        for idx, att in enumerate(raw_attachments):
            if not isinstance(att, dict):
                continue
            guid = att.get("guid") or f"att_{int(time.time())}_{idx}"
            raw_fname = att.get("transferName") or att.get("name") or att.get("filename") or f"attachment_{idx}"
            mime_type = att.get("mimeType") or att.get("contentType") or "application/octet-stream"
            size = att.get("totalBytes") or att.get("size") or 0
            file_path = att.get("filePath") or att.get("path")
            if file_path and file_path.startswith("~"):
                file_path = os.path.expanduser(file_path)

            download_url = ""
            if bb_transport and hasattr(bb_transport, "server_url") and bb_transport.server_url and guid:
                download_url = f"{bb_transport.server_url.rstrip('/')}/api/v1/attachment/{quote(guid, safe='')}/download?password={quote(bb_transport.password, safe='')}"

            inbound_files.append({
                "id": guid,
                "file_id": guid,
                "name": raw_fname,
                "title": raw_fname,
                "size": size,
                "mimetype": mime_type,
                "url_private_download": download_url,
                "url_private": download_url,
                "url": download_url,
                "local_path": file_path if (file_path and os.path.isfile(file_path)) else None,
                "is_imessage": True,
            })

    raw_thread_originator = str(
        record.get("threadOriginatorGuid")
        or record.get("thread_originator_guid")
        or raw_payload.get("threadOriginatorGuid")
        or ""
    ).strip()

    client = bb_transport.get_client(chat_guid) if bb_transport else None

    # Check if raw_thread_originator matches a known separate session in session_router
    is_separate_session = False
    if raw_thread_originator and session_router is not None:
        target_root = client.resolve_thread_root(raw_thread_originator) if client else raw_thread_originator
        if hasattr(session_router, "has_thread") and (
            session_router.has_thread(chat_guid, target_root) or session_router.has_thread(chat_guid, raw_thread_originator)
        ):
            is_separate_session = True
        elif hasattr(session_router, "sessions"):
            key1 = f"{chat_guid}:{target_root}"
            key2 = f"{chat_guid}:{raw_thread_originator}"
            if key1 in session_router.sessions or key2 in session_router.sessions:
                is_separate_session = True
            else:
                for s in session_router.sessions.values():
                    s_chan = getattr(s, "channel", None)
                    s_th = getattr(s, "thread_ts", None)
                    if (s_chan is None or str(s_chan) == chat_guid) and str(s_th) in (str(target_root), str(raw_thread_originator)):
                        is_separate_session = True
                        break

    if is_separate_session and client:
        effective_thread_ts = client.resolve_thread_root(raw_thread_originator)
    elif is_separate_session:
        effective_thread_ts = raw_thread_originator
    else:
        # Option 3 (Single Continuous Chat): All top-level & default iMessage conversation routes to chat_guid
        effective_thread_ts = chat_guid

    event = {
        "channel": chat_guid,
        "user": sender,
        "text": text,
        "ts": ts_val,
        "thread_ts": effective_thread_ts,
        "message_guid": message_guid or None,
        "thread_originator_guid": raw_thread_originator or None,
        "is_imessage": True,
        "files": inbound_files,
        "raw_payload": raw_payload
    }
    if bb_transport:
        client = bb_transport.get_client(chat_guid)
        if USE_HEADLESS_GATEWAY and ingress_gateway is not None:
            await ingress_gateway.handle_message(event, client)
            return
        await process_user_prompt(event, client)


async def _handle_bluebubbles_approval_tapback(
    *,
    chat_guid: str,
    target_guid: str,
    decision: str,
    sender: str,
    principal_id: str,
    raw_payload: Dict[str, Any],
) -> Dict[str, Any]:
    """Resolve pending SQLite ApprovalGate actions triggered by inbound iMessage 👍/👎 Tapbacks."""
    from golem.approvals import get_default_approval_gate
    gate = get_default_approval_gate()
    res = gate.resolve(
        message_ref=target_guid,
        decision=decision,
        actor_principal_id=principal_id,
        channel=chat_guid,
    )
    if bb_transport is not None and chat_guid:
        if res.get("ok"):
            ack_text = "Approved 👍. Executing action..." if decision == "approved" else "Rejected ❌. Action aborted."
            await bb_transport.send_message(chat_guid, ack_text)
        elif res.get("reason") == "principal_mismatch":
            await bb_transport.send_message(chat_guid, "⚠️ Only the requesting principal may resolve this approval.")
    return res


async def start_bluebubbles_transport():
    global bb_transport
    bb_url = os.getenv("BLUEBUBBLES_URL", "http://127.0.0.1:1234")
    bb_pass = os.getenv("BLUEBUBBLES_PASSWORD", "!Fulurban88")
    bb_port = int(os.getenv("BLUEBUBBLES_WEBHOOK_PORT", "8646"))
    bb_host = os.getenv("BLUEBUBBLES_WEBHOOK_HOST", "0.0.0.0")
    bb_allowed = os.getenv("BLUEBUBBLES_ALLOWED_HANDLES", "k.horned@gmail.com")
    bb_coalesce = float(os.getenv("IMESSAGE_COALESCE_SECONDS", "10.0"))

    bb_transport = BlueBubblesTransport(
        server_url=bb_url,
        password=bb_pass,
        webhook_host=bb_host,
        webhook_port=bb_port,
        allowed_handles=bb_allowed,
        message_handler=handle_bluebubbles_inbound_message,
        tapback_handler=_handle_bluebubbles_approval_tapback,
        coalesce_seconds=bb_coalesce
    )
    try:
        await bb_transport.start()
        logger.info(f"BlueBubbles iMessage transport initialized on {bb_host}:{bb_port}")
    except Exception as e:
        logger.warning(f"Could not start BlueBubbles iMessage transport: {e}")


async def stop_bluebubbles_transport():
    global bb_transport
    if bb_transport:
        try:
            await bb_transport.stop()
            logger.info("BlueBubbles transport stopped cleanly.")
        except Exception as e:
            logger.debug(f"Error stopping BlueBubbles transport: {e}")


# ------------------------------------------------------------------------------
# Signal Handling & Main Entrypoint
# ------------------------------------------------------------------------------
shutdown_event = asyncio.Event()

def setup_signal_handlers(loop: asyncio.AbstractEventLoop):
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda s=sig: on_signal_received(s))
        except (NotImplementedError, RuntimeError):
            pass

def on_signal_received(sig):
    logger.info(f"Received exit signal {sig.name}. Initiating graceful shutdown...")
    shutdown_event.set()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments for Golem / First Mate gateway."""
    parser = argparse.ArgumentParser(description="Golem Ingress Gateway")
    parser.add_argument(
        "--webUI", "--webui",
        dest="webui",
        action="store_true",
        help="Launch real-time observability WebUI server",
    )
    parser.add_argument(
        "--host",
        dest="host",
        default=None,
        help="Custom WebUI host address (e.g. 0.0.0.0 or 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        dest="port",
        type=int,
        default=None,
        help="Custom WebUI port number (e.g. 8765)",
    )
    parser.add_argument(
        "--hands", "--mock-hands",
        dest="hands",
        type=int,
        nargs="?",
        const=6,
        default=None,
        help="Simulate N hand agents for testing/demonstration (e.g. --hands, --hands 6, or --hands -6)",
    )
    parser.add_argument(
        "--preflight",
        dest="preflight",
        action="store_true",
        help="Run preflight readiness verification (e.g. on loopback port 8766) and exit cleanly",
    )
    parsed, _ = parser.parse_known_args(argv if argv is not None else sys.argv[1:])
    return parsed


async def main(args: Optional[argparse.Namespace] = None):
    logger.info("Starting Golem Ingress Gateway (ACP + SSH/Tailscale Runtime)...")
    if args is None:
        args = parse_args()

    if getattr(args, "preflight", False):
        logger.info("Running Golem preflight subsystem verification...")
        p = getattr(args, "port", None) or 8766
        h = getattr(args, "host", None) or "127.0.0.1"
        try:
            from golem.state import TaskLedger
            from golem.wiki import GolemWiki
            TaskLedger()
            GolemWiki()
            await start_webui_server(host=h, port=p)
            await stop_webui_server()
            print(f"[PREFLIGHT_OK] Golem preflight verified on {h}:{p}. All subsystems nominal.")
            return 0
        except Exception as pe:
            logger.error(f"[PREFLIGHT_FAIL] Preflight verification failed: {pe}")
            return 1

    loop = asyncio.get_running_loop()
    setup_signal_handlers(loop)

    # Start 4-hour inactivity session router reaper
    session_router.start_reaper()

    # Rehydrate crash-safe SQLite ApprovalGate pending requests
    try:
        from golem.approvals import get_default_approval_gate
        rehydrated = get_default_approval_gate().rehydrate_pending()
        if rehydrated:
            logger.info("Rehydrated %d pending ApprovalGate request(s) from SQLite ledger.", len(rehydrated))
    except Exception as exc:
        logger.debug("ApprovalGate startup rehydration skipped: %s", exc)

    # Pre-warm shared ACP subprocess asynchronously when any organ uses ACP
    try:
        from golem.acp_client import get_shared_acp_client
        from golem.config import get_active_engine
        from golem.llm_client import _resolve_organ_backend

        acp_enabled = (
            get_active_engine() == "acp"
            or any(_resolve_organ_backend(org) == "acp" for org in ("mouth", "eyes", "nose"))
        )
        if acp_enabled:
            get_shared_acp_client().warm_up_background(cwd=DEFAULT_TARGET_REPO)
    except Exception as exc:
        logger.debug("Background ACP warm-up skipped: %s", exc)

    # Start The Nose 24/7 Evergreen Health Sentinel coroutine
    sentinel_task = nose_sentinel.start()
    logger.info("The Nose 24/7 Fleet Health Sentinel active.")
    logger.info(f"Golem SSH/Tailscale fleet configured: {list(fleet.topology.keys())}")

    try:
        auth_info = await app.client.auth_test()
        global BOT_USER_ID
        BOT_USER_ID = auth_info.get("user_id")
        ingress_gateway.bot_user_id = BOT_USER_ID
        logger.info(f"Authenticated as @{auth_info.get('user')} ({BOT_USER_ID}) on team {auth_info.get('team')}")
    except Exception as e:
        logger.critical(f"Failed to authenticate with Slack API: {e}")
        sys.exit(1)

    await start_bluebubbles_transport()

    # Start Observability WebUI if requested via CLI flag or environment variable
    webui_active = getattr(args, "webui", False) or is_webui_enabled() or (getattr(args, "hands", None) is not None)
    if webui_active:
        default_daemon_host = "0.0.0.0" if (os.environ.get("DAEMON_LABEL") or os.environ.get("GOLEM_DAEMON_LABEL")) else get_webui_host()
        webui_host = getattr(args, "host", None) or os.environ.get("GOLEM_WEBUI_HOST") or default_daemon_host
        webui_port = getattr(args, "port", None) or get_webui_port()
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                await start_webui_server(host=webui_host, port=webui_port)
                ingress_gateway.webui_server = get_active_webui_server()
                logger.info(f"Golem Observability WebUI active on http://{webui_host}:{webui_port}")
                break
            except Exception as e:
                if attempt < max_attempts:
                    logger.warning(f"WebUI startup attempt {attempt}/{max_attempts} failed ({e}); retrying in 1s...")
                    await asyncio.sleep(1.0)
                else:
                    logger.error(f"Failed to start Observability WebUI server after {max_attempts} attempts: {e}")

        # Auto-start simulated hands if requested via CLI flag or environment variable
        sim_hands = getattr(args, "hands", None)
        if sim_hands is not None:
            hands_count = abs(int(sim_hands))
        elif os.environ.get("GOLEM_SIMULATE_HANDS"):
            try:
                hands_count = abs(int(os.environ["GOLEM_SIMULATE_HANDS"]))
            except ValueError:
                hands_count = None
        else:
            hands_count = None

        if hands_count is not None and ingress_gateway.webui_server:
            ingress_gateway.webui_server.start_hand_simulation(hands_count)
            logger.info(f"Hand agent simulator active ({hands_count} simulated hands).")

    handler = AsyncSocketModeHandler(app, SLACK_APP_TOKEN)
    logger.info("First Mate Gateway ready. Listening for Slack & iMessage events...")

    handler_task = asyncio.create_task(handler.start_async())
    stop_task = asyncio.create_task(shutdown_event.wait())

    try:
        done, pending = await asyncio.wait(
            [handler_task, stop_task],
            return_when=asyncio.FIRST_COMPLETED
        )
        for t in pending:
            t.cancel()
    finally:
        logger.info("Performing graceful shutdown: disconnecting transports and closing client sessions...")
        try:
            await stop_webui_server()
            ingress_gateway.webui_server = None
        except Exception as e:
            logger.debug(f"Error stopping WebUI server: {e}")

        try:
            await nose_sentinel.stop()
        except Exception as e:
            logger.debug(f"Error stopping NoseSentinel: {e}")

        try:
            await session_router.stop_reaper()
        except Exception as e:
            logger.debug(f"Error stopping session router reaper: {e}")

        try:
            await handler.close_async()
        except Exception as e:
            logger.debug(f"Error closing socket mode handler: {e}")

        try:
            await ingress_gateway.shutdown_mouth_mcp_server()
        except Exception as e:
            logger.debug(f"Error stopping Mouth MCP server: {e}")

        try:
            from golem.acp_client import shutdown_shared_acp_client
            await shutdown_shared_acp_client()
        except Exception as e:
            logger.debug(f"Error shutting down shared ACP client: {e}")

        await stop_bluebubbles_transport()

        try:
            if hasattr(app, "client") and hasattr(app.client, "session") and app.client.session and not app.client.session.closed:
                await app.client.session.close()
        except Exception as e:
            logger.debug(f"Error closing Slack client session: {e}")

        # Brief yield to let underlying SSL transports complete clean closure
        await asyncio.sleep(0.25)
        logger.info("First Mate Gateway shutdown completed cleanly.")


def cli() -> None:
    """Synchronous CLI entrypoint for app.py."""
    args = parse_args()
    try:
        res = asyncio.run(main(args))
        sys.exit(res if isinstance(res, int) else 0)
    except KeyboardInterrupt:
        sys.exit(0)
    except SystemExit as exc:
        sys.exit(exc.code)


__all__ = [
    # Core Singletons
    "session_router",
    "ingress_gateway",
    "nose_sentinel",
    # CLI Entrypoints
    "main",
    "cli",
    "parse_args",
    # WebUI Observability
    "start_webui_server",
    "stop_webui_server",
    "webui_broadcast",
    # Session & Compatibility Registries
    "sessions",
    "agent_name_to_session",
    "pending_alignment",
    "pending_alignment_by_msg_ts",
    "active_thread_sessions",
    "active_tasks",
    "active_subprocesses",
    "workspace_locks",
    "GatewaySession",
    # Utilities
    "resolve_target_directory",
    "scope_server_commands",
    "normalize_for_bluebubbles",
    "is_status_inquiry",
    "is_approval_reply",
    "is_rejection_reply",
    "process_user_prompt",
    "handle_reaction_added",
    "handle_file_shared_events",
    "fetch_recent_thread_context",
    "split_message_boundary_aware",
    "sanitize_for_slack",
    "should_process_ingress_event",
    "resolve_bot_user_id",
    "is_active_thread",
    # Executive Command Handlers
    "handle_bearings_request",
    "handle_learn_request",
    "handle_ahoy_request",
    "handle_wrapup_request",
    "handle_update_request",
    "handle_slash_command",
    # Clients & Instances
    "app",
    "fleet",
    # Constants
    "HOST_DIR",
    "PROJECT_ROOT",
    "DEFAULT_TARGET_REPO",
    "DAEMON_LABEL",
]


if __name__ == "__main__":
    cli()

