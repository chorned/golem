#!/usr/bin/env python3
"""
golem/webui/cdp_mirror.py
1 FPS Chrome DevTools Protocol (CDP) Live Preview & Human-in-the-Loop 2FA Takeover Mirror.

Features:
- Zero external bloat: strictly Python stdlib + aiohttp (ClientSession.get & ws_connect).
- Subscriber-gated 1 fps screenshot polling (`Page.captureScreenshot`): 0 CPU/network when no
  WebUI browser client is watching.
- SHA-256 frame delta hashing: static pages emit 0 redundant SSE frames and 0 LLM tokens.
- Dual-source targets: supports both live Chrome CDP endpoints (`/json/list`) and pushed
  Hand / Simulator screenshot frames (`publish_frame`).
- Opt-in Human Takeover (`dispatch_action`): forwards operator mouse clicks, text input,
  key events, reload, and safe http(s) navigation over CDP so the human operator can resolve
  2FA / OAuth login boundaries directly from the port 8765 Activity View cockpit.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import time
import urllib.parse
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple, Union

import aiohttp

logger = logging.getLogger("golem.webui.cdp_mirror")

DEFAULT_CDP_INTERVAL = 1.0
CDP_HTTP_TIMEOUT = 0.75
CDP_WS_TIMEOUT = 2.5

_KEY_DEFINITIONS: Dict[str, Tuple[int, str]] = {
    "Enter": (13, "\r"),
    "Tab": (9, "\t"),
    "Backspace": (8, ""),
    "Escape": (27, ""),
    "ArrowUp": (38, ""),
    "ArrowDown": (40, ""),
    "ArrowLeft": (37, ""),
    "ArrowRight": (39, ""),
}


def _parse_env_endpoints() -> List[str]:
    """Parse configured CDP HTTP endpoints from GOLEM_CDP_URLS or GOLEM_CDP_PORT."""
    raw_urls = (os.environ.get("GOLEM_CDP_URLS") or os.environ.get("GOLEM_CDP_URL") or "").strip()
    endpoints: List[str] = []
    if raw_urls:
        for item in raw_urls.split(","):
            u = item.strip().rstrip("/")
            if u:
                if not u.startswith(("http://", "https://")):
                    u = f"http://{u}"
                if u not in endpoints:
                    endpoints.append(u)
    raw_port = (os.environ.get("GOLEM_CDP_PORT") or "").strip()
    if raw_port:
        try:
            port = int(raw_port)
            if 1 <= port <= 65535:
                u = f"http://127.0.0.1:{port}"
                if u not in endpoints:
                    endpoints.append(u)
        except ValueError:
            pass
    return endpoints


def is_safe_navigation_url(url: str) -> bool:
    """Permit only http:// and https:// URLs for operator navigation (blocks javascript:/file:)."""
    raw = (url or "").strip()
    if not raw:
        return False
    parsed = urllib.parse.urlparse(raw)
    return parsed.scheme.lower() in ("http", "https") and bool(parsed.netloc)


@dataclass
class BrowserTargetFrame:
    """Cached metadata and latest SHA-256 hash-gated frame for a browser tab or Hand viewport."""

    target_id: str
    title: str = "Browser Viewport"
    url: str = "about:blank"
    source: str = "pushed"  # "cdp" | "pushed" | "simulator"
    endpoint: str = ""
    ws_url: str = ""
    pane_id: str = ""
    mime_type: str = "image/png"
    raw_bytes: bytes = b""
    sha256: str = ""
    rev: int = 0
    width: int = 1280
    height: int = 800
    updated_at: float = field(default_factory=time.time)
    last_checked_at: float = field(default_factory=time.time)
    skipped_unchanged: int = 0
    interactive: bool = False
    action_handler: Optional[Callable[[Dict[str, Any]], Union[Dict[str, Any], Awaitable[Dict[str, Any]]]]] = None

    @property
    def has_frame(self) -> bool:
        return len(self.raw_bytes) > 0

    def data_url(self) -> str:
        if not self.raw_bytes:
            return ""
        b64 = base64.b64encode(self.raw_bytes).decode("ascii")
        return f"data:{self.mime_type};base64,{b64}"

    def to_meta_dict(self) -> Dict[str, Any]:
        return {
            "target_id": self.target_id,
            "title": self.title,
            "url": self.url,
            "source": self.source,
            "endpoint": self.endpoint,
            "pane_id": self.pane_id,
            "mime_type": self.mime_type,
            "has_frame": self.has_frame,
            "sha256": self.sha256,
            "rev": self.rev,
            "width": self.width,
            "height": self.height,
            "updated_at": self.updated_at,
            "skipped_unchanged": self.skipped_unchanged,
            "interactive": bool(self.interactive or self.ws_url or self.action_handler is not None),
        }

    def to_frame_event(self) -> Dict[str, Any]:
        meta = self.to_meta_dict()
        meta["data_url"] = self.data_url()
        meta["frame_url"] = f"/api/browser/frame/{urllib.parse.quote(self.target_id, safe='')}"
        return meta


class CDPBrowserMirror:
    """
    Asynchronous 1 fps Chrome CDP & Hand Browser Viewport Mirror.
    Broadcasts `browser_frame` and `browser_tabs` SSE events strictly on visual SHA-256 deltas.
    """

    def __init__(
        self,
        broadcast: Callable[[str, Any], Any],
        has_subscribers: Callable[[], bool],
        *,
        endpoints: Optional[List[str]] = None,
        interval: Optional[float] = None,
        screenshot_format: str = "jpeg",
        screenshot_quality: int = 70,
    ) -> None:
        self._broadcast = broadcast
        self._has_subscribers = has_subscribers
        self.endpoints: List[str] = list(endpoints) if endpoints is not None else _parse_env_endpoints()
        try:
            env_interval = float(os.environ.get("GOLEM_WEBUI_CDP_INTERVAL", str(DEFAULT_CDP_INTERVAL)))
        except (TypeError, ValueError):
            env_interval = DEFAULT_CDP_INTERVAL
        self.interval: float = max(0.25, float(interval if interval is not None else env_interval))
        self.screenshot_format: str = screenshot_format if screenshot_format in ("jpeg", "png") else "jpeg"
        self.screenshot_quality: int = max(20, min(95, int(screenshot_quality)))
        self._targets: Dict[str, BrowserTargetFrame] = {}
        self._selected_target_id: Optional[str] = None
        self._poll_task: Optional[asyncio.Task[Any]] = None
        self._msg_seq: int = 1

    def _next_id(self) -> int:
        self._msg_seq += 1
        return self._msg_seq

    @property
    def selected_target_id(self) -> Optional[str]:
        if self._selected_target_id and self._selected_target_id in self._targets:
            return self._selected_target_id
        if self._targets:
            return next(iter(self._targets.keys()))
        return None

    def select_target(self, target_id: str) -> Optional[Dict[str, Any]]:
        tid = (target_id or "").strip()
        if tid not in self._targets:
            return None
        self._selected_target_id = tid
        target = self._targets[tid]
        self._broadcast("browser_tabs", self.snapshot_status())
        if target.has_frame:
            self._broadcast("browser_frame", target.to_frame_event())
        return target.to_meta_dict()

    def add_endpoint(self, url: str) -> str:
        clean = (url or "").strip().rstrip("/")
        if not clean:
            raise ValueError("CDP endpoint URL cannot be empty")
        if not clean.startswith(("http://", "https://")):
            clean = f"http://{clean}"
        parsed = urllib.parse.urlparse(clean)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"Invalid CDP endpoint URL: {url}")
        if clean not in self.endpoints:
            self.endpoints.append(clean)
        self.ensure_polling()
        return clean

    def remove_endpoint(self, url: str) -> bool:
        clean = (url or "").strip().rstrip("/")
        if not clean.startswith(("http://", "https://")):
            clean = f"http://{clean}"
        if clean in self.endpoints:
            self.endpoints.remove(clean)
            stale = [tid for tid, t in self._targets.items() if t.source == "cdp" and t.endpoint == clean]
            for tid in stale:
                self._targets.pop(tid, None)
            self._broadcast("browser_tabs", self.snapshot_status())
            return True
        return False

    def publish_frame(
        self,
        target_id: str,
        image_bytes: Union[bytes, str],
        *,
        mime_type: str = "image/png",
        title: Optional[str] = None,
        url: Optional[str] = None,
        pane_id: Optional[str] = None,
        source: str = "pushed",
        width: int = 1280,
        height: int = 800,
        interactive: bool = False,
        action_handler: Optional[Callable[[Dict[str, Any]], Union[Dict[str, Any], Awaitable[Dict[str, Any]]]]] = None,
    ) -> Tuple[BrowserTargetFrame, bool]:
        """
        Publish a browser viewport frame from a Hand worker, script, or simulator.
        Hash-gates via SHA-256: returns `(target, changed)` and broadcasts SSE only when changed.
        """
        tid = (target_id or "").strip()
        if not tid:
            raise ValueError("target_id is required")
        if isinstance(image_bytes, str):
            raw_str = image_bytes.strip()
            if raw_str.startswith("data:") and ";base64," in raw_str:
                header, b64_part = raw_str.split(";base64,", 1)
                mime_type = header[5:] or mime_type
                raw = base64.b64decode(b64_part)
            elif raw_str.lstrip().startswith("<svg"):
                raw = raw_str.encode("utf-8")
                mime_type = "image/svg+xml"
            else:
                raw = base64.b64decode(raw_str)
        else:
            raw = bytes(image_bytes)

        digest = hashlib.sha256(raw).hexdigest()
        now = time.time()
        is_new = tid not in self._targets
        target = self._targets.get(tid)
        if target is None:
            target = BrowserTargetFrame(
                target_id=tid,
                title=title or tid,
                url=url or "about:blank",
                source=source,
                pane_id=pane_id or "",
                mime_type=mime_type,
                width=width,
                height=height,
                interactive=interactive,
                action_handler=action_handler,
            )
            self._targets[tid] = target
            if self._selected_target_id is None:
                self._selected_target_id = tid
        else:
            if title is not None:
                target.title = title
            if url is not None:
                target.url = url
            if pane_id is not None:
                target.pane_id = pane_id
            if action_handler is not None:
                target.action_handler = action_handler
            target.interactive = interactive or target.interactive
            target.mime_type = mime_type
            target.width = width
            target.height = height

        target.last_checked_at = now
        if digest == target.sha256 and not is_new:
            target.skipped_unchanged += 1
            return target, False

        target.raw_bytes = raw
        target.sha256 = digest
        target.rev += 1
        target.updated_at = now

        if is_new:
            self._broadcast("browser_tabs", self.snapshot_status())
        self._broadcast("browser_frame", target.to_frame_event())
        return target, True

    def remove_target(self, target_id: str) -> bool:
        removed = self._targets.pop(target_id, None) is not None
        if removed:
            if self._selected_target_id == target_id:
                self._selected_target_id = next(iter(self._targets.keys()), None)
            self._broadcast("browser_tabs", self.snapshot_status())
        return removed

    def clear_source_targets(self, source: str) -> int:
        to_remove = [tid for tid, t in list(self._targets.items()) if t.source == source]
        for tid in to_remove:
            self._targets.pop(tid, None)
        if self._selected_target_id not in self._targets:
            self._selected_target_id = next(iter(self._targets.keys()), None)
        if to_remove:
            self._broadcast("browser_tabs", self.snapshot_status())
        return len(to_remove)

    def get_target(self, target_id: str) -> Optional[BrowserTargetFrame]:
        return self._targets.get(target_id)

    def list_tabs(self) -> List[Dict[str, Any]]:
        return [t.to_meta_dict() for t in list(self._targets.values())]

    def snapshot_status(self) -> Dict[str, Any]:
        return {
            "selected_target_id": self.selected_target_id,
            "endpoints": list(self.endpoints),
            "interval": self.interval,
            "tabs": self.list_tabs(),
        }

    def initial_sse_frames(self) -> List[Tuple[str, Any]]:
        """Events used to prime newly connected SSE browser clients."""
        events: List[Tuple[str, Any]] = []
        if self._targets or self.endpoints:
            events.append(("browser_tabs", self.snapshot_status()))
        sel_id = self.selected_target_id
        if sel_id and sel_id in self._targets and self._targets[sel_id].has_frame:
            events.append(("browser_frame", self._targets[sel_id].to_frame_event()))
        return events

    def ensure_polling(self) -> None:
        """Start the 1 fps background CDP poll loop if endpoints exist and subscribers are watching."""
        if not self.endpoints or not self._has_subscribers():
            return
        if self._poll_task is not None and not self._poll_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
            self._poll_task = loop.create_task(self._poll_loop())
        except RuntimeError:
            pass

    async def shutdown(self) -> None:
        task = self._poll_task
        self._poll_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def discover_cdp_tabs(self) -> List[Dict[str, Any]]:
        """Query `/json/list` across all configured CDP endpoints and reconcile target list."""
        if not self.endpoints:
            return self.list_tabs()

        seen_cdp_ids: set[str] = set()
        changed = False
        timeout = aiohttp.ClientTimeout(total=CDP_HTTP_TIMEOUT)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            for ep in list(self.endpoints):
                try:
                    async with session.get(f"{ep}/json/list") as resp:
                        if resp.status != 200:
                            continue
                        items = await resp.json()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("CDP discovery on %s unreachable: %s", ep, exc)
                    continue

                if not isinstance(items, list):
                    continue
                for raw in items:
                    if not isinstance(raw, dict):
                        continue
                    ttype = str(raw.get("type") or "page").lower()
                    if ttype not in ("page", "webview"):
                        continue
                    raw_id = str(raw.get("id") or "").strip()
                    ws_url = str(raw.get("webSocketDebuggerUrl") or "").strip()
                    if not raw_id:
                        continue
                    tid = f"cdp:{raw_id}"
                    seen_cdp_ids.add(tid)
                    title = str(raw.get("title") or "Chrome Tab").strip() or "Chrome Tab"
                    url = str(raw.get("url") or "about:blank").strip()
                    existing = self._targets.get(tid)
                    if existing is None:
                        self._targets[tid] = BrowserTargetFrame(
                            target_id=tid,
                            title=title,
                            url=url,
                            source="cdp",
                            endpoint=ep,
                            ws_url=ws_url,
                            mime_type=f"image/{self.screenshot_format}",
                            interactive=bool(ws_url),
                        )
                        if self._selected_target_id is None:
                            self._selected_target_id = tid
                        changed = True
                    else:
                        if existing.title != title or existing.url != url or existing.ws_url != ws_url:
                            existing.title = title
                            existing.url = url
                            existing.ws_url = ws_url
                            existing.endpoint = ep
                            existing.interactive = bool(ws_url)
                            changed = True

        # Prune closed CDP tabs from endpoints we manage
        for tid in [k for k, v in list(self._targets.items()) if v.source == "cdp" and k not in seen_cdp_ids]:
            self._targets.pop(tid, None)
            changed = True
        if self._selected_target_id not in self._targets:
            self._selected_target_id = next(iter(self._targets.keys()), None)
        if changed:
            self._broadcast("browser_tabs", self.snapshot_status())
        return self.list_tabs()

    async def _cdp_call(self, ws_url: str, commands: List[Tuple[str, Dict[str, Any]]]) -> List[Dict[str, Any]]:
        """Execute one or more JSON-RPC commands sequentially over a CDP target WebSocket."""
        timeout = aiohttp.ClientTimeout(total=CDP_WS_TIMEOUT)
        results: List[Dict[str, Any]] = []
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.ws_connect(ws_url, max_msg_size=16 * 1024 * 1024) as ws:
                for method, params in commands:
                    req_id = self._next_id()
                    await ws.send_str(json.dumps({"id": req_id, "method": method, "params": params}))
                    while True:
                        msg = await asyncio.wait_for(ws.receive(), timeout=CDP_WS_TIMEOUT)
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            if payload.get("id") == req_id:
                                if "error" in payload:
                                    raise RuntimeError(f"CDP {method} error: {payload['error']}")
                                results.append(payload.get("result") or {})
                                break
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            raise RuntimeError(f"CDP WebSocket closed during {method}")
        return results

    async def capture_target_once(self, target_id: Optional[str] = None) -> Optional[Tuple[BrowserTargetFrame, bool]]:
        """Capture a single screenshot frame for `target_id` (or selected target) over CDP."""
        tid = target_id or self.selected_target_id
        if not tid or tid not in self._targets:
            return None
        target = self._targets[tid]
        if target.source != "cdp" or not target.ws_url:
            if target.action_handler is not None:
                res = target.action_handler({"action": "capture", "target_id": tid})
                if asyncio.iscoroutine(res):
                    await res
            return target, False

        params: Dict[str, Any] = {"format": self.screenshot_format}
        if self.screenshot_format == "jpeg":
            params["quality"] = self.screenshot_quality

        results = await self._cdp_call(target.ws_url, [("Page.captureScreenshot", params)])
        b64_data = (results[0].get("data") or "") if results else ""
        if not b64_data:
            return target, False
        raw = base64.b64decode(b64_data)
        return self.publish_frame(
            tid,
            raw,
            mime_type=f"image/{self.screenshot_format}",
            source="cdp",
            interactive=True,
        )

    async def dispatch_action(
        self,
        target_id: str,
        action_payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Execute an explicit human-in-the-loop browser control action (click, type, key, reload,
        navigate, capture) for completing 2FA / OAuth logins from the WebUI cockpit.
        """
        tid = (target_id or self.selected_target_id or "").strip()
        if not tid or tid not in self._targets:
            return {"ok": False, "error": f"Browser target '{tid}' not found", "status_code": 404}

        target = self._targets[tid]
        action = str(action_payload.get("action") or "").strip().lower()
        if action not in ("click", "type", "key", "reload", "navigate", "capture"):
            return {"ok": False, "error": f"Unsupported browser action '{action}'", "status_code": 400}

        if action != "capture" and not bool(action_payload.get("human_takeover", True)):
            return {"ok": False, "error": "Interactive human_takeover must be enabled", "status_code": 403}

        if action == "navigate":
            nav_url = str(action_payload.get("url") or "").strip()
            if not is_safe_navigation_url(nav_url):
                return {"ok": False, "error": "Only http:// and https:// navigation URLs are allowed", "status_code": 400}

        # Custom handler path (for simulated or pushed interactive viewports)
        if target.action_handler is not None:
            res = target.action_handler(dict(action_payload, target_id=tid, action=action))
            if asyncio.iscoroutine(res):
                res = await res
            out = dict(res) if isinstance(res, dict) else {"ok": True}
            out.setdefault("ok", True)
            out["target"] = target.to_meta_dict()
            return out

        if not target.ws_url:
            return {"ok": False, "error": f"Target '{tid}' has no live CDP WebSocket", "status_code": 409}

        cmds: List[Tuple[str, Dict[str, Any]]] = []
        if action == "click":
            x = float(action_payload.get("x", 0))
            y = float(action_payload.get("y", 0))
            btn = str(action_payload.get("button") or "left")
            cmds.extend([
                ("Input.dispatchMouseEvent", {"type": "mouseMoved", "x": x, "y": y}),
                ("Input.dispatchMouseEvent", {"type": "mousePressed", "x": x, "y": y, "button": btn, "clickCount": 1}),
                ("Input.dispatchMouseEvent", {"type": "mouseReleased", "x": x, "y": y, "button": btn, "clickCount": 1}),
            ])
        elif action == "type":
            text = str(action_payload.get("text") or "")
            if text:
                cmds.append(("Input.insertText", {"text": text}))
            if action_payload.get("submit"):
                cmds.extend([
                    ("Input.dispatchKeyEvent", {"type": "keyDown", "key": "Enter", "code": "Enter", "windowsVirtualKeyCode": 13, "text": "\r"}),
                    ("Input.dispatchKeyEvent", {"type": "keyUp", "key": "Enter", "code": "Enter", "windowsVirtualKeyCode": 13}),
                ])
        elif action == "key":
            key_name = str(action_payload.get("key") or "Enter")
            vk, txt = _KEY_DEFINITIONS.get(key_name, (0, ""))
            down_params: Dict[str, Any] = {"type": "keyDown", "key": key_name, "code": key_name}
            up_params: Dict[str, Any] = {"type": "keyUp", "key": key_name, "code": key_name}
            if vk:
                down_params["windowsVirtualKeyCode"] = vk
                up_params["windowsVirtualKeyCode"] = vk
            if txt:
                down_params["text"] = txt
            cmds.extend([
                ("Input.dispatchKeyEvent", down_params),
                ("Input.dispatchKeyEvent", up_params),
            ])
        elif action == "reload":
            cmds.append(("Page.reload", {}))
        elif action == "navigate":
            nav_url = str(action_payload.get("url") or "").strip()
            cmds.append(("Page.navigate", {"url": nav_url}))
            target.url = nav_url

        if cmds:
            await self._cdp_call(target.ws_url, cmds)
            await asyncio.sleep(0.08)

        captured = await self.capture_target_once(tid)
        changed = bool(captured and captured[1])
        return {
            "ok": True,
            "action": action,
            "target_id": tid,
            "frame_changed": changed,
            "target": target.to_meta_dict(),
        }

    async def _poll_loop(self) -> None:
        """1 fps background polling loop active only while SSE/WS subscribers are connected."""
        tick = 0
        try:
            while self.endpoints and self._has_subscribers():
                try:
                    if tick % 3 == 0 or not self._targets:
                        await self.discover_cdp_tabs()
                    sel = self.selected_target_id
                    if sel and sel in self._targets and self._targets[sel].source == "cdp":
                        await self.capture_target_once(sel)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("CDP 1fps poll tick error: %s", exc)
                tick += 1
                await asyncio.sleep(self.interval)
        except asyncio.CancelledError:
            pass
        finally:
            self._poll_task = None
