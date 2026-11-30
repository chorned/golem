#!/usr/bin/env python3
"""
tests/_aiohttp_stub.py
Minimal offline stub for aiohttp + aiohttp.web activated ONLY when real aiohttp
is not installed in the current Python interpreter. Never overrides real aiohttp.
"""

from __future__ import annotations

import json
import os
import sys
import types
from typing import Any, Dict, List, Optional, Tuple


class ClientError(Exception):
    """Stub aiohttp.ClientError."""


class ClientTimeout:
    """Stub aiohttp.ClientTimeout."""

    def __init__(self, total: Optional[float] = None, **kwargs: Any) -> None:
        self.total = total
        self.kwargs = kwargs


class ClientSession:
    """Stub aiohttp.ClientSession (tests patch ClientSession or ClientSession.post)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args = args
        self.kwargs = kwargs

    async def __aenter__(self) -> "ClientSession":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    async def close(self) -> None:
        return None

    def post(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("aiohttp stub ClientSession.post called without mock")

    def get(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("aiohttp stub ClientSession.get called without mock")

    def request(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("aiohttp stub ClientSession.request called without mock")


class _Response:
    def __init__(
        self,
        text: str = "",
        status: int = 200,
        content_type: str = "text/plain",
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        self.text = text
        self.body = text.encode("utf-8") if isinstance(text, str) else text
        self.status = status
        self.content_type = content_type
        self.headers = dict(headers or {})


class HTTPException(Exception):
    def __init__(self, location: str = "", status: int = 302, text: str = "") -> None:
        super().__init__(text or location)
        self.location = location
        self.status = status
        self.text = text


class HTTPFound(HTTPException):
    def __init__(self, location: str, **kwargs: Any) -> None:
        super().__init__(location=location, status=302, **kwargs)


def json_response(data: Any, status: int = 200, headers: Optional[Dict[str, str]] = None) -> _Response:
    return _Response(
        text=json.dumps(data),
        status=status,
        content_type="application/json",
        headers=headers,
    )


class _Router:
    def __init__(self) -> None:
        self.routes: List[Tuple[str, str, Any]] = []

    def add_get(self, path: str, handler: Any) -> None:
        self.routes.append(("GET", path, handler))

    def add_post(self, path: str, handler: Any) -> None:
        self.routes.append(("POST", path, handler))

    def add_delete(self, path: str, handler: Any) -> None:
        self.routes.append(("DELETE", path, handler))


class _Application:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.router = _Router()


def _install_dotenv_if_missing() -> None:
    try:
        import dotenv  # noqa: F401
        return
    except ModuleNotFoundError:
        pass

    dotenv_mod = types.ModuleType("dotenv")

    def dotenv_values(dotenv_path: Any = None, **kwargs: Any) -> Dict[str, Optional[str]]:
        out: Dict[str, Optional[str]] = {}
        if not dotenv_path:
            return out
        try:
            with open(dotenv_path, "r", encoding="utf-8") as f:
                for raw_line in f:
                    line = raw_line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    k = k.strip()
                    v = v.strip().strip('"').strip("'")
                    if k:
                        out[k] = v
        except OSError:
            pass
        return out

    def load_dotenv(dotenv_path: Any = None, override: bool = False, **kwargs: Any) -> bool:
        vals = dotenv_values(dotenv_path)
        for k, v in vals.items():
            if v is None:
                continue
            if override or k not in os.environ:
                os.environ[k] = v
        return bool(vals)

    dotenv_mod.dotenv_values = dotenv_values  # type: ignore[attr-defined]
    dotenv_mod.load_dotenv = load_dotenv  # type: ignore[attr-defined]
    sys.modules["dotenv"] = dotenv_mod


def _install_slack_if_missing() -> None:
    try:
        import slack_sdk  # noqa: F401
    except ModuleNotFoundError:
        sdk_mod = types.ModuleType("slack_sdk")
        sdk_web_mod = types.ModuleType("slack_sdk.web")
        sdk_async_mod = types.ModuleType("slack_sdk.web.async_client")
        sdk_err_mod = types.ModuleType("slack_sdk.errors")

        class AsyncWebClient:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                self.args = args
                self.kwargs = kwargs

        class SlackApiError(Exception):
            def __init__(self, message: str = "", response: Any = None) -> None:
                super().__init__(message)
                self.response = response or {}

        sdk_async_mod.AsyncWebClient = AsyncWebClient  # type: ignore[attr-defined]
        sdk_err_mod.SlackApiError = SlackApiError  # type: ignore[attr-defined]
        sdk_web_mod.async_client = sdk_async_mod  # type: ignore[attr-defined]
        sdk_mod.web = sdk_web_mod  # type: ignore[attr-defined]
        sdk_mod.errors = sdk_err_mod  # type: ignore[attr-defined]

        sys.modules["slack_sdk"] = sdk_mod
        sys.modules["slack_sdk.web"] = sdk_web_mod
        sys.modules["slack_sdk.web.async_client"] = sdk_async_mod
        sys.modules["slack_sdk.errors"] = sdk_err_mod

    try:
        import slack_bolt  # noqa: F401
    except ModuleNotFoundError:
        bolt_mod = types.ModuleType("slack_bolt")
        bolt_async_mod = types.ModuleType("slack_bolt.async_app")
        bolt_adapter_mod = types.ModuleType("slack_bolt.adapter")
        bolt_sm_mod = types.ModuleType("slack_bolt.adapter.socket_mode")
        bolt_sm_async_mod = types.ModuleType("slack_bolt.adapter.socket_mode.async_handler")

        class AsyncApp:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                self.args = args
                self.kwargs = kwargs

            def event(self, *args: Any, **kwargs: Any):
                return lambda fn: fn

            def action(self, *args: Any, **kwargs: Any):
                return lambda fn: fn

            def command(self, *args: Any, **kwargs: Any):
                return lambda fn: fn

            def message(self, *args: Any, **kwargs: Any):
                return lambda fn: fn

        class AsyncSocketModeHandler:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                self.args = args
                self.kwargs = kwargs

        bolt_async_mod.AsyncApp = AsyncApp  # type: ignore[attr-defined]
        bolt_sm_async_mod.AsyncSocketModeHandler = AsyncSocketModeHandler  # type: ignore[attr-defined]
        bolt_mod.async_app = bolt_async_mod  # type: ignore[attr-defined]
        bolt_mod.adapter = bolt_adapter_mod  # type: ignore[attr-defined]
        bolt_adapter_mod.socket_mode = bolt_sm_mod  # type: ignore[attr-defined]
        bolt_sm_mod.async_handler = bolt_sm_async_mod  # type: ignore[attr-defined]

        sys.modules["slack_bolt"] = bolt_mod
        sys.modules["slack_bolt.async_app"] = bolt_async_mod
        sys.modules["slack_bolt.adapter"] = bolt_adapter_mod
        sys.modules["slack_bolt.adapter.socket_mode"] = bolt_sm_mod
        sys.modules["slack_bolt.adapter.socket_mode.async_handler"] = bolt_sm_async_mod


def install_if_missing() -> bool:
    """Install minimal offline stubs only for missing third-party packages."""
    _install_dotenv_if_missing()
    _install_slack_if_missing()
    try:
        import aiohttp  # noqa: F401
        return False
    except ModuleNotFoundError:
        pass

    aiohttp_mod = types.ModuleType("aiohttp")
    aiohttp_mod.ClientError = ClientError  # type: ignore[attr-defined]
    aiohttp_mod.ClientTimeout = ClientTimeout  # type: ignore[attr-defined]
    aiohttp_mod.ClientSession = ClientSession  # type: ignore[attr-defined]

    web_mod = types.ModuleType("aiohttp.web")
    web_mod.Application = _Application  # type: ignore[attr-defined]
    web_mod.Response = _Response  # type: ignore[attr-defined]
    web_mod.Request = Any  # type: ignore[attr-defined]
    web_mod.StreamResponse = Any  # type: ignore[attr-defined]
    web_mod.WebSocketResponse = Any  # type: ignore[attr-defined]
    web_mod.AppRunner = Any  # type: ignore[attr-defined]
    web_mod.TCPSite = Any  # type: ignore[attr-defined]
    web_mod.HTTPFound = HTTPFound  # type: ignore[attr-defined]
    web_mod.HTTPException = HTTPException  # type: ignore[attr-defined]
    web_mod.json_response = json_response  # type: ignore[attr-defined]

    aiohttp_mod.web = web_mod  # type: ignore[attr-defined]
    sys.modules["aiohttp"] = aiohttp_mod
    sys.modules["aiohttp.web"] = web_mod
    return True
