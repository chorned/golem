#!/usr/bin/env python3
"""
golem/mcp_stdio_proxy.py
Lightweight stdlib stdio-to-HTTP JSON-RPC proxy for ACP hosts whose `mcpServers`
only support stdio transport (`GOLEM_ACP_MCP_TRANSPORT=stdio`).

Reads line-delimited JSON-RPC 2.0 requests from stdin, forwards them with
Bearer token authentication and thread/session scope headers to Golem's in-process
LoopbackMouthMCPServer HTTP endpoint, and emits responses to stdout.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any, Dict


def _build_headers() -> Dict[str, str]:
    headers: Dict[str, str] = {"Content-Type": "application/json"}
    token = (os.environ.get("GOLEM_MCP_TOKEN") or "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    for env_key, header_name in (
        ("GOLEM_MCP_SESSION_ID", "X-Golem-Session-Id"),
        ("GOLEM_MCP_THREAD_REF", "X-Golem-Thread-Ref"),
        ("GOLEM_MCP_PRINCIPAL_ID", "X-Golem-Principal-Id"),
        ("GOLEM_MCP_TURN_ID", "X-Golem-Turn-Id"),
    ):
        val = (os.environ.get(env_key) or "").strip()
        if val:
            headers[header_name] = val
    return headers


def _post_json(url: str, headers: Dict[str, str], body_bytes: bytes) -> Dict[str, Any]:
    req = urllib.request.Request(url, data=body_bytes, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=120.0) as resp:
        raw = resp.read().decode("utf-8", errors="replace").strip()
        return json.loads(raw) if raw else {}


def main() -> int:
    url = (os.environ.get("GOLEM_MCP_URL") or "").strip()
    if not url:
        sys.stderr.write("GOLEM_MCP_URL is required\n")
        return 2

    headers = _build_headers()
    while True:
        raw_line = sys.stdin.buffer.readline()
        if not raw_line:
            break
        text = raw_line.decode("utf-8", errors="replace").strip()
        if not text:
            continue
        try:
            msg = json.loads(text)
        except json.JSONDecodeError as exc:
            err = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}}
            sys.stdout.write(json.dumps(err) + "\n")
            sys.stdout.flush()
            continue

        req_id = msg.get("id") if isinstance(msg, dict) else None
        is_notification = not isinstance(msg, dict) or ("id" not in msg)

        try:
            resp_obj = _post_json(url, headers, text.encode("utf-8"))
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            if is_notification:
                continue
            resp_obj = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32001, "message": f"HTTP {exc.code}: {err_body}"},
            }
        except Exception as exc:
            if is_notification:
                continue
            resp_obj = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32000, "message": str(exc)},
            }

        if not is_notification:
            sys.stdout.write(json.dumps(resp_obj, default=str) + "\n")
            sys.stdout.flush()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
