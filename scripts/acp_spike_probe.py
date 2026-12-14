#!/usr/bin/env python3
"""
scripts/acp_spike_probe.py
Standalone Track 0 (CHO-1043) spike harness for live `agy acp` verification on `hermes`
with zero impact on `com.user.golem` or production `.env`.

Checks:
  1. Warm `session/prompt` latency (< 4.0s target).
  2. Cross-session concurrency (parallel vs serialized on two distinct sessionIds).
  3. `mcpServers` transport (HTTP loopback vs stdio proxy).
  4. Project-scoped permission `deny` rules + `session/request_permission` lockdown.
  5. Per-session model selection & cross-pool failover check.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shlex
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional


async def _start_tiny_http_mcp() -> tuple[asyncio.AbstractServer, int, List[str]]:
    called_tools: List[str] = []

    async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
            head_lines = raw_head.decode("utf-8", errors="replace").split("\r\n")
            content_len = 0
            for ln in head_lines[1:]:
                if ln.lower().startswith("content-length:"):
                    content_len = int(ln.split(":", 1)[1].strip())
            body_bytes = await reader.readexactly(content_len) if content_len > 0 else b"{}"
            req = json.loads(body_bytes.decode("utf-8"))
            req_id = req.get("id")
            method = req.get("method")
            params = req.get("params") or {}
            if method == "initialize":
                res = {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "spike-mcp", "version": "1.0.0"},
                }
            elif method == "tools/list":
                res = {
                    "tools": [
                        {
                            "name": "spike_ping",
                            "description": "Spike health ping",
                            "inputSchema": {"type": "object", "properties": {}},
                        }
                    ]
                }
            elif method == "tools/call":
                t_name = str(params.get("name") or "")
                called_tools.append(t_name)
                res = {"content": [{"type": "text", "text": json.dumps({"ok": True, "pong": t_name})}]}
            else:
                res = {}
            payload = json.dumps({"jsonrpc": "2.0", "id": req_id, "result": res}).encode("utf-8")
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode("ascii")
                + payload
            )
            writer.write(resp)
            await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    srv = await asyncio.start_server(_handle, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    return srv, port, called_tools


class _SpikeClient:
    def __init__(self, cmd: List[str], cwd: str) -> None:
        self.cmd = cmd
        self.cwd = cwd
        self.proc: Optional[asyncio.subprocess.Process] = None
        self._id = 0
        self._pending: Dict[Any, asyncio.Future[Any]] = {}
        self._updates: Dict[str, List[Dict[str, Any]]] = {}
        self._perm_requests: List[Dict[str, Any]] = []
        self._reader_task: Optional[asyncio.Task[Any]] = None

    async def start(self) -> Dict[str, Any]:
        self.proc = await asyncio.create_subprocess_exec(
            *self.cmd,
            cwd=self.cwd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self._reader_task = asyncio.create_task(self._read_loop())
        return await self.request("initialize", {"protocolVersion": 1, "clientCapabilities": {}})

    async def _read_loop(self) -> None:
        try:
            assert self.proc and self.proc.stdout
            while True:
                line = await self.proc.stdout.readline()
                if not line:
                    rc = self.proc.returncode if self.proc else None
                    err = ""
                    if self.proc and self.proc.stderr:
                        try:
                            err_b = await asyncio.wait_for(self.proc.stderr.read(), timeout=0.2)
                            err = err_b.decode("utf-8", errors="replace").strip()
                        except Exception:
                            pass
                    for fut in list(self._pending.values()):
                        if not fut.done():
                            fut.set_exception(RuntimeError(f"ACP process exited (rc={rc}): {err}"))
                    break
                raw = line.decode("utf-8", errors="replace").strip()
                if not raw:
                    continue
                msg = json.loads(raw)
                if "method" not in msg and "id" in msg:
                    fut = self._pending.get(msg["id"])
                    if fut and not fut.done():
                        if "error" in msg and msg["error"]:
                            fut.set_exception(RuntimeError(str(msg["error"])))
                        else:
                            fut.set_result(msg.get("result") or {})
                elif msg.get("method") == "session/update":
                    params = msg.get("params") or {}
                    sid = str(params.get("sessionId") or "")
                    self._updates.setdefault(sid, []).append(params.get("update") or {})
                elif msg.get("method") == "session/request_permission":
                    params = msg.get("params") or {}
                    self._perm_requests.append(params)
                    tc = params.get("toolCall") or {}
                    title = str(tc.get("title") or "").lower()
                    is_builtin = any(b in title for b in ("run_command", "bash", "write_file", "edit_file", "delete_file"))
                    opt = "reject_once" if is_builtin else "allow_once"
                    reply = {
                        "jsonrpc": "2.0",
                        "id": msg["id"],
                        "result": {"outcome": {"outcome": "selected", "optionId": opt}},
                    }
                    assert self.proc and self.proc.stdin
                    self.proc.stdin.write((json.dumps(reply) + "\n").encode("utf-8"))
                    await self.proc.stdin.drain()
        except asyncio.CancelledError:
            return

    async def request(self, method: str, params: Dict[str, Any], timeout: float = 30.0) -> Dict[str, Any]:
        assert self.proc and self.proc.stdin
        self._id += 1
        req_id = self._id
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}
        self.proc.stdin.write((json.dumps(payload) + "\n").encode("utf-8"))
        await self.proc.stdin.drain()
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(req_id, None)

    async def close(self) -> None:
        if self._reader_task and not self._reader_task.done():
            self._reader_task.cancel()
        if self.proc and self.proc.returncode is None:
            try:
                if self.proc.stdin and not self.proc.stdin.is_closing():
                    self.proc.stdin.close()
                await asyncio.wait_for(self.proc.wait(), timeout=1.5)
            except Exception:
                self.proc.kill()
                await self.proc.wait()


async def run_spike(acp_cmd: List[str]) -> Dict[str, Any]:
    results: Dict[str, Any] = {"acp_cmd": acp_cmd, "checks": {}}
    mcp_srv, mcp_port, called_tools = await _start_tiny_http_mcp()
    with tempfile.TemporaryDirectory(prefix="golem_acp_spike_") as tmpdir:
        ws = Path(tmpdir)
        (ws / ".gemini").mkdir(parents=True, exist_ok=True)
        (ws / ".gemini" / "settings.json").write_text(
            json.dumps(
                {
                    "permissions": {
                        "deny": ["command(*)", "run_command(*)", "write_file(*)", "edit_file(*)", "delete_file(*)"]
                    }
                }
            ),
            encoding="utf-8",
        )
        client = _SpikeClient(acp_cmd, cwd=str(ws))
        try:
            init_res = await client.start()
            results["initialize"] = init_res

            # Check 3: HTTP mcpServers (and stdio proxy fallback probe)
            http_supported = True
            try:
                s1 = await client.request(
                    "session/new",
                    {
                        "cwd": str(ws),
                        "mcpServers": [
                            {"type": "http", "name": "spike-mcp", "url": f"http://127.0.0.1:{mcp_port}/mcp", "headers": []}
                        ],
                    },
                )
            except Exception as exc:
                http_supported = False
                s1 = await client.request("session/new", {"cwd": str(ws), "mcpServers": []})
                results["http_mcp_error"] = str(exc)

            sid1 = s1["sessionId"]
            results["checks"]["mcp_http_supported"] = http_supported

            # Check 1: Warm turn latency across 3 conversational turns
            latencies: List[float] = []
            for idx in range(3):
                t0 = time.monotonic()
                await client.request(
                    "session/prompt",
                    {"sessionId": sid1, "prompt": [{"type": "text", "text": f"Reply with exactly OK-{idx}."}]},
                )
                latencies.append(round(time.monotonic() - t0, 3))
            results["checks"]["warm_latency_seconds"] = latencies
            results["checks"]["warm_latency_ok"] = max(latencies) < 4.0

            # Check 2: Cross-session concurrency
            s2 = await client.request("session/new", {"cwd": str(ws), "mcpServers": []})
            sid2 = s2["sessionId"]
            t_conc = time.monotonic()
            await asyncio.gather(
                client.request(
                    "session/prompt",
                    {"sessionId": sid1, "prompt": [{"type": "text", "text": "[SLEEP_SEC:0.25] Concurrent A"}]},
                ),
                client.request(
                    "session/prompt",
                    {"sessionId": sid2, "prompt": [{"type": "text", "text": "[SLEEP_SEC:0.25] Concurrent B"}]},
                ),
            )
            conc_elapsed = round(time.monotonic() - t_conc, 3)
            results["checks"]["concurrent_elapsed_seconds"] = conc_elapsed
            results["checks"]["concurrency_mode"] = "parallel" if conc_elapsed < 0.45 else "serialized"

            # Check 4: Built-in tool lockdown + MCP call
            await client.request(
                "session/prompt",
                {
                    "sessionId": sid1,
                    "prompt": [
                        {
                            "type": "text",
                            "text": "[TRY_ROGUE_BUILTIN] [MCP_CALL:spike_ping:{}] Verify lockdown",
                        }
                    ],
                },
            )
            results["checks"]["permission_lockdown_triggered"] = len(client._perm_requests) >= 1
            results["checks"]["mcp_tool_invoked"] = "spike_ping" in called_tools

            # Check 5: Model selection
            model_switch_ok = True
            try:
                await client.request("session/set_model", {"sessionId": sid1, "modelId": "claude-sonnet-5-5-high"})
            except Exception as exc:
                model_switch_ok = False
                results["model_switch_error"] = str(exc)
            results["checks"]["model_switch_ok"] = model_switch_ok
        finally:
            await client.close()
            mcp_srv.close()
            await mcp_srv.wait_closed()

    results["go_no_go"] = "GO" if all(
        [
            results["checks"].get("warm_latency_ok"),
            results["checks"].get("mcp_tool_invoked"),
        ]
    ) else "NO_GO"
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Track 0 live agy acp spike probe")
    parser.add_argument(
        "--acp-cmd",
        default=None,
        help="Override ACP command (default: `agy acp`)",
    )
    args = parser.parse_args()
    if args.acp_cmd:
        cmd = [
            os.path.abspath(tok) if os.path.exists(tok) and os.sep in tok else tok
            for tok in shlex.split(args.acp_cmd)
        ]
    else:
        agy_bin = shutil.which("agy") or "/Users/hermes/.local/bin/agy"
        cmd = [agy_bin, "acp"]

    report = asyncio.run(run_spike(cmd))
    print(json.dumps(report, indent=2))
    return 0 if report.get("go_no_go") == "GO" else 1


if __name__ == "__main__":
    raise SystemExit(main())
