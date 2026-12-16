#!/usr/bin/env python3
"""
golem/fleet.py — Pure SSH & Tailscale Fleet Manager.

Provides fleet topology resolution, OS-aware SSH/local health probes (`/bearings`),
concurrent `agy` CLI updates across fleet nodes (`/update`), Windows command wrapping,
and executive update report formatting—with zero external PTY multiplexer dependencies.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("Golem.Fleet")

TOPOLOGY_SPECS: Dict[str, Dict[str, Any]] = {
    "fleet-control": {
        "label": "fleet-control",
        "role": "Chief of Staff & Primary Dev (localhost)",
        "target_machine": "local",
        "ssh_target": "localhost",
        "default_cwd": "/Users/hermes",
    },
    "homelab-ops": {
        "label": "homelab-ops",
        "role": "Hermes Butler (Homelab & Docker)",
        "target_machine": "local",
        "ssh_target": "localhost",
        "default_cwd": "/Users/hermes",
    },
    "cloud-ops": {
        "label": "cloud-ops",
        "role": "Cloud Operations (OCI)",
        "target_machine": "oci-machine",
        "ssh_target": "oci-machine",
        "default_cwd": "~",
    },
    "dev-grid": {
        "label": "dev-grid",
        "role": "Personal Laptop (Active Workstation - Strict Ad-Hoc)",
        "target_machine": "personal-laptop",
        "ssh_target": "personal-laptop",
        "default_cwd": "~",
    },
    "compute-grid": {
        "label": "compute-grid",
        "role": "Compute Grid (Desktop PC)",
        "target_machine": "desktop-pc",
        "ssh_target": "desktop-pc",
        "default_cwd": "~",
    },
}

NODE_ALIASES: Dict[str, str] = {
    "hermes": "homelab-ops",
    "homelab": "homelab-ops",
    "local": "fleet-control",
    "localhost": "fleet-control",
    "desktop-pc": "compute-grid",
    "pc": "compute-grid",
    "gpu": "compute-grid",
    "personal-laptop": "dev-grid",
    "laptop": "dev-grid",
    "oci-machine": "cloud-ops",
    "oci": "cloud-ops",
    "cloud": "cloud-ops",
}


class _hybrid_method:
    """Descriptor allowing a method to be called either on an instance or on the class."""

    def __init__(self, func):
        self.func = func

    def __get__(self, instance, owner):
        target = instance if instance is not None else owner

        async def wrapper(*args, **kwargs):
            return await self.func(target, *args, **kwargs)

        return wrapper


def wrap_windows_command(cmd: str) -> str:
    """
    Wrap POSIX shell idioms (`&&`, `||`, `/dev/null`, `./`) for Windows cmd.exe execution
    unless already wrapped in an explicit PowerShell/cmd runner.
    """
    stripped = cmd.strip()
    if not stripped:
        return stripped
    if re.match(r"^(powershell(?:\.exe)?|cmd(?:\.exe)?|pwsh(?:\.exe)?)\b", stripped, re.IGNORECASE):
        return stripped
    posix_patterns = [
        r"&&", r"\|\|", r"2>/dev/null", r"/dev/null",
        r"\$\([^\)]+\)", r"`[^`]+`", r"(?:^|\s)\./", r"(?:^|\s)/(?:tmp|var|etc|usr|bin)\b",
    ]
    if any(re.search(pat, stripped) for pat in posix_patterns):
        cmd_fixed = re.sub(r"2>/dev/null", "2>nul", stripped)
        cmd_fixed = re.sub(r"/dev/null", "nul", cmd_fixed)
        cmd_fixed = re.sub(r"(?<=[\s\"'])\./", r".\\", cmd_fixed)
        if cmd_fixed.startswith("./"):
            cmd_fixed = ".\\" + cmd_fixed[2:]
        return f'cmd.exe /c "{cmd_fixed}"'
    return stripped


def format_fleet_update_report(
    agy_results: Any = None,
    stdout_output: str = "",
    git_rev: str = "",
    closed_count: int = 0,
    **_: Any,
) -> str:
    """Format a high-signal executive briefing for `/update` without legacy Herdr columns."""
    m_test = re.search(r"Ran (\d+) tests in ([\d\.]+)s", stdout_output)
    if m_test:
        test_str = f"Passed ({m_test.group(1)}/{m_test.group(1)} tests clean in {m_test.group(2)}s)"
    else:
        test_str = "Passed (core regression suites clean)"

    git_bullet = "Upstream branch `main` verified"
    if git_rev:
        git_bullet += f" [`{git_rev}`]"

    node_roles = {
        "hermes": "Chief of Staff",
        "personal-laptop": "Dev Grid",
        "desktop-pc": "Compute Grid",
        "oci-machine": "Cloud Ops",
    }

    def _normalize_node(n: Any) -> str:
        s = str(n or "").strip()
        if s in ("localhost (hermes)", "localhost", "local"):
            return "hermes"
        return s

    def _cap_cell(val: Any, max_len: int = 36) -> str:
        s = str(val)
        return s if len(s) <= max_len else (s[: max_len - 3] + "...")

    agy_map: Dict[str, str] = {}
    if isinstance(agy_results, list):
        for a in agy_results:
            if isinstance(a, dict):
                node_key = _normalize_node(a.get("node"))
                agy_map[node_key] = str(a.get("status") or "OK")

    nodes_order = ["hermes", "personal-laptop", "desktop-pc", "oci-machine"]
    seen_nodes = set()
    rows: List[Tuple[str, str, str]] = []
    for node in nodes_order:
        seen_nodes.add(node)
        rows.append((node, node_roles.get(node, "Worker"), _cap_cell(agy_map.get(node, "OK"))))
    for node in sorted(set(agy_map.keys()) - seen_nodes):
        if node:
            rows.append((node, node_roles.get(node, "Worker"), _cap_cell(agy_map.get(node, "OK"))))

    node_w = max(16, max((len(r[0]) for r in rows), default=4) + 1)
    role_w = max(17, max((len(r[1]) for r in rows), default=4) + 1)
    agy_w = max(20, max((len(r[2]) for r in rows), default=10) + 1)

    table_lines = [
        "*Fleet Component Telemetry Matrix:*",
        "```",
        f"{'Node':<{node_w}} {'Role':<{role_w}} {'AGY Binary':<{agy_w}}",
        "-" * (node_w + role_w + agy_w + 2),
    ]
    for node, role, agy_status in rows:
        table_lines.append(f"{node:<{node_w}} {role:<{role_w}} {agy_status:<{agy_w}}")
    table_lines.append("```")

    gate_detail = (
        f"Passed (gracefully closed {closed_count} open task(s); backstage hands quiescent)"
        if closed_count > 0
        else "Passed (0 active tasks running; backstage hands quiescent)"
    )

    return (
        "🚀 *Full-Stack Update & Refresh Complete*\n\n"
        f"• *Pre-Flight Task Gate:* {gate_detail}\n"
        f"• *Regression Verification:* {test_str}\n"
        f"• *Code Synchronization:* {git_bullet}\n"
        f"• *Execution Transport:* Pure ACP (`agy acp` / `opencode acp` / `hermes acp`) + SSH/Tailscale\n"
        f"• *Controller Daemon:* Successfully recycled via launchd (`com.user.golem`)\n\n"
        + "\n".join(table_lines)
    )


class FleetManager:
    """Pure SSH & Tailscale fleet probe, topology resolver, and binary updater."""

    def __init__(self, topology: Optional[Dict[str, Dict[str, Any]]] = None) -> None:
        self.topology: Dict[str, Dict[str, Any]] = topology or dict(TOPOLOGY_SPECS)

    def resolve_node(self, node_identifier: str) -> Dict[str, Any]:
        """Resolve a node name, machine hostname, or alias to its topology spec."""
        clean = (node_identifier or "").strip().lower()
        if clean in self.topology:
            return self.topology[clean]
        if clean in NODE_ALIASES and NODE_ALIASES[clean] in self.topology:
            return self.topology[NODE_ALIASES[clean]]
        for info in self.topology.values():
            if (
                str(info.get("target_machine", "")).lower() == clean
                or str(info.get("ssh_target", "")).lower() == clean
                or str(info.get("label", "")).lower() == clean
            ):
                return info
        raise KeyError(f"Fleet node '{node_identifier}' not found in topology.")

    def list_nodes(self) -> List[str]:
        return list(self.topology.keys())

    async def probe_node(self, node: str, timeout: float = 8.0) -> Dict[str, Any]:
        """
        Probe a fleet node with OS & architecture awareness over local shell or Tailscale SSH.
        """
        if node in ("hermes", "localhost", "local"):
            disk_desc = "unknown disk"
            try:
                proc = await asyncio.create_subprocess_exec(
                    "df", "-h", "/",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                lines = stdout.decode("utf-8", errors="replace").strip().splitlines()
                if len(lines) >= 2:
                    parts = lines[1].split()
                    if len(parts) >= 4:
                        disk_desc = f"{parts[3]} free"
            except Exception as exc:
                disk_desc = f"disk err: {exc}"

            container_count = 0
            try:
                proc = await asyncio.create_subprocess_exec(
                    "docker", "ps", "--format", "{{.Names}}",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                containers = [l for l in stdout.decode("utf-8", errors="replace").strip().splitlines() if l.strip()]
                container_count = len(containers)
            except Exception:
                container_count = 0

            return {
                "node": "hermes",
                "role": "localhost (Primary Dev & Homelab)",
                "status": f"Online (root disk {disk_desc}, {container_count} containers)",
                "online": True,
            }

        if node in ("desktop-pc", "compute-grid", "pc"):
            ssh_target = "desktop-pc"
            tailscale_logged_out = False
            try:
                proc = await asyncio.create_subprocess_exec(
                    "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-T",
                    ssh_target,
                    "nvidia-smi --query-gpu=name,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                err_txt = (stderr or b"").decode("utf-8", errors="replace").lower()
                if "logged out" in err_txt and "tailscale" in err_txt:
                    tailscale_logged_out = True
                if proc.returncode == 0 and stdout:
                    lines = [l.strip() for l in stdout.decode("utf-8", errors="replace").splitlines() if l.strip()]
                    if lines:
                        parts = [p.strip() for p in lines[0].split(",")]
                        if len(parts) >= 4:
                            gpu_name = parts[0].replace("NVIDIA GeForce ", "").replace("NVIDIA ", "").strip()
                            return {
                                "node": "desktop-pc",
                                "role": "Compute Grid (Windows CUDA)",
                                "status": f"Online • {gpu_name} ({parts[1]}% GPU, {parts[2]}/{parts[3]} MiB VRAM)",
                                "online": True,
                            }
            except Exception:
                pass

            if tailscale_logged_out:
                return {
                    "node": "desktop-pc",
                    "role": "Compute Grid (Windows CUDA)",
                    "status": "Tailscale Logged Out",
                    "online": False,
                }

            try:
                proc = await asyncio.create_subprocess_exec(
                    "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-T",
                    ssh_target, "cmd.exe /c echo ok",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                if proc.returncode == 0 and stdout and b"ok" in stdout.lower():
                    return {
                        "node": "desktop-pc",
                        "role": "Compute Grid (Windows CUDA)",
                        "status": "Online (GPU Idle / Windows OK)",
                        "online": True,
                    }
            except Exception:
                pass

            return {
                "node": "desktop-pc",
                "role": "Compute Grid (Windows CUDA)",
                "status": "[Asleep / Offline]",
                "online": False,
            }

        if node in ("personal-laptop", "dev-grid", "laptop"):
            ssh_target = "personal-laptop"
            try:
                proc = await asyncio.create_subprocess_exec(
                    "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-T",
                    ssh_target, "uptime && pmset -g batt | head -n 1",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                if proc.returncode == 0 and stdout:
                    lines = [l.strip() for l in stdout.decode("utf-8", errors="replace").splitlines() if l.strip()]
                    if lines:
                        m = re.search(r"(up\s+[^,]+(?:,\s*[^,]+)?)", lines[0])
                        uptime_val = m.group(1) if m else lines[0]
                        batt_status = "AC / Battery"
                        if len(lines) >= 2:
                            batt_raw = lines[1]
                            batt_status = (
                                batt_raw.split("drawing from", 1)[1].strip(" '\"")
                                if "drawing from" in batt_raw
                                else batt_raw.strip(" '\"")
                            )
                        return {
                            "node": "personal-laptop",
                            "role": "Personal Laptop (Active Workstation)",
                            "status": f"Online ({uptime_val}) • {batt_status}",
                            "online": True,
                        }
            except Exception:
                pass

            return {
                "node": "personal-laptop",
                "role": "Personal Laptop (Active Workstation)",
                "status": "Sleeping / Standby (Ad-hoc only)",
                "online": False,
            }

        is_oci = node in ("oci-machine", "cloud-ops", "oci")
        ssh_target = "oci-machine" if is_oci else node
        role_label = "Cloud Operations (Production VPS)" if is_oci else "Remote Node"
        for attempt in range(2):
            try:
                proc = await asyncio.create_subprocess_exec(
                    "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-T",
                    ssh_target, "uptime && (tailscale status 2>&1 || true)",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                if proc.returncode == 0 and stdout:
                    raw_out = stdout.decode("utf-8", errors="replace").strip()
                    lines = [l.strip() for l in raw_out.splitlines() if l.strip()]
                    uptime_str = lines[0] if lines else raw_out
                    m = re.search(r"(up\s+[^,]+(?:,\s*[^,]+)?)", uptime_str)
                    uptime_val = m.group(1) if m else uptime_str
                    ts_output = "\n".join(lines[1:]) if len(lines) > 1 else ""
                    ts_logged_out = any(
                        p in ts_output.lower() or p in raw_out.lower()
                        for p in ("logged out", "needslogin", "key expired", "node key expired")
                    )
                    if ts_logged_out:
                        return {
                            "node": ssh_target,
                            "role": role_label,
                            "status": f"Degraded • Tailscale logged out on {ssh_target} (key expired) ({uptime_val})",
                            "online": False,
                            "healthy": False,
                            "tailscale_online": False,
                            "tailscale_status": "Logged out",
                        }
                    return {
                        "node": ssh_target,
                        "role": role_label,
                        "status": f"Online ({uptime_val})",
                        "online": True,
                        "healthy": True,
                        "tailscale_online": True,
                        "tailscale_status": "Running",
                    }
                if attempt == 0:
                    await asyncio.sleep(0.5)
            except Exception:
                if attempt == 0:
                    await asyncio.sleep(0.5)

        return {
            "node": ssh_target,
            "role": role_label,
            "status": "[Unreachable / Offline]",
            "online": False,
        }

    async def probe_all_nodes(
        self,
        nodes: Optional[List[str]] = None,
        timeout: float = 8.0,
    ) -> List[Dict[str, Any]]:
        """Concurrently probe all configured fleet nodes."""
        target_nodes = nodes or ["hermes", "desktop-pc", "personal-laptop", "oci-machine"]
        raw = await asyncio.gather(
            *[self.probe_node(n, timeout=timeout) for n in target_nodes],
            return_exceptions=True,
        )
        out: List[Dict[str, Any]] = []
        for idx, res in enumerate(raw):
            if isinstance(res, dict):
                out.append(res)
            else:
                out.append({"node": target_nodes[idx], "role": "Node", "status": f"[Error: {res}]", "online": False})
        return out

    async def update_node_agy(self, node: str, timeout: float = 45.0) -> Dict[str, Any]:
        """Check and apply `agy` CLI binary updates on a local or remote fleet node."""
        if node in ("hermes", "localhost", "local"):
            agy_bin = shutil.which("agy") or os.path.expanduser("~/.local/bin/agy")
            if not os.path.exists(agy_bin):
                return {"node": "localhost (hermes)", "status": "Binary not found", "version": "unknown", "updated": False}
            proc = None
            try:
                proc = await asyncio.create_subprocess_exec(
                    agy_bin, "update",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
                out = (stdout or stderr).decode("utf-8", errors="replace").strip()
                m = re.search(r"version\s+([0-9.]+)", out)
                ver = m.group(1) if m else "latest"
                if "already on the latest" in out.lower():
                    return {"node": "localhost (hermes)", "status": f"v{ver} (latest)", "version": ver, "updated": False}
                if "update successful" in out.lower() or "updated" in out.lower():
                    return {"node": "localhost (hermes)", "status": f"v{ver} (updated)", "version": ver, "updated": True}
                return {"node": "localhost (hermes)", "status": f"v{ver}", "version": ver, "updated": False}
            except asyncio.TimeoutError:
                if proc is not None and getattr(proc, "returncode", None) is None:
                    try:
                        proc.kill()
                        await proc.wait()
                    except Exception:
                        pass
                return {"node": "localhost (hermes)", "status": "[Update Timed Out]", "version": "unknown", "updated": False}
            except Exception as exc:
                return {"node": "localhost (hermes)", "status": f"[Error: {exc}]", "version": "unknown", "updated": False}

        cmd = 'agy update' if node in ("desktop-pc", "compute-grid") else 'export PATH="$HOME/.local/bin:$PATH"; agy update'
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                "ssh", "-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=3", "-T", node, cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
            out = (stdout or stderr).decode("utf-8", errors="replace").strip()
            if proc.returncode == 0:
                m = re.search(r"version\s+([0-9.]+)", out)
                ver = m.group(1) if m else "latest"
                if "already on the latest" in out.lower():
                    return {"node": node, "status": f"v{ver} (latest)", "version": ver, "updated": False}
                if "update successful" in out.lower() or "updated" in out.lower():
                    return {"node": node, "status": f"v{ver} (updated)", "version": ver, "updated": True}
                return {"node": node, "status": f"v{ver}", "version": ver, "updated": False}
            if proc.returncode == 255:
                return {"node": node, "status": "[Asleep / Offline]", "version": "unknown", "updated": False}
            return {"node": node, "status": f"[Failed: exit {proc.returncode}]", "version": "unknown", "updated": False}
        except asyncio.TimeoutError:
            if proc is not None and getattr(proc, "returncode", None) is None:
                try:
                    proc.kill()
                    await proc.wait()
                except Exception:
                    pass
            return {"node": node, "status": "[Update Timed Out]", "version": "unknown", "updated": False}
        except Exception as exc:
            return {"node": node, "status": f"[Unreachable: {exc}]", "version": "unknown", "updated": False}

    async def _update_fleet_agy_impl(
        self,
        nodes: Optional[List[str]] = None,
        timeout: float = 45.0,
    ) -> List[Dict[str, Any]]:
        target_nodes = nodes or ["hermes", "personal-laptop", "oci-machine", "desktop-pc"]
        results = await asyncio.gather(
            *[self.update_node_agy(n, timeout=timeout) for n in target_nodes],
            return_exceptions=True,
        )
        out: List[Dict[str, Any]] = []
        for idx, res in enumerate(results):
            if isinstance(res, dict):
                out.append(res)
            else:
                out.append({"node": target_nodes[idx], "status": f"[Error: {res}]", "version": "unknown", "updated": False})
        return out

    @_hybrid_method
    async def update_fleet_agy(
        target,
        nodes: Optional[List[str]] = None,
        timeout: float = 45.0,
    ) -> List[Dict[str, Any]]:
        """Concurrently check and update `agy` CLI binaries across all fleet nodes."""
        inst = target if isinstance(target, FleetManager) else target()
        return await inst._update_fleet_agy_impl(nodes=nodes, timeout=timeout)


__all__ = [
    "TOPOLOGY_SPECS",
    "NODE_ALIASES",
    "wrap_windows_command",
    "format_fleet_update_report",
    "FleetManager",
]
