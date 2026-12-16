#!/usr/bin/env python3
"""
tests/test_fleet_manager_ssh.py
Verification suite for pure SSH/Tailscale `FleetManager` (`golem/fleet.py`):
- 5-node topology & alias resolution (`resolve_node`, `list_nodes`)
- Windows CMD wrapping (`wrap_windows_command`)
- Local and remote SSH node probing (`probe_node`, `probe_all_nodes`)
- Tailscale logged-out / SSH unreachable handling
- Fleet AGY version audit (`update_fleet_agy`) and executive update report formatting (`format_fleet_update_report`)
"""

from __future__ import annotations

import asyncio
import os
import sys
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from golem.fleet import (
    FleetManager,
    NODE_ALIASES,
    TOPOLOGY_SPECS,
    format_fleet_update_report,
    wrap_windows_command,
)


def _make_fake_proc(returncode: int = 0, stdout: str = "", stderr: str = ""):
    proc = MagicMock()
    proc.returncode = returncode
    proc.communicate = AsyncMock(return_value=(stdout.encode("utf-8"), stderr.encode("utf-8")))
    proc.kill = MagicMock()
    return proc


class TestFleetManagerTopologyAndHelpers(unittest.TestCase):
    def test_topology_specs_and_aliases(self):
        fm = FleetManager()
        self.assertEqual(
            set(fm.topology.keys()),
            {"fleet-control", "homelab-ops", "cloud-ops", "dev-grid", "compute-grid"},
        )
        self.assertEqual(fm.resolve_node("hermes")["label"], "homelab-ops")
        self.assertEqual(fm.resolve_node("localhost")["label"], "fleet-control")
        self.assertEqual(fm.resolve_node("localhost")["target_machine"], "local")
        self.assertEqual(fm.resolve_node("desktop-pc")["target_machine"], "desktop-pc")
        self.assertEqual(fm.resolve_node("personal-laptop")["label"], "dev-grid")
        self.assertEqual(fm.resolve_node("personal-laptop")["ssh_target"], "personal-laptop")
        self.assertEqual(fm.resolve_node("oci-machine")["label"], "cloud-ops")
        self.assertIn("gpu", NODE_ALIASES)
        self.assertEqual(len(fm.list_nodes()), 5)

    def test_wrap_windows_command(self):
        wrapped = wrap_windows_command("cd /d C:\\Users\\Carl && nvidia-smi 2>/dev/null")
        self.assertTrue(wrapped.startswith("cmd.exe /c"))
        self.assertIn("2>nul", wrapped)
        self.assertIn("nvidia-smi", wrapped)
        # Simple non-POSIX command passes through cleanly
        self.assertEqual(wrap_windows_command("nvidia-smi"), "nvidia-smi")


class TestFleetManagerAsyncProbes(unittest.IsolatedAsyncioTestCase):
    async def test_probe_remote_oci_node_over_ssh(self):
        fm = FleetManager()
        fake_proc = _make_fake_proc(returncode=0, stdout="up 14 days, 3 hours | Disk: 28%\n")
        with patch("asyncio.create_subprocess_exec", new=AsyncMock(return_value=fake_proc)) as mock_exec:
            res = await fm.probe_node("oci-machine", timeout=5.0)

        self.assertEqual(res["node"], "oci-machine")
        self.assertTrue(res["online"])
        self.assertIn("up 14 days", res["status"])
        called_args = mock_exec.call_args.args
        self.assertEqual(called_args[0], "ssh")
        self.assertIn("BatchMode=yes", called_args)

    async def test_probe_personal_laptop_asleep_fails_gracefully(self):
        fm = FleetManager()
        with patch("asyncio.create_subprocess_exec", side_effect=asyncio.TimeoutError()):
            res = await fm.probe_node("personal-laptop", timeout=1.0)

        self.assertEqual(res["node"], "personal-laptop")
        self.assertFalse(res["online"])
        self.assertIn("Sleeping", res["status"])

    async def test_probe_node_detects_tailscale_logged_out(self):
        fm = FleetManager()
        fake_proc = _make_fake_proc(returncode=255, stderr="Tailscale: Logged out. Please run tailscale up.")
        with patch("asyncio.create_subprocess_exec", new=AsyncMock(return_value=fake_proc)):
            res = await fm.probe_node("desktop-pc", timeout=2.0)

        self.assertFalse(res["online"])
        self.assertEqual(res["status"], "Tailscale Logged Out")

    async def test_update_fleet_agy_and_format_report(self):
        fm = FleetManager()

        async def _fake_update_node(node: str, timeout: float = 30.0):
            if node == "hermes":
                return {"node": "hermes", "status": "Updated (v1.5.0)"}
            if node == "personal-laptop":
                return {"node": "personal-laptop", "status": "Skipped (Offline)"}
            return {"node": node, "status": "Up-to-date (v1.5.0)"}

        with patch.object(fm, "update_node_agy", side_effect=_fake_update_node):
            results = await fm.update_fleet_agy(timeout=10.0)

        self.assertEqual(len(results), 4)
        report = format_fleet_update_report(
            agy_results=results,
            stdout_output="Ran 120 tests in 2.41s\nOK",
            git_rev="abc1234",
            closed_count=1,
        )
        self.assertIn("Full-Stack Update & Refresh Complete", report)
        self.assertIn("120/120 tests clean in 2.41s", report)
        self.assertIn("abc1234", report)
        self.assertIn("gracefully closed 1 open task(s)", report)
        self.assertIn("Updated (v1.5.0)", report)
        self.assertNotIn("Herdr", report)


if __name__ == "__main__":
    unittest.main()
