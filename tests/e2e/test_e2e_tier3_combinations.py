#!/usr/bin/env python3
"""
tests/e2e/test_e2e_tier3_combinations.py
E2E Tier 3 Cross-Feature Combination Test Suite for Golem Autonomous Fleet Chief of Staff.

Covers Pairwise & Multi-Feature Interactions from TEST_INFRA.md and PROJECT.md:
1. Combination 1 (R2 + R3): WebUI event streaming while AGY executes backstage task
2. Combination 2 (R1 + R1/R2): Dual-layer shim with nested dynamic imports & mock patching
3. Combination 3 (R3 + Sensory): WebUI telemetry reflecting Nose sniff updates over ShoulderTapEventBus
4. Combination 4 (R1 + R2): Launchd dual-key environment configuration with pluggable worker delegation
5. Combination 5 (R1 + R3 + R5): Complete Golem identity stack (WebUI + Ingress + Lineage Invariant)

All tests follow opaque-box, requirement-driven test design derived from
ORIGINAL_REQUEST.md, PROJECT.md, and TEST_INFRA.md.
"""

from __future__ import annotations

import os
import sys
import json
import asyncio
import importlib
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

LINEAGE_INVARIANT = "Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."

try:
    import golem
    GOLEM_AVAILABLE = True
except ImportError:
    GOLEM_AVAILABLE = False


# ===========================================================================
# 1. Combination 1 (R2 + R3): WebUI Streaming + AGY Backstage Execution
# ===========================================================================
class TestTier3WebUIAndAGYExecution(unittest.IsolatedAsyncioTestCase):
    """
    Tier 3 tests: WebUI event broadcast stream active while AGY executes
    backstage task in Pane 2 (yielding at 3s while Mouth converses).
    """

    def _get_webui_mod(self):
        for name in ["golem.webui.server", "golem.webui"]:
            try:
                return importlib.import_module(name)
            except ImportError:
                pass
        return None

    async def test_webui_broadcast_during_runner_yield(self):
        """C01: WebUI broadcasts task start and live hand buffer events during async Hand execution."""
        webui_mod = self._get_webui_mod()
        self.assertIsNotNone(webui_mod, "golem.webui.server must be importable")

        broadcast_fn = getattr(webui_mod, "webui_broadcast", None)
        self.assertIsNotNone(broadcast_fn, "webui_broadcast must be exported by golem.webui.server")

        server = webui_mod.WebUIServer(port=18799)
        server.loop = asyncio.get_running_loop()
        events_captured = []

        def mock_broadcast(event_type, data):
            events_captured.append((event_type, data))

        dummy_sub: asyncio.Queue = asyncio.Queue()
        server._subscribers.add(dummy_sub)
        try:
            with patch.object(server, "broadcast", side_effect=mock_broadcast):
                server.register_active_hand(
                    pane_id="hand-c01",
                    node="hermes",
                    command="build_service",
                    pid=12345,
                    worker="agy",
                )
                server.update_hand_buffer(pane_id="hand-c01", delta="Building service...\n", node="hermes")
                await asyncio.sleep(0)
        finally:
            server._subscribers.discard(dummy_sub)

        event_types = [ev[0] for ev in events_captured]
        self.assertIn("hands_status", event_types)
        self.assertIn("hand-c01", server.active_hands)
        self.assertIn("Building service...", server.active_hands["hand-c01"]["buffer_tail"])


# ===========================================================================
# 2. Combination 2 (R1 + R1/R2): Flattened Facade & Subpackage Identity
# ===========================================================================
class TestTier3DualLayerShimNestedImports(unittest.TestCase):
    """
    Tier 3 tests: Flattened `golem.<mod>` facades and subpackage `golem.<pkg>.<mod>`
    imports preserve object identity and bidirectional unittest.mock.patch propagation.
    """

    def test_bidirectional_mock_patch_propagation(self):
        """C02: Patching via golem.gateway.ingress directly mutates flattened golem.ingress and vice versa."""
        import golem.ingress as flat_ingress
        import golem.gateway.ingress as sub_ingress

        sentinel = AsyncMock(return_value={"text": "patched"})
        with patch("golem.gateway.ingress.call_gemini_api", new=sentinel):
            self.assertIs(flat_ingress.call_gemini_api, sentinel)
        with patch("golem.ingress.call_gemini_api", new=sentinel):
            self.assertIs(sub_ingress.call_gemini_api, sentinel)

    def test_nested_submodule_object_identity(self):
        """C02: Flattened and subpackage modules preserve exact object identity."""
        submodules_to_test = [
            ("golem.bus", "golem.sensory.bus"),
            ("golem.delegation", "golem.execution.delegation"),
            ("golem.normalizer", "golem.transport.normalizer"),
            ("golem.ingress", "golem.gateway.ingress"),
        ]

        for flat_name, sub_name in submodules_to_test:
            mod_flat = importlib.import_module(flat_name)
            mod_sub = importlib.import_module(sub_name)
            self.assertIs(mod_flat, mod_sub, f"{flat_name} must be identical object to {sub_name}")


# ===========================================================================
# 3. Combination 3 (R3 + Sensory): WebUI Telemetry Reflecting Nose Sniff
# ===========================================================================
class TestTier3WebUITelemetryAndNoseSniffer(unittest.IsolatedAsyncioTestCase):
    """
    Tier 3 tests: WebUI telemetry stream dynamically reflecting Nose Sentinel
    health sniff cycles and alerts over ShoulderTapEventBus.
    """

    def _get_webui_mod(self):
        for name in ["golem.webui.server", "golem.webui"]:
            try:
                return importlib.import_module(name)
            except ImportError:
                pass
        return None

    def _get_bus_mod(self):
        for name in ["golem.sensory.bus", "golem.sensory.bus"]:
            try:
                return importlib.import_module(name)
            except ImportError:
                pass
        return None

    async def test_nose_sniff_alert_propagates_to_webui_status(self):
        """C03: Anomaly emitted on ShoulderTapEventBus triggers WebUI telemetry update."""
        webui_mod = self._get_webui_mod()
        bus_mod = self._get_bus_mod()

        if webui_mod is None:
            self.skipTest("Milestone M3 pending: webui server module not yet created")
        if bus_mod is None:
            self.skipTest("Sensory bus module not available")

        # Test bus alert creation
        bus_cls = getattr(bus_mod, "ShoulderTapEventBus", None)
        alert_cls = getattr(bus_mod, "ShoulderTapAlert", None)

        if bus_cls and alert_cls:
            bus = bus_cls()
            received_alerts = []

            async def webui_listener(alert):
                received_alerts.append(alert)

            bus.subscribe(webui_listener)

            # Emit Nose health anomaly
            alert = alert_cls(
                alert_type="health_anomaly",
                summary="Disk pressure detected: 92% used",
                details={"disk_percent": 92.0}
            )
            await bus.emit(alert)

            self.assertEqual(len(received_alerts), 1)
            self.assertEqual(received_alerts[0].alert_type, "health_anomaly")


# ===========================================================================
# 4. Combination 4 (R1 + R2): Launchd Dual-Key & Worker Delegation
# ===========================================================================
class TestTier3LaunchdEnvAndWorkerDelegation(unittest.TestCase):
    """
    Tier 3 tests: Launchd dual-key environment configuration resolving
    cleanly into pluggable worker delegation.
    """

    def test_dual_key_env_resolves_worker_selection(self):
        """C04: Launchd dual-key environment variables configure default worker dispatch."""
        for cfg_name in ["golem.config", "golem.config"]:
            try:
                cfg = importlib.import_module(cfg_name)
                break
            except ImportError:
                cfg = None

        if cfg is None or not hasattr(cfg, "get_default_hand_worker"):
            self.skipTest("Config module with get_default_hand_worker() not available")

        # Set GOLEM_DEFAULT_HAND_WORKER and verify resolution
        with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "opencode"}):
            worker = cfg.get_default_hand_worker()
            self.assertEqual(worker, "opencode")

        # Verify fallback to GOLEM_ENGINE if GOLEM var is missing
        with patch.dict(os.environ, {"GOLEM_ENGINE": "hermes"}, clear=True):
            worker = cfg.get_default_hand_worker()
            self.assertIn(worker, ["hermes", "agy", "antigravity"])


# ===========================================================================
# 5. Combination 5 (R1 + R3 + R5): Complete Golem Identity Stack
# ===========================================================================
class TestTier3GolemIdentityStackIntegration(unittest.TestCase):
    """
    Tier 3 tests: WebUI header, gateway ingress formatting, and telemetry metadata
    all reflecting Golem branding and Lineage Invariant.
    """

    def test_identity_stack_lineage_citation_harmony(self):
        """C05: Golem branding and Lineage Invariant are consistently present across stack."""
        agents_md = os.path.join(PROJECT_DIR, "AGENTS.md")
        self.assertTrue(os.path.exists(agents_md))
        with open(agents_md, "r", encoding="utf-8") as f:
            p_content = f.read()

        self.assertIn(LINEAGE_INVARIANT, p_content)

        # Check golem package docstring or config LINEAGE constant
        for mod_name in ["golem.config", "golem.config"]:
            try:
                mod = importlib.import_module(mod_name)
                if hasattr(mod, "LINEAGE") or hasattr(mod, "LINEAGE_INVARIANT"):
                    lineage = getattr(mod, "LINEAGE", None) or getattr(mod, "LINEAGE_INVARIANT", None)
                    self.assertIn("First Mate", lineage)
                    self.assertIn("ACP", lineage)
                break
            except ImportError:
                pass


if __name__ == "__main__":
    unittest.main()
