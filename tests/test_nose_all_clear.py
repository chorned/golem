#!/usr/bin/env python3
"""
tests/test_nose_all_clear.py
Unit and regression tests verifying NoseSentinel anomaly state tracking and the 'All Clear' resolution lifecycle:
  - Immediate alerting when a health anomaly is detected (smells_off=True).
  - 'All Clear' resolution alert emission when the system self-heals or transitions to clean (smells_off=False).
  - Suppression of redundant 'All Clear' alerts across multiple consecutive clean cycles.
  - Cycle re-triggering: new anomaly triggers health anomaly alert, followed by another 'All Clear' upon resolution.
  - Thread continuity: original Slack channel and thread_ts are preserved in the 'All Clear' resolution event.
  - Dynamic polling cadence: expedited polling during active anomalies, reverting to standard interval upon All Clear.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import os
import sys
import time
import tempfile
import unittest
from unittest.mock import MagicMock, AsyncMock, patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from golem.bus import ShoulderTapAlert, ShoulderTapEventBus
from golem.nose import NoseSentinel, FleetSnapshot, StatusDelta, AnomalyVerdict


class TestNoseAllClearLifecycle(unittest.IsolatedAsyncioTestCase):
    """Regression test suite for NoseSentinel anomaly state tracking and All Clear resolution."""

    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.bot_err_path = os.path.join(self.tmp_dir.name, "bot.err")
        with open(self.bot_err_path, "w", encoding="utf-8") as f:
            f.write("")

        self.bus = ShoulderTapEventBus()
        self.sentinel = NoseSentinel(
            bus=self.bus,
            bot_err_path=self.bot_err_path,
            interval_seconds=900.0,
            expedited_interval_seconds=60.0,
            max_expedited_interval_seconds=300.0,
            startup_mode="zero",
        )
        # Suppress external background subsystems during testing
        self.sentinel.sniff_emails = AsyncMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])
        self.sentinel.auto_archive_settled_tickets = AsyncMock(return_value={})

    async def asyncTearDown(self) -> None:
        await self.sentinel.stop()
        self.tmp_dir.cleanup()

    async def test_anomaly_detected_immediately_emits_health_anomaly_alert(self) -> None:
        """
        1. When an anomaly is detected, NoseSentinel immediately emits the health
        anomaly alert across the ShoulderTapEventBus.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        clean_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = clean_snap

        # Trigger log traceback error
        with open(self.bot_err_path, "a", encoding="utf-8") as f:
            f.write("2026-11-02 12:00:00 [ERROR] Unhandled daemon failure\n")
            f.write("Traceback (most recent call last):\n")
            f.write("  File 'server.py', line 42, in handle\n")
            f.write("ConnectionRefusedError: Failed to connect to Redis\n")

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap

            result = await self.sentinel.tick()

            # Immediate alert emission verification
            self.assertEqual(len(published_anomalies), 1)
            anomaly_alert = published_anomalies[0]
            self.assertEqual(anomaly_alert.alert_type, "health_anomaly")
            self.assertTrue(anomaly_alert.is_health_anomaly)
            self.assertTrue(anomaly_alert.is_nose_alert)
            self.assertFalse(anomaly_alert.is_all_clear)
            self.assertEqual(result, anomaly_alert)

            # State tracking verification
            self.assertTrue(self.sentinel._last_anomaly_active)
            self.assertIsNotNone(self.sentinel.active_anomaly)
            self.assertIn("crash_loop", self.sentinel.active_anomaly.get("category", ""))
            self.assertTrue(self.sentinel.active_anomaly.get("alert_dispatched"))

            # Cadence verification: expedited polling active
            self.assertEqual(self.sentinel.get_current_interval_seconds(), 60.0)

    async def test_next_clean_sniff_emits_all_clear_resolution_alert(self) -> None:
        """
        2. When the next sniff is clean (smells_off=False), NoseSentinel emits the
        'All Clear' resolution alert across the ShoulderTapEventBus.
        """
        published_resolutions: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_resolutions.append(alert),
            alert_types=["health_resolution"],
        )

        now = time.time()
        down_ts = now - 90.0

        # Stage an ongoing active anomaly
        self.sentinel.record_active_anomaly(
            verdict={"category": "crash_loop", "severity": "high", "summary": "Daemon crash loop in bot.err"},
            channel="C08HEALTH",
            thread_ts="1729111222.000333",
        )
        self.sentinel.active_anomaly["started_at"] = down_ts
        self.sentinel.active_anomaly["down_timestamp"] = down_ts

        self.assertTrue(self.sentinel._last_anomaly_active)
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 60.0)

        # Baseline snapshot matches recovered state (quiescent cycle)
        clean_snap = FleetSnapshot(
            timestamp=now,
            nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = clean_snap

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap

            result = await self.sentinel.tick()

            # 'All Clear' resolution alert emitted
            self.assertEqual(len(published_resolutions), 1)
            all_clear_alert = published_resolutions[0]
            self.assertEqual(all_clear_alert.alert_type, "health_resolution")
            self.assertTrue(all_clear_alert.is_health_resolution)
            self.assertTrue(all_clear_alert.is_all_clear)
            self.assertTrue(all_clear_alert.is_health_recovery)
            self.assertTrue(all_clear_alert.is_nose_alert)
            self.assertEqual(result, all_clear_alert)

            # Verification of message content and metadata
            self.assertTrue(all_clear_alert.summary.startswith("All Clear:"))
            self.assertIn("restored after", all_clear_alert.summary)
            meta = all_clear_alert.data
            self.assertTrue(meta.get("resolved"))
            self.assertTrue(meta.get("is_all_clear"))
            self.assertEqual(meta.get("status"), "healthy")
            self.assertGreaterEqual(meta.get("duration_seconds", 0), 90.0)

            # Channel / Thread continuity verification
            self.assertEqual(all_clear_alert.channel, "C08HEALTH")
            self.assertEqual(all_clear_alert.thread_ts, "1729111222.000333")

            # Active anomaly state cleared
            self.assertFalse(self.sentinel._last_anomaly_active)
            self.assertIsNone(self.sentinel.active_anomaly)

            # Cadence reset to standard 15m
            self.assertEqual(self.sentinel.get_current_interval_seconds(), 900.0)

    async def test_subsequent_clean_sniffs_do_not_re_emit_all_clear(self) -> None:
        """
        3. Subsequent clean sniffs do NOT re-emit 'All Clear' (only fire once upon resolution).
        """
        published_resolutions: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_resolutions.append(alert),
            alert_types=["health_resolution"],
        )

        clean_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = clean_snap

        # Stage an anomaly and resolve it in first clean tick
        self.sentinel.record_active_anomaly(
            verdict={"category": "disk_pressure", "severity": "critical", "summary": "Host disk under pressure"},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap

            # 1st clean tick: resolves anomaly and emits exactly ONE All Clear
            res1 = await self.sentinel.tick()
            self.assertEqual(len(published_resolutions), 1)
            self.assertIsNotNone(res1)
            self.assertEqual(res1.alert_type, "health_resolution")

            # 2nd, 3rd, 4th, 5th consecutive clean ticks: NO All Clear re-emitted
            for i in range(2, 6):
                res_i = await self.sentinel.tick()
                self.assertEqual(
                    len(published_resolutions),
                    1,
                    f"Clean tick #{i} must not re-emit an All Clear resolution",
                )
                self.assertIsNone(res_i, f"Clean tick #{i} should return None when fully nominal")

    async def test_new_anomaly_retriggers_alert_followed_by_another_all_clear(self) -> None:
        """
        4. A new anomaly re-triggers an alert, followed by another 'All Clear' upon resolution.
        Full cycle:
        Clean -> Anomaly 1 -> All Clear 1 -> Clean -> Anomaly 2 -> All Clear 2 -> Clean.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        published_resolutions: list[ShoulderTapAlert] = []

        self.bus.subscribe(lambda a: published_anomalies.append(a), alert_types=["health_anomaly"])
        self.bus.subscribe(lambda a: published_resolutions.append(a), alert_types=["health_resolution"])

        clean_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = clean_snap

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap

            # --- Phase 1: Anomaly 1 (bot.err error) ---
            with open(self.bot_err_path, "a", encoding="utf-8") as f:
                f.write("2026-11-02 12:00:00 [CRITICAL] Fatal worker panic\n")
                f.write("Traceback (most recent call last):\n")
                f.write("  File 'worker.py', line 99, in run\n")
                f.write("RuntimeError: Fatal panic\n")

            res_a1 = await self.sentinel.tick()
            self.assertEqual(len(published_anomalies), 1)
            self.assertEqual(len(published_resolutions), 0)
            self.assertEqual(res_a1.alert_type, "health_anomaly")
            self.assertTrue(self.sentinel._last_anomaly_active)

            # --- Phase 2: Recovery 1 (bot.err clean) ---
            res_c1 = await self.sentinel.tick()
            self.assertEqual(len(published_anomalies), 1)
            self.assertEqual(len(published_resolutions), 1)
            self.assertEqual(res_c1.alert_type, "health_resolution")
            self.assertFalse(self.sentinel._last_anomaly_active)

            # --- Phase 3: Quiescent clean cycle ---
            res_quiet = await self.sentinel.tick()
            self.assertEqual(len(published_anomalies), 1)
            self.assertEqual(len(published_resolutions), 1)
            self.assertIsNone(res_quiet)

            # --- Phase 4: Anomaly 2 (Docker daemon down delta) ---
            docker_down_snap = FleetSnapshot(
                timestamp=time.time(),
                nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
                disk={"pressure": False},
                docker={"docker_running": False, "error": "Docker socket unavailable"},
            )
            mock_sniff.return_value = docker_down_snap

            res_a2 = await self.sentinel.tick()
            self.assertEqual(len(published_anomalies), 2)
            self.assertEqual(len(published_resolutions), 1)
            self.assertEqual(res_a2.alert_type, "health_anomaly")
            self.assertTrue(self.sentinel._last_anomaly_active)

            # --- Phase 5: Recovery 2 (Docker recovered) ---
            mock_sniff.return_value = clean_snap

            res_c2 = await self.sentinel.tick()
            self.assertEqual(len(published_anomalies), 2)
            self.assertEqual(len(published_resolutions), 2)
            self.assertEqual(res_c2.alert_type, "health_resolution")
            self.assertFalse(self.sentinel._last_anomaly_active)

            # --- Phase 6: Quiescent clean cycle ---
            res_quiet2 = await self.sentinel.tick()
            self.assertEqual(len(published_anomalies), 2)
            self.assertEqual(len(published_resolutions), 2)
            self.assertIsNone(res_quiet2)

    async def test_evaluated_gate_path_emits_all_clear_when_smells_off_evaluates_false(self) -> None:
        """
        Verify that when a non-quiescent delta is evaluated by evaluate_anomaly
        and judged benign/smells_off=False, an active anomaly is correctly resolved
        via the Step 7 post-evaluation path.
        """
        published_resolutions: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_resolutions.append(alert),
            alert_types=["health_resolution"],
        )

        # Stage active anomaly
        self.sentinel.record_active_anomaly(
            verdict={"category": "container_crash", "severity": "warning", "summary": "Container crashed"},
        )
        self.assertTrue(self.sentinel._last_anomaly_active)

        # Mock evaluate_anomaly to return smells_off=False
        benign_verdict = AnomalyVerdict(
            smells_off=False,
            severity="low",
            category="benign",
            summary="System resolved and nominal",
        )

        clean_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = clean_snap

        # Non-quiescent evaluation triggered with clean fleet
        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap
            with patch.object(self.sentinel.evaluator, "is_quiescent", return_value=False):
                with patch.object(self.sentinel, "evaluate_anomaly", new_callable=AsyncMock) as mock_eval:
                    mock_eval.return_value = benign_verdict

                    result = await self.sentinel.tick()

                    self.assertEqual(len(published_resolutions), 1)
                    self.assertEqual(published_resolutions[0].alert_type, "health_resolution")
                    self.assertFalse(self.sentinel._last_anomaly_active)
                    self.assertIsNone(self.sentinel.active_anomaly)
                    self.assertEqual(result, published_resolutions[0])


if __name__ == "__main__":
    unittest.main()
