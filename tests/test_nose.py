#!/usr/bin/env python3
"""
tests/test_nose.py
Unit and regression verification suite for Nose Sentinel State-Aware Recovery Alerts,
Incident State Tracking, Expedited Follow-Up Polling, and Mouth Delivery.
(CHO-414, CHO-415, CHO-417, CHO-418, CHO-416)
"""

import os
import sys
import time
import asyncio
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from golem.bus import ShoulderTapAlert, ShoulderTapEventBus
from golem.nose import (
    NoseSentinel,
    FleetSnapshot,
    StatusDelta,
    AnomalyVerdict,
    DEFAULT_NOSE_INTERVAL_MINUTES,
    DEFAULT_EXPEDITED_INTERVAL_SECONDS,
    MAX_EXPEDITED_INTERVAL_SECONDS,
)
from golem.mouth import format_health_recovery_message
from golem.ingress import IngressGateway
from golem.eyes import EyesTaskObserver
from golem.webui.server import WebUIServer


class TestNoseIncidentStateTrackingAndRecovery(unittest.IsolatedAsyncioTestCase):
    """
    CHO-415 & CHO-416: Incident state tracking in NoseSentinel and health_recovery event bus emission.
    """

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
        # Suppress actual linear or email calls
        self.sentinel.sniff_emails = AsyncMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])

    async def asyncTearDown(self) -> None:
        await self.sentinel.stop()
        self.tmp_dir.cleanup()

    async def test_node_transition_to_degraded_creates_incident_and_emits_anomaly(self) -> None:
        """
        Verify that when a healthy node transitions to degraded:
        1. An active incident is tracked on sentinel.unhealthy_nodes.
        2. Incident contains node, down_timestamp, initial_reason, alert_dispatched.
        3. A typed health_anomaly alert is published across the ShoulderTapEventBus.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        # Baseline: oci-machine is online
        baseline = FleetSnapshot(
            timestamp=time.time() - 60.0,
            nodes={"oci-machine": {"node": "oci-machine", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = baseline

        # Next tick: oci-machine becomes unreachable
        degraded_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"oci-machine": {"node": "oci-machine", "online": False, "status": "[Unreachable: 504 Gateway Timeout]"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = degraded_snap

            result = await self.sentinel.tick()

            # 1. Active incident tracking check
            self.assertIn("oci-machine", self.sentinel.unhealthy_nodes)
            incident = self.sentinel.unhealthy_nodes["oci-machine"]
            self.assertEqual(incident["node"], "oci-machine")
            self.assertGreater(incident["down_timestamp"], 0)
            self.assertIn("Unreachable", incident["initial_reason"])
            self.assertTrue(incident["alert_dispatched"])

            # 2. Event bus emission check
            self.assertEqual(len(published_anomalies), 1)
            anomaly_alert = published_anomalies[0]
            self.assertEqual(anomaly_alert.alert_type, "health_anomaly")
            self.assertEqual(anomaly_alert.source, "nose")
            self.assertTrue(anomaly_alert.is_health_anomaly)
            self.assertTrue(anomaly_alert.is_nose_alert)
            self.assertFalse(anomaly_alert.is_health_recovery)
            self.assertIn("oci-machine", anomaly_alert.summary)

            # Returned tick result matches published alert
            self.assertIsNotNone(result)
            self.assertEqual(result.alert_type, "health_anomaly")

    async def test_tailscale_logged_out_on_fleet_node_creates_incident_and_flags_smells_off(self) -> None:
        """
        Verify that when Tailscale is logged out or key expired on a fleet node (e.g. oci-machine):
        1. An active incident is recorded in sentinel.unhealthy_nodes.
        2. Incident reason notes Tailscale logged out (key expired).
        3. A health_anomaly alert is published across the bus.
        4. Telemetry digest reports smells_off=True with informative verdict_summary.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={
                "hermes": {"node": "hermes", "online": True, "status": "Online"},
                "oci-machine": {
                    "node": "oci-machine",
                    "online": False,
                    "healthy": False,
                    "tailscale_online": False,
                    "status": "Degraded • Tailscale logged out on oci-machine (key expired)",
                },
            },
            tailscale={
                "online": True,
                "backend_state": "Running",
                "peers": {
                    "claw-primary-nic": {
                        "hostname": "claw-primary-nic",
                        "fleet_node": "oci-machine",
                        "online": False,
                        "key_expired": True,
                    }
                },
                "unhealthy_peers": [
                    {
                        "peer": "claw-primary-nic",
                        "fleet_node": "oci-machine",
                        "key_expired": True,
                        "reason": "Tailscale logged out on oci-machine (key expired)",
                    }
                ],
            },
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = snap

            result = await self.sentinel.tick()

            # 1. Active incident check
            self.assertIn("oci-machine", self.sentinel.unhealthy_nodes)
            incident = self.sentinel.unhealthy_nodes["oci-machine"]
            self.assertIn("Tailscale logged out", incident["initial_reason"])

            # 2. Event bus check
            self.assertEqual(len(published_anomalies), 1)
            anomaly_alert = published_anomalies[0]
            self.assertEqual(anomaly_alert.alert_type, "health_anomaly")
            self.assertTrue(anomaly_alert.is_health_anomaly)

            # 3. Telemetry digest check
            telem = await self.sentinel.get_telemetry_digest()
            self.assertTrue(telem["smells_off"])
            self.assertIn("Tailscale logged out on oci-machine", telem["verdict_summary"])

    async def test_tailscale_logged_out_on_hermes_creates_incident_and_flags_smells_off(self) -> None:
        """
        Verify that when Tailscale is logged out or key expired on hermes:
        1. An active incident is recorded in sentinel.unhealthy_nodes for hermes.
        2. Incident reason notes Tailscale logged out on hermes (key expired).
        3. A health_anomaly alert is published across the bus.
        4. Telemetry digest reports smells_off=True.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={
                "hermes": {"node": "hermes", "online": True, "status": "Online"},
                "oci-machine": {"node": "oci-machine", "online": True, "status": "Online"},
            },
            tailscale={
                "online": False,
                "backend_state": "NeedsLogin",
                "logged_out": True,
                "key_expired": True,
                "peers": {},
                "unhealthy_peers": [],
            },
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = snap

            result = await self.sentinel.tick()

            # 1. Active incident check
            self.assertIn("hermes", self.sentinel.unhealthy_nodes)
            incident = self.sentinel.unhealthy_nodes["hermes"]
            self.assertIn("Tailscale logged out", incident["initial_reason"])

            # 2. Event bus check
            self.assertEqual(len(published_anomalies), 1)
            anomaly_alert = published_anomalies[0]
            self.assertEqual(anomaly_alert.alert_type, "health_anomaly")
            self.assertTrue(anomaly_alert.is_health_anomaly)

            # 3. Telemetry digest check
            telem = await self.sentinel.get_telemetry_digest()
            self.assertTrue(telem["smells_off"])
            self.assertIn("hermes", telem["verdict_summary"])
            self.assertIn("Tailscale logged out", telem["verdict_summary"])

    async def test_node_transition_back_to_healthy_clears_incident_and_emits_recovery(self) -> None:
        """
        Verify that when a degraded node recovers:
        1. The incident is cleared from unhealthy_nodes.
        2. Outage duration is calculated accurately.
        3. A typed health_recovery alert is emitted with structured metadata.
        """
        published_recoveries: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_recoveries.append(alert),
            alert_types=["health_recovery"],
        )

        # Stage active incident 125 seconds in the past
        now = time.time()
        down_ts = now - 125.0
        self.sentinel.record_incident(
            node="oci-machine",
            reason="Connection reset by peer",
            down_timestamp=down_ts,
            alert_dispatched=True,
            channel="C08HEALTH",
            thread_ts="1729000100.000100",
        )
        self.assertIn("oci-machine", self.sentinel.unhealthy_nodes)

        # Previous snapshot: offline
        prev_snap = FleetSnapshot(
            timestamp=down_ts,
            nodes={"oci-machine": {"node": "oci-machine", "online": False, "status": "Offline"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = prev_snap

        # Current snapshot: recovered to online/healthy
        recovered_snap = FleetSnapshot(
            timestamp=now,
            nodes={"oci-machine": {"node": "oci-machine", "online": True, "status": "Online (healthy)"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = recovered_snap

            result = await self.sentinel.tick()

            # 1. Incident cleared from tracking
            self.assertNotIn("oci-machine", self.sentinel.unhealthy_nodes)

            # 2. Event bus emission received
            self.assertEqual(len(published_recoveries), 1)
            alert = published_recoveries[0]
            self.assertEqual(alert.alert_type, "health_recovery")
            self.assertEqual(alert.source, "nose")
            self.assertTrue(alert.is_health_recovery)
            self.assertTrue(alert.is_nose_alert)
            self.assertFalse(alert.is_health_anomaly)

            # 3. Payload and metadata verification
            meta = alert.metadata or alert.data
            self.assertEqual(meta["node"], "oci-machine")
            self.assertEqual(meta["status"], "healthy")
            self.assertAlmostEqual(meta["duration_seconds"], 125.0, delta=2.0)
            self.assertEqual(meta["duration_str"], "2m 5s")
            self.assertEqual(meta["initial_reason"], "Connection reset by peer")
            self.assertEqual(meta["channel"], "C08HEALTH")
            self.assertEqual(meta["thread_ts"], "1729000100.000100")
            self.assertIn("Node 'oci-machine' has recovered after 2m 5s", alert.summary)

            # 4. Result returned from tick
            self.assertIsNotNone(result)
            self.assertEqual(result.alert_type, "health_recovery")

    async def test_quiescent_gate_does_not_suppress_recovery_alert(self) -> None:
        """
        Verify the zero-regex quiescent gate does not suppress recovery emissions
        when errors are 0 and node_online delta is benign.
        """
        published_recoveries: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_recoveries.append(alert),
            alert_types=["health_recovery"],
        )

        # Stage active incident for desktop-pc
        self.sentinel.record_incident(
            node="desktop-pc",
            reason="Unreachable host",
            down_timestamp=time.time() - 45.0,
        )

        prev = FleetSnapshot(
            nodes={"desktop-pc": {"online": False, "status": "Offline"}},
            disk={"pressure": False},
        )
        curr = FleetSnapshot(
            nodes={"desktop-pc": {"online": True, "status": "Online"}},
            disk={"pressure": False},
        )
        self.sentinel.last_snapshot = prev

        with patch.object(self.sentinel, "sniff_bot_err", return_value=([], "")):
            with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
                mock_sniff.return_value = curr
                with patch.object(self.sentinel, "evaluate_anomaly", new_callable=AsyncMock) as mock_eval:
                    result = await self.sentinel.tick()

                    # Evaluator should NOT have been called (0 tokens consumed, quiescent)
                    mock_eval.assert_not_called()

                    # But recovery alert was still emitted and returned!
                    self.assertEqual(len(published_recoveries), 1)
                    self.assertEqual(published_recoveries[0].alert_type, "health_recovery")
                    self.assertEqual(published_recoveries[0].data["node"], "desktop-pc")
                    self.assertEqual(published_recoveries[0].data["duration_str"], "45s")
                    self.assertEqual(result, published_recoveries[0])

    async def test_workstation_nodes_exempt_from_incident_tracking_and_recovery_alerts(self) -> None:
        """
        Verify that workstation nodes (personal-laptop / dev-grid) are completely
        exempt from:
        1. Degraded/unhealthy incident tracking on sentinel.unhealthy_nodes.
        2. health_anomaly alert publication when offline or degraded.
        3. health_recovery alert publication when waking up or recovering.
        4. Expedited follow-up polling interval escalation.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        published_recoveries: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )
        self.bus.subscribe(
            lambda alert: published_recoveries.append(alert),
            alert_types=["health_recovery"],
        )

        # Baseline: personal-laptop is online
        baseline = FleetSnapshot(
            timestamp=time.time() - 60.0,
            nodes={"personal-laptop": {"node": "personal-laptop", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = baseline

        # Tick 1: personal-laptop goes offline / [Timeout after 8.0s]
        offline_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"personal-laptop": {"node": "personal-laptop", "online": False, "status": "[Timeout after 8.0s]"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = offline_snap
            result1 = await self.sentinel.tick()

            # Must NOT track personal-laptop in unhealthy_nodes
            self.assertNotIn("personal-laptop", self.sentinel.unhealthy_nodes)
            self.assertEqual(len(self.sentinel.unhealthy_nodes), 0)
            self.assertEqual(len(published_anomalies), 0)

        # Direct record_incident check on workstation node
        rec = self.sentinel.record_incident("personal-laptop", reason="SSH timeout")
        self.assertTrue(rec.get("exempt", False))
        self.assertNotIn("personal-laptop", self.sentinel.unhealthy_nodes)

        # Tick 2: personal-laptop comes back online
        online_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"personal-laptop": {"node": "personal-laptop", "online": True, "status": "Online (up 2 days)"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = online_snap
            result2 = await self.sentinel.tick()

            # Must NOT emit health_recovery alert
            self.assertEqual(len(published_recoveries), 0)
            self.assertNotIn("personal-laptop", self.sentinel.unhealthy_nodes)

        # Direct _emit_node_recovery check on workstation node
        alert = self.sentinel._emit_node_recovery("personal-laptop")
        self.assertIsNone(alert)
        self.assertEqual(len(published_recoveries), 0)

        # Polling interval must remain standard (900s), never expedited
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 900.0)


class TestExpeditedFollowUpPolling(unittest.IsolatedAsyncioTestCase):
    """
    CHO-417 & CHO-416: Accelerated Follow-Up Polling Cadence for Degraded Nodes.
    """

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
        )

    async def asyncTearDown(self) -> None:
        await self.sentinel.stop()
        self.tmp_dir.cleanup()

    def test_polling_interval_selection(self) -> None:
        """
        Verify that standard interval is selected when healthy,
        and expedited interval is selected when active incidents exist.
        """
        # Baseline: No active incidents
        self.assertEqual(self.sentinel.unhealthy_nodes, {})
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 900.0)
        self.assertEqual(self.sentinel.effective_interval_seconds, 900.0)
        self.assertEqual(self.sentinel.current_interval_seconds, 900.0)

        # Incident occurs on oci-machine
        self.sentinel.record_incident(node="oci-machine", reason="Probe timeout")
        self.assertEqual(len(self.sentinel.unhealthy_nodes), 1)

        # Interval expedited to 60.0s
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 60.0)
        self.assertEqual(self.sentinel.effective_interval_seconds, 60.0)

        # Simulate consecutive poll cycles to verify backoff escalation
        self.sentinel._expedited_poll_count = 1
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 90.0)

        self.sentinel._expedited_poll_count = 2
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 120.0)

        self.sentinel._expedited_poll_count = 10
        # Bounded by max_expedited_interval_seconds (300.0)
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 300.0)

        # Incident clears
        self.sentinel.resolve_incident("oci-machine")
        self.assertEqual(self.sentinel.unhealthy_nodes, {})
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 900.0)

    async def test_shutdown_event_honored_cleanly_during_expedited_sleep(self) -> None:
        """
        Verify that shutdown_event interrupts the sleep immediately even during
        expedited monitoring loops.
        """
        self.sentinel.record_incident("oci-machine", "Degraded")
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 60.0)

        # Mock tick to avoid I/O
        self.sentinel.tick = AsyncMock(return_value=None)

        task = self.sentinel.start()
        await asyncio.sleep(0.05)
        self.assertTrue(self.sentinel.is_running)

        start_stop = time.time()
        await self.sentinel.stop()
        stop_elapsed = time.time() - start_stop

        # Must exit almost instantaneously (< 0.5s), NOT wait 60s
        self.assertLess(stop_elapsed, 0.5)
        self.assertFalse(self.sentinel.is_running)
        self.assertTrue(task.done())


class TestMouthAndIngressResolutionDelivery(unittest.IsolatedAsyncioTestCase):
    """
    CHO-418 & CHO-416: Mouth & Ingress Gateway delivery for Incident Resolution Follow-ups.
    """

    async def asyncSetUp(self) -> None:
        self.bus = ShoulderTapEventBus()
        self.gateway = IngressGateway(router=None, bot_user_id=None, sensory_bus=self.bus)

    def test_format_health_recovery_message(self) -> None:
        """Verify format_health_recovery_message utility creates crisp executive text."""
        msg = format_health_recovery_message(node="oci-machine", duration=45.0)
        self.assertIn(":white_check_mark: *Sentinel Resolution:*", msg)
        self.assertIn("Node `oci-machine` has recovered after 45s", msg)
        self.assertIn("Latency / connectivity restored", msg)

        msg2 = format_health_recovery_message(node="desktop-pc", duration="3m 12s", context="GPU CUDA tests operational.")
        self.assertIn("Node `desktop-pc` has recovered after 3m 12s", msg2)
        self.assertIn("GPU CUDA tests operational.", msg2)

    async def test_ingress_gateway_routes_recovery_to_incident_thread(self) -> None:
        """
        Verify that when a health_anomaly alert establishes an incident thread,
        a subsequent health_recovery alert automatically targets that thread.
        """
        client = MagicMock()
        client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "1729000100.999900"})

        # 1. Post health anomaly alert
        anomaly_alert = ShoulderTapAlert(
            alert_type="health_anomaly",
            source="nose",
            channel="C08FLEET",
            summary="Node 'oci-machine' went offline",
            data={"node": "oci-machine", "affected_nodes": ["oci-machine"]},
        )
        await self.gateway._handle_health_anomaly_alert(anomaly_alert, client=client)

        # Thread should be tracked for oci-machine
        self.assertEqual(self.gateway._node_incident_threads.get("oci-machine"), "1729000100.999900")

        # 2. Post health recovery alert (without explicit thread_ts)
        recovery_alert = ShoulderTapAlert(
            alert_type="health_recovery",
            source="nose",
            channel="C08FLEET",
            summary="Node 'oci-machine' has recovered after 1m 30s",
            data={
                "node": "oci-machine",
                "status": "healthy",
                "duration_str": "1m 30s",
            },
        )
        await self.gateway._handle_health_recovery_alert(recovery_alert, client=client)

        # Verify chat_postMessage was called in the incident thread!
        call_args = client.chat_postMessage.call_args
        self.assertEqual(call_args.kwargs["channel"], "C08FLEET")
        self.assertEqual(call_args.kwargs["thread_ts"], "1729000100.999900")
        self.assertIn(":white_check_mark: *Sentinel Resolution:*", call_args.kwargs["text"])
        self.assertIn("Node `oci-machine` has recovered after 1m 30s", call_args.kwargs["text"])

        # Incident thread should now be cleared
        self.assertNotIn("oci-machine", self.gateway._node_incident_threads)


class TestShoulderTapBusAlertTyping(unittest.TestCase):
    """
    CHO-415 & CHO-416: ShoulderTapAlert typing, properties, and serialization for health_recovery.
    """

    def test_alert_type_properties_and_serialization(self) -> None:
        """Verify health_recovery alert properties and dictionary round-trip."""
        alert = ShoulderTapAlert(
            alert_type="health_recovery",
            source="nose",
            channel="C012345",
            thread_ts="1234.5678",
            summary="Node 'hermes' recovered",
            metadata={"node": "hermes", "duration": 12.5, "status": "healthy"},
        )

        self.assertTrue(alert.is_health_recovery)
        self.assertTrue(alert.is_nose_alert)
        self.assertFalse(alert.is_health_anomaly)
        self.assertFalse(alert.is_blocker)
        self.assertEqual(alert.data["node"], "hermes")

        d = alert.to_dict()
        self.assertEqual(d["alert_type"], "health_recovery")
        self.assertEqual(d["metadata"]["node"], "hermes")

        reconstructed = ShoulderTapAlert.from_dict(d)
        self.assertEqual(reconstructed.alert_type, "health_recovery")
        self.assertTrue(reconstructed.is_health_recovery)
        self.assertEqual(reconstructed.data["node"], "hermes")


class TestNoseCrossSensoryStalledHandWatchdog(unittest.IsolatedAsyncioTestCase):
    """
    CHO-424: Cross-Sensory Stalled-Hand Watchdog.
    Verifies that NoseSentinel cross-checks EyesObserver heartbeats and active child
    subprocess trees (pgrep -P / ps) before emitting 600s stream-silence stall alerts.
    """

    def setUp(self) -> None:
        self.bus = ShoulderTapEventBus()
        self.webui = WebUIServer(port=18899, event_bus=self.bus)
        self.sentinel = NoseSentinel(event_bus=self.bus, webui_server=self.webui)

    def test_probe_stalled_hands_suppressed_when_child_processes_active_via_dict_flag(self) -> None:
        """Hand idle > 600s with has_child_processes=True does NOT emit hand_stalled delta."""
        pane = "agy-child-flag-test"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="pytest tests/long_suite.py",
            pid=41001,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 650.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 650.0
        self.webui._active_hands[pane]["buffer_tail"] = (
            "[TOOL START] bash(command='pytest tests/long_suite.py')\n"
            "⏳ [HEARTBEAT +650s] Worker active — waiting on model/tool stream...\n"
        )
        self.webui._active_hands[pane]["has_child_processes"] = True

        deltas = self.sentinel.probe_stalled_hands(now=now)
        self.assertEqual(len(deltas), 0, "Stall alert should be suppressed when child processes are active")

    def test_probe_stalled_hands_suppressed_when_child_processes_active_via_pgrep(self) -> None:
        """Hand idle > 600s with active child processes found via pgrep -P does NOT emit hand_stalled delta."""
        pane = "agy-pgrep-test"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="mvn clean install",
            pid=42002,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 700.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 700.0
        self.webui._active_hands[pane]["buffer_tail"] = (
            "[TOOL START] bash(command='mvn clean install')\n"
            "⏳ [HEARTBEAT +700s] Worker active — waiting on model/tool stream...\n"
        )

        with patch("os.kill", return_value=None):
            with patch("subprocess.check_output", return_value="42005\n42008\n"):
                deltas = self.sentinel.probe_stalled_hands(now=now)
                self.assertEqual(len(deltas), 0, "Stall alert should be suppressed when pgrep finds active child PIDs")

    def test_probe_stalled_hands_suppressed_when_child_processes_active_via_ps_fallback(self) -> None:
        """Hand idle > 600s where pgrep fails but ps -eo pid,ppid finds children does NOT emit stall delta."""
        pane = "agy-ps-fallback-test"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="cargo build --release",
            pid=43003,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 800.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 800.0
        self.webui._active_hands[pane]["buffer_tail"] = (
            "[TOOL START] bash(command='cargo build --release')\n"
            "⏳ [HEARTBEAT +800s] Worker active — waiting on model/tool stream...\n"
        )

        def mock_check_output(cmd, **kwargs):
            if cmd[0] == "pgrep":
                import subprocess
                raise subprocess.CalledProcessError(1, cmd)
            elif cmd[0] == "ps":
                return "  PID  PPID\n 1001     1\n43009 43003\n"
            return ""

        with patch("os.kill", return_value=None):
            with patch("subprocess.check_output", side_effect=mock_check_output):
                deltas = self.sentinel.probe_stalled_hands(now=now)
                self.assertEqual(len(deltas), 0, "Stall alert should be suppressed when ps fallback discovers child PID")

    def test_probe_stalled_hands_suppressed_when_eyes_observer_has_recent_activity(self) -> None:
        """Hand idle > 600s with recent EyesObserver activity does NOT emit hand_stalled delta."""
        pane = "agy-eyes-active-test"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="npm run build",
            pid=44004,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 650.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 650.0
        self.webui._active_hands[pane]["buffer_tail"] = (
            "[TOOL START] bash(command='npm run build')\n"
            "⏳ [HEARTBEAT +650s] Worker active — waiting on model/tool stream...\n"
        )

        # Mock EyesTaskObserver with recent diff activity 25s ago
        mock_eyes = MagicMock(spec=EyesTaskObserver)
        mock_eyes.pane = pane
        mock_eyes.has_recent_activity.return_value = True
        self.sentinel.eyes_observer = mock_eyes

        # Ensure no child processes
        with patch.object(self.sentinel, "has_active_child_subprocesses", return_value=False):
            deltas = self.sentinel.probe_stalled_hands(now=now)
            self.assertEqual(len(deltas), 0, "Stall alert should be suppressed when EyesObserver has recent activity")
            mock_eyes.has_recent_activity.assert_called_once()

    def test_probe_stalled_hands_suppressed_when_hand_dict_has_recent_eyes_timestamp(self) -> None:
        """Hand idle > 600s with last_eyes_activity_at within threshold does NOT emit stall delta."""
        pane = "agy-eyes-hand-dict-test"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="python -m unittest tests/test_large.py",
            pid=45005,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 650.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 650.0
        self.webui._active_hands[pane]["buffer_tail"] = (
            "[TOOL START] bash(command='python -m unittest tests/test_large.py')\n"
            "⏳ [HEARTBEAT +650s] Worker active — waiting on model/tool stream...\n"
        )
        self.webui._active_hands[pane]["last_eyes_activity_at"] = now - 45.0  # 45s ago is well within 600s threshold

        with patch.object(self.sentinel, "has_active_child_subprocesses", return_value=False):
            deltas = self.sentinel.probe_stalled_hands(now=now)
            self.assertEqual(len(deltas), 0, "Stall alert should be suppressed when hand has recent eyes timestamp")

    def test_probe_stalled_hands_emits_stall_when_both_eyes_and_children_inactive(self) -> None:
        """Hand idle > 600s with neither EyesObserver activity nor child processes emits hand_stalled delta."""
        pane = "agy-dead-stall-test"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="gemini long_generate",
            pid=46006,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 750.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 750.0
        self.webui._active_hands[pane]["buffer_tail"] = (
            "🚀 [01:00:00] Spawned agy on localhost (PID 46006): gemini long_generate\n"
            "[TOOL START] generate()\n"
            "⏳ [HEARTBEAT +750s] Worker active — waiting on model/tool stream...\n"
        )
        self.webui._active_hands[pane]["has_child_processes"] = False

        # EyesObserver attached but inactive (last activity 1000s ago)
        mock_eyes = MagicMock(spec=EyesTaskObserver)
        mock_eyes.pane = pane
        mock_eyes.has_recent_activity.return_value = False
        self.sentinel.eyes_observer = mock_eyes

        with patch("os.kill", side_effect=OSError("Process dead")):
            deltas = self.sentinel.probe_stalled_hands(now=now)
            self.assertEqual(len(deltas), 1)
            delta = deltas[0]
            self.assertEqual(delta.category, "hand_stalled")
            self.assertEqual(delta.component, f"hand:{pane}")
            self.assertIn("STALLED (750s)", delta.current)
            self.assertFalse(delta.benign)
            self.assertIn("has been stuck waiting on model/tool stream", delta.description)

    def test_has_eyes_activity_for_hand_ignores_observer_monitoring_different_pane(self) -> None:
        """EyesObserver monitoring a different pane should not count as activity for this hand."""
        mock_eyes = MagicMock(spec=EyesTaskObserver)
        mock_eyes.pane = "agy-other-pane"
        mock_eyes.has_recent_activity.return_value = True
        self.sentinel.eyes_observer = mock_eyes

        hand = {"last_real_activity_at": 1000.0}
        has_eyes = self.sentinel.has_eyes_activity_for_hand(
            pane_id="agy-my-pane",
            hand=hand,
            max_age_seconds=120.0,
            now_ts=1050.0,
        )
        self.assertFalse(has_eyes)

    def test_has_active_child_subprocesses_resolution_paths(self) -> None:
        """Verify has_active_child_subprocesses supports explicit flags and process trees."""
        # 1. Explicit true flag
        self.assertTrue(self.sentinel.has_active_child_subprocesses({"has_child_processes": True}))
        # 2. Explicit false flag
        self.assertFalse(self.sentinel.has_active_child_subprocesses({"has_child_processes": False}))
        # 3. Explicit child_pids list
        self.assertTrue(self.sentinel.has_active_child_subprocesses({"child_pids": [1234]}))
        self.assertFalse(self.sentinel.has_active_child_subprocesses({"child_pids": []}))
        # 4. Dead process returns False
        with patch("os.kill", side_effect=OSError("Dead")):
            self.assertFalse(self.sentinel.has_active_child_subprocesses({"pid": 99999}))

    async def test_tick_suppressed_when_hand_has_active_child_subprocesses_or_eyes(self) -> None:
        """NoseSentinel.tick() suppresses anomaly alert when quiet hand has active children or Eyes activity."""
        pane = "agy-tick-suppressed"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="pytest tests/long_suite.py",
            pid=77001,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 700.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 700.0
        self.webui._active_hands[pane]["buffer_tail"] = "⏳ [HEARTBEAT +700s] Worker active — waiting on model/tool stream...\n"
        self.webui._active_hands[pane]["has_child_processes"] = True

        published_alerts: list[ShoulderTapAlert] = []
        self.bus.subscribe(lambda a: published_alerts.append(a), alert_types=["health_anomaly"])

        self.sentinel.sniff_bot_err = MagicMock(return_value=([], ""))
        self.sentinel.sniff_fleet = AsyncMock(return_value=MagicMock(nodes={}, disk={}, docker={}))
        self.sentinel.compute_status_deltas = MagicMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])
        self.sentinel.sniff_emails = AsyncMock(return_value=[])

        alert = await self.sentinel.tick()
        self.assertIsNone(alert)
        self.assertEqual(len(published_alerts), 0)

    async def test_tick_emits_anomaly_alert_when_hand_genuinely_stalled(self) -> None:
        """NoseSentinel.tick() emits health_anomaly alert when quiet hand has neither child processes nor Eyes activity."""
        pane = "agy-tick-genuinely-stalled"
        now = 10000.0
        self.webui.register_active_hand(
            pane_id=pane,
            node="localhost",
            command="pytest tests/hung_suite.py",
            pid=78002,
            worker="agy",
        )
        self.webui._active_hands[pane]["started_at"] = now - 750.0
        self.webui._active_hands[pane]["last_real_activity_at"] = now - 750.0
        self.webui._active_hands[pane]["buffer_tail"] = "⏳ [HEARTBEAT +750s] Worker active — waiting on model/tool stream...\n"
        self.webui._active_hands[pane]["has_child_processes"] = False

        published_alerts: list[ShoulderTapAlert] = []
        self.bus.subscribe(lambda a: published_alerts.append(a), alert_types=["health_anomaly"])

        self.sentinel.sniff_bot_err = MagicMock(return_value=([], ""))
        self.sentinel.sniff_fleet = AsyncMock(return_value=MagicMock(nodes={}, disk={}, docker={}))
        self.sentinel.compute_status_deltas = MagicMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])
        self.sentinel.sniff_emails = AsyncMock(return_value=[])

        # Mock evaluate_anomaly to produce a stalled hand verdict
        self.sentinel.evaluate_anomaly = AsyncMock(
            return_value=AnomalyVerdict(
                smells_off=True,
                category="hand_stalled",
                summary=f"Backstage hand {pane} stalled",
                affected_nodes=["localhost"],
            )
        )

        with patch("os.kill", side_effect=OSError("Dead")):
            alert = await self.sentinel.tick()
            self.assertIsNotNone(alert)
            self.assertEqual(alert.alert_type, "health_anomaly")
            self.assertEqual(len(published_alerts), 1)
            self.assertIn("stalled", alert.summary.lower())


class TestNoseAutoArchiveAndLinearQuotaAlerts(unittest.IsolatedAsyncioTestCase):
    """
    CHO-421, CHO-423, CHO-420: Test automatic Done/Canceled ticket archiving,
    exclusion from assigned tickets, and 200+ active issue ceiling warning alerts in NoseSentinel.
    """

    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.bot_err_path = os.path.join(self.tmp_dir.name, "bot.err")
        with open(self.bot_err_path, "w", encoding="utf-8") as f:
            f.write("")

        self.bus = ShoulderTapEventBus()
        self.mock_bridge = MagicMock()
        self.sentinel = NoseSentinel(
            bus=self.bus,
            bot_err_path=self.bot_err_path,
            linear_bridge=self.mock_bridge,
            linear_quota_threshold=200,
            linear_quota_ceiling=250,
            linear_quota_cooldown_seconds=3600.0,
            startup_mode="zero",
        )
        self.sentinel.sniff_emails = AsyncMock(return_value=[])

    async def asyncTearDown(self) -> None:
        await self.sentinel.stop()
        self.tmp_dir.cleanup()

    async def test_auto_archive_settled_tickets_invokes_bridge_and_records_telemetry(self) -> None:
        """auto_archive_settled_tickets calls LinearBridge batch archive and updates telemetry snapshot."""
        mock_summary = {
            "archived_count": 3,
            "archived_identifiers": ["CHO-10", "CHO-11", "CHO-12"],
            "archived_ids": ["id-10", "id-11", "id-12"],
            "skipped_parents": [],
            "errors": [],
            "dry_run": False,
        }
        self.mock_bridge.archive_done_and_canceled_issues = AsyncMock(return_value=mock_summary)

        res = await self.sentinel.auto_archive_settled_tickets()
        self.assertEqual(res["archived_count"], 3)
        self.assertEqual(self.sentinel._last_linear_housekeeping["archived_identifiers"], ["CHO-10", "CHO-11", "CHO-12"])
        self.mock_bridge.archive_done_and_canceled_issues.assert_called_once()

    async def test_auto_archive_settled_tickets_disabled_flag(self) -> None:
        """When auto_archive_settled_linear_tickets is False, no batch archive is triggered."""
        self.sentinel.auto_archive_settled_linear_tickets = False
        self.mock_bridge.archive_done_and_canceled_issues = AsyncMock()

        res = await self.sentinel.auto_archive_settled_tickets()
        self.assertEqual(res, {})
        self.mock_bridge.archive_done_and_canceled_issues.assert_not_called()

    async def test_tick_automatically_executes_linear_auto_archiving(self) -> None:
        """NoseSentinel.tick() automatically triggers auto_archive_settled_tickets during sniff cycle."""
        self.sentinel.auto_archive_settled_tickets = AsyncMock(return_value={"archived_count": 2})
        self.sentinel.sniff_bot_err = MagicMock(return_value=([], ""))
        self.sentinel.sniff_fleet = AsyncMock(return_value=MagicMock(nodes={}, disk={}, docker={}))
        self.sentinel.compute_status_deltas = MagicMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])

        await self.sentinel.tick()
        self.sentinel.auto_archive_settled_tickets.assert_called_once()

    async def test_sniff_assigned_tickets_filters_out_done_and_canceled(self) -> None:
        """Assigned tickets sniff filters out completed (Done) and canceled tickets."""
        raw_assigned = [
            {"id": "1", "identifier": "CHO-1", "title": "Active Task", "state": {"name": "In Progress", "type": "started"}},
            {"id": "2", "identifier": "CHO-2", "title": "Done Task", "state": {"name": "Done", "type": "completed"}},
            {"id": "3", "identifier": "CHO-3", "title": "Canceled Task", "state": {"name": "Canceled", "type": "canceled"}},
            {"id": "4", "identifier": "CHO-4", "title": "Todo Task", "state": {"name": "Todo", "type": "unstarted"}},
        ]
        self.mock_bridge.get_assigned_issues = AsyncMock(return_value=raw_assigned)

        res = await self.sentinel.sniff_assigned_tickets()
        self.assertEqual(len(res), 2)
        identifiers = [t["identifier"] for t in res]
        self.assertIn("CHO-1", identifiers)
        self.assertIn("CHO-4", identifiers)
        self.assertNotIn("CHO-2", identifiers)
        self.assertNotIn("CHO-3", identifiers)

    async def test_check_linear_workspace_quota_under_threshold(self) -> None:
        """Under 200 active issues: no warning alert emitted and quota exceeded is False."""
        status_under = {
            "active_count": 150,
            "limit": 250,
            "threshold": 200,
            "headroom": 100,
            "is_near_limit": False,
            "is_at_limit": False,
        }
        self.mock_bridge.get_workspace_quota_status = AsyncMock(return_value=status_under)

        alert = await self.sentinel.check_linear_workspace_quota()
        self.assertIsNone(alert)
        self.assertFalse(self.sentinel._linear_quota_exceeded)
        self.assertFalse(self.sentinel._linear_quota_warning_sent)

    async def test_check_linear_workspace_quota_at_or_above_threshold_emits_warning(self) -> None:
        """At or above 200 active issues: emits linear_quota_warning alert on ShoulderTapEventBus."""
        received: list[ShoulderTapAlert] = []
        self.bus.subscribe(lambda a: received.append(a), alert_types=["linear_quota_warning"])

        status_over = {
            "active_count": 215,
            "limit": 250,
            "threshold": 200,
            "headroom": 35,
            "is_near_limit": True,
            "is_at_limit": False,
            "breakdown_by_state": {"Done": 110, "Todo": 50, "In Progress": 55},
        }
        self.mock_bridge.get_workspace_quota_status = AsyncMock(return_value=status_over)

        now = 1000.0
        alert = await self.sentinel.check_linear_workspace_quota(now=now)

        self.assertIsNotNone(alert)
        self.assertEqual(alert.alert_type, "linear_quota_warning")
        self.assertTrue(alert.is_linear_quota_warning)
        self.assertTrue(self.sentinel._linear_quota_exceeded)
        self.assertTrue(self.sentinel._linear_quota_warning_sent)
        self.assertEqual(self.sentinel._last_linear_quota_details["active_count"], 215)
        self.assertEqual(len(received), 1)

    async def test_check_linear_workspace_quota_cooldown_deduplication(self) -> None:
        """Consecutive checks within cooldown (3600s) do not spam duplicate alerts, but re-emit after expiry."""
        received: list[ShoulderTapAlert] = []
        self.bus.subscribe(lambda a: received.append(a), alert_types=["linear_quota_warning"])

        status_over = {
            "active_count": 215,
            "limit": 250,
            "threshold": 200,
            "headroom": 35,
            "is_near_limit": True,
        }
        self.mock_bridge.get_workspace_quota_status = AsyncMock(return_value=status_over)

        now = 2000.0
        # 1. Initial emission
        alert1 = await self.sentinel.check_linear_workspace_quota(now=now)
        self.assertIsNotNone(alert1)
        self.assertEqual(len(received), 1)

        # 2. Within cooldown (60s later) -> suppressed
        alert2 = await self.sentinel.check_linear_workspace_quota(now=now + 60.0)
        self.assertIsNone(alert2)
        self.assertEqual(len(received), 1)

        # 3. After cooldown (3601s later) -> re-emitted
        alert3 = await self.sentinel.check_linear_workspace_quota(now=now + 3601.0)
        self.assertIsNotNone(alert3)
        self.assertEqual(len(received), 2)

    async def test_check_linear_workspace_quota_resets_when_count_drops_below_threshold(self) -> None:
        """When active count drops below 200, warning sent state and quota exceeded flag reset."""
        # Exceed threshold
        self.mock_bridge.get_workspace_quota_status = AsyncMock(
            return_value={"active_count": 210, "threshold": 200, "limit": 250}
        )
        await self.sentinel.check_linear_workspace_quota(now=1000.0)
        self.assertTrue(self.sentinel._linear_quota_warning_sent)
        self.assertTrue(self.sentinel._linear_quota_exceeded)

        # Count drops to 160 (e.g. after archiving)
        self.mock_bridge.get_workspace_quota_status = AsyncMock(
            return_value={"active_count": 160, "threshold": 200, "limit": 250}
        )
        alert = await self.sentinel.check_linear_workspace_quota(now=1010.0)
        self.assertIsNone(alert)
        self.assertFalse(self.sentinel._linear_quota_warning_sent)
        self.assertFalse(self.sentinel._linear_quota_exceeded)

    async def test_tick_emits_linear_quota_warning_alert(self) -> None:
        """NoseSentinel.tick() returns linear_quota_warning when workspace active count exceeds 200."""
        published_alerts: list[ShoulderTapAlert] = []
        self.bus.subscribe(lambda a: published_alerts.append(a), alert_types=["linear_quota_warning"])

        self.sentinel.sniff_bot_err = MagicMock(return_value=([], ""))
        self.sentinel.sniff_fleet = AsyncMock(return_value=MagicMock(nodes={}, disk={}, docker={}))
        self.sentinel.compute_status_deltas = MagicMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])
        self.sentinel.auto_archive_settled_tickets = AsyncMock(return_value={})

        status_over = {
            "active_count": 220,
            "limit": 250,
            "threshold": 200,
            "headroom": 30,
            "is_near_limit": True,
            "is_at_limit": False,
        }
        self.mock_bridge.get_workspace_quota_status = AsyncMock(return_value=status_over)

        alert = await self.sentinel.tick()
        self.assertIsNotNone(alert)
        self.assertEqual(alert.alert_type, "linear_quota_warning")
        self.assertEqual(len(published_alerts), 1)
        self.assertEqual(published_alerts[0].alert_type, "linear_quota_warning")

    async def test_telemetry_digest_reflects_linear_housekeeping_and_quota_warning(self) -> None:
        """get_telemetry_digest includes Linear housekeeping telemetry and quota details."""
        self.sentinel._linear_quota_exceeded = True
        self.sentinel._last_linear_quota_details = {
            "status": "warning",
            "active_count": 208,
            "threshold": 200,
            "ceiling": 250,
        }
        self.sentinel._last_linear_housekeeping = {
            "archived_count": 5,
            "archived_identifiers": ["CHO-1", "CHO-2", "CHO-3", "CHO-4", "CHO-5"],
        }

        digest = await self.sentinel.get_telemetry_digest(trigger_fresh_sniff=False)
        self.assertTrue(digest["linear_quota_exceeded"])
        self.assertTrue(digest["smells_off"])
        self.assertIn("208/250", digest["verdict_summary"])
        self.assertEqual(digest["linear_housekeeping"]["archived_count"], 5)
        self.assertEqual(len(digest["linear_archived_tickets"]), 5)


class TestNoseAnomalyStateTrackingAndAllClear(unittest.IsolatedAsyncioTestCase):
    """
    CHO-668 / CHO-669: Anomaly state tracking, immediate alerting, and All Clear resolution.
    """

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
        self.sentinel.sniff_emails = AsyncMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])
        self.sentinel.auto_archive_settled_tickets = AsyncMock(return_value={})

    async def asyncTearDown(self) -> None:
        await self.sentinel.stop()
        self.tmp_dir.cleanup()

    async def test_anomaly_triggers_immediate_alert_and_records_state(self) -> None:
        """
        Verify that an anomaly:
        1. Immediately alerts with alert_type='health_anomaly' and smells_off=True.
        2. Records active anomaly state (active_anomaly, _last_anomaly_active, category, summary).
        3. Engages expedited polling cadence.
        """
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        # Baseline: clean
        clean_snap = FleetSnapshot(
            timestamp=time.time(),
            nodes={"hermes": {"node": "hermes", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = clean_snap

        # Simulate bot.err appending a traceback error
        with open(self.bot_err_path, "a", encoding="utf-8") as f:
            f.write("2026-11-02 12:00:00 [ERROR] Unhandled exception occurred\n")
            f.write("Traceback (most recent call last):\n")
            f.write("  File 'app.py', line 10, in <module>\n")
            f.write("ZeroDivisionError: division by zero\n")

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap

            result = await self.sentinel.tick()

            # 1. Immediate alert published
            self.assertEqual(len(published_anomalies), 1)
            alert = published_anomalies[0]
            self.assertEqual(alert.alert_type, "health_anomaly")
            self.assertTrue(alert.is_health_anomaly)
            self.assertTrue(alert.is_nose_alert)
            self.assertIsNotNone(result)
            self.assertEqual(result.alert_type, "health_anomaly")

            # 2. Active anomaly state recorded
            self.assertTrue(self.sentinel._last_anomaly_active)
            self.assertIsNotNone(self.sentinel.active_anomaly)
            self.assertIn("crash_loop", self.sentinel.active_anomaly["category"])
            self.assertTrue(self.sentinel.active_anomaly["alert_dispatched"])

            # 3. Expedited polling cadence engaged
            self.assertEqual(self.sentinel.get_current_interval_seconds(), 60.0)

    async def test_all_clear_resolution_emitted_when_system_heals(self) -> None:
        """
        Verify that when a subsequent sniff finds the system has self-healed:
        1. An 'All Clear' resolution alert is emitted across the bus (alert_type='health_resolution').
        2. Summary has explicit 'All Clear: <summary>' text and duration.
        3. Active anomaly state is cleared.
        4. Expedited cadence drops back to standard interval.
        """
        published_resolutions: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_resolutions.append(alert),
            alert_types=["health_resolution"],
        )

        # Stage active anomaly in sentinel state from 45 seconds ago
        now = time.time()
        down_ts = now - 45.0
        self.sentinel.record_active_anomaly(
            verdict={"category": "crash_loop", "severity": "high", "summary": "Detected 3 error line(s) in bot.err"},
            channel="C08HEALTH",
            thread_ts="1729000200.000200",
        )
        self.sentinel.active_anomaly["started_at"] = down_ts
        self.sentinel.active_anomaly["down_timestamp"] = down_ts

        self.assertTrue(self.sentinel._last_anomaly_active)
        self.assertEqual(self.sentinel.get_current_interval_seconds(), 60.0)

        # Current tick: completely clean / quiescent (0 new errors, 0 deltas)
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

            # 1. 'All Clear' resolution alert dispatched
            self.assertEqual(len(published_resolutions), 1)
            res_alert = published_resolutions[0]
            self.assertEqual(res_alert.alert_type, "health_resolution")
            self.assertTrue(res_alert.is_health_resolution)
            self.assertTrue(res_alert.is_all_clear)
            self.assertTrue(res_alert.is_health_recovery)
            self.assertTrue(res_alert.is_nose_alert)

            # 2. Text and metadata verification
            self.assertTrue(res_alert.summary.startswith("All Clear:"))
            self.assertIn("restored after", res_alert.summary)
            self.assertTrue(res_alert.data.get("resolved"))
            self.assertEqual(res_alert.channel, "C08HEALTH")
            self.assertEqual(res_alert.thread_ts, "1729000200.000200")

            # Result returned from tick matches resolution alert
            self.assertIsNotNone(result)
            self.assertEqual(result.alert_type, "health_resolution")

            # 3. Tracked anomaly state cleared
            self.assertFalse(self.sentinel._last_anomaly_active)
            self.assertIsNone(self.sentinel.active_anomaly)

            # 4. Standard polling cadence restored
            self.assertEqual(self.sentinel.get_current_interval_seconds(), 900.0)

    async def test_no_redundant_all_clear_alerts_on_consecutive_clean_cycles(self) -> None:
        """
        Verify that after the initial 'All Clear' resolution alert:
        Subsequent clean cycles DO NOT fire redundant 'All Clear' alerts.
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

        # Stage active anomaly and resolve it in cycle 1
        self.sentinel.record_active_anomaly(
            verdict={"category": "disk_pressure", "severity": "critical", "summary": "Host root disk under pressure"},
        )
        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = clean_snap

            # Cycle 1: Transitions from active anomaly to healthy -> 1 All Clear emitted
            res1 = await self.sentinel.tick()
            self.assertEqual(len(published_resolutions), 1)
            self.assertIsNotNone(res1)
            self.assertEqual(res1.alert_type, "health_resolution")

            # Cycle 2: Remains healthy -> NO All Clear emitted
            res2 = await self.sentinel.tick()
            self.assertEqual(len(published_resolutions), 1)
            self.assertIsNone(res2)

            # Cycle 3: Still healthy -> NO All Clear emitted
            res3 = await self.sentinel.tick()
            self.assertEqual(len(published_resolutions), 1)
            self.assertIsNone(res3)


if __name__ == "__main__":
    unittest.main()
