#!/usr/bin/env python3
"""
tests/test_nose_outage_tiers.py
Unit and regression tests for the per-node outage state machine with two-tier
escalation and alert silencing in NoseSentinel and IngressGateway (CHO-813 / CHO-811).

Verifies:
1. Tier 1 (Initial Failure): Node goes offline -> emits initial advisory
   "Fleet node '<node>' went offline: <reason>. Checking again in 5 mins."
2. Intermediate Polling (< 5m): Repetitive alerts suppressed while waiting for escalation.
3. Tier 2 (Escalation & Silence): Node still down after >= 5m -> emits escalation notice
   "Fleet node '<node>' is still offline after <duration>. Manual intervention required; silencing recurring alerts for now."
4. Tier 3+ (Subsequent Down Cycles): Quiescent zero-regex gate bypasses evaluation
   (0 LLM tokens consumed, 0 repetitive Slack messages emitted).
5. Recovery: Node recovers -> resolves incident, emits health_recovery with duration,
   resets state machine to NOMINAL.
6. Ingress Gateway Threading & Deduplication: Tier 1 establishes incident thread,
   Tier 2 delivers threaded reply, duplicate alerts are suppressed, and recovery threads follow-up.
"""

from __future__ import annotations

import os
import sys
import time
import asyncio
import tempfile
import unittest
from unittest.mock import MagicMock, AsyncMock, patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from golem.bus import ShoulderTapAlert, ShoulderTapEventBus
from golem.nose import NoseSentinel, FleetSnapshot, NodeOutageTier, AnomalyVerdict
from golem.ingress import IngressGateway


class TestNoseOutageTiersLifecycle(unittest.IsolatedAsyncioTestCase):
    """Test suite for NoseSentinel per-node outage state machine and alert silencing."""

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
            outage_escalation_seconds=300.0,
            startup_mode="zero",
        )
        self.sentinel.sniff_emails = AsyncMock(return_value=[])
        self.sentinel.sniff_assigned_tickets = AsyncMock(return_value=[])
        self.sentinel.auto_archive_settled_tickets = AsyncMock(return_value={})

    async def asyncTearDown(self) -> None:
        await self.sentinel.stop()
        self.tmp_dir.cleanup()

    async def test_tier1_initial_advisory_emitted_on_first_failure(self) -> None:
        """First failure emits Tier 1 advisory with 'Checking again in 5 mins.'"""
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        now = time.time()
        self.sentinel.last_snapshot = FleetSnapshot(
            timestamp=now - 60.0,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        offline_snap = FleetSnapshot(
            timestamp=now,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": False, "status": "[Timeout after 8.0s]"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = offline_snap

            result = await self.sentinel.tick()

            # 1. Verify alert emitted
            self.assertEqual(len(published_anomalies), 1)
            alert = published_anomalies[0]
            self.assertEqual(alert.alert_type, "health_anomaly")
            self.assertIn("desktop-pc", alert.summary)
            self.assertIn("went offline", alert.summary)
            self.assertIn("Checking again in 5 mins", alert.summary)

            # 2. Verify alert metadata
            self.assertEqual(alert.data.get("outage_tier"), NodeOutageTier.INITIAL_ADVISORY.value)
            self.assertFalse(alert.data.get("silenced"))
            self.assertEqual(alert.data.get("node"), "desktop-pc")

            # 3. Verify internal state
            self.assertIn("desktop-pc", self.sentinel.unhealthy_nodes)
            incident = self.sentinel.unhealthy_nodes["desktop-pc"]
            self.assertEqual(incident["outage_tier"], NodeOutageTier.INITIAL_ADVISORY.value)
            self.assertTrue(incident["tier1_alert_dispatched"])
            self.assertFalse(incident["silenced"])
            self.assertEqual(incident["consecutive_failures"], 1)

    async def test_intermediate_tick_before_5m_does_not_spam(self) -> None:
        """Intermediate poll ticks (< 5m) do not emit duplicate alerts."""
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        now = time.time()
        # Stage existing incident that alerted 60s ago (< 300s)
        self.sentinel.record_incident(
            node="desktop-pc",
            reason="[Timeout after 8.0s]",
            down_timestamp=now - 60.0,
            alert_dispatched=True,
        )
        self.sentinel.unhealthy_nodes["desktop-pc"]["tier1_alert_dispatched"] = True
        self.sentinel.unhealthy_nodes["desktop-pc"]["consecutive_failures"] = 1

        offline_snap = FleetSnapshot(
            timestamp=now,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": False, "status": "[Timeout after 8.0s]"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = offline_snap

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = offline_snap

            result = await self.sentinel.tick()

            # No new alert should be emitted on intermediate cycle
            self.assertEqual(len(published_anomalies), 0)
            self.assertIsNone(result)

            # Node remains in INITIAL_ADVISORY
            incident = self.sentinel.unhealthy_nodes["desktop-pc"]
            self.assertEqual(incident["outage_tier"], NodeOutageTier.INITIAL_ADVISORY.value)
            self.assertFalse(incident["silenced"])
            self.assertEqual(incident["consecutive_failures"], 2)

    async def test_tier2_escalation_after_5m_silences_alerts(self) -> None:
        """After >= 5 minutes down, Sentinel emits Tier 2 escalation and silences alerts."""
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        now = time.time()
        # Stage incident down for 310s (exceeds 300s threshold)
        self.sentinel.record_incident(
            node="desktop-pc",
            reason="[Timeout after 8.0s]",
            down_timestamp=now - 310.0,
            alert_dispatched=True,
        )
        self.sentinel.unhealthy_nodes["desktop-pc"]["tier1_alert_dispatched"] = True
        self.sentinel.unhealthy_nodes["desktop-pc"]["consecutive_failures"] = 1

        offline_snap = FleetSnapshot(
            timestamp=now,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": False, "status": "[Timeout after 8.0s]"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = offline_snap

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = offline_snap

            result = await self.sentinel.tick()

            # Tier 2 alert emitted
            self.assertEqual(len(published_anomalies), 1)
            alert = published_anomalies[0]
            self.assertEqual(alert.alert_type, "health_anomaly")
            self.assertIn("desktop-pc", alert.summary)
            self.assertIn("still offline after", alert.summary)
            self.assertIn("silencing recurring alerts for now", alert.summary)

            # Data verifies silencing
            self.assertEqual(alert.data.get("outage_tier"), NodeOutageTier.ESCALATED_SILENCED.value)
            self.assertTrue(alert.data.get("silenced"))
            self.assertEqual(alert.data.get("node"), "desktop-pc")

            # Incident transitioned to ESCALATED_SILENCED
            incident = self.sentinel.unhealthy_nodes["desktop-pc"]
            self.assertEqual(incident["outage_tier"], NodeOutageTier.ESCALATED_SILENCED.value)
            self.assertTrue(incident["silenced"])
            self.assertTrue(incident["tier2_alert_dispatched"])

    async def test_tier3_subsequent_ticks_while_down_are_quiescent(self) -> None:
        """On subsequent cycles while silenced, Sentinel enters Quiescent Gate (0 alerts, 0 tokens)."""
        published_anomalies: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_anomalies.append(alert),
            alert_types=["health_anomaly"],
        )

        now = time.time()
        # Stage already silenced incident
        self.sentinel.record_incident(
            node="desktop-pc",
            reason="[Timeout after 8.0s]",
            down_timestamp=now - 600.0,
            alert_dispatched=True,
            outage_tier=NodeOutageTier.ESCALATED_SILENCED.value,
        )
        incident = self.sentinel.unhealthy_nodes["desktop-pc"]
        incident["silenced"] = True
        incident["tier1_alert_dispatched"] = True
        incident["tier2_alert_dispatched"] = True
        incident["needs_escalation_alert"] = False

        offline_snap = FleetSnapshot(
            timestamp=now,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": False, "status": "[Timeout after 8.0s]"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = offline_snap

        mock_eval = AsyncMock()
        self.sentinel.evaluate_anomaly = mock_eval

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = offline_snap

            result = await self.sentinel.tick()

            # 1. Zero alerts published
            self.assertEqual(len(published_anomalies), 0)
            self.assertIsNone(result)

            # 2. Zero LLM / evaluate_anomaly calls made (quiescent gate entered)
            self.assertEqual(mock_eval.call_count, 0)

            # 3. Dynamic polling interval returns max_expedited_interval_seconds (300s)
            self.assertEqual(self.sentinel.get_current_interval_seconds(), 300.0)

    async def test_recovery_resets_state_and_emits_recovery_alert(self) -> None:
        """When silenced node recovers, Sentinel resolves incident and emits health_recovery."""
        published_recoveries: list[ShoulderTapAlert] = []
        self.bus.subscribe(
            lambda alert: published_recoveries.append(alert),
            alert_types=["health_recovery"],
        )

        now = time.time()
        down_ts = now - 900.0
        self.sentinel.record_incident(
            node="desktop-pc",
            reason="[Timeout after 8.0s]",
            down_timestamp=down_ts,
            alert_dispatched=True,
            outage_tier=NodeOutageTier.ESCALATED_SILENCED.value,
        )
        self.sentinel.unhealthy_nodes["desktop-pc"]["silenced"] = True

        offline_snap = FleetSnapshot(
            timestamp=down_ts,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": False, "status": "Offline"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )
        self.sentinel.last_snapshot = offline_snap

        recovered_snap = FleetSnapshot(
            timestamp=now,
            nodes={"desktop-pc": {"node": "desktop-pc", "online": True, "status": "Online"}},
            disk={"pressure": False},
            docker={"docker_running": True},
        )

        with patch.object(self.sentinel, "sniff_fleet", new_callable=AsyncMock) as mock_sniff:
            mock_sniff.return_value = recovered_snap

            result = await self.sentinel.tick()

            # 1. Incident cleared from unhealthy_nodes
            self.assertNotIn("desktop-pc", self.sentinel.unhealthy_nodes)

            # 2. Recovery alert published
            self.assertEqual(len(published_recoveries), 1)
            rec_alert = published_recoveries[0]
            self.assertEqual(rec_alert.alert_type, "health_recovery")
            self.assertIn("desktop-pc", rec_alert.summary)
            self.assertIn("recovered after", rec_alert.summary)
            self.assertEqual(rec_alert.data.get("node"), "desktop-pc")
            self.assertEqual(rec_alert.data.get("outage_tier"), NodeOutageTier.NOMINAL.value)

            # 3. Interval reverts to standard 15m (900s)
            self.assertEqual(self.sentinel.get_current_interval_seconds(), 900.0)


class TestIngressGatewayOutageTiers(unittest.IsolatedAsyncioTestCase):
    """Test suite for IngressGateway alert deduplication, formatting, and threading."""

    async def asyncSetUp(self) -> None:
        self.gateway = IngressGateway(bus=ShoulderTapEventBus())
        self.posted_messages: list[dict] = []

        async def mock_post_response(client, channel, thread_ts, text, is_imessage=False):
            ts = f"1729000000.{len(self.posted_messages):06d}"
            msg = {
                "channel": channel,
                "thread_ts": thread_ts,
                "text": text,
                "ts": ts,
            }
            self.posted_messages.append(msg)
            return {"ok": True, "ts": ts}

        self.gateway._post_response = mock_post_response

    async def test_ingress_gateway_two_tier_delivery_and_deduplication(self) -> None:
        """Verify IngressGateway threads Tier 2 escalation and recovery under Tier 1."""
        client = MagicMock()

        # 1. Receive Tier 1 Initial Advisory
        tier1_alert = ShoulderTapAlert(
            alert_type="health_anomaly",
            source="nose",
            channel="C08OPS",
            summary="Fleet node 'desktop-pc' went offline: [Timeout after 8.0s]. Checking again in 5 mins.",
            data={
                "node": "desktop-pc",
                "outage_tier": "initial_advisory",
                "silenced": False,
            },
        )
        await self.gateway._handle_health_anomaly_alert(tier1_alert, client=client)

        self.assertEqual(len(self.posted_messages), 1)
        tier1_post = self.posted_messages[0]
        self.assertIn("👃 *Sentinel Advisory (Fleet Health):*", tier1_post["text"])
        self.assertIn("went offline", tier1_post["text"])
        self.assertIsNone(tier1_post["thread_ts"])  # Top-level post
        tier1_ts = tier1_post["ts"]

        # Incident thread recorded
        self.assertEqual(self.gateway._node_incident_threads.get("desktop-pc"), tier1_ts)

        # 2. Receive Tier 2 Escalation (Alerts Silenced)
        tier2_alert = ShoulderTapAlert(
            alert_type="health_anomaly",
            source="nose",
            channel="C08OPS",
            summary="Fleet node 'desktop-pc' is still offline after 5m 2s. Manual intervention required; silencing recurring alerts for now.",
            data={
                "node": "desktop-pc",
                "outage_tier": "escalated_silenced",
                "silenced": True,
            },
        )
        await self.gateway._handle_health_anomaly_alert(tier2_alert, client=client)

        self.assertEqual(len(self.posted_messages), 2)
        tier2_post = self.posted_messages[1]
        self.assertIn("⚠️ *Sentinel Escalation (Alerts Silenced):*", tier2_post["text"])
        self.assertIn("silencing recurring alerts for now", tier2_post["text"])
        # Must be threaded under Tier 1 message!
        self.assertEqual(tier2_post["thread_ts"], tier1_ts)

        # 3. Receive Duplicate Tier 2 Alert (Deduplication Guard)
        await self.gateway._handle_health_anomaly_alert(tier2_alert, client=client)
        # Must NOT post duplicate message!
        self.assertEqual(len(self.posted_messages), 2)

        # 4. Receive Recovery Alert
        recovery_alert = ShoulderTapAlert(
            alert_type="health_recovery",
            source="nose",
            channel="C08OPS",
            summary="Node 'desktop-pc' has recovered after 12m 30s. Latency / connectivity restored.",
            data={
                "node": "desktop-pc",
                "duration_str": "12m 30s",
            },
        )
        await self.gateway._handle_health_recovery_alert(recovery_alert, client=client)

        self.assertEqual(len(self.posted_messages), 3)
        recovery_post = self.posted_messages[2]
        self.assertIn(":white_check_mark: *Sentinel Resolution:*", recovery_post["text"])
        self.assertIn("desktop-pc", recovery_post["text"])
        # Must be threaded under the original Tier 1 message!
        self.assertEqual(recovery_post["thread_ts"], tier1_ts)

        # State cleaned up
        self.assertNotIn("desktop-pc", self.gateway._node_incident_threads)
        self.assertNotIn("desktop-pc", self.gateway._node_outage_tiers)


if __name__ == "__main__":
    unittest.main()
