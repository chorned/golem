#!/usr/bin/env python3
"""
High-value behavioral tests for CHO-845 (Multi-Principal Isolation) & CHO-848
(Crash-Safe SQLite Approval Gate, Slack + BlueBubbles Tapbacks, Mutator->Verifier Hook).
"""

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tests  # noqa: F401 - activates offline stubs outside .venv
import golem.approvals as approvals_mod
import golem.bluebubbles_transport as bb_mod
import golem.ingress as ingress_mod
import golem.principals as principals_mod
from golem.outbox import OutboxManager
from golem.router import SessionRouter
from golem.state import TaskLedger


class _FakeBBRequest:
    def __init__(self, payload: dict, password: str = "test-bb-pass"):
        self.query = {"password": password}
        self.headers = {}
        self._payload = payload

    async def json(self):
        return self._payload


class _FakeDriver:
    def __init__(self, cwd="/tmp", extra_args=None):
        self.cwd = cwd
        self.extra_args = list(extra_args or [])
        self.env = {}
        self.conversation_id = "conv-principal-test"

    def start(self):
        return None


class TestPrincipalsAndApprovals(unittest.TestCase):
    def setUp(self):
        self._saved_env = dict(os.environ)
        principals_mod._REGISTRY_CACHE = None
        principals_mod._REGISTRY_CACHE_KEY = None
        principals_mod.CURRENT_PRINCIPAL.set(None)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._saved_env)
        principals_mod._REGISTRY_CACHE = None
        principals_mod._REGISTRY_CACHE_KEY = None
        principals_mod.CURRENT_PRINCIPAL.set(None)

    def test_multi_principal_resolution_isolation_and_ledger_migration(self):
        # 1. Zero-config open-source default falls back to USER_NAME
        os.environ.pop("GOLEM_PRINCIPALS", None)
        os.environ.pop("IMESSAGE_SPEAKER_MAP", None)
        os.environ["USER_NAME"] = "OperatorOne"
        with patch("golem.principals._read_env_or_dotenv", side_effect=lambda k, d="": os.environ.get(k, d)):
            default_ctx = principals_mod.resolve_principal(slack_user_id="UUNKNOWN")
        self.assertEqual(default_ctx.principal_id, "default")
        self.assertEqual(default_ctx.display_name, "OperatorOne")
        self.assertTrue(default_ctx.is_default)

        # 2. Multi-principal resolution via Slack ID, BlueBubbles handle, email, & Chrome profile
        os.environ["GOLEM_PRINCIPALS"] = json.dumps({
            "alpha": {
                "display_name": "Alpha",
                "slack_user_ids": ["U_ALPHA"],
                "emails": ["alpha@household.example"],
            },
            "beta": {
                "display_name": "Beta",
                "slack_user_ids": ["U_BETA"],
                "emails": ["beta@household.example"],
            },
        })
        os.environ["IMESSAGE_SPEAKER_MAP"] = "+15551110001=Alpha,beta.icloud@example.com=Beta"
        os.environ["GOLEM_PRINCIPAL_CHROME_PROFILES"] = "alpha=/tmp/chrome-alpha,beta=/tmp/chrome-beta"

        with patch("golem.principals._read_env_or_dotenv", side_effect=lambda k, d="": os.environ.get(k, d)):
            p_alpha = principals_mod.resolve_principal(slack_user_id="U_ALPHA")
            p_beta_im = principals_mod.resolve_principal(imessage_handle="iMessage;-;beta.icloud@example.com")
            p_alpha_email = principals_mod.resolve_principal(email="Alpha User <ALPHA@household.example>")

            self.assertEqual(p_alpha.principal_id, "alpha")
            self.assertEqual(p_beta_im.principal_id, "beta")
            self.assertEqual(p_alpha_email.principal_id, "alpha")
            self.assertEqual(principals_mod.resolve_chrome_profile_dir("alpha"), "/tmp/chrome-alpha")
            self.assertEqual(principals_mod.resolve_chrome_profile_dir("beta"), "/tmp/chrome-beta")

            # 3. Pre-existing SQLite tasks DB without principal_id migrates idempotently
            with tempfile.TemporaryDirectory() as tmpdir:
                db_path = Path(tmpdir) / "tasks.db"
                conn = sqlite3.connect(str(db_path))
                conn.executescript(
                    """
                    CREATE TABLE tasks (
                        task_id TEXT PRIMARY KEY,
                        session_id TEXT NOT NULL,
                        channel TEXT NOT NULL,
                        thread_ts TEXT NOT NULL,
                        command TEXT NOT NULL,
                        terminal_id TEXT,
                        node TEXT NOT NULL DEFAULT 'localhost',
                        worker TEXT NOT NULL DEFAULT 'agy',
                        status TEXT NOT NULL,
                        created_at REAL NOT NULL,
                        updated_at REAL NOT NULL,
                        exit_code INTEGER,
                        error TEXT,
                        metadata TEXT
                    );
                    CREATE TABLE thread_pointers (
                        channel TEXT NOT NULL,
                        thread_ts TEXT NOT NULL,
                        session_id TEXT NOT NULL,
                        active_task_id TEXT,
                        updated_at REAL NOT NULL,
                        PRIMARY KEY (channel, thread_ts)
                    );
                    """
                )
                conn.commit()
                conn.close()

                ledger = TaskLedger(db_path=db_path)
                ledger.record_task("t1", "s1", "C1", "ts1", "cmd alpha", principal_id="alpha")
                ledger.record_task("t2", "s2", "C1", "ts2", "cmd beta", principal_id="beta")
                self.assertEqual([t["task_id"] for t in ledger.list_tasks(principal_id="alpha")], ["t1"])
                self.assertEqual([t["task_id"] for t in ledger.list_tasks(principal_id="beta")], ["t2"])

                # 4. Concurrent IngressGateway turns remain isolated and propagate GOLEM_PRINCIPAL_ID
                reg_file = Path(tmpdir) / "sessions_registry.json"
                router = SessionRouter(
                    driver_factory=lambda cwd, extra_args=None: _FakeDriver(cwd, extra_args),
                    registry_path=reg_file,
                )
                gw = ingress_mod.IngressGateway(router=router)
                seen_prompts = {}

                async def fake_stream(prompt_sent):
                    cur = principals_mod.get_current_principal()
                    seen_prompts[cur.principal_id] = prompt_sent
                    yield {"event_type": "finish", "response": f"Done for {cur.principal_id}", "status": "SUCCESS"}

                client = MagicMock()
                client.chat_postMessage = MagicMock(return_value={"ts": "1.0"})

                os.environ["GOLEM_DISABLE_LEDGER"] = "1"
                with patch.object(router, "get_or_create", wraps=router.get_or_create):
                    sess_a, _ = asyncio.run(router.get_or_create("C1", "100.1", principal_id="alpha", principal_name="Alpha"))
                    sess_b, _ = asyncio.run(router.get_or_create("C1", "200.2", principal_id="beta", principal_name="Beta"))
                    sess_a.is_mock = False
                    sess_b.is_mock = False

                    with patch.object(sess_a, "send_user_message", side_effect=fake_stream), patch.object(
                        sess_b, "send_user_message", side_effect=fake_stream
                    ):
                        asyncio.run(gw.handle_message({"ts": "100.2", "thread_ts": "100.1", "channel": "C1", "user": "U_ALPHA", "text": "Hello from A"}, client))
                        asyncio.run(gw.handle_message({"ts": "200.3", "thread_ts": "200.2", "channel": "C1", "user": "U_BETA", "text": "Hello from B"}, client))

                    self.assertIn("[Active Principal: Alpha (alpha)]", seen_prompts["alpha"])
                    self.assertIn("[Active Principal: Beta (beta)]", seen_prompts["beta"])
                    self.assertEqual(sess_a.principal_id, "alpha")
                    self.assertEqual(sess_b.principal_id, "beta")

                    # Verify _execute_backstage_task propagates GOLEM_PRINCIPAL_ID + Chrome profile env
                    async def fake_backstage_stream(sess, desc):
                        from types import SimpleNamespace
                        yield SimpleNamespace(event_type="finish", response="Backstage ok", status="SUCCESS")

                    with patch.object(gw, "_stream_backstage_events", side_effect=fake_backstage_stream):
                        asyncio.run(gw._execute_backstage_task(task_desc="Inspect browser", session=sess_b, channel="C1", thread_ts="200.2"))

                    self.assertEqual(sess_b.adapter.env.get("GOLEM_PRINCIPAL_ID"), "beta")
                    self.assertEqual(sess_b.adapter.env.get("GOLEM_CHROME_PROFILE_DIR"), "/tmp/chrome-beta")

    def test_crash_safe_sqlite_approval_restart_rehydration(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "tasks.db"
            ledger_before = TaskLedger(db_path=db_path)
            gate_before = approvals_mod.ApprovalGate(ledger=ledger_before)

            aid_live = gate_before.request_approval(
                task_id="task_live",
                principal_id="alpha",
                channel="C_APR",
                thread_ts="10.0",
                action_summary="Update DNS record",
                payload={"domain": "example.org"},
                message_ref="10.1",
                ttl_seconds=600.0,
            )
            aid_stale = gate_before.request_approval(
                task_id="task_stale",
                principal_id="alpha",
                channel="C_APR",
                thread_ts="11.0",
                action_summary="Expired request",
                ttl_seconds=0.01,
            )

            # Simulate full daemon restart with a brand new Ledger & ApprovalGate
            async def _run_restart_cycle():
                await asyncio.sleep(0.03)
                ledger_after = TaskLedger(db_path=db_path)
                gate_after = approvals_mod.ApprovalGate(ledger=ledger_after)
                rehydrated = gate_after.rehydrate_pending()
                self.assertEqual([r.approval_id for r in rehydrated], [aid_live])
                self.assertEqual(gate_after.get_approval(aid_stale).status, "expired")

                waiter = asyncio.create_task(gate_after.wait_for_approval(aid_live, timeout=5.0))
                await asyncio.sleep(0.01)
                resolved = gate_after.resolve(
                    approval_id=aid_live,
                    decision="approved",
                    actor_principal_id="alpha",
                )
                self.assertTrue(resolved["ok"])
                wait_res = await waiter
                self.assertTrue(wait_res.approved)
                self.assertEqual(wait_res.status, "approved")
                self.assertEqual(wait_res.resolved_by, "alpha")

            asyncio.run(_run_restart_cycle())

    def test_approval_principal_ownership_and_slack_action_relay(self):
        os.environ["GOLEM_PRINCIPALS"] = json.dumps({
            "alpha": {"display_name": "Alpha", "slack_user_ids": ["U_ALPHA"]},
            "beta": {"display_name": "Beta", "slack_user_ids": ["U_BETA"]},
        })

        with tempfile.TemporaryDirectory() as tmpdir:
            os.environ["GOLEM_OUTBOX_DIR"] = str(Path(tmpdir) / "outbox")
            os.environ["GOLEM_STATE_DIR"] = str(Path(tmpdir) / "state")
            os.environ["HOME"] = str(tmpdir)
            ledger = TaskLedger(db_path=Path(tmpdir) / "tasks.db")
            gate = approvals_mod.ApprovalGate(ledger=ledger)
            aid = gate.request_approval(
                task_id="task_own",
                principal_id="alpha",
                channel="C_OWN",
                thread_ts="50.0",
                action_summary="Send outbound email",
                message_ref="50.1",
            )

            # Direct cross-principal rejection leaves row pending
            mismatch = gate.resolve(approval_id=aid, decision="approved", actor_principal_id="beta")
            self.assertFalse(mismatch["ok"])
            self.assertEqual(mismatch["reason"], "principal_mismatch")
            self.assertEqual(gate.get_approval(aid).status, "pending")

            # Slack Block Kit button handler delegates cleanly to persisted ApprovalGate
            import app as g_app

            fake_client = MagicMock()
            fake_client.chat_postMessage = AsyncMock(return_value={"ts": "50.2"})
            ack = AsyncMock()

            with patch("golem.approvals.get_default_approval_gate", return_value=gate), patch(
                "golem.principals._read_env_or_dotenv", side_effect=lambda k, d="": os.environ.get(k, d)
            ):
                # Beta clicks Approve -> blocked with ownership warning
                asyncio.run(
                    g_app.handle_button_approve(
                        ack,
                        {
                            "user": {"id": "U_BETA"},
                            "channel": {"id": "C_OWN"},
                            "message": {"ts": "50.1", "thread_ts": "50.0"},
                            "actions": [{"value": aid}],
                        },
                        fake_client,
                    )
                )
                self.assertEqual(gate.get_approval(aid).status, "pending")

                # Alpha clicks Approve -> succeeds and persists in SQLite
                asyncio.run(
                    g_app.handle_button_approve(
                        ack,
                        {
                            "user": {"id": "U_ALPHA"},
                            "channel": {"id": "C_OWN"},
                            "message": {"ts": "50.1", "thread_ts": "50.0"},
                            "actions": [{"value": aid}],
                        },
                        fake_client,
                    )
                )
                self.assertEqual(gate.get_approval(aid).status, "approved")
                self.assertEqual(gate.get_approval(aid).resolved_by, "alpha")

    def test_bluebubbles_webhook_tapbacks_approval_and_isolation(self):
        os.environ["GOLEM_PRINCIPALS"] = json.dumps({
            "alpha": {"display_name": "Alpha", "imessage_handles": ["+15551110001"]},
            "beta": {"display_name": "Beta", "imessage_handles": ["+15552220002"]},
        })

        with tempfile.TemporaryDirectory() as tmpdir:
            ledger = TaskLedger(db_path=Path(tmpdir) / "tasks.db")
            gate = approvals_mod.ApprovalGate(ledger=ledger)
            chat_guid = "iMessage;-;+15551110001"
            aid_ok = gate.request_approval(
                task_id="t_bb_1",
                principal_id="alpha",
                channel=chat_guid,
                thread_ts=chat_guid,
                action_summary="Confirm grocery cart",
                message_ref="guid-msg-approve-1",
            )
            aid_rej = gate.request_approval(
                task_id="t_bb_2",
                principal_id="beta",
                channel="iMessage;-;+15552220002",
                thread_ts="iMessage;-;+15552220002",
                action_summary="Delete draft",
                message_ref="guid-msg-reject-2",
            )

            transport = bb_mod.BlueBubblesTransport(
                server_url="http://127.0.0.1:1234",
                password="test-bb-pass",
                allowed_handles={"+15551110001", "+15552220002"},
                coalesce_seconds=0.01,
            )

            def _tapback_payload(sender_addr: str, assoc_type: int, assoc_guid: str, cguid: str = chat_guid):
                return {
                    "type": "new-message",
                    "data": {
                        "guid": f"tap_{assoc_type}_{assoc_guid}",
                        "isFromMe": False,
                        "associatedMessageType": assoc_type,
                        "associatedMessageGuid": assoc_guid,
                        "chatGuid": cguid,
                        "handle": {"address": sender_addr},
                    },
                }

            with patch("golem.principals._read_env_or_dotenv", side_effect=lambda k, d="": os.environ.get(k, d)), patch(
                "golem.approvals.get_default_approval_gate", return_value=gate
            ):
                # 1. Unauthorized sender -> 403
                r_unauth = asyncio.run(
                    transport._handle_webhook(_FakeBBRequest(_tapback_payload("+15559999999", 2001, "p:0/guid-msg-approve-1")))
                )
                self.assertEqual(r_unauth.status, 403)

                # 2. Alpha sends 2001 👍 on p:0/guid-msg-approve-1 -> 200 approval_resolved
                r_app = asyncio.run(
                    transport._handle_webhook(_FakeBBRequest(_tapback_payload("+15551110001", 2001, "p:0/guid-msg-approve-1")))
                )
                self.assertEqual(r_app.status, 200)
                self.assertEqual(json.loads(r_app.text)["status"], "approval_resolved")
                self.assertEqual(gate.get_approval(aid_ok).status, "approved")

                # 3. Alpha tries to 2002 👎 Beta's approval -> 403 principal_mismatch
                r_mismatch = asyncio.run(
                    transport._handle_webhook(
                        _FakeBBRequest(_tapback_payload("+15551110001", 2002, "bp:guid-msg-reject-2", "iMessage;-;+15552220002"))
                    )
                )
                self.assertEqual(r_mismatch.status, 403)
                self.assertEqual(gate.get_approval(aid_rej).status, "pending")

                # 4. Beta sends 2002 👎 on their own approval -> rejected
                r_rej = asyncio.run(
                    transport._handle_webhook(
                        _FakeBBRequest(_tapback_payload("+15552220002", 2002, "p:0/guid-msg-reject-2", "iMessage;-;+15552220002"))
                    )
                )
                self.assertEqual(r_rej.status, 200)
                self.assertEqual(gate.get_approval(aid_rej).status, "rejected")

                # 5. Non-approval Tapbacks (love=2000, or 👍 on ordinary message GUID) stay ignored
                r_love = asyncio.run(
                    transport._handle_webhook(_FakeBBRequest(_tapback_payload("+15551110001", 2000, "p:0/ordinary-msg")))
                )
                r_ord = asyncio.run(
                    transport._handle_webhook(_FakeBBRequest(_tapback_payload("+15551110001", 2001, "p:0/ordinary-msg")))
                )
                self.assertEqual(json.loads(r_love.text), {"status": "ignored", "reason": "tapback"})
                self.assertEqual(json.loads(r_ord.text), {"status": "ignored", "reason": "tapback"})

    def test_execute_gated_mutation_reject_and_approve_verify_outbox(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            ledger = TaskLedger(db_path=Path(tmpdir) / "tasks.db")
            gate = approvals_mod.ApprovalGate(ledger=ledger)
            outbox = OutboxManager(root_dir=Path(tmpdir) / "outbox")

            calls = []

            async def mutator(payload):
                calls.append(("mutate", payload["target"]))
                return {"changed": True}

            async def verifier(mut_res, payload):
                calls.append(("verify", mut_res["changed"]))
                return {"verified": True, "screenshot_bytes": b"\x89PNG-proof"}

            async def _run():
                # 1. Rejected path never calls mutator or verifier
                async def notify_reject(aid, summary, payload):
                    gate.resolve(approval_id=aid, decision="rejected", actor_principal_id="alpha")
                    return "ts-rej"

                rej_res = await approvals_mod.execute_gated_mutation(
                    action_summary="Rotate firewall rule",
                    payload={"target": "edge-1"},
                    mutator_fn=mutator,
                    verifier_fn=verifier,
                    channel="C_MUT",
                    thread_ts="1.0",
                    principal_id="alpha",
                    notify_cb=notify_reject,
                    gate=gate,
                    outbox=outbox,
                )
                self.assertFalse(rej_res["approved"])
                self.assertEqual(rej_res["status"], "rejected")
                self.assertEqual(calls, [])

                # 2. Approved path executes mutator -> verifier -> stages proof artifact into outbox
                async def notify_approve(aid, summary, payload):
                    asyncio.get_running_loop().call_later(
                        0.01,
                        lambda: gate.resolve(approval_id=aid, decision="approved", actor_principal_id="alpha"),
                    )
                    return "ts-app"

                app_res = await approvals_mod.execute_gated_mutation(
                    action_summary="Update Cloudflare DNS",
                    payload={"target": "dns-a"},
                    mutator_fn=mutator,
                    verifier_fn=verifier,
                    channel="C_MUT",
                    thread_ts="2.0",
                    principal_id="alpha",
                    session_id="sess_mut_2",
                    notify_cb=notify_approve,
                    gate=gate,
                    outbox=outbox,
                )
                self.assertTrue(app_res["approved"])
                self.assertEqual(app_res["status"], "verified")
                self.assertEqual(calls, [("mutate", "dns-a"), ("verify", True)])
                art_path = Path(app_res["proof_artifact"]["absolute_path"])
                self.assertTrue(art_path.is_file())
                self.assertEqual(art_path.read_bytes(), b"\x89PNG-proof")

            asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
