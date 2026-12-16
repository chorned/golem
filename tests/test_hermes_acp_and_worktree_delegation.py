#!/usr/bin/env python3
"""
tests/test_hermes_acp_and_worktree_delegation.py
Verification suite for zero-Herdr ACP worker delegation:
- `resolve_acp_command("hermes")` / `HERMES_ACP_CMD` / `HERMES_BIN`
- `HermesDriver` registered in `DRIVER_REGISTRY` and streaming over mock ACP server
- Native `git worktree` creation & removal (`create_git_worktree`, `remove_git_worktree`)
- `WorkerDelegator.handoff()` for `hermes`, `opencode`, and `agy` streaming live events to WebUIServer
- Output sanitization (`sanitize_worker_output`)
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from golem.acp_client import resolve_acp_command
from golem.config import get_engine_model
from golem.delegation import (
    WorkerDelegator,
    create_git_worktree,
    remove_git_worktree,
    sanitize_worker_output,
)
from golem.drivers import (
    DRIVER_REGISTRY,
    HermesDriver,
    OpenCodeDriver,
    create_driver,
)
from golem.protocol import FinishEvent, TextDeltaEvent, ToolEndEvent, ToolStartEvent


MOCK_ACP_SERVER = os.path.join(PROJECT_DIR, "tests", "mock_acp_server.py")


class TestHermesAcpDriverAndResolution(unittest.IsolatedAsyncioTestCase):
    def test_hermes_registered_in_driver_registry(self):
        self.assertIn("hermes", DRIVER_REGISTRY)
        self.assertIn("hermes-worker", DRIVER_REGISTRY)
        self.assertIn("opencode-dev", DRIVER_REGISTRY)
        self.assertIs(DRIVER_REGISTRY["hermes"], HermesDriver)
        self.assertIs(DRIVER_REGISTRY["hermes-worker"], HermesDriver)
        self.assertIs(DRIVER_REGISTRY["opencode-dev"], OpenCodeDriver)

    def test_resolve_acp_command_hermes_env_overrides(self):
        with patch.dict(os.environ, {"HERMES_ACP_CMD": "custom-hermes acp --stdio"}, clear=False):
            cmd = resolve_acp_command("hermes")
            self.assertEqual(cmd, ["custom-hermes", "acp", "--stdio"])

        with tempfile.NamedTemporaryFile(prefix="fake-hermes-", delete=True) as tf:
            with patch.dict(
                os.environ,
                {"HERMES_ACP_CMD": "", "HERMES_BIN": tf.name, "GOLEM_TEST_MODE": "0"},
                clear=False,
            ):
                cmd = resolve_acp_command("hermes-worker")
                self.assertEqual(cmd, [tf.name, "acp"])

    def test_get_engine_model_hermes_and_opencode_dev(self):
        with patch.dict(os.environ, {"HERMES_MODEL": "gemini-4-neon", "OPENCODE_MODEL": "deepseek/v3"}, clear=False):
            self.assertEqual(get_engine_model("hermes"), "gemini-4-neon")
            self.assertEqual(get_engine_model("hermes-worker"), "gemini-4-neon")
            self.assertEqual(get_engine_model("opencode-dev"), "deepseek/v3")

    async def test_hermes_driver_streams_against_mock_acp_server(self):
        self.assertTrue(os.path.isfile(MOCK_ACP_SERVER), "tests/mock_acp_server.py must exist")
        cmd = [sys.executable, MOCK_ACP_SERVER]
        driver = create_driver(engine="hermes", cwd=PROJECT_DIR, acp_cmd=cmd)
        self.assertIsInstance(driver, HermesDriver)
        await driver.start()
        try:
            events = []
            async for ev in driver.send_turn("Check homelab docker status"):
                events.append(ev)
            self.assertTrue(any(isinstance(e, FinishEvent) for e in events))
            finishes = [e for e in events if isinstance(e, FinishEvent)]
            self.assertEqual(finishes[-1].status, "SUCCESS")
        finally:
            await driver.terminate_session()


class TestNativeGitWorktreeIsolation(unittest.IsolatedAsyncioTestCase):
    def _init_temp_git_repo(self, root: str) -> None:
        subprocess.run(["git", "init"], cwd=root, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["git", "config", "user.email", "golem-test@example.com"], cwd=root, check=True)
        subprocess.run(["git", "config", "user.name", "Golem Test"], cwd=root, check=True)
        (Path(root) / "README.md").write_text("# Temp Repo\n", encoding="utf-8")
        subprocess.run(["git", "add", "README.md"], cwd=root, check=True)
        subprocess.run(["git", "commit", "-m", "initial"], cwd=root, check=True, stdout=subprocess.DEVNULL)

    async def test_create_and_remove_git_worktree(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._init_temp_git_repo(tmpdir)
            ok, wt_path, err = await create_git_worktree(tmpdir, "golem-opencode-test1")
            self.assertTrue(ok, msg=err)
            self.assertTrue(os.path.isdir(wt_path))
            self.assertTrue(os.path.isfile(os.path.join(wt_path, "README.md")))

            # Verify branch exists in worktree
            branch_out = subprocess.check_output(
                ["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=wt_path, text=True
            ).strip()
            self.assertEqual(branch_out, "golem-opencode-test1")

            removed = await remove_git_worktree(tmpdir, wt_path)
            self.assertTrue(removed)
            self.assertFalse(os.path.exists(wt_path))


class TestWorkerDelegatorZeroHerdr(unittest.IsolatedAsyncioTestCase):
    async def test_handoff_streams_events_to_webui_without_herdr(self):
        class FakeAcpDriver:
            def __init__(self):
                self.started = False
                self.stopped = False

            async def start(self):
                self.started = True

            async def terminate_session(self):
                self.stopped = True

            async def send_turn(self, prompt: str):
                yield ToolStartEvent(tool_name="docker_ps", parameters={"all": True})
                yield TextDeltaEvent(text_delta="All 6 containers healthy.\n")
                yield ToolEndEvent(tool_name="docker_ps", output="6 containers up")
                yield FinishEvent(status="SUCCESS", response="All 6 containers healthy.")

        fake_webui = MagicMock()
        fake_driver = FakeAcpDriver()

        delegator = WorkerDelegator(
            base_repo=PROJECT_DIR,
            driver_factory=lambda **kw: fake_driver,
            webui_server=fake_webui,
        )
        result = await delegator.handoff(
            worker="hermes",
            task="Check Docker containers on localhost",
            cwd=PROJECT_DIR,
            node="hermes",
            isolate_branch=False,
        )

        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["worker"], "hermes")
        self.assertEqual(result["engine"], "hermes")
        self.assertIn("All 6 containers healthy.", result["summary"])
        self.assertTrue(fake_driver.started)
        self.assertTrue(fake_driver.stopped)
        fake_webui.register_active_hand.assert_called_once()
        fake_webui.settle_active_hand.assert_called_once()
        self.assertGreaterEqual(fake_webui.update_hand_buffer.call_count, 2)

    async def test_handoff_creates_worktree_for_opencode_when_isolate_branch_true(self):
        class FakeOpenCodeDriver:
            async def start(self):
                return None

            async def terminate_session(self):
                return None

            async def send_turn(self, prompt: str):
                yield FinishEvent(status="SUCCESS", response="Refactored cleanly.")

        captured_cwd = {}

        def _fake_create_driver(engine: str, cwd: str, **kwargs):
            captured_cwd["engine"] = engine
            captured_cwd["cwd"] = cwd
            return FakeOpenCodeDriver()

        with tempfile.TemporaryDirectory() as tmpdir:
            subprocess.run(["git", "init"], cwd=tmpdir, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=tmpdir, check=True)
            subprocess.run(["git", "config", "user.name", "T"], cwd=tmpdir, check=True)
            (Path(tmpdir) / "app.txt").write_text("hello\n", encoding="utf-8")
            subprocess.run(["git", "add", "app.txt"], cwd=tmpdir, check=True)
            subprocess.run(["git", "commit", "-m", "init"], cwd=tmpdir, check=True, stdout=subprocess.DEVNULL)

            delegator = WorkerDelegator(base_repo=tmpdir, driver_factory=_fake_create_driver)
            result = await delegator.handoff(
                worker="opencode",
                task="Refactor app.txt",
                cwd=tmpdir,
                isolate_branch=True,
            )

            self.assertEqual(result["status"], "completed")
            self.assertEqual(captured_cwd["engine"], "opencode")
            self.assertIn(".golem/worktrees/", captured_cwd["cwd"])
            self.assertIn("-opencode", captured_cwd["cwd"])
            self.assertIsNotNone(result["branch"])
            self.assertTrue(os.path.isdir(result["worktree_path"]))
            # Clean up worktree inside tempdir
            await remove_git_worktree(tmpdir, result["worktree_path"])

    def test_sanitize_worker_output_strips_ansi_and_chrome(self):
        raw = "\x1b[32m╭──────────╮\x1b[0m\nResult: 42 tests passed\n⠋ Thinking...\n"
        cleaned = sanitize_worker_output(raw)
        self.assertIn("Result: 42 tests passed", cleaned)
        self.assertNotIn("\x1b[", cleaned)
        self.assertNotIn("╭", cleaned)


if __name__ == "__main__":
    unittest.main()
