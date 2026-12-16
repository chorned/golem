#!/usr/bin/env python3
"""
tests/test_execution_agy_default.py
Unit test suite verifying centralized default hand worker resolution (AGY default)
and WorkerDelegator pluggable ACP worker catalog & input validation.
"""

import os
import sys
import unittest
from unittest.mock import patch

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

import golem.config
import golem.execution
from golem.delegation import WorkerDelegator, sanitize_worker_output


class TestCentralizedHandWorkerResolution(unittest.TestCase):
    """Verifies get_default_hand_worker resolution rules, normalization, and re-exports."""

    def setUp(self):
        self.orig_env = os.environ.copy()

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.orig_env)

    def test_resolution_defaults_to_agy(self):
        """When no environment variables or file .env overrides are set, defaults to 'agy'."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {}, clear=True):
                worker = golem.config.get_default_hand_worker()
                self.assertEqual(worker, "agy")

    def test_resolution_respects_golem_env(self):
        """GOLEM_DEFAULT_HAND_WORKER environment variable sets the default worker."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "opencode"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "opencode")

    def test_resolution_respects_firstmate_env(self):
        """FIRSTMATE_DEFAULT_HAND_WORKER sets the default worker if GOLEM var is unset."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {"FIRSTMATE_DEFAULT_HAND_WORKER": "hermes"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "hermes")

    def test_resolution_precedence_hierarchy(self):
        """GOLEM_DEFAULT_HAND_WORKER takes precedence over FIRSTMATE and legacy engine vars."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {
                "GOLEM_DEFAULT_HAND_WORKER": "worker_golem",
                "FIRSTMATE_DEFAULT_HAND_WORKER": "worker_firstmate",
                "GOLEM_ENGINE": "worker_legacy",
            }, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "worker_golem")

            with patch.dict(os.environ, {
                "FIRSTMATE_DEFAULT_HAND_WORKER": "worker_firstmate",
                "GOLEM_ENGINE": "worker_legacy",
            }, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "worker_firstmate")

            with patch.dict(os.environ, {
                "GOLEM_ENGINE": "worker_legacy",
            }, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "worker_legacy")

    def test_resolution_whitespace_stripping(self):
        """Leading/trailing whitespace is stripped; whitespace-only strings fall back to 'agy'."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "   opencode   "}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "opencode")

            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "     "}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "agy")

            with patch.dict(os.environ, {
                "GOLEM_DEFAULT_HAND_WORKER": "   ",
                "FIRSTMATE_DEFAULT_HAND_WORKER": "hermes",
            }, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "hermes")

    def test_resolution_case_insensitivity(self):
        """Worker names are normalized to lowercase."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "AGY"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "agy")
            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "OpenCode"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "opencode")
            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "HERMES"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "hermes")

    def test_resolution_standardizes_antigravity_to_agy(self):
        """Legacy 'antigravity' name standardizes to 'agy'."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {"GOLEM_DEFAULT_HAND_WORKER": "antigravity"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "agy")
            with patch.dict(os.environ, {"GOLEM_ENGINE": "antigravity"}, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "agy")

    def test_re_exports_across_modules(self):
        """get_default_hand_worker is exported across golem.config and golem.execution."""
        self.assertTrue(callable(golem.config.get_default_hand_worker))
        self.assertTrue(callable(golem.execution.get_default_hand_worker))
        self.assertEqual(golem.config.get_default_hand_worker(), golem.execution.get_default_hand_worker())


class TestWorkerDelegatorValidation(unittest.IsolatedAsyncioTestCase):
    """Verifies WorkerDelegator supported worker catalog and security validation."""

    def test_supported_workers_include_acp_fleet(self):
        for w in ("agy", "acp", "opencode", "hermes", "claude_code"):
            self.assertIn(w, WorkerDelegator.SUPPORTED_WORKERS)

    async def test_rejects_unknown_worker_and_path_traversal(self):
        delegator = WorkerDelegator(base_repo=PROJECT_DIR)
        with self.assertRaises(ValueError):
            await delegator.handoff(worker="unknown-rogue-worker", task="do stuff")

        with self.assertRaises(ValueError):
            await delegator.handoff(worker="agy", task="do stuff", cwd="/tmp/../../etc/passwd")

    def test_sanitize_worker_output_clean(self):
        cleaned = sanitize_worker_output("\x1b[32mOK\x1b[0m\n")
        self.assertEqual(cleaned, "OK")


if __name__ == "__main__":
    unittest.main()
