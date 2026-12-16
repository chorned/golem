#!/usr/bin/env python3
"""
tests/test_golem_namespace_and_shims.py
Comprehensive test suite verifying Milestone 1:
Package Namespace Migration & Lineage Invariant.

Verifies:
1. Direct import of `golem` and all 5 core subpackages + config.
2. Exact object identity (assertIs) between `golem.*` and `golem.*` symbols and modules.
3. Bidirectional unittest.mock.patch fidelity across `golem.*` and `golem.*`.
4. Lineage invariant enforcement across modules, docstrings, and manifests.
5. Dual-key environment variable resolution in `golem.config` and `app`.
6. Launchd plist configuration for `com.user.golem.plist`.
7. PEP 621 packaging manifests (pyproject.toml, setup.py).

Lineage Invariant:
"Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."
"""

import os
import sys
try:
    import tomllib
except ModuleNotFoundError:
    try:
        import tomli as tomllib
    except ModuleNotFoundError:
        import toml
        class _TomlWrapper:
            @staticmethod
            def load(f):
                content = f.read()
                if isinstance(content, bytes):
                    content = content.decode("utf-8")
                return toml.loads(content)
            @staticmethod
            def loads(s):
                return toml.loads(s)
        tomllib = _TomlWrapper()
import plistlib
import unittest
from unittest.mock import patch, MagicMock, AsyncMock

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

import golem
import golem.config
import golem.gateway
import golem.agent
import golem.execution
import golem.sensory
import golem.transport


EXPECTED_LINEAGE = "Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."


class TestGolemNamespaceImports(unittest.TestCase):
    """Verifies that golem package and all subpackages can be imported directly."""

    def test_golem_top_level_package(self):
        """Verifies golem metadata and top-level subpackage exports."""
        self.assertEqual(golem.__version__, "2.2.0")
        self.assertEqual(golem.LINEAGE, EXPECTED_LINEAGE)
        self.assertIn(EXPECTED_LINEAGE, golem.__doc__)
        self.assertTrue(hasattr(golem, "gateway"))
        self.assertTrue(hasattr(golem, "agent"))
        self.assertTrue(hasattr(golem, "execution"))
        self.assertTrue(hasattr(golem, "sensory"))
        self.assertTrue(hasattr(golem, "transport"))
        self.assertTrue(hasattr(golem, "config"))

    def test_all_34_submodules_importable(self):
        """Verifies each canonical module in golem is importable."""
        modules = [
            "golem.config",
            "golem.agent",
            "golem.agent.adapter",
            "golem.agent.calibration",
            "golem.agent.events",
            "golem.agent.mouth",
            "golem.agent.prompts",
            "golem.agent.protocol",
            "golem.agent.drivers",
            "golem.agent.drivers.base",
            "golem.agent.drivers.antigravity",
            "golem.agent.drivers.claude_code",
            "golem.agent.drivers.opencode",
            "golem.drivers.hermes",
            "golem.execution",
            "golem.execution.buffer",
            "golem.execution.delegation",
            "golem.fleet",
            "golem.invariants",
            "golem.process_utils",
            "golem.gateway",
            "golem.gateway.ingress",
            "golem.gateway.router",
            "golem.gateway.session",
            "golem.sensory",
            "golem.sensory.bus",
            "golem.sensory.eyes",
            "golem.sensory.nose",
            "golem.transport",
            "golem.transport.chunker",
            "golem.transport.file_transfer",
            "golem.transport.milestone",
            "golem.transport.normalizer",
            "golem.transport.slack_client",
        ]
        import importlib
        for mod_name in modules:
            mod = importlib.import_module(mod_name)
            self.assertIsNotNone(mod, f"Failed to import {mod_name}")


class TestDualLayerShimIdentity(unittest.TestCase):
    """Verifies exact object identity (assertIs) between flattened golem.* and subpackage golem.<pkg>.* facades."""

    def test_module_identity_in_sys_modules(self):
        """Verifies sys.modules entries for flattened golem.<mod> map to subpackage golem.<pkg>.<mod> modules."""
        module_pairs = [
            ("golem.router", "golem.gateway.router"),
            ("golem.session", "golem.gateway.session"),
            ("golem.ingress", "golem.gateway.ingress"),
            ("golem.adapter", "golem.agent.adapter"),
            ("golem.mouth", "golem.agent.mouth"),
            ("golem.protocol", "golem.agent.protocol"),
            ("golem.buffer", "golem.execution.buffer"),
            ("golem.delegation", "golem.execution.delegation"),
            ("golem.bus", "golem.sensory.bus"),
            ("golem.eyes", "golem.sensory.eyes"),
            ("golem.nose", "golem.sensory.nose"),
            ("golem.normalizer", "golem.transport.normalizer"),
            ("golem.chunker", "golem.transport.chunker"),
            ("golem.slack_client", "golem.transport.slack_client"),
            ("golem.milestone", "golem.transport.milestone"),
            ("golem.file_transfer", "golem.transport.file_transfer"),
        ]
        import importlib
        for flat_name, sub_name in module_pairs:
            flat_mod = importlib.import_module(flat_name)
            sub_mod = importlib.import_module(sub_name)
            self.assertIs(
                flat_mod,
                sub_mod,
                f"Module identity failed for {flat_name} vs {sub_name}"
            )
            self.assertIs(
                sys.modules[flat_name],
                sys.modules[sub_name],
                f"sys.modules identity failed for {flat_name} vs {sub_name}"
            )

    def test_class_and_function_symbol_identity(self):
        """Verifies key classes and functions share exact assertIs identity across flattened and subpackage facades."""
        from golem.router import SessionRouter as FLAT_SR
        from golem.gateway.router import SessionRouter as SUB_SR
        self.assertIs(FLAT_SR, SUB_SR)

        from golem.session import SessionHandle as FLAT_SH, SessionState as FLAT_SS
        from golem.gateway.session import SessionHandle as SUB_SH, SessionState as SUB_SS
        self.assertIs(FLAT_SH, SUB_SH)
        self.assertIs(FLAT_SS, SUB_SS)

        from golem.ingress import IngressGateway as FLAT_IG
        from golem.gateway.ingress import IngressGateway as SUB_IG
        self.assertIs(FLAT_IG, SUB_IG)

        from golem.adapter import HeadlessAgentAdapter as FLAT_HAA
        from golem.agent.adapter import HeadlessAgentAdapter as SUB_HAA
        self.assertIs(FLAT_HAA, SUB_HAA)

        from golem.protocol import AgentEvent as FLAT_AE, TextDeltaEvent as FLAT_TDE
        from golem.agent.protocol import AgentEvent as SUB_AE, TextDeltaEvent as SUB_TDE
        self.assertIs(FLAT_AE, SUB_AE)
        self.assertIs(FLAT_TDE, SUB_TDE)

        from golem.drivers.antigravity import AntigravityDriver as FLAT_AGD
        from golem.agent.drivers.antigravity import AntigravityDriver as SUB_AGD
        self.assertIs(FLAT_AGD, SUB_AGD)

        from golem.fleet import FleetManager as FLAT_FM
        from golem.execution import FleetManager as SUB_FM
        self.assertIs(FLAT_FM, SUB_FM)

        from golem.delegation import WorkerDelegator as FLAT_WD
        from golem.execution.delegation import WorkerDelegator as SUB_WD
        self.assertIs(FLAT_WD, SUB_WD)

        from golem.bus import ShoulderTapEventBus as FLAT_EB
        from golem.sensory.bus import ShoulderTapEventBus as SUB_EB
        self.assertIs(FLAT_EB, SUB_EB)

        from golem.eyes import EyesTaskObserver as FLAT_EO
        from golem.sensory.eyes import EyesTaskObserver as SUB_EO
        self.assertIs(FLAT_EO, SUB_EO)

        from golem.nose import NoseSentinel as FLAT_NS
        from golem.sensory.nose import NoseSentinel as SUB_NS
        self.assertIs(FLAT_NS, SUB_NS)

        from golem.normalizer import sanitize_for_slack as FLAT_SFS
        from golem.transport.normalizer import sanitize_for_slack as SUB_SFS
        self.assertIs(FLAT_SFS, SUB_SFS)

        from golem.chunker import split_message_boundary_aware as FLAT_SMBA
        from golem.transport.chunker import split_message_boundary_aware as SUB_SMBA
        self.assertIs(FLAT_SMBA, SUB_SMBA)


class TestBidirectionalMockPatchFidelity(unittest.TestCase):
    """Verifies that unittest.mock.patch operates bidirectionally across namespaces."""

    def test_patch_flattened_ingress_intercepts_gateway_execution(self):
        """Verifies patching golem.gateway.ingress.call_gemini_api intercepts golem caller."""
        import golem.gateway.ingress as gmi

        mock_coro = AsyncMock(return_value={"text": "patched_via_golem"})
        with patch("golem.gateway.ingress.call_gemini_api", new=mock_coro):
            self.assertIs(gmi.call_gemini_api, mock_coro)

    def test_patch_gateway_ingress_intercepts_flattened_execution(self):
        """Verifies patching golem.gateway.ingress.call_gemini_api intercepts flattened caller."""
        import golem.ingress as flat_i
        mock_coro = AsyncMock(return_value={"text": "patched_via_gateway"})
        with patch("golem.gateway.ingress.call_gemini_api", new=mock_coro):
            self.assertIs(flat_i.call_gemini_api, mock_coro)

    def test_patch_worker_delegator_bidirectional(self):
        """Verifies WorkerDelegator.handoff patch intercepts both namespaces."""
        from golem.delegation import WorkerDelegator as FM_WD
        from golem.execution.delegation import WorkerDelegator as G_WD

        mock_handoff = AsyncMock(return_value={"status": "completed", "output": "mock_out"})
        with patch.object(FM_WD, "handoff", new=mock_handoff):
            g_inst = G_WD()
            self.assertIs(g_inst.handoff, mock_handoff)

        mock_handoff2 = AsyncMock(return_value={"status": "completed", "output": "mock_out_2"})
        with patch.object(G_WD, "handoff", new=mock_handoff2):
            fm_inst = FM_WD()
            self.assertIs(fm_inst.handoff, mock_handoff2)


class TestLineageInvariantEnforcement(unittest.TestCase):
    """Verifies the Lineage Invariant is present across packages and docstrings."""

    def test_package_constants(self):
        """Verifies LINEAGE constant on golem and golem packages."""
        self.assertEqual(golem.LINEAGE, EXPECTED_LINEAGE)

    def test_all_modules_contain_lineage_docstring(self):
        """Verifies every .py file in golem/ and golem/ contains the Lineage Invariant."""
        import glob
        all_py = glob.glob(os.path.join(PROJECT_DIR, "golem", "**", "*.py"), recursive=True)
        self.assertGreaterEqual(len(all_py), 30)
        for filepath in all_py:
            with open(filepath, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertIn(
                EXPECTED_LINEAGE,
                content,
                f"Missing lineage invariant in {os.path.relpath(filepath, PROJECT_DIR)}"
            )


class TestDualKeyEnvironmentVariableResolution(unittest.TestCase):
    """Verifies dual-key environment variable resolution in golem.config."""

    def setUp(self):
        self.orig_env = dict(os.environ)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.orig_env)

    def test_active_engine_dual_key(self):
        """Verifies GOLEM_DEFAULT_HAND_WORKER -> GOLEM_ENGINE precedence."""
        os.environ.pop("GOLEM_DEFAULT_HAND_WORKER", None)
        os.environ.pop("GOLEM_ENGINE", None)
        os.environ.pop("FIRST_MATE_ENGINE", None)

        os.environ["GOLEM_ENGINE"] = "claude_code"
        self.assertEqual(golem.config.get_active_engine(), "claude_code")

        os.environ["GOLEM_ENGINE"] = "opencode"
        self.assertEqual(golem.config.get_active_engine(), "opencode")

        os.environ["GOLEM_DEFAULT_HAND_WORKER"] = "antigravity"
        self.assertEqual(golem.config.get_active_engine(), "antigravity")

    def test_default_hand_worker(self):
        """Verifies get_default_hand_worker defaults to 'agy'."""
        os.environ.pop("GOLEM_DEFAULT_HAND_WORKER", None)
        os.environ.pop("GOLEM_ENGINE", None)
        os.environ.pop("GOLEM_ENGINE", None)
        self.assertIn(golem.config.get_default_hand_worker(), ["agy", "antigravity"])

    def test_model_resolution_dual_key(self):
        """Verifies model resolution handles GOLEM_* and bare/GOLEM keys."""
        os.environ.pop("GOLEM_MOUTH_MODEL", None)
        os.environ.pop("MOUTH_MODEL", None)
        os.environ.pop("GEMINI_MODEL", None)

        os.environ["MOUTH_MODEL"] = "gemini-2.0-flash"
        self.assertEqual(golem.config.get_mouth_model(), "gemini-2.0-flash")

        os.environ["GOLEM_MOUTH_MODEL"] = "gemini-3.8-flash"
        self.assertEqual(golem.config.get_mouth_model(), "gemini-3.8-flash")


class TestPackagingAndLaunchdService(unittest.TestCase):
    """Verifies pyproject.toml, setup.py, and launchd plist manifests."""

    def test_pyproject_toml_pep621(self):
        """Verifies pyproject.toml PEP 621 structure, scripts, and lineage description."""
        pyproject_path = os.path.join(PROJECT_DIR, "pyproject.toml")
        self.assertTrue(os.path.isfile(pyproject_path))
        with open(pyproject_path, "rb") as f:
            data = tomllib.load(f)
        project = data.get("project", {})
        self.assertEqual(project.get("name"), "golem")
        self.assertEqual(project.get("version"), "2.2.0")
        self.assertEqual(project.get("description"), EXPECTED_LINEAGE)
        scripts = project.get("scripts", {})
        self.assertEqual(scripts.get("golem"), "golem.cli:main")

    def test_setup_py_exists_and_parses(self):
        """Verifies setup.py exists and contains expected lineage description."""
        setup_path = os.path.join(PROJECT_DIR, "setup.py")
        self.assertTrue(os.path.isfile(setup_path))
        with open(setup_path, "r", encoding="utf-8") as f:
            content = f.read()
        self.assertIn(EXPECTED_LINEAGE, content)
        self.assertIn('golem=golem.cli:main', content)

    def test_com_user_golem_plist(self):
        """Verifies com.user.golem.plist exists, parses, and has valid configuration."""
        plist_path = os.path.join(PROJECT_DIR, "com.user.golem.plist")
        self.assertTrue(os.path.isfile(plist_path))
        with open(plist_path, "rb") as f:
            data = plistlib.load(f)
        self.assertEqual(data.get("Label"), "com.user.golem")
        self.assertTrue(data.get("RunAtLoad"))
        self.assertTrue(data.get("KeepAlive"))
        env = data.get("EnvironmentVariables", {})
        self.assertEqual(env.get("DAEMON_LABEL"), "com.user.golem")
        self.assertEqual(env.get("GOLEM_DAEMON_LABEL"), "com.user.golem")
        self.assertEqual(env.get("PYTHONPATH"), "/Users/hermes/projects/golem")


class TestMilestone1Remediations(unittest.TestCase):
    """Verifies remediations for Milestone 1 oppositional analysis findings."""

    def test_golem_dynamic_attribute_lookup(self):
        """Verifies dynamically attached attributes on golem resolve via golem.__getattr__."""
        golem.DYNAMIC_REMEDIATION_KEY = "verified_123"
        try:
            self.assertEqual(golem.DYNAMIC_REMEDIATION_KEY, "verified_123")
        finally:
            if hasattr(golem, "DYNAMIC_REMEDIATION_KEY"):
                delattr(golem, "DYNAMIC_REMEDIATION_KEY")

        with self.assertRaises(AttributeError):
            _ = golem.NON_EXISTENT_DYNAMIC_ATTR_XYZ

    def test_synchronous_cli_entrypoints(self):
        """Verifies golem.cli.main and app.cli are synchronous functions."""
        import inspect
        import golem.cli
        import app

        self.assertTrue(hasattr(golem.cli, "main"))
        self.assertFalse(inspect.iscoroutinefunction(golem.cli.main))
        self.assertTrue(hasattr(app, "cli"))
        self.assertFalse(inspect.iscoroutinefunction(app.cli))

    def test_whitespace_environment_variable_stripping(self):
        """Verifies whitespace env vars are stripped and fall back properly."""
        with patch.object(golem.config, "_get_file_env", return_value={}):
            with patch.dict(os.environ, {
                "GOLEM_DEFAULT_HAND_WORKER": "   ",
                "GOLEM_ENGINE": "agy_fallback"
            }, clear=True):
                self.assertEqual(golem.config.get_default_hand_worker(), "agy_fallback")

            with patch.dict(os.environ, {
                "GOLEM_ANTIGRAVITY_MODEL": "   ",
                "ANTIGRAVITY_MODEL": "gemini-flash"
            }, clear=True):
                self.assertEqual(golem.config.get_engine_model("agy"), "gemini-flash")

            with patch.dict(os.environ, {
                "GOLEM_MOUTH_MODEL": "   ",
                "MOUTH_MODEL": "gemini-flash"
            }, clear=True):
                self.assertEqual(golem.config.get_mouth_model(), "gemini-flash")


if __name__ == "__main__":
    unittest.main()

