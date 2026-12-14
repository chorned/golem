"""
Compatibility facade redirecting to golem.drivers.acp.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""
import sys
import golem.drivers.acp as _acp
from golem.drivers.acp import *  # noqa: F401, F403

sys.modules["golem.agent.drivers.acp"] = _acp
